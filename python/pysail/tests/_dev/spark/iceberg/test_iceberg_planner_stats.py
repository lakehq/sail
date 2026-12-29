# SPDX-License-Identifier: Apache-2.0
# ruff: noqa: S608

import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyiceberg.avro.file import AvroFile, AvroOutputFile
from pyiceberg.io.pyarrow import PyArrowFileIO

from pysail.testing._dev.spark.steps.iceberg import _find_latest_metadata
from pysail.testing.spark.session import spark_connect_server, spark_session_factory
from pysail.testing.spark.utils.plan import normalize_plan_text
from pysail.testing.spark.utils.sql import escape_sql_string_literal
from pysail.tests._dev.spark.iceberg.utils import _local_file_path


def _physical_cost_plan(spark, sql: str) -> str:
    rows = spark.sql(f"EXPLAIN COST {sql}").collect()
    plan = "\n".join(str(row[0]) for row in rows)
    marker = "== Physical Plan =="
    idx = plan.find(marker)
    assert idx != -1, f"Missing physical plan section:\n{plan}"
    return normalize_plan_text(plan[idx:])


def _latest_metadata_file(table_path: Path) -> Path:
    metadata_dir = table_path / "metadata"
    candidates = sorted(metadata_dir.glob("*.metadata.json"), key=lambda p: p.stat().st_mtime_ns)
    assert candidates, f"No metadata.json found under {metadata_dir}"
    return candidates[-1]


@pytest.mark.yamlsnapshot(group="plan")
def test_puffin_ndv_improves_aggregate_estimate_and_broadcast_join(spark, tmp_path, snapshot):
    fact = "planner_ndv_fact"
    dim = "planner_ndv_dim"
    fact_path = tmp_path / fact
    dim_path = tmp_path / dim
    spark.sql(
        f"CREATE TABLE {fact} (id INT, cat STRING, code INT, v BIGINT) USING iceberg "
        f"LOCATION '{escape_sql_string_literal(str(fact_path))}'"
    )
    spark.sql(
        f"CREATE TABLE {dim} (cat STRING, label STRING) USING iceberg "
        f"LOCATION '{escape_sql_string_literal(str(dim_path))}'"
    )
    try:
        # 1000 rows, only 4 distinct string categories and 2 sparse integer codes (0, 1_000_000).
        spark.sql(
            f"""
            INSERT INTO {fact}
            SELECT
                cast(id AS INT) AS id,
                concat('cat_', cast(id % 4 AS STRING)) AS cat,
                CASE WHEN id % 2 = 0 THEN 0 ELSE 1000000 END AS code,
                cast(id AS BIGINT) AS v
            FROM range(0, 1000, 1, 1)
            """
        )
        spark.sql(
            f"""
            INSERT INTO {dim}
            SELECT
                concat('cat_', cast(id % 4 AS STRING)) AS cat,
                concat('label_', cast(id AS STRING), '_', repeat('x', 40)) AS label
            FROM range(0, 300, 1, 1)
            """
        )

        agg_sql = f"SELECT cat, SUM(v) AS total FROM {fact} GROUP BY cat"
        code_agg_sql = f"SELECT code, SUM(v) FROM {fact} GROUP BY code"
        join_sql = (
            f"SELECT a.cat, a.total, d.label "
            f"FROM (SELECT cat, SUM(v) AS total FROM {fact} GROUP BY cat) a "
            f"JOIN {dim} d ON a.cat = d.cat"
        )
        expected_agg = sorted(spark.sql(agg_sql).collect())
        expected_join = sorted(spark.sql(join_sql).collect())

        prev_report = spark.conf.get("spark.sql.iceberg.report-column-stats", "true")
        try:
            plans = {
                "agg_before": _physical_cost_plan(spark, agg_sql),
                "join_before": _physical_cost_plan(spark, join_sql),
            }

            spark.sql(f"CALL system.compute_table_stats('{fact}')").collect()

            plans["agg_after"] = _physical_cost_plan(spark, agg_sql)
            plans["code_agg_after"] = _physical_cost_plan(spark, code_agg_sql)
            plans["join_after"] = _physical_cost_plan(spark, join_sql)

            assert sorted(spark.sql(agg_sql).collect()) == expected_agg
            assert sorted(spark.sql(join_sql).collect()) == expected_join

            spark.conf.set("spark.sql.iceberg.report-column-stats", "false")
            plans["agg_disabled"] = _physical_cost_plan(spark, agg_sql)
            assert sorted(spark.sql(agg_sql).collect()) == expected_agg
        finally:
            spark.conf.set("spark.sql.iceberg.report-column-stats", prev_report)

        assert plans == snapshot
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {fact}")
        spark.sql(f"DROP TABLE IF EXISTS {dim}")


@pytest.mark.yamlsnapshot(group="plan")
def test_puffin_ndv_field_id_mapping_after_rename_drop_and_binary_fallback(spark, tmp_path, snapshot):
    name = "planner_ndv_schema_evo"
    path = tmp_path / name
    spark.sql(
        f"CREATE TABLE {name} (id INT, cat STRING, v BIGINT) USING iceberg "
        f"LOCATION '{escape_sql_string_literal(str(path))}'"
    )
    try:
        spark.sql(
            f"""
            INSERT INTO {name}
            SELECT cast(id AS INT) AS c_id, concat('c', cast(id % 3 AS STRING)) AS c_cat, cast(id AS BIGINT) AS c_v
            FROM range(0, 60, 1, 1)
            """
        )
        spark.sql(f"CALL system.compute_table_stats('{name}')").collect()

        # Rename `cat` (field ID 2) -> `category`, and add a new column named `cat` (field ID 4)
        # without creating a new data snapshot.
        spark.sql(f"ALTER TABLE {name} RENAME COLUMN cat TO category")
        spark.sql(f"ALTER TABLE {name} ADD COLUMN cat STRING")

        plans = {
            "renamed": _physical_cost_plan(spark, f"SELECT category, SUM(v) FROM {name} GROUP BY category"),
            "added": _physical_cost_plan(spark, f"SELECT cat, SUM(v) FROM {name} GROUP BY cat"),
        }

        # Strip `ndv` from metadata JSON blob properties while keeping the Puffin file on disk
        # to verify the Puffin binary + compressed Theta sketch fallback reader.
        meta_file = _latest_metadata_file(path)
        meta = json.loads(meta_file.read_text())
        for stat in meta["statistics"]:
            for blob in stat["blob-metadata"]:
                blob["properties"].pop("ndv", None)
        meta_file.write_text(json.dumps(meta))

        spark.read.format("iceberg").load(str(path)).createOrReplaceTempView("v_puffin_fallback")
        try:
            plans["binary_fallback"] = _physical_cost_plan(
                spark, "SELECT category, SUM(v) FROM v_puffin_fallback GROUP BY category"
            )
            assert sorted(
                spark.sql("SELECT category, COUNT(*) FROM v_puffin_fallback GROUP BY category").collect()
            ) == [
                ("c0", 20),
                ("c1", 20),
                ("c2", 20),
            ]
        finally:
            spark.catalog.dropTempView("v_puffin_fallback")

        # Drop `category` (field ID 2): scan still succeeds and `id` (field ID 1) retains its NDV.
        spark.sql(f"ALTER TABLE {name} DROP COLUMN category")
        plans["dropped"] = _physical_cost_plan(spark, f"SELECT id, SUM(v) FROM {name} GROUP BY id")
        assert spark.sql(f"SELECT COUNT(*) FROM {name}").first()[0] == 60

        assert plans == snapshot
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


@pytest.mark.yamlsnapshot(group="plan")
def test_partition_stats_identity_ndv_and_metadata_scan(spark, tmp_path, snapshot):
    plans_by_fmt = {}
    for fmt in ("parquet", "avro"):
        name = "planner_part_stats"
        path = tmp_path / fmt / name
        spark.sql(
            f"CREATE TABLE {name} (id INT, region STRING, v BIGINT) USING iceberg "
            f"PARTITIONED BY (region) LOCATION '{escape_sql_string_literal(str(path))}' "
            f"TBLPROPERTIES ('write.format.default'='{fmt}')"
        )
        try:
            spark.sql(f"ALTER TABLE {name} SET TBLPROPERTIES ('write.format.default'='parquet')")
            spark.sql(
                f"""
                INSERT INTO {name}
                SELECT
                    cast(id AS INT) AS c_id,
                    CASE id % 3 WHEN 0 THEN 'east' WHEN 1 THEN 'west' ELSE 'north' END AS region,
                    cast(id AS BIGINT) AS v
                FROM range(0, 150, 1, 1)
                """
            )
            if fmt == "avro":
                spark.sql(f"ALTER TABLE {name} SET TBLPROPERTIES ('write.format.default'='avro')")

            agg_sql = f"SELECT region, SUM(v) AS total FROM {name} GROUP BY region"
            meta_agg_sql = f"SELECT region, COUNT(*) AS cnt FROM {name} GROUP BY region"
            filtered_sql = (
                f"SELECT region, SUM(v) AS total FROM {name} WHERE region IN ('east', 'west') GROUP BY region"
            )

            expected_agg = sorted(spark.sql(agg_sql).collect())
            expected_meta = sorted(spark.sql(meta_agg_sql).collect())
            expected_filtered = sorted(spark.sql(filtered_sql).collect())

            plans = {"agg_before": _physical_cost_plan(spark, agg_sql)}

            spark.sql(f"CALL system.compute_partition_stats('{name}')").collect()

            plans["agg_after"] = _physical_cost_plan(spark, agg_sql)
            plans["filtered_after"] = _physical_cost_plan(spark, filtered_sql)

            assert sorted(spark.sql(agg_sql).collect()) == expected_agg
            assert sorted(spark.sql(meta_agg_sql).collect()) == expected_meta
            assert sorted(spark.sql(filtered_sql).collect()) == expected_filtered

            # Constant-projection scan (`IcebergMetadataScanExec`) also exposes partition-stats NDV,
            # including when multiple data files exist per partition (must not inflate to file count).
            spark.sql(f"ALTER TABLE {name} SET TBLPROPERTIES ('write.format.default'='parquet')")
            for _ in range(3):
                spark.sql(
                    f"""
                    INSERT INTO {name}
                    SELECT
                        cast(id AS INT) AS c_id,
                        CASE id % 3 WHEN 0 THEN 'east' WHEN 1 THEN 'west' ELSE 'north' END AS c_region,
                        cast(id AS BIGINT) AS c_v
                    FROM range(0, 30, 1, 1)
                    """
                )
            if fmt == "avro":
                spark.sql(f"ALTER TABLE {name} SET TBLPROPERTIES ('write.format.default'='avro')")
            spark.sql(f"CALL system.compute_partition_stats('{name}')").collect()

            plans["meta_after"] = _physical_cost_plan(spark, meta_agg_sql)
            assert sorted(spark.sql(meta_agg_sql).collect()) == [("east", 80), ("north", 80), ("west", 80)]

            expected_agg_after = sorted(spark.sql(agg_sql).collect())
            expected_filtered_after = sorted(spark.sql(filtered_sql).collect())

            prev_report = spark.conf.get("spark.sql.iceberg.report-column-stats", "true")
            try:
                spark.conf.set("spark.sql.iceberg.report-column-stats", "false")
                plans["agg_disabled"] = _physical_cost_plan(spark, agg_sql)
                assert sorted(spark.sql(agg_sql).collect()) == expected_agg_after
                assert sorted(spark.sql(filtered_sql).collect()) == expected_filtered_after
            finally:
                spark.conf.set("spark.sql.iceberg.report-column-stats", prev_report)

            plans_by_fmt[fmt] = {k: v.replace(f"<tmp>/{fmt}/", "<tmp>/<fmt>/") for k, v in plans.items()}
        finally:
            spark.sql(f"DROP TABLE IF EXISTS {name}")

    assert plans_by_fmt["avro"] == plans_by_fmt["parquet"]
    assert plans_by_fmt["parquet"] == snapshot


@pytest.mark.yamlsnapshot(group="plan")
def test_partition_stats_on_metadata_as_data_read_and_join_selection(spark, tmp_path, snapshot):
    name = "planner_lazy_part_stats"
    other = "planner_lazy_other"
    path = tmp_path / name
    other_path = tmp_path / other
    spark.sql(
        f"CREATE TABLE {name} (id INT, ts TIMESTAMP, payload STRING) USING iceberg "
        f"PARTITIONED BY (days(ts)) LOCATION '{escape_sql_string_literal(str(path))}'"
    )
    spark.sql(
        f"CREATE TABLE {other} (id INT, note STRING) USING iceberg "
        f"LOCATION '{escape_sql_string_literal(str(other_path))}'"
    )
    try:
        spark.sql(
            f"""
            INSERT INTO {name}
            SELECT
                cast(id AS INT),
                timestamp_seconds(1704067200 + (id % 4) * 86400 + id),
                repeat('p', 40)
            FROM range(0, 80, 1, 1)
            """
        )
        spark.sql(
            f"""
            INSERT INTO {other}
            SELECT cast(id AS INT), repeat('z', 200) FROM range(0, 200, 1, 1)
            """
        )

        plans = {}
        spark.read.format("iceberg").option("metadata_as_data_read", "true").load(str(path)).createOrReplaceTempView(
            "v_lazy_before"
        )
        try:
            full_sql = "SELECT id, payload FROM v_lazy_before"
            filtered_sql = (
                "SELECT id, payload FROM v_lazy_before "
                "WHERE ts >= TIMESTAMP '2024-01-01 00:00:00' AND ts < TIMESTAMP '2024-01-02 00:00:00'"
            )
            expected_full = sorted(spark.sql(full_sql).collect())
            expected_filtered = sorted(spark.sql(filtered_sql).collect())
            assert len(expected_full) == 80
            assert len(expected_filtered) == 20

            plans["filtered_before"] = _physical_cost_plan(spark, filtered_sql)
            plans["count_before"] = _physical_cost_plan(spark, "SELECT COUNT(*) FROM v_lazy_before")
        finally:
            spark.catalog.dropTempView("v_lazy_before")

        spark.sql(f"CALL system.compute_partition_stats('{name}')").collect()
        spark.sql(f"CALL system.compute_table_stats('{name}')").collect()

        spark.read.format("iceberg").option("metadata_as_data_read", "true").load(str(path)).createOrReplaceTempView(
            "v_lazy_after"
        )
        try:
            plans["full_after"] = _physical_cost_plan(spark, "SELECT id, payload FROM v_lazy_after")
            plans["filtered_after"] = _physical_cost_plan(
                spark,
                "SELECT id, payload FROM v_lazy_after "
                "WHERE ts >= TIMESTAMP '2024-01-01 00:00:00' AND ts < TIMESTAMP '2024-01-02 00:00:00'",
            )
            join_sql = (
                f"SELECT l.id, o.note FROM v_lazy_after l JOIN {other} o ON l.id = o.id "
                f"WHERE l.ts >= TIMESTAMP '2024-01-01 00:00:00' AND l.ts < TIMESTAMP '2024-01-02 00:00:00'"
            )
            plans["join_after"] = _physical_cost_plan(spark, join_sql)

            assert sorted(spark.sql("SELECT id, payload FROM v_lazy_after").collect()) == expected_full
            assert (
                sorted(
                    spark.sql(
                        "SELECT id, payload FROM v_lazy_after "
                        "WHERE ts >= TIMESTAMP '2024-01-01 00:00:00' AND ts < TIMESTAMP '2024-01-02 00:00:00'"
                    ).collect()
                )
                == expected_filtered
            )
        finally:
            spark.catalog.dropTempView("v_lazy_after")

        assert plans == snapshot
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")
        spark.sql(f"DROP TABLE IF EXISTS {other}")


@pytest.mark.yamlsnapshot(group="plan")
def test_mor_deletes_stats_remain_inexact_and_reflect_deletes(spark, tmp_path, snapshot):
    plans_by_version = {}
    for version in (2, 3):
        name = "planner_mor"
        path = tmp_path / f"v{version}" / name
        spark.sql(
            f"CREATE TABLE {name} (id INT, p STRING, v BIGINT) USING iceberg "
            f"PARTITIONED BY (p) LOCATION '{escape_sql_string_literal(str(path))}' "
            f"TBLPROPERTIES ('format-version'='{version}', 'write.delete.mode'='merge-on-read')"
        )
        try:
            spark.sql(
                f"""
                INSERT INTO {name}
                SELECT cast(id AS INT) AS c_id, CASE WHEN id < 50 THEN 'a' ELSE 'b' END AS c_p, cast(id AS BIGINT) AS c_v
                FROM range(0, 100, 1, 1)
                """
            )
            spark.sql(f"DELETE FROM {name} WHERE id >= 20")
            spark.sql(f"CALL system.compute_table_stats('{name}')").collect()
            spark.sql(f"CALL system.compute_partition_stats('{name}')").collect()

            plans = {"enabled": _physical_cost_plan(spark, f"SELECT id, p, v FROM {name}")}

            prev_report = spark.conf.get("spark.sql.iceberg.report-column-stats", "true")
            try:
                spark.conf.set("spark.sql.iceberg.report-column-stats", "false")
                plans["disabled"] = _physical_cost_plan(spark, f"SELECT id, p, v FROM {name}")
            finally:
                spark.conf.set("spark.sql.iceberg.report-column-stats", prev_report)

            # Aggregate count must compute exact live rows (20), never fold raw file rows (100).
            assert spark.sql(f"SELECT COUNT(*) FROM {name}").first()[0] == 20
            assert spark.sql(f"SELECT COUNT(DISTINCT id) FROM {name}").first()[0] == 20

            plans_by_version[version] = {
                k: v.replace(f"<tmp>/v{version}/", "<tmp>/<version>/") for k, v in plans.items()
            }
        finally:
            spark.sql(f"DROP TABLE IF EXISTS {name}")

    assert plans_by_version[3] == plans_by_version[2]
    assert plans_by_version[2] == snapshot


@pytest.mark.yamlsnapshot(group="plan")
@pytest.mark.parametrize("version", [2, 3])
def test_mor_clean_appends_in_same_partition(spark, tmp_path, version, snapshot):
    name = f"planner_mor_appends_v{version}"
    path = tmp_path / name
    spark.sql(
        f"CREATE TABLE {name} (id INT, p STRING) USING iceberg "
        f"PARTITIONED BY (p) LOCATION '{escape_sql_string_literal(str(path))}' "
        f"TBLPROPERTIES ('format-version'='{version}', 'write.delete.mode'='merge-on-read')"
    )
    try:
        spark.sql(f"INSERT INTO {name} SELECT cast(id AS INT), 'a' FROM range(0, 100, 1, 1)")
        spark.sql(f"DELETE FROM {name} WHERE id >= 10")
        for start in (100, 200):
            spark.sql(f"INSERT INTO {name} SELECT cast(id AS INT), 'a' FROM range({start}, {start + 100}, 1, 1)")
        spark.sql(f"CALL system.compute_partition_stats('{name}')").collect()

        # Full coverage assigns all 90 deletes to the dirty file (10 live, 210 total).
        # Pruning the last file leaves partial coverage: V2 falls back to the 210/300 partition
        # ratio (70 live), while a V3 deletion vector still identifies 90 deleted rows (10 live).
        plans = {
            "full": _physical_cost_plan(spark, f"SELECT id, p FROM {name}"),
            "partial": _physical_cost_plan(spark, f"SELECT id, p FROM {name} WHERE id < 200"),
        }
        assert spark.sql(f"SELECT COUNT(*) FROM {name}").first()[0] == 210
        assert spark.sql(f"SELECT COUNT(*) FROM {name} WHERE id < 200").first()[0] == 110
        assert plans == snapshot
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


@pytest.mark.yamlsnapshot(group="plan")
def test_mor_multi_branch_overlapping_ndv_and_partial_null_scaling(spark, tmp_path, snapshot):
    plans_by_version = {}
    for version in (2, 3):
        name = "planner_mor_overlap"
        path = tmp_path / f"v{version}" / name
        spark.sql(
            f"CREATE TABLE {name} (id INT, p STRING, x INT) USING iceberg "
            f"PARTITIONED BY (p) LOCATION '{escape_sql_string_literal(str(path))}' "
            f"TBLPROPERTIES ('format-version'='{version}', 'write.delete.mode'='merge-on-read')"
        )
        try:
            # 4 overlapping partitions ('a', 'b', 'c', 'd'), 50 rows each, 50% NULL in `x`,
            # then delete half of each partition -> 100 live rows (25 per partition), 100 distinct `id`.
            spark.sql(
                f"""
                INSERT INTO {name}
                SELECT
                    cast(id AS INT) AS c_id,
                    CASE id % 4 WHEN 0 THEN 'a' WHEN 1 THEN 'b' WHEN 2 THEN 'c' ELSE 'd' END AS c_p,
                    CASE WHEN id % 8 < 4 THEN NULL ELSE cast(id AS INT) END AS c_x
                FROM range(0, 200, 1, 1)
                """
            )
            spark.sql(f"DELETE FROM {name} WHERE id >= 100")
            spark.sql(f"CALL system.compute_table_stats('{name}')").collect()
            spark.sql(f"CALL system.compute_partition_stats('{name}')").collect()

            plans = {
                "full": _physical_cost_plan(spark, f"SELECT id, p, x FROM {name}"),
                "subset": _physical_cost_plan(spark, f"SELECT id, p, x FROM {name} WHERE p IN ('a', 'b')"),
                "single": _physical_cost_plan(spark, f"SELECT p, x FROM {name} WHERE x = 4"),
            }
            assert spark.sql(f"SELECT COUNT(*), COUNT(DISTINCT id) FROM {name}").first() == (100, 100)
            assert spark.sql(f"SELECT COUNT(*), COUNT(DISTINCT id) FROM {name} WHERE p IN ('a', 'b')").first() == (
                50,
                50,
            )

            plans_by_version[version] = {
                k: v.replace(f"<tmp>/v{version}/", "<tmp>/<version>/") for k, v in plans.items()
            }
        finally:
            spark.sql(f"DROP TABLE IF EXISTS {name}")

    assert plans_by_version[3] == plans_by_version[2]
    assert plans_by_version[2] == snapshot


@pytest.mark.yamlsnapshot(group="plan")
def test_mor_mixed_clean_and_dirty_union_with_all_null_clean_partition(spark, tmp_path, snapshot):
    name = "planner_mor_mixed_clean_null"
    path = tmp_path / name
    spark.sql(
        f"CREATE TABLE {name} (id INT, p STRING, x INT) USING iceberg "
        f"PARTITIONED BY (p) LOCATION '{escape_sql_string_literal(str(path))}' "
        f"TBLPROPERTIES ('format-version'='2', 'write.delete.mode'='merge-on-read')"
    )
    try:
        spark.sql(
            f"""
            INSERT INTO {name}
            SELECT cast(id AS INT) AS c_id, 'a' AS c_p, cast(id AS INT) AS c_x FROM range(0, 100, 1, 1)
            UNION ALL
            SELECT cast(id + 100 AS INT) AS c_id, 'b' AS c_p, cast(NULL AS INT) AS c_x FROM range(0, 100, 1, 1)
            UNION ALL
            SELECT cast(id + 200 AS INT) AS c_id, 'c' AS c_p, cast(id AS INT) AS c_x FROM range(0, 100, 1, 1)
            """
        )
        spark.sql(f"DELETE FROM {name} WHERE p = 'c' AND id >= 250")
        spark.sql(f"CALL system.compute_table_stats('{name}')").collect()
        spark.sql(f"CALL system.compute_partition_stats('{name}')").collect()

        plan = _physical_cost_plan(spark, f"SELECT p, x FROM {name}")
        assert spark.sql(f"SELECT COUNT(*), COUNT(DISTINCT p), COUNT(DISTINCT x) FROM {name}").first() == (
            250,
            3,
            100,
        )
        assert plan == snapshot
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


@pytest.mark.yamlsnapshot(group="plan")
def test_partitioned_union_with_all_null_branch_preserves_ndv_and_null_counts(spark, tmp_path, snapshot):
    name = "planner_part_mixed_null_ndv"
    path = tmp_path / name
    spark.sql(
        f"CREATE TABLE {name} (id INT, p STRING, x INT) USING iceberg "
        f"PARTITIONED BY (p) LOCATION '{escape_sql_string_literal(str(path))}'"
    )
    try:
        spark.sql(
            f"""
            INSERT INTO {name}
            SELECT cast(id AS INT) AS c_id, 'a' AS c_p, cast(id AS INT) AS c_x FROM range(0, 100, 1, 1)
            UNION ALL
            SELECT cast(id + 100 AS INT) AS c_id, 'b' AS c_p, cast(id AS INT) AS c_x FROM range(0, 100, 1, 1)
            UNION ALL
            SELECT cast(id + 200 AS INT) AS c_id, 'c' AS c_p, cast(NULL AS INT) AS c_x FROM range(0, 100, 1, 1)
            UNION ALL
            SELECT cast(id + 300 AS INT) AS c_id, cast(NULL AS STRING) AS c_p, cast(id AS INT) AS c_x FROM range(0, 10, 1, 1)
            """
        )
        spark.sql(f"CALL system.compute_table_stats('{name}')").collect()
        spark.sql(f"CALL system.compute_partition_stats('{name}')").collect()

        plans = {
            "group_px": _physical_cost_plan(spark, f"SELECT p, x, COUNT(*) FROM {name} GROUP BY p, x"),
            "group_p": _physical_cost_plan(spark, f"SELECT p, SUM(id) FROM {name} GROUP BY p"),
        }
        assert spark.sql(f"SELECT COUNT(DISTINCT x) FROM {name}").first()[0] == 100
        assert len(spark.sql(f"SELECT p, COUNT(*) FROM {name} GROUP BY p").collect()) == 4
        assert plans == snapshot
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


@pytest.mark.yamlsnapshot(group="plan")
def test_empty_partition_stats_fall_back_to_unknown(spark, tmp_path, snapshot):
    plans_by_fmt = {}
    for fmt in ("parquet", "avro"):
        name = "planner_empty_stats"
        path = tmp_path / fmt / name
        spark.sql(
            f"CREATE TABLE {name} (id INT) USING iceberg PARTITIONED BY (truncate(10, id)) "
            f"LOCATION '{escape_sql_string_literal(str(path))}'"
        )
        try:
            spark.sql(f"INSERT INTO {name} VALUES (1), (2), (11)")
            spark.sql(f"ALTER TABLE {name} SET TBLPROPERTIES ('write.format.default'='{fmt}')")
            spark.sql(f"CALL system.compute_partition_stats('{name}')").collect()
            [stats] = _find_latest_metadata(path)["partition-statistics"]
            stats_path = _local_file_path(stats["statistics-path"])

            def read_plan(table_path=path):
                scan = spark.read.format("iceberg").option("metadata_as_data_read", "true").load(str(table_path))
                scan.createOrReplaceTempView("v_empty_stats")
                try:
                    query = "SELECT id FROM v_empty_stats"
                    plan = _physical_cost_plan(spark, query)
                    assert sorted(spark.sql(query).collect()) == [(1,), (2,), (11,)]
                    return plan
                finally:
                    spark.catalog.dropTempView("v_empty_stats")

            with_stats = read_plan()
            if fmt == "parquet":
                pq.write_table(pq.read_table(stats_path).slice(0, 0), stats_path)
            else:
                io = PyArrowFileIO()
                with AvroFile(io.new_input(str(stats_path))) as reader:
                    schema = reader.schema
                with AvroOutputFile(io.new_output(str(stats_path)), schema, "partition_stats"):
                    pass
            empty_stats = read_plan()
            plans_by_fmt[fmt] = {"with_stats": with_stats, "empty_stats": empty_stats}
        finally:
            spark.sql(f"DROP TABLE IF EXISTS {name}")

    assert plans_by_fmt["avro"] == plans_by_fmt["parquet"]
    assert plans_by_fmt["parquet"] == snapshot


@pytest.mark.yamlsnapshot(group="plan")
def test_stale_missing_and_corrupt_statistics_fallback_safely(spark, tmp_path, snapshot):
    name = "planner_fallback_stats"
    path = tmp_path / name
    spark.sql(
        f"CREATE TABLE {name} (id INT, p STRING, cat STRING) USING iceberg "
        f"PARTITIONED BY (p) LOCATION '{escape_sql_string_literal(str(path))}'"
    )
    try:
        spark.sql(
            f"""
            INSERT INTO {name}
            SELECT cast(id AS INT), CASE WHEN id % 2 = 0 THEN 'p0' ELSE 'p1' END, concat('k', cast(id % 3 AS STRING))
            FROM range(0, 30, 1, 1)
            """
        )
        s1 = _find_latest_metadata(path)["current-snapshot-id"]
        spark.sql(f"CALL system.compute_table_stats('{name}')").collect()
        spark.sql(f"CALL system.compute_partition_stats('{name}')").collect()

        # Append new rows -> snapshot S2 makes S1 statistics stale.
        spark.sql(
            f"""
            INSERT INTO {name}
            SELECT cast(id AS INT), 'p2', concat('k', cast(id % 5 AS STRING))
            FROM range(30, 60, 1, 1)
            """
        )
        s2_expected = sorted(spark.sql(f"SELECT cat, COUNT(*) FROM {name} GROUP BY cat").collect())

        plans = {
            "stale_s2": _physical_cost_plan(spark, f"SELECT cat, SUM(id) FROM {name} GROUP BY cat"),
            "time_travel_s1": _physical_cost_plan(
                spark, f"SELECT cat, SUM(id) FROM {name} VERSION AS OF {s1} GROUP BY cat"
            ),
        }

        # Compute fresh stats on S2, then test corrupt / missing / bad spec_id fallbacks.
        spark.sql(f"CALL system.compute_table_stats('{name}')").collect()
        spark.sql(f"CALL system.compute_partition_stats('{name}')").collect()
        meta_file = _latest_metadata_file(path)
        meta = json.loads(meta_file.read_text())

        part_entry = next(f for f in meta["partition-statistics"] if f["snapshot-id"] == meta["current-snapshot-id"])
        part_local = _local_file_path(part_entry["statistics-path"])
        part_bytes = part_local.read_bytes()
        part_local.write_bytes(b"not a valid parquet or avro file")

        stat_entry = next(f for f in meta["statistics"] if f["snapshot-id"] == meta["current-snapshot-id"])
        puffin_local = _local_file_path(stat_entry["statistics-path"])
        puffin_bytes = puffin_local.read_bytes()
        puffin_local.write_bytes(b"corrupt puffin")
        for blob in stat_entry["blob-metadata"]:
            blob["properties"]["ndv"] = "not-a-number"
        stat_entry["blob-metadata"].append(
            {
                "type": "unsupported-blob-v1",
                "snapshot-id": meta["current-snapshot-id"],
                "sequence-number": 1,
                "fields": [1],
                "properties": {"ndv": "999"},
            }
        )
        stat_entry["blob-metadata"].append(
            {
                "type": "apache-datasketches-theta-v1",
                "snapshot-id": meta["current-snapshot-id"],
                "sequence-number": 1,
                "fields": [1, 2],
                "properties": {"ndv": "999"},
            }
        )
        meta_file.write_text(json.dumps(meta))

        spark.read.format("iceberg").load(str(path)).createOrReplaceTempView("v_corrupt")
        try:
            plans["corrupt"] = _physical_cost_plan(spark, "SELECT cat, SUM(id) FROM v_corrupt GROUP BY cat")
            assert sorted(spark.sql("SELECT cat, COUNT(*) FROM v_corrupt GROUP BY cat").collect()) == s2_expected
        finally:
            spark.catalog.dropTempView("v_corrupt")

        part_local.unlink()
        puffin_local.unlink()
        spark.read.format("iceberg").load(str(path)).createOrReplaceTempView("v_missing")
        try:
            assert sorted(spark.sql("SELECT cat, COUNT(*) FROM v_missing GROUP BY cat").collect()) == s2_expected
        finally:
            spark.catalog.dropTempView("v_missing")

        part_local.write_bytes(part_bytes)
        table = pq.read_table(part_local)
        spec_idx = table.column_names.index("spec_id")
        bad_spec_col = pa.array([999] * table.num_rows, type=pa.int32())
        pq.write_table(table.set_column(spec_idx, table.schema.field(spec_idx), bad_spec_col), part_local)
        puffin_local.write_bytes(puffin_bytes)

        spark.read.format("iceberg").load(str(path)).createOrReplaceTempView("v_bad_spec")
        try:
            assert sorted(spark.sql("SELECT cat, COUNT(*) FROM v_bad_spec GROUP BY cat").collect()) == s2_expected
        finally:
            spark.catalog.dropTempView("v_bad_spec")

        assert plans == snapshot
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


@pytest.mark.yamlsnapshot(group="plan")
def test_evolved_partition_spec_stats_matching(spark, tmp_path, snapshot):
    name = "planner_evolved_spec"
    path = tmp_path / name
    spark.sql(
        f"CREATE TABLE {name} (id INT, p STRING, q INT, v BIGINT) USING iceberg "
        f"PARTITIONED BY (p) LOCATION '{escape_sql_string_literal(str(path))}'"
    )
    try:
        spark.sql(
            f"""
            INSERT INTO {name}
            SELECT
                cast(id AS INT) AS c_id,
                CASE WHEN id % 2 = 0 THEN 'a' ELSE 'b' END AS c_p,
                cast(id % 3 AS INT) AS c_q,
                cast(id AS BIGINT) AS c_v
            FROM range(0, 40, 1, 1)
            """
        )
        spark.sql(f"ALTER TABLE {name} REPLACE PARTITION FIELD p WITH p AS p_renamed")
        spark.sql(f"ALTER TABLE {name} ADD PARTITION FIELD q")
        spark.sql(
            f"""
            INSERT INTO {name}
            SELECT
                cast(id AS INT) AS c_id,
                CASE WHEN id % 2 = 0 THEN 'a' ELSE 'c' END AS c_p,
                cast(id % 4 AS INT) AS c_q,
                cast(id AS BIGINT) AS c_v
            FROM range(40, 80, 1, 1)
            """
        )
        spark.sql(f"CALL system.compute_partition_stats('{name}')").collect()

        plan = _physical_cost_plan(spark, f"SELECT p, SUM(v) FROM {name} GROUP BY p")
        assert sorted(spark.sql(f"SELECT p, COUNT(*) FROM {name} GROUP BY p").collect()) == [
            ("a", 40),
            ("b", 20),
            ("c", 20),
        ]
        assert spark.sql(f"SELECT COUNT(*) FROM {name}").first()[0] == 80
        assert plan == snapshot
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


@pytest.mark.yamlsnapshot(group="plan")
def test_filtered_identity_partition_ndv_clamped_to_surviving_partitions(spark, tmp_path, snapshot):
    name = "planner_filtered_id_part_ndv"
    path = tmp_path / name
    spark.sql(
        f"CREATE TABLE {name} (id INT, p STRING, v BIGINT) USING iceberg "
        f"PARTITIONED BY (p) LOCATION '{escape_sql_string_literal(str(path))}'"
    )
    try:
        # 20 partitions (50 rows each, id 0..49 in p0, 50..99 in p1, ...).
        spark.sql(
            f"""
            INSERT INTO {name}
            SELECT
                cast(id AS INT) AS c_id,
                concat('p', cast(cast(id / 50 AS INT) AS STRING)) AS c_p,
                cast(id AS BIGINT) AS c_v
            FROM range(0, 1000, 1, 1)
            """
        )
        spark.sql(f"CALL system.compute_table_stats('{name}')").collect()

        plans = {
            "part_filter_data": _physical_cost_plan(
                spark, f"SELECT p, SUM(v) FROM {name} WHERE p IN ('p0', 'p1') GROUP BY p"
            ),
            "part_filter_meta": _physical_cost_plan(
                spark, f"SELECT p, COUNT(*) FROM {name} WHERE p IN ('p0', 'p1') GROUP BY p"
            ),
        }

        spark.sql(f"CALL system.compute_partition_stats('{name}')").collect()

        plans["nonpart_data"] = _physical_cost_plan(spark, f"SELECT p, SUM(v) FROM {name} WHERE id < 100 GROUP BY p")
        plans["nonpart_meta"] = _physical_cost_plan(spark, f"SELECT p, COUNT(*) FROM {name} WHERE id < 100 GROUP BY p")

        assert sorted(spark.sql(f"SELECT p, COUNT(*) FROM {name} WHERE id < 100 GROUP BY p").collect()) == [
            ("p0", 50),
            ("p1", 50),
        ]
        assert plans == snapshot
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


@pytest.mark.yamlsnapshot(group="plan")
def test_mor_null_clean_branch_and_dropped_partition_preserves_ndv(spark, tmp_path, snapshot):
    null_part = "planner_mor_null_int_part"
    null_part_path = tmp_path / null_part
    dropped = "planner_mor_dropped_part"
    dropped_path = tmp_path / dropped
    unpart = "planner_mor_unpart_null_clean"
    unpart_path = tmp_path / unpart
    spark.sql(
        f"CREATE TABLE {null_part} (id INT, p INT, x INT) USING iceberg "
        f"PARTITIONED BY (p) LOCATION '{escape_sql_string_literal(str(null_part_path))}' "
        f"TBLPROPERTIES ('format-version'='2', 'write.delete.mode'='merge-on-read')"
    )
    spark.sql(
        f"CREATE TABLE {dropped} (id INT, p STRING, x INT) USING iceberg "
        f"PARTITIONED BY (p) LOCATION '{escape_sql_string_literal(str(dropped_path))}' "
        f"TBLPROPERTIES ('format-version'='2', 'write.delete.mode'='merge-on-read')"
    )
    spark.sql(
        f"CREATE TABLE {unpart} (id INT, x INT) USING iceberg "
        f"LOCATION '{escape_sql_string_literal(str(unpart_path))}' "
        f"TBLPROPERTIES ('format-version'='2', 'write.delete.mode'='merge-on-read')"
    )
    try:
        # 1. Clean branch has p=1 and p=NULL while dirty branch also has p=1.
        spark.sql(
            f"INSERT INTO {null_part} "
            f"SELECT cast(id AS INT) AS c_id, 1 AS c_p, cast(id AS INT) AS c_x FROM range(0, 100, 1, 1)"
        )
        spark.sql(
            f"INSERT INTO {null_part} "
            f"SELECT cast(id + 100 AS INT) AS c_id, cast(NULL AS INT) AS c_p, cast(id AS INT) AS c_x "
            f"FROM range(0, 10, 1, 1)"
        )
        spark.sql(
            f"INSERT INTO {null_part} "
            f"SELECT cast(id + 200 AS INT) AS c_id, 1 AS c_p, cast(id AS INT) AS c_x FROM range(0, 100, 1, 1)"
        )
        spark.sql(f"DELETE FROM {null_part} WHERE id >= 250")
        spark.sql(f"CALL system.compute_table_stats('{null_part}')").collect()
        spark.sql(f"CALL system.compute_partition_stats('{null_part}')").collect()

        # 2. MOR table where the identity partition field & column are dropped.
        spark.sql(
            f"""
            INSERT INTO {dropped}
            SELECT cast(id AS INT) AS c_id, 'a' AS c_p, cast(id AS INT) AS c_x FROM range(0, 100, 1, 1)
            UNION ALL
            SELECT cast(id + 100 AS INT) AS c_id, 'b' AS c_p, cast(NULL AS INT) AS c_x FROM range(0, 100, 1, 1)
            UNION ALL
            SELECT cast(id + 200 AS INT) AS c_id, 'c' AS c_p, cast(id AS INT) AS c_x FROM range(0, 100, 1, 1)
            """
        )
        spark.sql(f"DELETE FROM {dropped} WHERE p = 'c' AND id >= 250")
        spark.sql(f"ALTER TABLE {dropped} DROP PARTITION FIELD p")
        spark.sql(f"ALTER TABLE {dropped} DROP COLUMN p")
        spark.sql(f"CALL system.compute_table_stats('{dropped}')").collect()

        # 3. Unpartitioned MOR table with an all-NULL clean file + 2 overlapping dirty files.
        spark.sql(
            f"INSERT INTO {unpart} SELECT cast(id AS INT) AS c_id, cast(NULL AS INT) AS c_x FROM range(0, 100, 1, 1)"
        )
        spark.sql(
            f"INSERT INTO {unpart} SELECT cast(id + 100 AS INT) AS c_id, cast(id AS INT) AS c_x FROM range(0, 100, 1, 1)"
        )
        spark.sql(
            f"INSERT INTO {unpart} SELECT cast(id + 200 AS INT) AS c_id, cast(id AS INT) AS c_x FROM range(0, 100, 1, 1)"
        )
        spark.sql(f"DELETE FROM {unpart} WHERE id >= 150 AND id < 200")
        spark.sql(f"DELETE FROM {unpart} WHERE id >= 250")
        spark.sql(f"CALL system.compute_table_stats('{unpart}')").collect()

        plans = {
            "null_int_partition": _physical_cost_plan(spark, f"SELECT p, x FROM {null_part}"),
            "dropped_partition": _physical_cost_plan(spark, f"SELECT x FROM {dropped}"),
            "unpartitioned_null_clean": _physical_cost_plan(spark, f"SELECT id, x FROM {unpart}"),
        }
        assert spark.sql(f"SELECT COUNT(*), COUNT(DISTINCT p), COUNT(DISTINCT x) FROM {null_part}").first() == (
            160,
            1,
            100,
        )
        assert spark.sql(f"SELECT COUNT(*), COUNT(DISTINCT x) FROM {dropped}").first() == (250, 100)
        assert spark.sql(f"SELECT COUNT(*), COUNT(DISTINCT x) FROM {unpart}").first() == (200, 50)
        assert plans == snapshot
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {null_part}")
        spark.sql(f"DROP TABLE IF EXISTS {dropped}")
        spark.sql(f"DROP TABLE IF EXISTS {unpart}")


@pytest.mark.yamlsnapshot(group="plan")
def test_promoted_partition_time_travel_and_float_stats(spark, tmp_path, snapshot):
    tt_plans_by_fmt = {}
    for fmt in ("parquet", "avro"):
        name = "planner_tt_promo_stats"
        path = tmp_path / fmt / name
        spark.sql(
            f"CREATE TABLE {name} (id INT, p INT, f FLOAT, d DECIMAL(10, 2), v BIGINT) USING iceberg "
            f"PARTITIONED BY (p, f, d) LOCATION '{escape_sql_string_literal(str(path))}' "
            f"TBLPROPERTIES ('format-version'='2', 'write.delete.mode'='merge-on-read')"
        )
        try:
            spark.sql(
                f"""
                INSERT INTO {name}
                SELECT
                    cast(id AS INT) AS c_id,
                    CASE WHEN id < 100 THEN 0 ELSE 1 END AS c_p,
                    CASE WHEN id < 100 THEN CAST('-0.0' AS FLOAT) ELSE CAST('1.5' AS FLOAT) END AS c_f,
                    CASE WHEN id < 100 THEN CAST('1.25' AS DECIMAL(10, 2)) ELSE CAST('2.50' AS DECIMAL(10, 2)) END AS c_d,
                    cast(id AS BIGINT) AS c_v
                FROM range(0, 200, 1, 1)
                """
            )
            spark.sql(f"DELETE FROM {name} WHERE (p = 0 AND id < 90) OR (p = 1 AND id < 110)")
            s1 = _find_latest_metadata(path)["current-snapshot-id"]
            spark.sql(f"ALTER TABLE {name} ALTER COLUMN p TYPE BIGINT")
            spark.sql(f"ALTER TABLE {name} ALTER COLUMN f TYPE DOUBLE")
            spark.sql(f"ALTER TABLE {name} ALTER COLUMN d TYPE DECIMAL(18, 2)")
            if fmt == "avro":
                spark.sql(f"ALTER TABLE {name} SET TBLPROPERTIES ('write.format.default'='avro')")
            spark.sql(f"CALL system.compute_partition_stats('{name}')").collect()

            tt_plans_by_fmt[fmt] = _physical_cost_plan(
                spark, f"SELECT id, p, f, d, v FROM {name} VERSION AS OF {s1}"
            ).replace(f"<tmp>/{fmt}/", "<tmp>/<fmt>/")
            assert spark.sql(f"SELECT p, COUNT(*) FROM {name} VERSION AS OF {s1} GROUP BY p ORDER BY p").collect() == [
                (0, 10),
                (1, 90),
            ]
        finally:
            spark.sql(f"DROP TABLE IF EXISTS {name}")

    assert tt_plans_by_fmt["avro"] == tt_plans_by_fmt["parquet"]

    flt = "planner_float_id_ndv"
    flt_path = tmp_path / flt
    signed_zero = "planner_signed_zero_mor"
    signed_zero_path = tmp_path / signed_zero
    spark.sql(
        f"CREATE TABLE {flt} (id INT, f DOUBLE) USING iceberg "
        f"PARTITIONED BY (f) LOCATION '{escape_sql_string_literal(str(flt_path))}'"
    )
    spark.sql(
        f"CREATE TABLE {signed_zero} (id INT, f DOUBLE) USING iceberg "
        f"PARTITIONED BY (f) LOCATION '{escape_sql_string_literal(str(signed_zero_path))}' "
        f"TBLPROPERTIES ('format-version'='2', 'write.delete.mode'='merge-on-read')"
    )
    try:
        # Floating-point identity partition with -0.0, +0.0, NaN, -NaN, NULL, and 1.5 -> 3 SQL distinct non-null values.
        spark.sql(
            f"""
            INSERT INTO {flt} VALUES
            (1, CAST('-0.0' AS DOUBLE)),
            (2, CAST('0.0' AS DOUBLE)),
            (3, CAST('NaN' AS DOUBLE)),
            (4, -CAST('NaN' AS DOUBLE)),
            (5, CAST(NULL AS DOUBLE)),
            (6, CAST('1.5' AS DOUBLE))
            """
        )
        spark.sql(f"CALL system.compute_table_stats('{flt}')").collect()
        spark.sql(f"CALL system.compute_partition_stats('{flt}')").collect()

        # Separate -0.0 and +0.0 partitions with uneven MOR deletes (10 live vs 90 live).
        spark.sql(
            f"INSERT INTO {signed_zero} "
            f"SELECT cast(id AS INT) AS c_id, CAST('-0.0' AS DOUBLE) AS c_f FROM range(0, 100, 1, 1)"
        )
        spark.sql(
            f"INSERT INTO {signed_zero} "
            f"SELECT cast(id + 100 AS INT) AS c_id, CAST('0.0' AS DOUBLE) AS c_f FROM range(0, 100, 1, 1)"
        )
        spark.sql(f"DELETE FROM {signed_zero} WHERE id < 90 OR (id >= 100 AND id < 110)")
        spark.sql(f"CALL system.compute_table_stats('{signed_zero}')").collect()
        spark.sql(f"CALL system.compute_partition_stats('{signed_zero}')").collect()

        plans = {
            "time_travel_promoted": tt_plans_by_fmt["parquet"],
            "float_identity": _physical_cost_plan(spark, f"SELECT f, SUM(id) FROM {flt} GROUP BY f"),
            "signed_zero_mor": _physical_cost_plan(spark, f"SELECT id, f FROM {signed_zero}"),
        }
        assert spark.sql(f"SELECT COUNT(DISTINCT f) FROM {flt}").first()[0] == 3
        assert spark.sql(f"SELECT COUNT(*), COUNT(DISTINCT id), COUNT(DISTINCT f) FROM {signed_zero}").first() == (
            100,
            100,
            1,
        )
        assert plans == snapshot
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {flt}")
        spark.sql(f"DROP TABLE IF EXISTS {signed_zero}")


def _extract_top_estimated_rows(plan: str) -> int | None:
    import re

    for line in plan.splitlines():
        if "AggregateExec" in line and "Rows=" in line:
            match = re.search(r"Rows=Inexact\((\d+)\)", line)
            if match:
                return int(match.group(1))
            match = re.search(r"Rows=Exact\((\d+)\)", line)
            if match:
                return int(match.group(1))
    return None


def _estimated_rows_with_app_config(envs: dict[str, str], table_path: Path, queries: list[str]) -> list[int | None]:
    with (
        spark_connect_server(envs=envs) as server,
        spark_session_factory(server.remote) as sessions,
    ):
        isolated = sessions.create()
        isolated.read.format("iceberg").load(str(table_path)).createOrReplaceTempView("t")
        return [_extract_top_estimated_rows(_physical_cost_plan(isolated, q)) for q in queries]


def test_puffin_ndv_ancestor_fallback_drift_guardrail_and_operations(spark, tmp_path):
    name = "planner_ndv_ancestor_fallback"
    path = tmp_path / name
    spark.sql(
        f"CREATE TABLE {name} (id INT, cat STRING, v BIGINT) USING iceberg "
        f"LOCATION '{escape_sql_string_literal(str(path))}'"
    )
    try:
        spark.sql(
            f"""
            INSERT INTO {name}
            SELECT cast(id AS INT) AS id, concat('cat_', cast(id % 4 AS STRING)) AS cat, cast(id AS BIGINT) AS v
            FROM range(0, 1000, 1, 1)
            """
        )
        spark.sql(f"CALL system.compute_table_stats('{name}')").collect()

        agg_sql = f"SELECT cat, SUM(v) FROM {name} GROUP BY cat"
        exact_rows = _extract_top_estimated_rows(_physical_cost_plan(spark, agg_sql))
        assert exact_rows == 4

        # Small append (50 / 1000 = 5% <= default 10% drift) reuses ancestor Puffin NDV.
        spark.sql(
            f"""
            INSERT INTO {name}
            SELECT cast(id AS INT) AS id, concat('cat_', cast(id % 4 AS STRING)) AS cat, cast(id AS BIGINT) AS v
            FROM range(1000, 1050, 1, 1)
            """
        )
        after_small_append = _extract_top_estimated_rows(_physical_cost_plan(spark, agg_sql))
        assert after_small_append == 4

        # Larger append pushes cumulative drift to 150 / 1000 = 15% (> default 10%): falls back to unknown NDV.
        spark.sql(
            f"""
            INSERT INTO {name}
            SELECT cast(id AS INT) AS id, concat('cat_', cast(id % 4 AS STRING)) AS cat, cast(id AS BIGINT) AS v
            FROM range(1050, 1150, 1, 1)
            """
        )
        after_large_append = _extract_top_estimated_rows(_physical_cost_plan(spark, agg_sql))
        assert after_large_append is None or after_large_append > 100

        # Raising Sail AppConfig max_row_drift to 20% re-enables ancestor Puffin NDV.
        [raised_drift_rows] = _estimated_rows_with_app_config(
            {"SAIL_EXECUTION__ICEBERG_STATISTICS__PUFFIN_NDV_MAX_ROW_DRIFT": "0.20"},
            path,
            ["SELECT cat, SUM(v) FROM t GROUP BY cat"],
        )
        assert raised_drift_rows == 4

        # Emptying fallback operations via Sail AppConfig restricts lookup to exact snapshot matches.
        [strict_rows] = _estimated_rows_with_app_config(
            {
                "SAIL_EXECUTION__ICEBERG_STATISTICS__PUFFIN_NDV_MAX_ROW_DRIFT": "0.20",
                "SAIL_EXECUTION__ICEBERG_STATISTICS__PUFFIN_NDV_FALLBACK_OPERATIONS": "[]",
            },
            path,
            ["SELECT cat, SUM(v) FROM t GROUP BY cat"],
        )
        assert strict_rows is None or strict_rows > 100

        # Overwrite is blocked by default even when row count is unchanged.
        spark.sql(f"CALL system.compute_table_stats('{name}')").collect()
        spark.sql(
            f"""
            INSERT OVERWRITE {name}
            SELECT cast(id AS INT) AS id, concat('cat_', cast(id % 4 AS STRING)) AS cat, cast(id AS BIGINT) AS v
            FROM range(0, 1150, 1, 1)
            """
        )
        after_overwrite = _extract_top_estimated_rows(_physical_cost_plan(spark, agg_sql))
        assert after_overwrite is None or after_overwrite > 100
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_puffin_ndv_mor_delete_yao_scaling_and_expiration_resilience(spark, tmp_path):
    name = "planner_ndv_mor_yao_scaling"
    path = tmp_path / name
    spark.sql(
        f"CREATE TABLE {name} (id INT, pair INT, cat STRING, v BIGINT) USING iceberg "
        f"LOCATION '{escape_sql_string_literal(str(path))}' "
        f"TBLPROPERTIES ('format-version'='3', 'write.delete.mode'='merge-on-read')"
    )
    try:
        # 1000 rows: id unique (NDV=1000), pair has 500 distinct values (2 rows each), cat has 4.
        spark.sql(
            f"""
            INSERT INTO {name}
            SELECT
                cast(id AS INT),
                cast(id % 500 AS INT) AS pair,
                concat('c', cast(id % 4 AS STRING)) AS cat,
                cast(id AS BIGINT) AS v
            FROM range(0, 1000, 1, 1)
            """
        )
        spark.sql(f"CALL system.compute_table_stats('{name}')").collect()

        # MoR DELETE removes 100 rows (10% drift -> 90% survival rate).
        spark.sql(f"DELETE FROM {name} WHERE id < 100")

        id_est = _extract_top_estimated_rows(_physical_cost_plan(spark, f"SELECT id, SUM(v) FROM {name} GROUP BY id"))
        pair_est = _extract_top_estimated_rows(
            _physical_cost_plan(spark, f"SELECT pair, SUM(v) FROM {name} GROUP BY pair")
        )
        cat_est = _extract_top_estimated_rows(
            _physical_cost_plan(spark, f"SELECT cat, SUM(v) FROM {name} GROUP BY cat")
        )
        assert id_est == 900
        assert pair_est == 495
        assert cat_est == 4

        # Delete 400 more rows (500 live rows, 50% survival) and verify scaling with max_row_drift=0.55.
        spark.sql(f"DELETE FROM {name} WHERE id >= 100 AND id < 500")
        assert _estimated_rows_with_app_config(
            {"SAIL_EXECUTION__ICEBERG_STATISTICS__PUFFIN_NDV_MAX_ROW_DRIFT": "0.55"},
            path,
            [
                "SELECT id, SUM(v) FROM t GROUP BY id",
                "SELECT pair, SUM(v) FROM t GROUP BY pair",
                "SELECT cat, SUM(v) FROM t GROUP BY cat",
            ],
        ) == [500, 375, 4]

        # Pure compaction + snapshot expiration must preserve NDV without dropping to unknown.
        spark.sql(f"CALL system.compute_table_stats('{name}')").collect()
        spark.sql(f"CALL system.rewrite_data_files(table => '{name}', options => map('rewrite-all', 'true'))").collect()
        spark.sql(
            f"CALL system.expire_snapshots(table => '{name}', older_than => TIMESTAMP '2999-01-01 00:00:00', retain_last => 1)"
        ).collect()
        meta = _find_latest_metadata(path)
        assert len(meta["snapshots"]) == 1
        assert (
            _extract_top_estimated_rows(_physical_cost_plan(spark, f"SELECT cat, SUM(v) FROM {name} GROUP BY cat")) == 4
        )
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_puffin_ndv_append_after_all_null_column(spark, tmp_path):
    path = tmp_path / "null_ancestor"
    spark.sql(
        f"CREATE TABLE null_ancestor (id INT, n INT) USING iceberg LOCATION '{escape_sql_string_literal(str(path))}'"
    )
    try:
        spark.sql("INSERT INTO null_ancestor SELECT id, NULL FROM range(0, 1000, 1, 1)")
        spark.sql("CALL system.compute_table_stats('null_ancestor')").collect()
        spark.sql("INSERT INTO null_ancestor SELECT id, id AS n FROM range(1000, 1099, 1, 1)")
        query = "SELECT n, SUM(id) FROM null_ancestor WHERE n IS NOT NULL GROUP BY n"
        assert sorted(spark.sql(query).collect()) == [(i, i) for i in range(1000, 1099)]
        assert _extract_top_estimated_rows(_physical_cost_plan(spark, query)) == 99
    finally:
        spark.sql("DROP TABLE IF EXISTS null_ancestor")


def test_puffin_ndv_includes_exact_decimal_drift_limit(spark, tmp_path):
    path = tmp_path / "decimal_drift"
    spark.sql(
        f"CREATE TABLE decimal_drift (id INT, cat INT) USING iceberg LOCATION '{escape_sql_string_literal(str(path))}'"
    )
    try:
        spark.sql("INSERT INTO decimal_drift SELECT id, id % 4 FROM range(0, 100, 1, 1)")
        spark.sql("CALL system.compute_table_stats('decimal_drift')").collect()
        spark.sql("INSERT INTO decimal_drift SELECT id, id % 4 FROM range(100, 129, 1, 1)")
        for limit, expected in (("0.28", 129), ("0.29", 4)):
            [rows] = _estimated_rows_with_app_config(
                {"SAIL_EXECUTION__ICEBERG_STATISTICS__PUFFIN_NDV_MAX_ROW_DRIFT": limit},
                path,
                ["SELECT cat, SUM(id) FROM t GROUP BY cat"],
            )
            assert rows == expected
    finally:
        spark.sql("DROP TABLE IF EXISTS decimal_drift")


def test_puffin_ndv_exact_inherited_stats_under_empty_fallback_operations(spark, tmp_path):
    name = "planner_ndv_exact_inherited_strict"
    path = tmp_path / name
    spark.sql(
        f"CREATE TABLE {name} (id INT, cat STRING, v BIGINT) USING iceberg "
        f"LOCATION '{escape_sql_string_literal(str(path))}'"
    )
    try:
        for i in range(2):
            spark.sql(
                f"""
                INSERT INTO {name}
                SELECT cast(id AS INT) AS id, concat('c', cast(id % 4 AS STRING)) AS cat, cast(id AS BIGINT) AS v
                FROM range({i * 500}, {(i + 1) * 500}, 1, 1)
                """
            )
        spark.sql(f"CALL system.compute_table_stats('{name}')").collect()
        spark.sql(
            f"CALL system.rewrite_data_files(table => '{name}', options => map('min-input-files', '2'))"
        ).collect()

        # Exact-snapshot StatisticsFile(S2) carrying forward blob(S1) must still be read when
        # fallback_operations is empty or omits "replace", both before and after snapshot expiration.
        for fallback_ops in ("[]", '["append", "delete"]'):
            [est] = _estimated_rows_with_app_config(
                {"SAIL_EXECUTION__ICEBERG_STATISTICS__PUFFIN_NDV_FALLBACK_OPERATIONS": fallback_ops},
                path,
                ["SELECT cat, SUM(v) FROM t GROUP BY cat"],
            )
            assert est == 4

        # The last replace still identifies its source even after that source expires.
        spark.sql(
            f"CALL system.expire_snapshots(table => '{name}', older_than => TIMESTAMP '2999-01-01 00:00:00', retain_last => 1)"
        ).collect()
        [est_after_expire] = _estimated_rows_with_app_config(
            {"SAIL_EXECUTION__ICEBERG_STATISTICS__PUFFIN_NDV_FALLBACK_OPERATIONS": "[]"},
            path,
            ["SELECT cat, SUM(v) FROM t GROUP BY cat"],
        )
        assert est_after_expire == 4

        # An expired intermediate snapshot can hide a data-changing operation.
        # Recompute first so the original sketch snapshot remains live across the gap.
        spark.sql(f"CALL system.compute_table_stats('{name}')").collect()
        source = _find_latest_metadata(path)["current-snapshot-id"]
        rewrite = f"CALL system.rewrite_data_files(table => '{name}', options => map('rewrite-all', 'true'))"
        spark.sql(rewrite).collect()
        middle = _find_latest_metadata(path)["current-snapshot-id"]
        spark.sql(rewrite).collect()
        spark.sql(f"CALL system.expire_snapshots('{name}', snapshot_ids => array({middle}L))").collect()
        metadata = _find_latest_metadata(path)
        assert {s["snapshot-id"] for s in metadata["snapshots"]} == {source, metadata["current-snapshot-id"]}
        [est_after_gap] = _estimated_rows_with_app_config(
            {"SAIL_EXECUTION__ICEBERG_STATISTICS__PUFFIN_NDV_FALLBACK_OPERATIONS": "[]"},
            path,
            ["SELECT cat, SUM(v) FROM t GROUP BY cat"],
        )
        assert est_after_gap == 1000
        spark.sql(rewrite).collect()
        after = _find_latest_metadata(path)
        assert not any(f["snapshot-id"] == after["current-snapshot-id"] for f in after.get("statistics", []))
        assert spark.sql(f"SELECT cat, COUNT(*) FROM {name} GROUP BY cat ORDER BY cat").collect() == [
            (f"c{i}", 250) for i in range(4)
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_puffin_ndv_v2_dangling_position_deletes_after_rewrite_data_files(tmp_path):
    name = "planner_ndv_v2_dangling_pos_del"
    path = tmp_path / name
    with (
        spark_connect_server(envs={"SAIL_EXECUTION__ICEBERG_STATISTICS__REWRITE_DATA_FILES_MODE": "inherit"}) as server,
        spark_session_factory(server.remote) as sessions,
    ):
        isolated = sessions.create()
        isolated.sql(
            f"CREATE TABLE {name} (id INT, cat STRING, v BIGINT) USING iceberg "
            f"LOCATION '{escape_sql_string_literal(str(path))}' "
            f"TBLPROPERTIES ('format-version'='2', 'write.delete.mode'='merge-on-read')"
        )
        for start in (0, 500):
            isolated.sql(
                f"""
                INSERT INTO {name}
                SELECT cast(id AS INT) AS id, concat('c', cast(id % 4 AS STRING)) AS cat, cast(id AS BIGINT) AS v
                FROM range({start}, {start + 500}, 1, 1)
                """
            )
        isolated.sql(f"CALL system.compute_table_stats('{name}')").collect()
        # Delete 600 of 1000 rows across both data files (60% delete -> 400 live rows, 600 pos deletes).
        isolated.sql(f"DELETE FROM {name} WHERE (id < 300) OR (id >= 500 AND id < 800)")
        # Compact without remove-dangling-deletes and mode=inherit: total-records=400, total-position-deletes=600.
        isolated.sql(
            f"CALL system.rewrite_data_files(table => '{name}', options => map('rewrite-all', 'true'))"
        ).collect()
        assert isolated.sql(f"SELECT COUNT(*), COUNT(DISTINCT id) FROM {name}").first() == (400, 400)

    [id_est, cat_est] = _estimated_rows_with_app_config(
        {"SAIL_EXECUTION__ICEBERG_STATISTICS__PUFFIN_NDV_MAX_ROW_DRIFT": "0.65"},
        path,
        [
            "SELECT id, SUM(v) FROM t GROUP BY id",
            "SELECT cat, SUM(v) FROM t GROUP BY cat",
        ],
    )
    assert id_est == 400
    assert cat_est == 4


def test_puffin_ndv_refuses_ambiguous_dangling_pos_deletes_on_file_drop_and_expiration(tmp_path):
    with (
        spark_connect_server(envs={"SAIL_EXECUTION__DEFAULT_PARALLELISM": "1"}) as server,
        spark_session_factory(server.remote) as sessions,
    ):
        isolated = sessions.create()

        # Shared V2 position delete file followed by whole-file DELETE leaves dangling deletes;
        # post-stats MoR DELETE must not falsely clamp NDV down to total_records - position_deletes.
        shared_name = "planner_ndv_shared_pos_del_drop"
        shared_path = tmp_path / shared_name
        isolated.sql(
            f"CREATE TABLE {shared_name} (id INT, v BIGINT) USING iceberg "
            f"LOCATION '{escape_sql_string_literal(str(shared_path))}' "
            f"TBLPROPERTIES ('format-version'='2', 'write.delete.mode'='merge-on-read')"
        )
        isolated.sql(
            f"INSERT INTO {shared_name} SELECT cast(id AS INT) AS id, cast(id AS BIGINT) AS v FROM range(0, 1000, 1, 1)"
        )
        isolated.sql(
            f"INSERT INTO {shared_name} SELECT cast(id AS INT) AS id, cast(id AS BIGINT) AS v FROM range(1000, 2000, 1, 1)"
        )
        isolated.sql(f"DELETE FROM {shared_name} WHERE id < 900 OR id >= 1990")
        isolated.sql(f"DELETE FROM {shared_name} WHERE id < 1000")
        isolated.sql(f"CALL system.compute_table_stats('{shared_name}')").collect()
        isolated.sql(f"DELETE FROM {shared_name} WHERE id >= 1985")
        assert isolated.sql(f"SELECT COUNT(*), COUNT(DISTINCT id) FROM {shared_name}").first() == (985, 985)
        shared_est = _extract_top_estimated_rows(
            _physical_cost_plan(isolated, f"SELECT id, SUM(v) FROM {shared_name} GROUP BY id")
        )
        assert shared_est is None or shared_est > 500

        # Truncated dangling V2 position deletes (< 50% of total_records) after expire_snapshots
        # must not use live_min to clamp NDV during subsequent MoR deletes.
        exp_name = "planner_ndv_truncated_dangling_expire"
        exp_path = tmp_path / exp_name
        isolated.sql(
            f"CREATE TABLE {exp_name} (id INT, v BIGINT) USING iceberg "
            f"LOCATION '{escape_sql_string_literal(str(exp_path))}' "
            f"TBLPROPERTIES ('format-version'='2', 'write.delete.mode'='merge-on-read')"
        )
        for start in (0, 500):
            isolated.sql(
                f"INSERT INTO {exp_name} SELECT cast(id AS INT) AS id, cast(id AS BIGINT) AS v "
                f"FROM range({start}, {start + 500}, 1, 1)"
            )
        isolated.sql(f"DELETE FROM {exp_name} WHERE (id < 200) OR (id >= 500 AND id < 700)")
        isolated.sql(
            f"CALL system.rewrite_data_files(table => '{exp_name}', options => map('rewrite-all', 'true'))"
        ).collect()
        isolated.sql(
            f"INSERT INTO {exp_name} SELECT cast(id AS INT) AS id, cast(id AS BIGINT) AS v FROM range(1000, 1050, 1, 1)"
        )
        isolated.sql(f"CALL system.compute_table_stats('{exp_name}')").collect()
        isolated.sql(
            f"CALL system.expire_snapshots(table => '{exp_name}', older_than => TIMESTAMP '2999-01-01 00:00:00', retain_last => 1)"
        ).collect()
        isolated.sql(f"DELETE FROM {exp_name} WHERE id >= 1025")
        assert isolated.sql(f"SELECT COUNT(*), COUNT(DISTINCT id) FROM {exp_name}").first() == (625, 625)
        exp_est = _extract_top_estimated_rows(
            _physical_cost_plan(isolated, f"SELECT id, SUM(v) FROM {exp_name} GROUP BY id")
        )
        assert exp_est is None or exp_est > 500


def test_puffin_ndv_rejects_dangling_pos_delete_removal_and_expired_stale_blob(spark, tmp_path):
    # 1. Partition DELETE dropping 50% of live rows alongside equal dangling V2 position deletes
    #    must not reuse pre-delete Puffin NDV (both without and with prior snapshot expiration).
    for expire_before_drop, part_a_rows, part_b_rows, part_b_cats in (
        (False, 1000, 500, 5),
        (True, 1010, 490, 4),
    ):
        name = f"planner_ndv_dangling_drop_{'exp' if expire_before_drop else 'live'}"
        path = tmp_path / name
        spark.sql(
            f"CREATE TABLE {name} (id INT, p STRING, cat STRING) USING iceberg PARTITIONED BY (p) "
            f"LOCATION '{escape_sql_string_literal(str(path))}' "
            f"TBLPROPERTIES ('format-version'='2', 'write.delete.mode'='merge-on-read')"
        )
        try:
            spark.sql(
                f"""
                INSERT INTO {name}
                SELECT cast(id AS INT), 'A', concat('a_', cast(id % 50 AS STRING))
                FROM range(0, {part_a_rows}, 1, 1)
                """
            )
            spark.sql(
                f"""
                INSERT INTO {name}
                SELECT cast(id AS INT), 'B', concat('b_', cast(id % {part_b_cats} AS STRING))
                FROM range({part_a_rows}, {part_a_rows + part_b_rows}, 1, 1)
                """
            )
            spark.sql(f"DELETE FROM {name} WHERE p = 'A' AND id < 500")
            spark.sql(
                f"CALL system.rewrite_data_files(table => '{name}', options => map('rewrite-all', 'true'))"
            ).collect()
            spark.sql(f"CALL system.compute_table_stats('{name}')").collect()
            if expire_before_drop:
                spark.sql(
                    f"CALL system.expire_snapshots(table => '{name}', older_than => TIMESTAMP '2999-01-01 00:00:00', retain_last => 1)"
                ).collect()

            spark.sql(f"DELETE FROM {name} WHERE p = 'A'")
            assert spark.sql(f"SELECT COUNT(*), COUNT(DISTINCT cat) FROM {name}").first() == (
                part_b_rows,
                part_b_cats,
            )
            plan = _physical_cost_plan(spark, f"SELECT cat, COUNT(*) FROM {name} GROUP BY cat")
            est = _extract_top_estimated_rows(plan)
            assert est is None or est >= part_b_rows
        finally:
            spark.sql(f"DROP TABLE IF EXISTS {name}")

    # 2. Expired StatisticsFile(S2) carrying a stale expired blob(S1) must be rejected when S2
    #    is not known to be a Replace snapshot.
    stale_name = "planner_ndv_expired_file_stale_blob"
    stale_path = tmp_path / stale_name
    spark.sql(
        f"CREATE TABLE {stale_name} (id INT, cat STRING) USING iceberg "
        f"LOCATION '{escape_sql_string_literal(str(stale_path))}'"
    )
    try:
        spark.sql(
            f"INSERT INTO {stale_name} SELECT cast(id AS INT), concat('c', cast(id % 2 AS STRING)) FROM range(0, 100, 1, 1)"
        )
        spark.sql(f"CALL system.compute_table_stats('{stale_name}')").collect()
        meta_s1 = _find_latest_metadata(stale_path)
        s1_stats = next(f for f in meta_s1["statistics"] if f["snapshot-id"] == meta_s1["current-snapshot-id"])

        spark.sql(
            f"INSERT INTO {stale_name} SELECT cast(id AS INT), concat('d', cast(id % 500 AS STRING)) FROM range(100, 5100, 1, 1)"
        )
        spark.sql(
            f"INSERT INTO {stale_name} SELECT cast(id AS INT), concat('d', cast(id % 500 AS STRING)) FROM range(5100, 5110, 1, 1)"
        )

        meta_file = _latest_metadata_file(stale_path)
        meta = json.loads(meta_file.read_text())
        s2_id = meta["snapshots"][1]["snapshot-id"]
        s2_stats = json.loads(json.dumps(s1_stats))
        s2_stats["snapshot-id"] = s2_id
        meta["snapshots"] = [meta["snapshots"][2]]
        meta["statistics"] = [s2_stats]
        meta_file.write_text(json.dumps(meta))

        est = _extract_top_estimated_rows(
            _physical_cost_plan(spark, f"SELECT cat, COUNT(*) FROM {stale_name} GROUP BY cat")
        )
        assert est is None or est > 100
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {stale_name}")
