from __future__ import annotations

import itertools
import json
from typing import TYPE_CHECKING

import pytest
from pyspark.sql import Row

from pysail.testing.spark.utils.sql import escape_sql_string_literal
from pysail.tests._dev.spark.delta.utils import _active_files, _commits

if TYPE_CHECKING:
    from pathlib import Path


def _domain_metadata(path: Path) -> dict[str, dict]:
    domains: dict[str, dict] = {}
    for _, actions in sorted(_commits(path).items()):
        for action in actions:
            dm = action.get("domainMetadata")
            if dm is not None:
                if dm.get("removed"):
                    domains.pop(dm["domain"], None)
                else:
                    domains[dm["domain"]] = dm
    return domains


def test_create_table_cluster_by_and_none(spark, tmp_path, request):
    path = tmp_path / "clustered"
    name = "lc_create_basic"
    spark.sql(
        f"CREATE TABLE {name} (id INT, category STRING, amount DOUBLE) USING delta "
        f"CLUSTER BY (id, category) LOCATION '{escape_sql_string_literal(str(path))}'"
    ).collect()
    request.addfinalizer(lambda: spark.sql(f"DROP TABLE IF EXISTS {name}").collect())

    detail = spark.sql(f"DESCRIBE DETAIL {name}").first()
    assert list(detail.clusteringColumns) == ["id", "category"]
    assert "clustering" in detail.tableFeatures
    assert "domainMetadata" in detail.tableFeatures
    assert list(detail.partitionColumns) == []

    domains = _domain_metadata(path)
    assert "delta.clustering" in domains
    assert json.loads(domains["delta.clustering"]["configuration"]) == {"clusteringColumns": [["id"], ["category"]]}

    # CREATE TABLE ... CLUSTER BY NONE
    path_none = tmp_path / "clustered_none"
    name_none = "lc_create_none"
    spark.sql(
        f"CREATE TABLE {name_none} (id INT, val STRING) USING delta "
        f"CLUSTER BY NONE LOCATION '{escape_sql_string_literal(str(path_none))}'"
    ).collect()
    request.addfinalizer(lambda: spark.sql(f"DROP TABLE IF EXISTS {name_none}").collect())

    detail_none = spark.sql(f"DESCRIBE DETAIL {name_none}").first()
    assert list(detail_none.clusteringColumns) == []
    assert "clustering" in detail_none.tableFeatures
    assert "domainMetadata" in detail_none.tableFeatures


def test_ctas_and_rtas_cluster_by(spark, tmp_path, request):
    path = tmp_path / "ctas"
    name = "lc_ctas"
    spark.sql(
        f"CREATE TABLE {name} USING delta CLUSTER BY (a, b) "  # noqa: S608
        f"LOCATION '{escape_sql_string_literal(str(path))}' "
        f"AS SELECT id AS a, CAST(id % 5 AS STRING) AS b, id * 10 AS c FROM range(20)"
    ).collect()
    request.addfinalizer(lambda: spark.sql(f"DROP TABLE IF EXISTS {name}").collect())

    detail = spark.sql(f"DESCRIBE DETAIL {name}").first()
    assert list(detail.clusteringColumns) == ["a", "b"]
    assert spark.table(name).count() == 20

    # CREATE OR REPLACE TABLE ... CLUSTER BY (c)
    spark.sql(
        f"CREATE OR REPLACE TABLE {name} USING delta CLUSTER BY (c) "  # noqa: S608
        f"LOCATION '{escape_sql_string_literal(str(path))}' "
        f"AS SELECT id AS a, CAST(id % 3 AS STRING) AS b, id * 2 AS c FROM range(10)"
    ).collect()

    detail_after = spark.sql(f"DESCRIBE DETAIL {name}").first()
    assert list(detail_after.clusteringColumns) == ["c"]
    assert spark.table(name).count() == 10


@pytest.mark.spark(version=">=4", reason="Uses DataFrameWriter.clusterBy")
def test_dataframe_writer_cluster_by(spark, tmp_path, request):
    path = tmp_path / "df_writer"
    df = spark.createDataFrame([(1, "x", 10.0), (2, "y", 20.0)], ["id", "tag", "val"])
    df.write.format("delta").clusterBy("id", "tag").save(str(path))

    detail = spark.sql(f"DESCRIBE DETAIL delta.`{path}`").first()
    assert list(detail.clusteringColumns) == ["id", "tag"]
    assert spark.read.format("delta").load(str(path)).orderBy("id").collect() == [
        Row(id=1, tag="x", val=10.0),
        Row(id=2, tag="y", val=20.0),
    ]

    # Overwriting an existing non-clustered table with clusterBy enables liquid clustering.
    overwrite_path = tmp_path / "df_writer_overwrite"
    df.write.format("delta").save(str(overwrite_path))
    assert list(spark.sql(f"DESCRIBE DETAIL delta.`{overwrite_path}`").first().clusteringColumns) == []
    df.write.mode("overwrite").format("delta").clusterBy("id").save(str(overwrite_path))
    assert list(spark.sql(f"DESCRIBE DETAIL delta.`{overwrite_path}`").first().clusteringColumns) == ["id"]

    # Appending with mismatched clusterBy is rejected.
    with pytest.raises(Exception, match=r"(?i)do not match"):
        df.write.mode("append").format("delta").clusterBy("tag").save(str(overwrite_path))

    # Nested struct column path in DataFrameWriter.clusterBy
    nested_path = tmp_path / "df_writer_nested"
    nested_df = spark.sql("SELECT 1 AS a, named_struct('x', 10, 'y', 'p') AS s")
    nested_df.write.format("delta").clusterBy("a", "s.x").save(str(nested_path))
    assert list(spark.sql(f"DESCRIBE DETAIL delta.`{nested_path}`").first().clusteringColumns) == ["a", "s.x"]

    table_name = "lc_df_save_as_table"
    table_path = tmp_path / "df_table"
    df.write.format("delta").clusterBy("tag").option("path", str(table_path)).saveAsTable(table_name)
    request.addfinalizer(lambda: spark.sql(f"DROP TABLE IF EXISTS {table_name}").collect())
    detail_tbl = spark.sql(f"DESCRIBE DETAIL {table_name}").first()
    assert list(detail_tbl.clusteringColumns) == ["tag"]


def test_alter_table_cluster_by_and_upgrade(spark, tmp_path, request):
    path = tmp_path / "alter_upgrade"
    name = "lc_alter_upgrade"
    # Start as a regular unpartitioned Delta table without Liquid Clustering.
    spark.sql(
        f"CREATE TABLE {name} (a INT, b STRING, c BIGINT) USING delta LOCATION '{escape_sql_string_literal(str(path))}'"
    ).collect()
    request.addfinalizer(lambda: spark.sql(f"DROP TABLE IF EXISTS {name}").collect())
    spark.sql(f"INSERT INTO {name} VALUES (1, 'x', 100), (2, 'y', 200)").collect()  # noqa: S608

    assert list(spark.sql(f"DESCRIBE DETAIL {name}").first().clusteringColumns) == []

    # Enable Liquid Clustering via ALTER TABLE
    spark.sql(f"ALTER TABLE {name} CLUSTER BY (a, b)").collect()
    detail = spark.sql(f"DESCRIBE DETAIL {name}").first()
    assert list(detail.clusteringColumns) == ["a", "b"]
    assert "clustering" in detail.tableFeatures
    assert "domainMetadata" in detail.tableFeatures

    # Change clustering columns
    spark.sql(f"ALTER TABLE {name} CLUSTER BY (c)").collect()
    assert list(spark.sql(f"DESCRIBE DETAIL {name}").first().clusteringColumns) == ["c"]

    # Disable clustering columns via CLUSTER BY NONE
    spark.sql(f"ALTER TABLE {name} CLUSTER BY NONE").collect()
    assert list(spark.sql(f"DESCRIBE DETAIL {name}").first().clusteringColumns) == []

    history_ops = [row.operation for row in spark.sql(f"DESCRIBE HISTORY {name}").collect()]
    assert "CLUSTER BY" in history_ops


def test_optimize_incremental_and_full_liquid_clustering(spark, tmp_path, request):
    path = tmp_path / "optimize_lc"
    name = "lc_optimize"
    spark.sql(
        f"CREATE TABLE {name} (x INT, y INT, payload STRING) USING delta "
        f"CLUSTER BY (x, y) LOCATION '{escape_sql_string_literal(str(path))}'"
    ).collect()
    request.addfinalizer(lambda: spark.sql(f"DROP TABLE IF EXISTS {name}").collect())

    # Insert multiple batches to produce multiple unclustered files.
    for batch in range(4):
        values = ", ".join(
            f"({(batch * 10 + i) % 17}, {(batch * 7 + i * 3) % 13}, 'row_{batch}_{i}')" for i in range(10)
        )
        spark.sql(f"INSERT INTO {name} VALUES {values}").collect()  # noqa: S608

    before_rows = spark.table(name).orderBy("x", "y", "payload").collect()
    before_files = _active_files(path)
    assert len(before_files) == 4
    assert all(getattr(f, "clusteringProvider", None) is None for f in before_files)

    # Incremental OPTIMIZE clusters all 4 unclustered files.
    metrics1 = spark.sql(f"OPTIMIZE {name}").first().metrics
    assert metrics1.numFilesRemoved == 4
    assert metrics1.numFilesAdded >= 1
    assert metrics1.clusteringStats is not None
    assert metrics1.clusteringStats.inputOtherFiles.numFiles == 4
    assert metrics1.clusteringStats.mergedFiles.numFiles == 4
    assert metrics1.clusteringStats.numOutputZCubes == 1

    after_files = _active_files(path)
    assert len(after_files) == metrics1.numFilesAdded
    assert all(getattr(f, "clusteringProvider", None) == "liquid" for f in after_files)
    zcube_ids = {f.tags.get("ZCUBE_ID") for f in after_files if f.tags}
    assert len(zcube_ids) == 1
    assert None not in zcube_ids
    assert all(json.loads(f.tags["ZCUBE_ZORDER_BY"]) == ["x", "y"] for f in after_files)
    assert spark.table(name).orderBy("x", "y", "payload").collect() == before_rows

    # Second incremental OPTIMIZE is a no-op because the single file is already clustered.
    metrics2 = spark.sql(f"OPTIMIZE {name}").first().metrics
    assert metrics2.numFilesRemoved == 0
    assert metrics2.numFilesAdded == 0

    # Change clustering column and run OPTIMIZE FULL -> forces full rewrite even of clustered files.
    spark.sql(f"ALTER TABLE {name} CLUSTER BY (payload)").collect()
    metrics3 = spark.sql(f"OPTIMIZE {name} FULL").first().metrics
    assert metrics3.numFilesRemoved == len(after_files)
    assert metrics3.numFilesAdded >= 1
    assert metrics3.clusteringStats.inputZCubeFiles.numFiles == len(after_files)
    assert spark.table(name).orderBy("x", "y", "payload").collect() == before_rows


def test_nested_struct_and_column_mapping_rename(spark, tmp_path, request):
    path = tmp_path / "nested_cm"
    name = "lc_nested_cm"
    spark.sql(
        f"CREATE TABLE {name} (a INT, s STRUCT<x: INT, y: STRING>) USING delta "
        f"CLUSTER BY (a, s.x) LOCATION '{escape_sql_string_literal(str(path))}' "
        f"TBLPROPERTIES ('delta.columnMapping.mode' = 'name')"
    ).collect()
    request.addfinalizer(lambda: spark.sql(f"DROP TABLE IF EXISTS {name}").collect())

    spark.sql(f"INSERT INTO {name} VALUES (1, named_struct('x', 10, 'y', 'p'))").collect()  # noqa: S608
    spark.sql(f"INSERT INTO {name} VALUES (2, named_struct('x', 20, 'y', 'q'))").collect()  # noqa: S608

    assert list(spark.sql(f"DESCRIBE DETAIL {name}").first().clusteringColumns) == ["a", "s.x"]

    # Rename clustering column under column mapping -> physical name stays valid!
    spark.sql(f"ALTER TABLE {name} RENAME COLUMN a TO a_renamed").collect()
    assert list(spark.sql(f"DESCRIBE DETAIL {name}").first().clusteringColumns) == [
        "a_renamed",
        "s.x",
    ]

    # OPTIMIZE still works cleanly with renamed & nested clustering columns.
    metrics = spark.sql(f"OPTIMIZE {name}").first().metrics
    assert metrics.numFilesRemoved == 2
    assert metrics.numFilesAdded == 1
    assert spark.table(name).orderBy("a_renamed").collect() == [
        Row(a_renamed=1, s=Row(x=10, y="p")),
        Row(a_renamed=2, s=Row(x=20, y="q")),
    ]


def test_liquid_clustering_validation_errors(spark, tmp_path, request):
    # 1. PARTITIONED BY + CLUSTER BY is rejected
    with pytest.raises(Exception, match=r"(?i)(PARTITIONED BY|CLUSTER BY)"):
        spark.sql(
            f"CREATE TABLE lc_err_part (id INT, p STRING) USING delta "
            f"PARTITIONED BY (p) CLUSTER BY (id) LOCATION '{escape_sql_string_literal(str(tmp_path / 'e1'))}'"
        ).collect()

    # 2. > 4 clustering columns is rejected
    with pytest.raises(Exception, match=r"(?i)at most 4"):
        spark.sql(
            f"CREATE TABLE lc_err_max (c1 INT, c2 INT, c3 INT, c4 INT, c5 INT) USING delta "
            f"CLUSTER BY (c1, c2, c3, c4, c5) LOCATION '{escape_sql_string_literal(str(tmp_path / 'e2'))}'"
        ).collect()

    # 3. Duplicate clustering columns is rejected
    with pytest.raises(Exception, match=r"(?i)duplicate"):
        spark.sql(
            f"CREATE TABLE lc_err_dup (id INT, val STRING) USING delta "
            f"CLUSTER BY (id, ID) LOCATION '{escape_sql_string_literal(str(tmp_path / 'e3'))}'"
        ).collect()

    # 4. Unsupported data type (BOOLEAN) is rejected
    with pytest.raises(Exception, match=r"(?i)unsupported data type"):
        spark.sql(
            f"CREATE TABLE lc_err_type (id INT, flag BOOLEAN) USING delta "
            f"CLUSTER BY (flag) LOCATION '{escape_sql_string_literal(str(tmp_path / 'e4'))}'"
        ).collect()

    # 5. Missing clustering column is rejected
    with pytest.raises(Exception, match=r"(?i)not found"):
        spark.sql(
            f"CREATE TABLE lc_err_missing (id INT) USING delta "
            f"CLUSTER BY (nope) LOCATION '{escape_sql_string_literal(str(tmp_path / 'e5'))}'"
        ).collect()

    # 6. ALTER TABLE on partitioned table is rejected
    part_name = "lc_err_alter_part"
    spark.sql(
        f"CREATE TABLE {part_name} (id INT, p STRING) USING delta PARTITIONED BY (p) "
        f"LOCATION '{escape_sql_string_literal(str(tmp_path / 'e6'))}'"
    ).collect()
    request.addfinalizer(lambda: spark.sql(f"DROP TABLE IF EXISTS {part_name}").collect())
    with pytest.raises(Exception, match=r"(?i)partitioned"):
        spark.sql(f"ALTER TABLE {part_name} CLUSTER BY (id)").collect()

    # 7. DROP COLUMN on active clustering column is rejected, allowed after CLUSTER BY NONE
    drop_name = "lc_err_drop"
    spark.sql(
        f"CREATE TABLE {drop_name} (id INT, val STRING) USING delta CLUSTER BY (id) "
        f"LOCATION '{escape_sql_string_literal(str(tmp_path / 'e7'))}' "
        f"TBLPROPERTIES ('delta.columnMapping.mode' = 'name')"
    ).collect()
    request.addfinalizer(lambda: spark.sql(f"DROP TABLE IF EXISTS {drop_name}").collect())
    with pytest.raises(Exception, match=r"(?i)Cannot drop clustering column"):
        spark.sql(f"ALTER TABLE {drop_name} DROP COLUMN id").collect()
    spark.sql(f"ALTER TABLE {drop_name} CLUSTER BY NONE").collect()
    spark.sql(f"ALTER TABLE {drop_name} DROP COLUMN id").collect()

    # 8. OPTIMIZE ZORDER BY and OPTIMIZE WHERE rejected on liquid-clustered table
    opt_name = "lc_err_opt"
    spark.sql(
        f"CREATE TABLE {opt_name} (id INT, val STRING) USING delta CLUSTER BY (id) "
        f"LOCATION '{escape_sql_string_literal(str(tmp_path / 'e8'))}'"
    ).collect()
    request.addfinalizer(lambda: spark.sql(f"DROP TABLE IF EXISTS {opt_name}").collect())
    with pytest.raises(Exception, match=r"(?i)ZORDER BY"):
        spark.sql(f"OPTIMIZE {opt_name} ZORDER BY (val)").collect()
    with pytest.raises(Exception, match=r"(?i)OPTIMIZE WHERE"):
        spark.sql(f"OPTIMIZE {opt_name} WHERE id = 1").collect()

    # 9. OPTIMIZE FULL rejected on non-clustered table
    plain_name = "lc_err_full_plain"
    spark.sql(
        f"CREATE TABLE {plain_name} (id INT) USING delta LOCATION '{escape_sql_string_literal(str(tmp_path / 'e9'))}'"
    ).collect()
    request.addfinalizer(lambda: spark.sql(f"DROP TABLE IF EXISTS {plain_name}").collect())
    with pytest.raises(Exception, match=r"(?i)OPTIMIZE FULL"):
        spark.sql(f"OPTIMIZE {plain_name} FULL").collect()

    # 10. ALTER TABLE CLUSTER BY rejected when existing files lack statistics
    no_stats_name = "lc_err_no_stats"
    spark.sql(
        f"CREATE TABLE {no_stats_name} (id INT, val STRING) USING delta "
        f"LOCATION '{escape_sql_string_literal(str(tmp_path / 'e10'))}' "
        f"TBLPROPERTIES ('delta.dataSkippingNumIndexedCols' = '0')"
    ).collect()
    request.addfinalizer(lambda: spark.sql(f"DROP TABLE IF EXISTS {no_stats_name}").collect())
    spark.sql(f"INSERT INTO {no_stats_name} VALUES (1, 'a')").collect()  # noqa: S608
    with pytest.raises(Exception, match=r"(?i)missing statistics"):
        spark.sql(f"ALTER TABLE {no_stats_name} CLUSTER BY (id)").collect()

    # 11. Registering an existing Delta location with mismatched CLUSTER BY is rejected
    existing_path = tmp_path / "e11"
    existing_name = "lc_err_existing_src"
    spark.sql(
        f"CREATE TABLE {existing_name} (id INT, val STRING) USING delta CLUSTER BY (id) "
        f"LOCATION '{escape_sql_string_literal(str(existing_path))}'"
    ).collect()
    request.addfinalizer(lambda: spark.sql(f"DROP TABLE IF EXISTS {existing_name}").collect())
    with pytest.raises(Exception, match=r"(?i)do not match"):
        spark.sql(
            f"CREATE TABLE lc_err_existing_mismatch (id INT, val STRING) USING delta CLUSTER BY (val) "
            f"LOCATION '{escape_sql_string_literal(str(existing_path))}'"
        ).collect()


def test_clustering_stats_collected_despite_num_indexed_cols_zero(spark, tmp_path, request):
    path = tmp_path / "stats_override"
    name = "lc_stats_override"
    spark.sql(
        f"CREATE TABLE {name} USING delta CLUSTER BY (id) "  # noqa: S608
        f"LOCATION '{escape_sql_string_literal(str(path))}' "
        f"TBLPROPERTIES ('delta.dataSkippingNumIndexedCols' = '0') "
        f"AS SELECT id, CAST(id AS STRING) AS val FROM range(5)"
    ).collect()
    request.addfinalizer(lambda: spark.sql(f"DROP TABLE IF EXISTS {name}").collect())

    files = _active_files(path)
    assert len(files) >= 1
    for f in files:
        stats = json.loads(f.stats)
        assert "id" in stats["minValues"]
        assert "id" in stats["maxValues"]


def test_common_prefix_string_clustering_layout(spark, tmp_path, request):
    import pyarrow.parquet as pq

    path = tmp_path / "common_prefix_lc"
    name = "lc_common_prefix"
    spark.sql(
        f"CREATE TABLE {name} (customer_id STRING, payload STRING) USING delta "
        f"CLUSTER BY (customer_id) LOCATION '{escape_sql_string_literal(str(path))}'"
    ).collect()
    request.addfinalizer(lambda: spark.sql(f"DROP TABLE IF EXISTS {name}").collect())

    # Insert interleaved common-prefix strings (> 8-byte shared prefix) across multiple files.
    for batch in range(4):
        values = ", ".join(f"('customer_{i * 4 + batch:04d}', 'row_{batch}_{i}')" for i in range(15))
        spark.sql(f"INSERT INTO {name} VALUES {values}").collect()  # noqa: S608

    metrics = spark.sql(f"OPTIMIZE {name}").first().metrics
    assert metrics.numFilesRemoved == 4
    files = _active_files(path)
    assert len(files) >= 1

    # Verify the physical row layout inside each output file is ordered by the full string suffix.
    ranges = []
    for f in files:
        stats = json.loads(f.stats)
        ranges.append((stats["minValues"]["customer_id"], stats["maxValues"]["customer_id"]))
        col_values = pq.read_table(path / f.path, columns=["customer_id"]).column("customer_id").to_pylist()
        assert col_values == sorted(col_values)

    ranges.sort()
    for (_, prev_max), (next_min, _) in itertools.pairwise(ranges):
        assert prev_max <= next_min


def test_alter_table_cluster_by_none_on_non_clustered_table_is_noop(spark, tmp_path, request):
    path = tmp_path / "cluster_by_none_noop"
    name = "lc_cluster_by_none_noop"
    spark.sql(
        f"CREATE TABLE {name} (a INT, b STRING) USING delta LOCATION '{escape_sql_string_literal(str(path))}'"
    ).collect()
    request.addfinalizer(lambda: spark.sql(f"DROP TABLE IF EXISTS {name}").collect())
    spark.sql(f"INSERT INTO {name} VALUES (1, 'x')").collect()

    commits_before = sorted(_commits(path).keys())
    detail_before = spark.sql(f"DESCRIBE DETAIL {name}").first()
    assert detail_before.minWriterVersion < 7
    assert "clustering" not in detail_before.tableFeatures

    # CLUSTER BY NONE on a non-clustered table must be a no-op (no new commit or protocol upgrade).
    spark.sql(f"ALTER TABLE {name} CLUSTER BY NONE").collect()

    commits_after = sorted(_commits(path).keys())
    detail_after = spark.sql(f"DESCRIBE DETAIL {name}").first()
    assert commits_after == commits_before
    assert detail_after.minWriterVersion == detail_before.minWriterVersion
    assert "clustering" not in detail_after.tableFeatures
    assert "domainMetadata" not in detail_after.tableFeatures
    assert "delta.clustering" not in _domain_metadata(path)
    history_ops = [row.operation for row in spark.sql(f"DESCRIBE HISTORY {name}").collect()]
    assert "CLUSTER BY" not in history_ops

    # Partitioned tables still reject ALTER TABLE ... CLUSTER BY NONE.
    part_name = "lc_cluster_by_none_part"
    spark.sql(
        f"CREATE TABLE {part_name} (id INT, p STRING) USING delta PARTITIONED BY (p) "
        f"LOCATION '{escape_sql_string_literal(str(tmp_path / 'cluster_by_none_part'))}'"
    ).collect()
    request.addfinalizer(lambda: spark.sql(f"DROP TABLE IF EXISTS {part_name}").collect())
    with pytest.raises(Exception, match=r"(?i)partitioned"):
        spark.sql(f"ALTER TABLE {part_name} CLUSTER BY NONE").collect()


def test_incremental_optimize_includes_pre_rename_zcube(spark, tmp_path, request):
    path = tmp_path / "rename_zcube"
    name = "lc_rename_zcube"
    spark.sql(
        f"CREATE TABLE {name} (a INT, payload STRING) USING delta "
        f"CLUSTER BY (a) LOCATION '{escape_sql_string_literal(str(path))}' "
        f"TBLPROPERTIES ('delta.columnMapping.mode' = 'name')"
    ).collect()
    request.addfinalizer(lambda: spark.sql(f"DROP TABLE IF EXISTS {name}").collect())

    spark.sql(f"INSERT INTO {name} VALUES (10, 'r1'), (20, 'r2')").collect()
    spark.sql(f"INSERT INTO {name} VALUES (5, 'r3'), (15, 'r4')").collect()

    metrics1 = spark.sql(f"OPTIMIZE {name}").first().metrics
    assert metrics1.numFilesRemoved == 2
    assert metrics1.numFilesAdded == 1

    pre_rename_files = _active_files(path)
    assert len(pre_rename_files) == 1
    zorder_before = json.loads(pre_rename_files[0].tags["ZCUBE_ZORDER_BY"])
    assert len(zorder_before) == 1
    assert zorder_before != ["a"]

    # Rename the clustering column, insert a new unclustered batch, and run incremental OPTIMIZE.
    spark.sql(f"ALTER TABLE {name} RENAME COLUMN a TO b").collect()
    spark.sql(f"INSERT INTO {name} VALUES (1, 'r5'), (25, 'r6')").collect()

    metrics2 = spark.sql(f"OPTIMIZE {name}").first().metrics
    assert metrics2.numFilesRemoved == 2
    assert metrics2.numFilesAdded == 1
    assert metrics2.clusteringStats is not None
    assert metrics2.clusteringStats.inputZCubeFiles.numFiles == 1
    assert metrics2.clusteringStats.inputOtherFiles.numFiles == 1

    post_rename_files = _active_files(path)
    assert len(post_rename_files) == 1
    assert json.loads(post_rename_files[0].tags["ZCUBE_ZORDER_BY"]) == zorder_before
    assert spark.table(name).orderBy("b").collect() == [
        Row(b=1, payload="r5"),
        Row(b=5, payload="r3"),
        Row(b=10, payload="r1"),
        Row(b=15, payload="r4"),
        Row(b=20, payload="r2"),
        Row(b=25, payload="r6"),
    ]
