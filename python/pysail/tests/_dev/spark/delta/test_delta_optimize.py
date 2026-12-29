# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import json
import shutil
from collections import Counter
from contextlib import nullcontext
from datetime import date
from decimal import Decimal
from urllib.parse import unquote

import pytest
from pyspark.sql import Row

from pysail.testing._dev.spark.utils.jvm import classic_spark_mode
from pysail.testing.spark.utils.sql import escape_sql_string_literal
from pysail.tests._dev.spark.delta.utils import _active_files, _commits, _settings, _tree


def _assert_file_sizes(metrics, files):
    sizes = [file.size for file in files]
    assert metrics.asDict() == {
        "min": min(sizes) if sizes else None,
        "max": max(sizes) if sizes else None,
        "avg": sum(sizes) / len(sizes) if sizes else 0.0,
        "totalFiles": len(sizes),
        "totalSize": sum(sizes),
    }


# SPDX-SnippetBegin
# SPDX-License-Identifier: Apache-2.0
# SPDX-SnippetComment: Credit: https://github.com/delta-io/delta/blob/v4.4.1/spark/src/test/scala/org/apache/spark/sql/delta/optimize/OptimizeCompactionSuite.scala#L359-L457
@pytest.mark.parametrize("mapping", ["none", "name", "id"])
@pytest.mark.parametrize("multiple", [False, True], ids=["null-empty", "date-multiple"])
def test_optimize_partition_groups(spark, tmp_path, request, mapping, multiple):
    path = tmp_path / "groups"
    name = "maintenance_partition_groups"
    target = f"delta.`{path}`"
    spark.sql(
        f"CREATE TABLE {name} (id BIGINT, part STRING, day DATE) USING delta "
        f"PARTITIONED BY ({'day, part' if multiple else 'part'}) "
        f"LOCATION '{escape_sql_string_literal(str(path))}' "
        f"TBLPROPERTIES ('delta.columnMapping.mode' = '{mapping}')"
    ).collect()
    request.addfinalizer(lambda: spark.sql(f"DROP TABLE IF EXISTS {name}").collect())
    for _ in range(3):
        spark.sql(
            f"INSERT INTO {name} VALUES (1, 'a', DATE '2017-10-10'), "  # noqa: S608
            "(2, 'b', DATE '2017-10-10'), (3, NULL, DATE '2017-10-10'), "
            "(4, '', DATE '2017-10-10'), (5, 'a', DATE '2017-10-11')"
        ).collect()
    before_rows = spark.read.format("delta").load(str(path)).orderBy("id").collect()
    assert before_rows == [
        Row(id=i, part=p, day=date(2017, 10, day))
        for i, p, day in [(1, "a", 10), (2, "b", 10), (3, None, 10), (4, None, 10), (5, "a", 11)]
        for _ in range(3)
    ]
    files = _active_files(path)
    version = max(_commits(path))
    predicate = " WHERE day = '2017-10-10' AND part IS NULL" if multiple else ""
    selected = {
        file.path
        for file in files
        if not multiple
        or (
            any(value in (None, "") for value in file.partitionValues.values())
            and "2017-10-10" in file.partitionValues.values()
        )
    }
    untouched = {file.path for file in files} - selected
    metrics = spark.sql(f"OPTIMIZE {target}{predicate}").first().metrics
    after = _active_files(path)
    assert metrics.numFilesRemoved == len(selected)
    assert {file.path for file in after} & selected == set()
    assert untouched <= {file.path for file in after}
    groups = Counter(tuple(sorted(file.partitionValues.items())) for file in after if file.path not in untouched)
    assert len(groups) == (1 if multiple else 3)
    assert set(groups.values()) == {1}
    assert max(_commits(path)) == version + 1
    assert spark.read.format("delta").load(str(path)).orderBy("id").collect() == before_rows
    actions = _commits(path)[version + 1]
    assert all(not action[k]["dataChange"] for action in actions for k in ("add", "remove") if k in action)
    historical = spark.read.format("delta").option("versionAsOf", version).load(str(path))
    assert historical.orderBy("id").collect() == before_rows


# SPDX-SnippetEnd


# SPDX-SnippetBegin
# SPDX-License-Identifier: Apache-2.0
# SPDX-SnippetComment: Credit: https://github.com/delta-io/delta/blob/v4.4.1/spark/src/test/scala/org/apache/spark/sql/delta/optimize/OptimizeCompactionSuite.scala#L248-L309
@pytest.mark.parametrize(
    "compactable",
    [(2, 4, 6), (3, 4), (1, 6), (2, 3, 4, 5, 6), (1,)],
    ids=["interleaved", "middle", "ends", "all-but-first", "first-only"],
)
def test_optimize_interleaved_singleton_partitions(spark, semantic_table, compactable):
    name, path = semantic_table
    for part in range(1, 7):
        for value in range(3 if part in compactable else 1):
            spark.sql(f"INSERT INTO {name} VALUES ({value}, '{part}')").collect()  # noqa: S608
    before = _active_files(path)
    untouched = {f.path for f in before if int(f.partitionValues["part"]) not in compactable}
    rows = spark.table(name).orderBy("id", "part").collect()
    version = max(_commits(path))
    result = spark.sql(f"OPTIMIZE {name}").first().metrics
    after = _active_files(path)
    assert Counter(f.partitionValues["part"] for f in after) == {str(p): 1 for p in range(1, 7)}
    assert untouched <= {f.path for f in after}
    assert result.numFilesRemoved == 3 * len(compactable)
    assert result.numFilesAdded == len(compactable)
    assert max(_commits(path)) == version + 1
    assert spark.table(name).orderBy("id", "part").collect() == rows


# SPDX-SnippetEnd


# SPDX-SnippetBegin
# SPDX-License-Identifier: Apache-2.0
# SPDX-SnippetComment: Credit: https://github.com/delta-io/delta/blob/v4.4.1/spark/src/test/scala/org/apache/spark/sql/delta/optimize/OptimizeMetricsSuite.scala#L41-L264
@pytest.mark.parametrize("indexed", [0, 1, 2])
def test_optimize_metrics_history_and_artifacts(spark, semantic_table, indexed):
    name, path = semantic_table
    spark.sql(f"ALTER TABLE {name} SET TBLPROPERTIES ('delta.dataSkippingNumIndexedCols' = '{indexed}')").collect()
    for i in range(3):
        spark.sql(f"INSERT INTO {name} VALUES ({i}, 'a'), ({i}, 'bb'), ({i}, NULL)").collect()  # noqa: S608
    rows = spark.table(name).orderBy("id", "part").collect()
    before = _active_files(path)
    version = max(_commits(path))
    metrics = spark.sql(f"OPTIMIZE {name}").first().metrics
    after = _active_files(path)
    _assert_file_sizes(metrics.filesRemoved, before)
    _assert_file_sizes(metrics.filesAdded, after)
    assert metrics.numFilesRemoved == metrics.totalConsideredFiles == len(before)
    assert metrics.numFilesAdded == metrics.partitionsOptimized == metrics.numBins == len(after)
    assert metrics.totalFilesSkipped == 0
    assert metrics.numTableColumns == 2
    assert metrics.numTableColumnsWithStats == indexed
    assert metrics.zOrderStats is None
    assert metrics.clusteringStats is None
    assert metrics.autoCompactParallelismStats is None
    assert metrics.preserveInsertionOrder is False
    assert metrics.numFilesSkippedToReduceWriteAmplification == 0
    assert metrics.numBytesSkippedToReduceWriteAmplification == 0
    assert metrics.numBatches == 1
    # Delta Spark may leave task instrumentation and the end timestamp unset.
    assert metrics.totalScheduledTasks >= 0
    assert metrics.totalClusterParallelism > 0
    assert metrics.startTimeMs >= 0
    assert metrics.endTimeMs == 0 or metrics.startTimeMs <= metrics.endTimeMs
    assert max(_commits(path)) == version + 1
    actions = _commits(path)[version + 1]
    assert {a["remove"]["path"] for a in actions if "remove" in a} == {f.path for f in before}
    assert {a["add"]["path"] for a in actions if "add" in a} == {f.path for f in after}
    assert all(not a[k]["dataChange"] for a in actions for k in ("add", "remove") if k in a)
    for file in before + after:
        assert (path / unquote(file.path)).stat().st_size == file.size
    history = spark.sql(f"DESCRIBE HISTORY {name} LIMIT 1").first()
    assert history.operation == "OPTIMIZE"
    sizes = sorted(file.size for file in after)
    expected = {
        "numAddedFiles": len(after),
        "numRemovedFiles": len(before),
        "numAddedBytes": sum(sizes),
        "numRemovedBytes": sum(file.size for file in before),
        "minFileSize": min(sizes),
        "maxFileSize": max(sizes),
        "p25FileSize": sizes[len(sizes) // 4],
        "p50FileSize": sizes[len(sizes) // 2],
        "p75FileSize": sizes[3 * len(sizes) // 4],
        "numDeletionVectorsRemoved": 0,
    }
    assert history.operationMetrics == {key: str(value) for key, value in expected.items()}
    assert spark.table(name).orderBy("id", "part").collect() == rows
    before_tree = _tree(path)
    noop = spark.sql(f"OPTIMIZE {name}").first().metrics
    assert noop.numFilesAdded == noop.numFilesRemoved == noop.partitionsOptimized == noop.numBins == 0
    assert noop.totalConsideredFiles == noop.totalFilesSkipped == len(after)
    assert noop.totalScheduledTasks == 0
    _assert_file_sizes(noop.filesAdded, [])
    _assert_file_sizes(noop.filesRemoved, [])
    assert _tree(path) == before_tree


# SPDX-SnippetEnd


# SPDX-SnippetBegin
# SPDX-License-Identifier: Apache-2.0
# SPDX-SnippetComment: Credit: https://github.com/delta-io/delta/blob/v4.4.1/spark/src/test/scala/org/apache/spark/sql/delta/optimize/OptimizeMetricsSuite.scala#L201-L236
@pytest.mark.parametrize("populated", [False, True], ids=["empty", "singleton"])
def test_optimize_noop_metrics(spark, semantic_table, populated):
    name, path = semantic_table
    if populated:
        spark.sql(f"INSERT INTO {name} VALUES (1, NULL)").collect()  # noqa: S608
    before = _tree(path)
    metrics = spark.sql(f"OPTIMIZE {name}").first().metrics
    assert metrics.numFilesAdded == metrics.numFilesRemoved == metrics.partitionsOptimized == metrics.numBins == 0
    assert metrics.totalConsideredFiles == metrics.totalFilesSkipped == int(populated)
    assert metrics.totalScheduledTasks == 0
    _assert_file_sizes(metrics.filesAdded, [])
    _assert_file_sizes(metrics.filesRemoved, [])
    assert _tree(path) == before
    assert spark.table(name).collect() == ([Row(id=1, part=None)] if populated else [])


# SPDX-SnippetEnd


# SPDX-SnippetBegin
# SPDX-License-Identifier: Apache-2.0
# SPDX-SnippetComment: Credit: https://github.com/delta-io/delta/blob/v4.4.1/spark/src/test/scala/org/apache/spark/sql/delta/optimize/OptimizeCompactionSuite.scala#L167-L224
@pytest.mark.integration
@pytest.mark.parametrize("deleted", [16, 32, 48], ids=["ratio-below", "ratio-equal", "ratio-above"])
@pytest.mark.parametrize("size_delta", [-1, 0, 1], ids=["size-ineligible", "size-equal", "size-eligible"])
def test_optimize_dv_ratio_and_file_size_boundaries(spark, delta_jvm_spark, tmp_path, deleted, size_delta):
    jvm = delta_jvm_spark
    reference = tmp_path / "reference"
    candidate = tmp_path / "candidate"
    jvm.range(128).coalesce(1).write.format("delta").option("delta.enableDeletionVectors", "true").save(str(reference))
    jvm.sql(f"DELETE FROM delta.`{reference}` WHERE id < {deleted}").collect()  # noqa: S608
    source_files = _active_files(reference)
    assert len(source_files) == 1
    source = source_files[0]
    assert source.deletionVector is not None
    assert source.deletionVector["cardinality"] == deleted
    assert json.loads(source.stats)["numRecords"] == 128
    # A companion makes a two-file bin; Delta 4.0.1 does not rewrite singleton DV bins.
    jvm.range(1000, 1001).coalesce(1).write.format("delta").mode("append").save(str(reference))
    source_files = _active_files(reference)
    assert len(source_files) == 2
    companion = next(file for file in source_files if file.path != source.path)
    assert companion.deletionVector is None
    assert companion.size < source.size - 1
    shutil.copytree(reference, candidate)

    # Binary-exact ratios distinguish strict comparison from >= without rounding ambiguity.
    rewrite = deleted > 32 or size_delta > 0
    expected = [Row(id=value) for value in [*range(deleted, 128), 1000]]
    settings = {
        "spark.databricks.delta.optimize.maxDeletedRowsRatio": "0.25",
        "spark.databricks.delta.optimize.minFileSize": str(source.size + size_delta),
        "spark.databricks.delta.optimize.maxFileSize": str(1 << 30),
    }
    for session, path in [(spark, candidate), (jvm, reference)]:
        target = f"'{escape_sql_string_literal(str(path))}'"
        before = _commits(path)
        version = max(before)
        with _settings(session, **settings):
            metrics = session.sql(f"OPTIMIZE {target}").first().metrics
            assert metrics.numFilesRemoved == 2 * int(rewrite)
            assert metrics.numFilesAdded == int(rewrite)
            after = _active_files(path)
            assert len(after) == (1 if rewrite else 2)
            commits = _commits(path)
            assert max(commits) == version + int(rewrite)
            if rewrite:
                actions = commits[version + 1]
                removes = [action["remove"] for action in actions if "remove" in action]
                adds = [action["add"] for action in actions if "add" in action]
                assert len(removes) == 2
                assert len(adds) == 1
                assert {action["path"] for action in removes} == {source.path, companion.path}
                dv_remove = next(action for action in removes if action["path"] == source.path)
                assert dv_remove["deletionVector"] == source.deletionVector
                assert adds[0]["path"] != source.path
                assert after[0].deletionVector is None
                assert all(not action["dataChange"] for action in removes + adds)
                info = next(action["commitInfo"] for action in actions if "commitInfo" in action)
                assert info["operation"] == "OPTIMIZE"
                assert metrics.deletionVectorStats.numDeletionVectorsRemoved == 1
                assert metrics.deletionVectorStats.numDeletionVectorRowsRemoved == deleted
            else:
                assert commits == before
                assert after == source_files
            assert session.sql(f"OPTIMIZE {target}").first().metrics.numFilesRemoved == 0
            assert _commits(path) == commits

        # Reopen both outputs in both readers, including the pre-OPTIMIZE DV snapshot.
        for reader in [spark, jvm]:
            with classic_spark_mode() if reader is jvm else nullcontext():
                assert reader.read.format("delta").load(str(path)).orderBy("id").collect() == expected
                assert (
                    reader.read.format("delta").option("versionAsOf", version).load(str(path)).orderBy("id").collect()
                    == expected
                )


# SPDX-SnippetEnd


def test_optimize_zorder_basic_where_and_idempotent(spark, tmp_path, request):
    path = tmp_path / "zorder_basic"
    name = "optimize_zorder_basic"
    spark.sql(
        f"CREATE TABLE {name} (x INT, y INT, part STRING) USING delta "
        f"PARTITIONED BY (part) LOCATION '{escape_sql_string_literal(str(path))}'"
    ).collect()
    request.addfinalizer(lambda: spark.sql(f"DROP TABLE IF EXISTS {name}").collect())

    for i in range(4):
        spark.sql(
            f"INSERT INTO {name} VALUES ({i}, {10 - i}, 'a'), ({i + 10}, {20 - i}, 'b')"  # noqa: S608
        ).collect()

    rows_before = spark.table(name).orderBy("part", "x", "y").collect()
    files_before = _active_files(path)
    part_b_before = {f.path for f in files_before if f.partitionValues["part"] == "b"}
    part_a_before = {f.path for f in files_before if f.partitionValues["part"] == "a"}
    assert len(part_a_before) == 4
    assert len(part_b_before) == 4

    # OPTIMIZE ... WHERE part = 'a' ZORDER BY (x, y)
    metrics = spark.sql(f"OPTIMIZE {name} WHERE part = 'a' ZORDER BY (x, y)").first().metrics
    assert metrics.numFilesRemoved == 4
    assert metrics.numFilesAdded == 1
    assert metrics.partitionsOptimized == 1
    assert metrics.clusteringStats is None
    assert metrics.zOrderStats is not None
    assert metrics.zOrderStats.strategyName == "all"
    assert metrics.zOrderStats.inputCubeFiles.num == 0
    assert metrics.zOrderStats.inputOtherFiles.num == 4
    assert metrics.zOrderStats.inputNumCubes == 0
    assert metrics.zOrderStats.numOutputCubes == 1
    assert metrics.zOrderStats.mergedFiles.num == 4
    assert metrics.zOrderStats.mergedNumCubes is None

    after = _active_files(path)
    assert part_b_before <= {f.path for f in after}
    part_a_after = [f for f in after if f.partitionValues["part"] == "a"]
    assert len(part_a_after) == 1

    history = spark.sql(f"DESCRIBE HISTORY {name} LIMIT 1").first()
    assert history.operation == "OPTIMIZE"
    assert history.operationParameters["zOrderBy"] == '["x","y"]'
    assert "part = 'a'" in history.operationParameters["predicate"]

    assert spark.table(name).orderBy("part", "x", "y").collect() == rows_before

    # ZORDER BY uses strategyName="all" (matching Delta Spark), so re-running ZORDER BY rewrites
    # all files in the matching partition even when it is a single file.
    reordered = spark.sql(f"OPTIMIZE {name} WHERE part = 'a' ZORDER BY (y, x)").first().metrics
    assert reordered.numFilesRemoved == 1
    assert reordered.numFilesAdded == 1
    assert spark.table(name).orderBy("part", "x", "y").collect() == rows_before


@pytest.mark.parametrize("columns", [("id", "ID"), ("id", "id"), ("ID",)])
def test_optimize_zorder_history_preserves_requested_columns(spark, semantic_table, columns):
    name, _ = semantic_table
    spark.sql(f"INSERT INTO {name} VALUES (2, 'a'), (1, 'a')").collect()  # noqa: S608
    metrics = spark.sql(f"OPTIMIZE {name} ZORDER BY ({', '.join(columns)})").first().metrics
    assert metrics.numFilesRemoved == metrics.numFilesAdded == 1
    history = spark.sql(f"DESCRIBE HISTORY {name} LIMIT 1").first()
    assert history.operation == "OPTIMIZE"
    assert json.loads(history.operationParameters["zOrderBy"]) == list(columns)
    assert spark.table(name).orderBy("id").collect() == [Row(id=1, part="a"), Row(id=2, part="a")]


def test_optimize_zorder_history_quotes_only_dotted_segments(spark, tmp_path):
    table = f"delta.`{tmp_path / 'quoted'}`"
    spark.sql(
        f"CREATE TABLE {table} (`x-y` INT, `a.b` INT, `名` INT, `a b` INT, `000` INT, s STRUCT<`c.d`: INT>) "
        "USING delta TBLPROPERTIES ('delta.columnMapping.mode'='name')"
    ).collect()
    spark.sql(f"INSERT INTO {table} VALUES (1, 2, 3, 4, 5, named_struct('c.d', 6))").collect()  # noqa: S608
    before = spark.table(table).collect()
    spark.sql(f"OPTIMIZE {table} ZORDER BY (`x-y`, `a.b`, `名`, `a b`, `000`, S.`c.d`, `X-Y`)").collect()
    history = spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").first()
    assert history.operation == "OPTIMIZE"
    assert json.loads(history.operationParameters["zOrderBy"]) == ["x-y", "`a.b`", "名", "a b", "000", "S.`c.d`", "X-Y"]
    assert spark.table(table).collect() == before


@pytest.mark.suite(name="slow")
@pytest.mark.parametrize(
    ("x_type", "prefix"),
    [
        ("INT", ""),
        ("FLOAT", ""),
        ("DOUBLE", ""),
        ("DECIMAL(10,2)", "100."),
        ("DECIMAL(38,2)", "123456789012345678901234567890123456."),
    ],
)
def test_optimize_zorder_clustering_tightens_minmax_stats(spark, tmp_path, request, x_type, prefix):
    path = tmp_path / "zorder_cluster"
    name = "optimize_zorder_cluster"
    spark.sql(
        f"CREATE TABLE {name} (x {x_type}, y INT, pad STRING) USING delta "
        f"LOCATION '{escape_sql_string_literal(str(path))}'"
    ).collect()
    request.addfinalizer(lambda: spark.sql(f"DROP TABLE IF EXISTS {name}").collect())

    def x_value(x):
        return f"{prefix}{x:02d}" if prefix else str(x)

    def mean_spans(files):
        stats = [json.loads(f.stats, parse_float=Decimal) for f in files]
        # Measure decimal coordinates in units of 0.01, including differences beyond f64 precision.
        x_span = sum(s["maxValues"]["x"] - s["minValues"]["x"] for s in stats)
        y_span = sum(s["maxValues"]["y"] - s["minValues"]["y"] for s in stats)
        return x_span * (100 if prefix else 1) / len(files), y_span / len(files)

    # Interleave the grid across eight files so each one spans both axes.
    pad = "p" * 200
    for batch in range(8):
        values = ", ".join(f"({x_value(x)}, {y}, '{pad}_{x}_{y}')" for x in range(64) for y in range(batch, 64, 8))
        spark.sql(f"INSERT INTO {name} VALUES {values}").collect()  # noqa: S608

    before_files = _active_files(path)
    assert len(before_files) == 8
    before_x_span, before_y_span = mean_spans(before_files)
    assert before_x_span == 63
    assert before_y_span >= 56

    rows_before = spark.table(name).orderBy("x", "y").collect()
    assert rows_before == [
        Row(x=Decimal(x_value(x)) if prefix else x, y=y, pad=f"{pad}_{x}_{y}") for x in range(64) for y in range(64)
    ]

    # Force multiple output files so Z-order clustering is observable in per-file min/max stats.
    with _settings(spark, **{"spark.databricks.delta.optimize.maxFileSize": "4096"}):
        metrics = spark.sql(f"OPTIMIZE {name} ZORDER BY (x, y)").first().metrics

    after_files = _active_files(path)
    assert metrics.numFilesRemoved == 8
    assert metrics.numFilesAdded == len(after_files)
    assert len(after_files) >= 4

    after_x_span, after_y_span = mean_spans(after_files)
    assert after_x_span < 40
    assert after_y_span < 40
    assert spark.table(name).orderBy("x", "y").collect() == rows_before
    filtered = spark.sql(
        f"SELECT count(*) FROM {name} "  # noqa: S608
        f"WHERE x BETWEEN {x_value(5)} AND {x_value(10)} AND y BETWEEN 12 AND 18"
    )
    assert filtered.first()[0] == 42


@pytest.mark.parametrize("x_type", ["INT", "STRING"])
def test_optimize_zorder_uses_partition_local_bounds(spark, tmp_path, x_type):
    path = tmp_path / "partition_bounds"
    table = f"delta.`{path}`"
    spark.sql(
        f"CREATE TABLE {table} (x {x_type}, y INT, pad STRING, part INT) USING delta PARTITIONED BY (part)"
    ).collect()
    # Two identical grids with disjoint numeric domains or long, partition-specific prefixes.
    x_expr = "part * 1000000 + i" if x_type == "INT" else "concat(repeat(if(part = 0, 'a', 'z'), 12), chr(48 + i))"
    for batch in range(8):
        spark.sql(
            f"INSERT INTO {table} SELECT {x_expr}, y, concat(repeat('p', 200), '_', id), part "  # noqa: S608
            f"FROM (SELECT id, CAST(floor(id / 512) AS INT) AS part, CAST(id % 64 AS INT) AS i, "
            f"CAST(floor(id % 512 / 64) * 8 + {batch} AS INT) AS y FROM range(1024))"
        ).collect()
    before = spark.table(table).orderBy("part", "x", "y").collect()
    assert len(before) == 8192
    with _settings(spark, **{"spark.databricks.delta.optimize.maxFileSize": "4096"}):
        metrics = spark.sql(f"OPTIMIZE {table} ZORDER BY (x, y)").first().metrics
    assert metrics.partitionsOptimized == 2
    assert spark.table(table).orderBy("part", "x", "y").collect() == before
    files = _active_files(path)
    for part in (0, 1):
        x = part * 1_000_000 + 32 if x_type == "INT" else ("a" if part == 0 else "z") * 12 + chr(80)
        stats = [json.loads(f.stats) for f in files if f.partitionValues["part"] == str(part)]
        assert len(stats) >= 4
        for column, midpoint in [("x", x), ("y", 32)]:
            candidates = [s for s in stats if s["minValues"][column] <= midpoint <= s["maxValues"][column]]
            assert 0 < len(candidates) < len(stats)


def test_optimize_zorder_types_nulls_and_errors(spark, tmp_path, request):
    path = tmp_path / "zorder_types"
    name = "optimize_zorder_types"
    spark.sql(
        f"CREATE TABLE {name} ("
        "i INT, l BIGINT, d DOUBLE, s STRING, dt DATE, b BOOLEAN, dec DECIMAL(10, 2), part STRING"
        f") USING delta PARTITIONED BY (part) LOCATION '{escape_sql_string_literal(str(path))}'"
    ).collect()
    request.addfinalizer(lambda: spark.sql(f"DROP TABLE IF EXISTS {name}").collect())

    spark.sql(
        f"INSERT INTO {name} VALUES "  # noqa: S608
        "(1, 100, 1.5, 'alpha', DATE '2024-01-01', true, CAST(12.34 AS DECIMAL(10, 2)), 'p1'), "
        "(NULL, NULL, NULL, NULL, NULL, NULL, NULL, 'p1')"
    ).collect()
    spark.sql(
        f"INSERT INTO {name} VALUES "  # noqa: S608
        "(-5, -200, -3.5, 'beta', DATE '2023-06-15', false, CAST(-9.50 AS DECIMAL(10, 2)), 'p1')"
    ).collect()

    rows_before = spark.table(name).orderBy("i", "l").collect()
    before_tree = _tree(path)

    # Error cases must preserve table state.
    for clause, pattern in [
        ("ZORDER BY (part)", r"(?i)partition"),
        ("ZORDER BY (missing)", r"(?i)not found"),
    ]:
        with pytest.raises(Exception, match=pattern):
            spark.sql(f"OPTIMIZE {name} {clause}").collect()
    assert _tree(path) == before_tree

    # Multi-type ZORDER BY succeeds and preserves all rows including NULLs.
    metrics = spark.sql(f"OPTIMIZE {name} ZORDER BY (i, l, d, s, dt, b, dec)").first().metrics
    assert metrics.numFilesRemoved == 2
    assert metrics.numFilesAdded == 1
    assert spark.table(name).orderBy("i", "l").collect() == rows_before


# SPDX-SnippetBegin
# SPDX-License-Identifier: Apache-2.0
# SPDX-SnippetComment: Credit: https://github.com/delta-io/delta/blob/v4.4.0/spark/src/test/scala/org/apache/spark/sql/delta/optimize/OptimizeZOrderSuite.scala#L163-L197
@pytest.mark.parametrize("mapping", ["none", "name", "id"])
def test_zorder_requires_statistics(spark, tmp_path, mapping):
    path = tmp_path / "stats"
    table = f"delta.`{path}`"
    spark.sql(
        f"CREATE TABLE {table} (id INT, nested STRUCT<a: INT, b: INT>) USING delta "
        f"TBLPROPERTIES ('delta.dataSkippingNumIndexedCols' = '2', 'delta.columnMapping.mode' = '{mapping}')"
    ).collect()
    spark.sql(f"INSERT INTO {table} VALUES (1, named_struct('a', 2, 'b', 3))").collect()  # noqa: S608
    before = _tree(path)
    sql = f"OPTIMIZE {table} ZORDER BY (nested.b)"
    with pytest.raises(Exception, match="DELTA_ZORDERING_ON_COLUMN_WITHOUT_STATS"):
        spark.sql(sql).collect()
    assert _tree(path) == before
    with _settings(spark, **{"spark.sql.caseSensitive": "true"}), pytest.raises(Exception, match="not found"):
        spark.sql(f"OPTIMIZE {table} ZORDER BY (NESTED.A)").collect()
    assert _tree(path) == before
    assert spark.sql(f"OPTIMIZE {table} ZORDER BY (NESTED.A)").first().metrics.numFilesRemoved == 1
    with _settings(spark, **{"spark.databricks.delta.optimize.zorder.checkStatsCollection.enabled": "false"}):
        assert spark.sql(sql).first().metrics.numFilesRemoved == 1
    assert spark.table(table).collect() == [Row(id=1, nested=Row(a=2, b=3))]


# SPDX-SnippetEnd
