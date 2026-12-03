# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import json

import pyarrow as pa
import pyarrow.parquet as pq
import pyspark.sql.functions as F  # noqa: N812
import pytest

from pysail.testing.spark.session import spark_connect_server
from pysail.testing.spark.utils.sql import escape_sql_string_literal

pytestmark = pytest.mark.spark(skip_if_jvm=True, reason="Tests Sail optimizer and writer layouts across modes")


@pytest.fixture(scope="module", params=["local", "local-cluster-flight", "local-cluster-storage"])
def execution_mode(request):
    return request.param


@pytest.fixture(scope="module")
def remote(execution_mode, tmp_path_factory):
    envs = {
        "SAIL_EXECUTION__BATCH_SIZE": "64",
        "SAIL_EXECUTION__DEFAULT_PARALLELISM": "4",
    }
    if execution_mode == "local":
        envs["SAIL_MODE"] = "local"
    elif execution_mode == "local-cluster-flight":
        envs["SAIL_MODE"] = "local-cluster"
        envs["SAIL_CLUSTER__WORKER_INITIAL_COUNT"] = "2"
        envs["SAIL_CLUSTER__WORKER_TASK_SLOTS"] = "8"
    else:
        shuffle_dir = tmp_path_factory.mktemp("shuffle_storage")
        envs["SAIL_MODE"] = "local-cluster"
        envs["SAIL_CLUSTER__WORKER_INITIAL_COUNT"] = "2"
        envs["SAIL_CLUSTER__WORKER_TASK_SLOTS"] = "8"
        envs["SAIL_CLUSTER__SHUFFLE_BACKEND__TYPE"] = "storage"
        envs["SAIL_CLUSTER__SHUFFLE_BACKEND__STORAGE__PATH"] = shuffle_dir.as_uri()
    with spark_connect_server(envs=envs) as server:
        yield server.remote


def _parquet_files(path):
    return sorted(
        p
        for p in path.rglob("*.parquet")
        if p.is_file() and not any(part.startswith(("_", ".")) for part in p.relative_to(path).parts)
    )


def test_hidden_sort_with_limit_and_offset(spark):
    # 1-partition sortWithinPartitions("a").limit(300).select("id")
    df_local = (
        spark.range(0, 400, 1, 1).selectExpr("id", "400 - id AS a").sortWithinPartitions("a").limit(300).select("id")
    )
    assert [r.id for r in df_local.collect()] == list(range(399, 99, -1))

    # 4-partition orderBy("a") -> computed projection hiding `a` -> limit / offset -> projection
    df_global = (
        spark.range(0, 400, 1, 4).selectExpr("id", "400 - id AS a").orderBy("a").selectExpr("id * 2 AS id2").limit(300)
    )
    assert [r.id2 for r in df_global.collect()] == [i * 2 for i in range(399, 99, -1)]

    df_offset = (
        spark.range(0, 400, 1, 4)
        .selectExpr("id", "400 - id AS a")
        .orderBy("a")
        .selectExpr("id * 2 AS id2")
        .offset(10)
        .limit(150)
        .selectExpr("id2 + 1 AS x")
    )
    assert [r.x for r in df_offset.collect()] == [i * 2 + 1 for i in range(389, 239, -1)]


def test_semi_anti_joins_and_union_preserve_order_and_parallelism(spark, tmp_path):
    # 1. UNION ALL of sorted 1-partition legs with hidden sort key preserves
    #    intra-partition sort order on both `.collect()` and `.write.parquet(...)`.
    leg1 = spark.range(0, 200, 1, 1).selectExpr("id", "-id AS k").sortWithinPartitions("k")
    leg2 = spark.range(200, 400, 1, 1).selectExpr("id", "-id AS k").sortWithinPartitions("k")
    union_dir = tmp_path / "union_sorted_legs"
    leg1.unionAll(leg2).select("id").write.mode("overwrite").parquet(str(union_dir))
    union_files = _parquet_files(union_dir)
    if len(union_files) == 2:
        per_file = sorted(pq.ParquetFile(f).read().column("id").to_pylist() for f in union_files)
        assert per_file == [list(range(199, -1, -1)), list(range(399, 199, -1))]
    else:
        assert len(union_files) == 1
        vals = pq.ParquetFile(union_files[0]).read().column("id").to_pylist()
        assert sorted([vals[:200], vals[200:]]) == [list(range(199, -1, -1)), list(range(399, 199, -1))]
    union_limit_rows = (
        spark.range(0, 200, 1, 1)
        .selectExpr("id", "-id AS k")
        .orderBy("k")
        .unionAll(spark.range(200, 400, 1, 1).selectExpr("id", "-id AS k").orderBy("k"))
        .select(F.spark_partition_id().alias("pid"), "id")
        .collect()
    )
    by_pid = {0: [], 1: []}
    for r in union_limit_rows:
        by_pid[r.pid].append(r.id)
    assert by_pid[0] == list(range(199, -1, -1))
    assert by_pid[1] == list(range(399, 199, -1))

    # 2. Null-aware NOT IN (`RightAnti`) over sorted outer input preserves order
    #    on `.collect()` and keeps explicit probe partition count on `.write.parquet(...)`.
    spark.range(0, 400, 1, 4).selectExpr("id", "400 - id AS ord").createOrReplaceTempView("outer_tbl")
    spark.sql("SELECT CAST(v AS BIGINT) AS banned FROM VALUES (5), (150), (399) AS t(v)").createOrReplaceTempView(
        "banned_tbl"
    )
    try:
        not_in_rows = spark.sql("""
            SELECT id * 3 AS y
            FROM (SELECT id, ord FROM outer_tbl ORDER BY ord)
            WHERE id NOT IN (SELECT banned FROM banned_tbl)
        """).collect()
        expected_not_in = [i * 3 for i in range(399, -1, -1) if i not in {5, 150, 399}]
        assert [r.y for r in not_in_rows] == expected_not_in

        not_in_dir = tmp_path / "not_in_parallel"
        spark.sql("""
            SELECT /*+ REPARTITION(3) */ id
            FROM outer_tbl
        """).createOrReplaceTempView("repart3_tbl")
        spark.sql("""
            SELECT id
            FROM repart3_tbl
            WHERE id NOT IN (SELECT banned FROM banned_tbl)
        """).write.mode("overwrite").parquet(str(not_in_dir))
        assert len(_parquet_files(not_in_dir)) == 3

        # 3. Non-equi EXISTS / NOT EXISTS (`NestedLoopJoinExec`) preserves outer
        #    order and probe partition layout.
        spark.sql("SELECT CAST(100 AS BIGINT) AS lo, CAST(250 AS BIGINT) AS hi").createOrReplaceTempView("bounds_tbl")
        exists_rows = spark.sql("""
            SELECT id + 10 AS z
            FROM (SELECT id, ord FROM outer_tbl ORDER BY ord) AS o
            WHERE EXISTS (SELECT 1 FROM bounds_tbl AS b WHERE o.id > b.lo AND o.id < b.hi)
        """).collect()
        assert [r.z for r in exists_rows] == [i + 10 for i in range(249, 100, -1)]

        nlj_dir = tmp_path / "nlj_repart3"
        spark.sql("""
            SELECT id
            FROM repart3_tbl AS o
            WHERE NOT EXISTS (SELECT 1 FROM bounds_tbl AS b WHERE o.id >= b.lo AND o.id <= b.hi)
        """).write.mode("overwrite").parquet(str(nlj_dir))
        assert len(_parquet_files(nlj_dir)) == 3
    finally:
        spark.sql("DROP VIEW IF EXISTS repart3_tbl")
        spark.sql("DROP VIEW IF EXISTS bounds_tbl")
        spark.sql("DROP VIEW IF EXISTS banned_tbl")
        spark.sql("DROP VIEW IF EXISTS outer_tbl")


def test_explode_and_map_in_arrow_preserve_upstream_sort(spark):
    # UnnestExec (`explode`) over hidden upstream sort
    exploded = (
        spark.range(0, 200, 1, 4)
        .selectExpr("id", "200 - id AS ord", "array(id * 10, id * 10 + 1) AS arr")
        .orderBy("ord")
        .select(F.explode("arr").alias("val"))
        .collect()
    )
    expected_exploded = [x for i in range(199, -1, -1) for x in (i * 10, i * 10 + 1)]
    assert [r.val for r in exploded] == expected_exploded

    # MapPartitionsExec (`mapInArrow`) over hidden upstream sort
    def cumulative_delta(batches):
        prev = -1
        for batch in batches:
            vals = batch.column(0).to_pylist()
            deltas = []
            for v in vals:
                deltas.append(v - prev)
                prev = v
            yield pa.RecordBatch.from_arrays([pa.array(vals, pa.int64()), pa.array(deltas, pa.int64())], ["v", "d"])

    mapped = (
        spark.range(0, 200, 1, 4)
        .selectExpr("id", "200 - id AS ord")
        .orderBy("ord")
        .select("id")
        .mapInArrow(cumulative_delta, "v bigint, d bigint")
        .collect()
    )
    assert [r.v for r in mapped] == list(range(199, -1, -1))
    assert [r.d for r in mapped] == [200] + [-1] * 199


def test_seeded_random_and_monotonic_id_block_downward_sort_pushdown(spark):
    # `ORDER BY id DESC` must NOT be pushed below `rand(42)` or `monotonically_increasing_id()`.
    rand_rows = spark.sql("""
        SELECT id, rand(42) AS r
        FROM range(0, 200, 1, 1)
        ORDER BY id DESC
    """).collect()
    assert [r.id for r in rand_rows] == list(range(199, -1, -1))
    # Row `id = 0` was generated first in partition 0 (`rand(42)` first draw in Spark 4.x).
    assert rand_rows[-1].r == pytest.approx(0.619189370225301)

    mono_rows = spark.sql("""
        SELECT id, monotonically_increasing_id() AS mid
        FROM range(0, 200, 1, 1)
        ORDER BY id DESC
    """).collect()
    assert [r.id for r in mono_rows] == list(range(199, -1, -1))
    assert [r.mid for r in mono_rows] == list(range(199, -1, -1))


def test_cluster_sorting_columns_preserves_parallelism(spark, execution_mode, tmp_path):
    # An unsorted 1-partition scan with explicit `.sortBy(...)` (`explicit_ordering = true`)
    # must not strip parallel `RoundRobinBatch` fan-out in cluster mode, while still writing
    # 1 file in local mode.
    out_dir = tmp_path / "sorting_columns_parallel"
    (
        spark.range(0, 5000, 1, 1)
        .filter("id >= 0")
        .selectExpr("(5000 - id) * 2 AS `#1`", "id % 7 AS y")
        .write.format("parquet")
        .sortBy("#1")
        .mode("overwrite")
        .save(str(out_dir))
    )
    files = _parquet_files(out_dir)
    if execution_mode == "local":
        assert len(files) == 1
    else:
        assert len(files) == 4
    total_rows = 0
    for f in files:
        pf = pq.ParquetFile(f)
        assert pf.metadata.row_group(0).sorting_columns is not None
        vals = pf.read().column("#1").to_pylist()
        assert vals == sorted(vals)
        total_rows += len(vals)
    assert total_rows == 5000


def test_shared_cte_preserves_order_and_explicit_layouts(spark, tmp_path):
    # 1. Shared CTE with SORT BY + REPARTITION(3, id) written to Parquet keeps 6 files (3 + 3)
    #    and preserves intra-file ordering.
    cte_repart_dir = tmp_path / "cte_repart_sort"
    spark.sql("""
        WITH cte AS (
            SELECT /*+ REPARTITION(3, id) */ id, id % 3 AS p, 300 - id AS ord
            FROM range(0, 300, 1, 4)
            SORT BY ord
        )
        SELECT id, p FROM cte
        UNION ALL
        SELECT id + 1000 AS id, p FROM cte
    """).write.mode("overwrite").parquet(str(cte_repart_dir))
    files = _parquet_files(cte_repart_dir)
    assert len(files) == 6
    for f in files:
        ids = pq.ParquetFile(f).read().column("id").to_pylist()
        assert ids == sorted(ids, reverse=True), f"file {f} not sorted descending: {ids[:10]}"

    # 2. Shared CTE with COALESCE(2) and no-op COALESCE(4) preserves exact partition counts.
    for coal_n, expected_files in [(1, 2), (2, 4), (4, 8)]:
        out_dir = tmp_path / f"cte_coal_{coal_n}"
        spark.sql(f"""
            WITH cte AS (
                SELECT /*+ COALESCE({coal_n}) */ id * 2 AS x
                FROM range(0, 300, 1, 4)
            )
            SELECT x FROM cte
            UNION ALL
            SELECT x + 1 AS x FROM cte
        """).write.mode("overwrite").parquet(str(out_dir))  # noqa: S608
        assert len(_parquet_files(out_dir)) == expected_files

    # 3. Shared CTE with no-op COALESCE(4) above GROUP BY preserves exact partition count (4 + 4 = 8).
    cte_agg_dir = tmp_path / "cte_agg_coal4"
    spark.sql("""
        WITH cte AS (
            SELECT /*+ COALESCE(4) */ id % 20 AS k, SUM(id) AS s
            FROM range(0, 400, 1, 4)
            GROUP BY id % 20
        )
        SELECT k, s FROM cte
        UNION ALL
        SELECT k + 100 AS k, s FROM cte
    """).write.mode("overwrite").parquet(str(cte_agg_dir))
    assert len(_parquet_files(cte_agg_dir)) == 8

    # 4. Shared CTE with hidden ORDER BY (sort column dropped inside CTE) preserves exact row order.
    hidden_rows = spark.sql("""
        WITH cte AS (
            SELECT id FROM (
                SELECT id, 300 - id AS ord
                FROM range(0, 300, 1, 4)
                ORDER BY ord
            )
        )
        SELECT id * 2 AS x FROM cte WHERE id >= 0
        UNION ALL
        SELECT id * 2 + 1 AS x FROM cte WHERE id >= 0
    """).collect()
    assert len(hidden_rows) == 600
    evens = [r.x for r in hidden_rows if r.x % 2 == 0]
    odds = [r.x for r in hidden_rows if r.x % 2 == 1]
    assert evens == [i * 2 for i in range(299, -1, -1)]
    assert odds == [i * 2 + 1 for i in range(299, -1, -1)]

    # 5. Shared CTE with column-alias list (`projection = None` and renamed fields) preserves
    #    ordering across cluster stages without schema mismatch.
    renamed_dir = tmp_path / "cte_renamed"
    spark.sql("""
        WITH cte(x, y) AS (
            SELECT id, 300 - id AS ord
            FROM range(0, 300, 1, 4)
            SORT BY ord
        )
        SELECT x, y FROM cte
        UNION ALL
        SELECT x + 1000 AS x, y FROM cte
    """).write.mode("overwrite").parquet(str(renamed_dir))
    renamed_files = _parquet_files(renamed_dir)
    assert len(renamed_files) >= 1
    total_renamed = 0
    for f in renamed_files:
        ys = pq.ParquetFile(f).read().column("y").to_pylist()
        assert ys == sorted(ys)
        total_renamed += len(ys)
    assert total_renamed == 600


def test_delta_and_iceberg_preserve_coalesce_and_hidden_sort(spark, tmp_path):
    # 1. Delta Lake: unpartitioned coalesce(2) + hidden sortWithinPartitions writes 2 sorted data files.
    delta_dir = tmp_path / "delta_coal2"
    (
        spark.range(0, 300, 1, 4)
        .coalesce(2)
        .selectExpr("id", "300 - id AS ord")
        .sortWithinPartitions("ord")
        .selectExpr("id * 2 AS x")
        .write.format("delta")
        .mode("overwrite")
        .save(str(delta_dir))
    )
    delta_files = _parquet_files(delta_dir)
    assert len(delta_files) == 2
    for f in delta_files:
        vals = pq.ParquetFile(f).read().column("x").to_pylist()
        assert vals == sorted(vals, reverse=True)

    # 2. Delta Lake: partitioned coalesce(2) + hidden sortWithinPartitions preserves intra-file order
    #    when the partition column is constant (so `DeltaWriterExec`'s partition `SortExec` is
    #    elided while `PreserveQueryOrder` retains the hidden user `SortExec`).
    delta_part_dir = tmp_path / "delta_part_coal2"
    (
        spark.range(0, 300, 1, 4)
        .coalesce(2)
        .selectExpr("id", "300 - id AS ord")
        .sortWithinPartitions("ord")
        .selectExpr("id * 2 AS x", "CAST(0 AS BIGINT) AS p")
        .write.format("delta")
        .partitionBy("p")
        .mode("overwrite")
        .save(str(delta_part_dir))
    )
    delta_part_files = _parquet_files(delta_part_dir)
    assert len(delta_part_files) == 2
    for f in delta_part_files:
        vals = pq.ParquetFile(f).read().column("x").to_pylist()
        assert vals == sorted(vals, reverse=True)

    # 3. Iceberg: coalesce(2) + hidden sortWithinPartitions writes 2 sorted data files,
    #    including on a partitioned Iceberg table (`IcebergPlanBuilder::add_repartition_node`).
    for partitioned in [False, True]:
        tbl_name = f"iceberg_coal2_{int(partitioned)}"
        iceberg_dir = tmp_path / tbl_name
        part_clause = "PARTITIONED BY (p)" if partitioned else ""
        spark.sql(
            f"CREATE TABLE {tbl_name} (x BIGINT, p BIGINT) USING iceberg {part_clause} "
            f"LOCATION '{escape_sql_string_literal(iceberg_dir.as_uri())}'"
        )
        try:
            (
                spark.range(0, 300, 1, 4)
                .coalesce(2)
                .selectExpr("id", "300 - id AS ord")
                .sortWithinPartitions("ord")
                .selectExpr("id * 2 AS x", "CAST(0 AS BIGINT) AS p")
                .write.insertInto(tbl_name)
            )
            data_files = _parquet_files(iceberg_dir / "data")
            assert len(data_files) == 2
            for f in data_files:
                vals = pq.ParquetFile(f).read().column("x").to_pylist()
                assert vals == sorted(vals, reverse=True)
        finally:
            spark.sql(f"DROP TABLE IF EXISTS {tbl_name}")

    # 4. Iceberg: unpartitioned table with hidden sortWithinPartitions (no coalesce/repartition)
    #    skips RoundRobinBatch(4) and preserves sorted files.
    tbl_swp = "iceberg_unpart_swp"
    iceberg_swp_dir = tmp_path / tbl_swp
    spark.sql(
        f"CREATE TABLE {tbl_swp} (x BIGINT, p BIGINT) USING iceberg "
        f"LOCATION '{escape_sql_string_literal(iceberg_swp_dir.as_uri())}'"
    )
    try:
        (
            spark.range(0, 300, 1, 2)
            .selectExpr("id", "300 - id AS ord")
            .sortWithinPartitions("ord")
            .selectExpr("id * 2 AS x", "CAST(0 AS BIGINT) AS p")
            .write.insertInto(tbl_swp)
        )
        swp_files = _parquet_files(iceberg_swp_dir / "data")
        assert len(swp_files) == 2
        for f in swp_files:
            vals = pq.ParquetFile(f).read().column("x").to_pylist()
            assert vals == sorted(vals, reverse=True)
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {tbl_swp}")


@pytest.mark.parametrize("fmt", ["csv", "json", "text", "arrow", "avro"])
def test_listing_formats_preserve_coalesce_and_hidden_sort(spark, tmp_path, fmt):
    out_dir = tmp_path / f"listing_coal2_{fmt}"
    if fmt == "text":
        df = (
            spark.range(0, 200, 1, 4)
            .coalesce(2)
            .selectExpr("id", "200 - id AS ord")
            .sortWithinPartitions("ord")
            .selectExpr("lpad(CAST(id AS STRING), 3, '0') AS value")
        )
        df.write.format("text").mode("overwrite").save(str(out_dir))
    else:
        df = (
            spark.range(0, 200, 1, 4)
            .coalesce(2)
            .selectExpr("id", "200 - id AS ord")
            .sortWithinPartitions("ord")
            .selectExpr("CAST(id * 2 AS INT) AS x")
        )
        writer = df.write.format(fmt).mode("overwrite")
        if fmt == "csv":
            writer = writer.option("header", "true")
        writer.save(str(out_dir))
    part_files = sorted(p for p in out_dir.iterdir() if p.is_file() and p.name.startswith("part-"))
    assert len(part_files) == 2
    total_rows = 0
    for pf in part_files:
        if fmt == "text":
            vals = pf.read_text(encoding="utf-8").splitlines()
        elif fmt == "csv":
            lines = pf.read_text(encoding="utf-8").splitlines()
            assert lines[0] == "x"
            vals = [int(line) for line in lines[1:]]
        elif fmt == "json":
            vals = [json.loads(line)["x"] for line in pf.read_text(encoding="utf-8").splitlines()]
        elif fmt == "arrow":
            with pa.ipc.open_file(pf) as reader:
                vals = reader.read_all().column("x").to_pylist()
        else:
            vals = [r.x for r in spark.read.format("avro").load(str(pf)).collect()]
        assert vals == sorted(vals, reverse=True)
        total_rows += len(vals)
    assert total_rows == 200
