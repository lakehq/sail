# SPDX-License-Identifier: Apache-2.0

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyspark.sql import functions as F  # noqa: N812

from pysail.testing.spark.session import spark_connect_server

pytestmark = [
    pytest.mark.spark(skip_if_jvm=True, reason="exercises Sail unified query planner"),
]


@pytest.fixture(scope="module")
def remote():
    with spark_connect_server(envs={"SAIL_PLANNER": "unified"}) as server:
        yield server.remote


def test_unified_planner_parquet_scan_filter_project(spark, tmp_path, capsys):
    parquet_path = tmp_path / "people.parquet"
    table = pa.table(
        {
            "id": pa.array([1, 2, 3, 4, None], type=pa.int64()),
            "name": pa.array(["Alice", "bob", None, "Charlie", "Dave"], type=pa.string()),
            "score": pa.array([-10, 20, 30, None, 50], type=pa.int64()),
            "active": pa.array([True, False, True, None, True], type=pa.bool_()),
        }
    )
    pq.write_table(table, parquet_path)
    path_str = str(parquet_path)

    df = (
        spark.read.parquet(path_str)
        .filter((F.col("id").isNotNull()) & (F.col("id") >= 2))
        .select(
            F.col("id").alias("person_id"),
            F.upper(F.coalesce(F.col("name"), F.lit("unknown"))).alias("upper_name"),
            F.abs(F.coalesce(F.col("score"), F.lit(0))).alias("abs_score"),
        )
    )
    schema_names = [field.name for field in df.schema.fields]
    assert schema_names == ["person_id", "upper_name", "abs_score"]

    rows = sorted(
        [(r.person_id, r.upper_name, r.abs_score) for r in df.collect()],
        key=lambda item: item[0],
    )
    assert rows == [
        (2, "BOB", 20),
        (3, "UNKNOWN", 30),
        (4, "CHARLIE", 0),
    ]

    # SQL scan + nullable 3-valued logic filter + projection.
    sql_df = spark.sql(
        f"""
        SELECT id, lower(name) AS lname, length(name) AS nlen
        FROM parquet.`{path_str}`
        WHERE active IS TRUE AND score BETWEEN -20 AND 40
        """  # noqa: S608
    )
    sql_rows = sorted(
        [(r.id, r.lname, r.nlen) for r in sql_df.collect()],
        key=lambda item: item[0],
    )
    assert sql_rows == [
        (1, "alice", 5),
        (3, None, None),
    ]

    # AnalyzePlan::Explain runs through the unified planner without executing the query.
    sql_df.explain(extended=True)
    explain_out = capsys.readouterr().out
    assert "Analyzed Unified Plan" in explain_out
    assert "Optimized Physical Unified Plan" in explain_out
    assert "Scan[" in explain_out

    # Unresolved column raises an analysis error.
    with pytest.raises(Exception, match="unresolved column"):
        spark.sql(f"SELECT missing_col FROM parquet.`{path_str}`").collect()  # noqa: S608


def test_unified_planner_csv_and_json(spark, tmp_path):
    csv_path = tmp_path / "items.csv"
    csv_path.write_text("item_id,label\n1,alpha\n2,beta\n3,gamma\n", encoding="utf-8")

    json_path = tmp_path / "events.json"
    json_path.write_text(
        '{"k": 10, "v": "x"}\n{"k": 20, "v": "y"}\n{"k": 30, "v": null}\n',
        encoding="utf-8",
    )

    csv_df = (
        spark.read.option("header", "true").csv(str(csv_path)).filter(F.col("item_id") != "2").select(F.col("label"))
    )
    assert sorted(r.label for r in csv_df.collect()) == ["alpha", "gamma"]

    json_df = (
        spark.read.json(str(json_path))
        .filter(F.col("k") >= 20)
        .select(F.col("k"), F.coalesce(F.col("v"), F.lit("none")).alias("val"))
    )
    assert sorted((r.k, r.val) for r in json_df.collect()) == [
        (20, "y"),
        (30, "none"),
    ]


def test_unified_planner_udf_isolation_and_snapshot_consistency(remote):
    from pyspark.sql import SparkSession
    from pyspark.sql.types import LongType, StringType

    session_a = SparkSession.builder.remote(remote).create()
    session_b = SparkSession.builder.remote(remote).create()
    try:
        # Two sessions register the same UDF name with different implementations.
        session_a.udf.register("shared_name_udf", lambda x: x + 10, LongType())
        session_b.udf.register("shared_name_udf", lambda x: x + 100, LongType())

        res_a = session_a.sql("SELECT shared_name_udf(CAST(5 AS BIGINT)) AS v").collect()[0].v
        res_b = session_b.sql("SELECT shared_name_udf(CAST(5 AS BIGINT)) AS v").collect()[0].v
        assert res_a == 15
        assert res_b == 105

        # Re-registering in session A must not affect session B.
        session_a.udf.register("shared_name_udf", lambda x: x + 500, LongType())
        assert session_a.sql("SELECT shared_name_udf(CAST(5 AS BIGINT)) AS v").collect()[0].v == 505
        assert session_b.sql("SELECT shared_name_udf(CAST(5 AS BIGINT)) AS v").collect()[0].v == 105

        # Two inline UDFs with identical display names and different implementations.
        udf_one = F.udf(lambda s: f"one:{s}", StringType())
        udf_two = F.udf(lambda s: f"two:{s}", StringType())
        df = session_a.range(1).select(
            udf_one(F.lit("x")).alias("a"),
            udf_two(F.lit("x")).alias("b"),
        )
        row = df.collect()[0]
        assert (row.a, row.b) == ("one:x", "two:x")

        # Statement timestamp snapshot is consistent across top-level query, subquery, and view.
        session_a.sql("CREATE OR REPLACE TEMP VIEW ts_view AS SELECT current_timestamp() AS view_ts")
        ts_row = session_a.sql(
            """
            SELECT
                current_timestamp() AS main_ts,
                (SELECT current_timestamp()) AS subq_ts,
                (SELECT view_ts FROM ts_view) AS view_ts
            """
        ).collect()[0]
        assert ts_row.main_ts == ts_row.subq_ts == ts_row.view_ts
    finally:
        session_a.stop()
        session_b.stop()


def test_unified_planner_nested_views_inline_udfs_and_global_temp_view(remote):
    from pyspark.sql import SparkSession
    from pyspark.sql.types import LongType, StringType, StructField, StructType

    session_a = SparkSession.builder.remote(remote).create()
    session_b = SparkSession.builder.remote(remote).create()
    try:
        # Join nested temporary views with conflicting local IDs, explicit schemas, local data,
        # and inline UDFs sharing the same display name.
        schema_a = StructType([StructField("id", LongType(), False), StructField("val", StringType(), True)])
        schema_b = StructType([StructField("id", LongType(), False), StructField("val", StringType(), True)])

        def make_tagger(prefix):
            def tag(v):
                return f"{prefix}:{v}"

            return F.udf(tag, StringType())

        tag_left = make_tagger("L")
        tag_right = make_tagger("R")

        session_a.createDataFrame([(1, "alpha"), (2, "beta")], schema=schema_a).select(
            F.col("id"),
            tag_left(F.col("val")).alias("tagged"),
        ).createOrReplaceTempView("nested_view_left")
        session_a.createDataFrame([(1, "one"), (2, "two")], schema=schema_b).select(
            F.col("id"),
            tag_right(F.col("val")).alias("tagged"),
        ).createOrReplaceTempView("nested_view_right")
        session_a.sql(
            """
            CREATE OR REPLACE TEMP VIEW nested_view_join AS
            SELECT l.id, l.tagged AS left_tag, r.tagged AS right_tag
            FROM nested_view_left l
            JOIN nested_view_right r ON l.id = r.id
            """
        )

        rows = sorted(
            [(r.id, r.left_tag, r.right_tag) for r in session_a.sql("SELECT * FROM nested_view_join").collect()],
            key=lambda item: item[0],
        )
        assert rows == [(1, "L:alpha", "R:one"), (2, "L:beta", "R:two")]

        # Global temporary view created in session A is readable from session B.
        session_a.createDataFrame([(10, "shared"), (20, "global")], schema=schema_a).createOrReplaceGlobalTempView(
            "shared_global_items"
        )
        global_rows = sorted(
            [
                (r.id, r.val)
                for r in session_b.sql("SELECT id, val FROM global_temp.shared_global_items WHERE id > 10").collect()
            ],
            key=lambda item: item[0],
        )
        assert global_rows == [(20, "global")]
    finally:
        session_a.stop()
        session_b.stop()


def test_unified_planner_namespace_policy_and_public_discovery(remote):
    from pyspark.sql import SparkSession
    from pyspark.sql.types import LongType

    session = SparkSession.builder.remote(remote).create()
    try:
        # User-defined `count` shadows bare `count(...)`, while `system.builtin.count(...)`
        # and `builtin.count(...)` bypass user shadowing and resolve the built-in aggregate.
        session.udf.register("count", lambda x: x + 999, LongType())
        row = session.sql(
            """
            SELECT
                count(CAST(1 AS BIGINT)) AS user_count,
                (SELECT system.builtin.count(id) FROM range(3)) AS sys_count,
                (SELECT builtin.count(id) FROM range(4)) AS builtin_count
            """
        ).collect()[0]
        assert (row.user_count, row.sys_count, row.builtin_count) == (1000, 3, 4)

        # Public function discovery reflects authoritative Rust registration (including table
        # functions like `range`) and omits internal helpers.
        fn_names = {r.function.lower() for r in session.sql("SHOW FUNCTIONS").collect()}
        assert "abs" in fn_names
        assert "count" in fn_names
        assert "range" in fn_names
        assert "spark_cast_to_udt" not in fn_names
    finally:
        session.stop()


def test_unified_planner_pivot_max_values_and_shared_subquery(remote):
    from pyspark.sql import SparkSession

    session = SparkSession.builder.remote(remote).create()
    try:
        # Pivot cardinality at and above `spark.sql.pivotMaxValues`.
        session.conf.set("spark.sql.pivotMaxValues", "2")
        df_at_limit = session.createDataFrame([(1, "a", 10), (1, "b", 20), (2, "a", 30)], ["g", "p", "v"])
        rows = sorted(
            [(r.g, r.a, r.b) for r in df_at_limit.groupBy("g").pivot("p").sum("v").collect()],
            key=lambda item: item[0],
        )
        assert rows == [(1, 10, 20), (2, 30, None)]

        df_over_limit = session.createDataFrame(
            [(1, "a", 10), (1, "b", 20), (1, "c", 30)],
            ["g", "p", "v"],
        )
        with pytest.raises(Exception, match=r"spark\.sql\.pivotMaxValues"):
            df_over_limit.groupBy("g").pivot("p").sum("v").collect()

        # Shared subquery referenced from multiple expressions in the same projection.
        subq_row = session.sql(
            """
            SELECT
                (SELECT max(id) FROM range(5)) + (SELECT max(id) FROM range(5)) AS doubled_max,
                (SELECT count(*) FROM range(5)) AS cnt
            """
        ).collect()[0]
        assert (subq_row.doubled_max, subq_row.cnt) == (8, 5)
    finally:
        session.stop()


def test_unified_planner_udtf_plan_time_evaluation_safety(remote, tmp_path):
    from pyspark.sql import SparkSession
    from pyspark.sql.functions import lit, udtf
    from pyspark.sql.types import IntegerType, StructType
    from pyspark.sql.udtf import AnalyzeArgument, AnalyzeResult

    counter_file = tmp_path / "udf_invocations.txt"
    counter_path = str(counter_file)

    def read_count() -> int:
        if not counter_file.exists():
            return 0
        return len(counter_file.read_text(encoding="utf-8").splitlines())

    def reset_count() -> None:
        if counter_file.exists():
            counter_file.unlink()

    def make_counting_udf():
        def count_call(x: int) -> int:
            with open(counter_path, "a", encoding="utf-8") as fh:
                fh.write("1\n")
            return x + 1

        return count_call

    session = SparkSession.builder.remote(remote).create()
    try:
        session.udf.register("udtf_probe_counter", make_counting_udf(), IntegerType())
        inline_counter = F.udf(make_counting_udf(), IntegerType())

        class TypedUdtf:
            def eval(self, v: int):
                yield (v,)

        class AnalyzedUdtf:
            @staticmethod
            def analyze(arg: AnalyzeArgument) -> AnalyzeResult:
                return AnalyzeResult(StructType().add("out_v", arg.dataType))

            def eval(self, v: int):
                yield (v,)

        # Registered UDTFs: one with explicit returnType and one using analyze().
        session.udtf.register("reg_typed_udtf", udtf(TypedUdtf, returnType="out_v: int"))
        session.udtf.register("reg_analyzed_udtf", udtf(AnalyzedUdtf))

        # Inline UDTFs: one with explicit returnType and one using analyze().
        inline_typed_udtf = udtf(TypedUdtf, returnType="out_v: int")
        inline_analyzed_udtf = udtf(AnalyzedUdtf)

        # Registered UDTF with declared returnType: analysis and EXPLAIN must not invoke UDF.
        reset_count()
        df_reg_typed = session.sql("SELECT * FROM reg_typed_udtf(udtf_probe_counter(5))")
        assert [f.name for f in df_reg_typed.schema.fields] == ["out_v"]
        df_reg_typed.explain(extended=True)
        assert read_count() == 0
        assert [(r.out_v,) for r in df_reg_typed.collect()] == [(6,)]
        assert read_count() >= 1

        # Registered UDTF with analyze(): analysis and EXPLAIN must not invoke UDF.
        reset_count()
        df_reg_analyzed = session.sql("SELECT * FROM reg_analyzed_udtf(udtf_probe_counter(7))")
        assert [f.name for f in df_reg_analyzed.schema.fields] == ["out_v"]
        df_reg_analyzed.explain(extended=True)
        assert read_count() == 0
        assert [(r.out_v,) for r in df_reg_analyzed.collect()] == [(8,)]
        assert read_count() >= 1

        # Inline UDTF with declared returnType: analysis and EXPLAIN must not invoke UDF.
        reset_count()
        df_inline_typed = inline_typed_udtf(inline_counter(lit(9)))
        assert [f.name for f in df_inline_typed.schema.fields] == ["out_v"]
        df_inline_typed.explain(extended=True)
        assert read_count() == 0
        assert [(r.out_v,) for r in df_inline_typed.collect()] == [(10,)]
        assert read_count() >= 1

        # Inline UDTF with analyze(): analysis and EXPLAIN must not invoke UDF.
        reset_count()
        df_inline_analyzed = inline_analyzed_udtf(inline_counter(lit(11)))
        assert [f.name for f in df_inline_analyzed.schema.fields] == ["out_v"]
        df_inline_analyzed.explain(extended=True)
        assert read_count() == 0
        assert [(r.out_v,) for r in df_inline_analyzed.collect()] == [(12,)]
        assert read_count() >= 1
    finally:
        session.stop()


def test_unified_planner_delta_merge_schema_evolution_and_defaults(remote, tmp_path):
    from pyspark.sql import SparkSession

    delta_dir = tmp_path / "delta_merge_target"
    session = SparkSession.builder.remote(remote).create()
    try:
        session.sql(
            f"""
            CREATE TABLE delta_evo_target (
                id INT,
                v INT,
                tag STRING DEFAULT 'def_tag',
                doubled INT GENERATED ALWAYS AS (v * 2)
            )
            USING DELTA
            LOCATION '{delta_dir}'
            TBLPROPERTIES ('delta.feature.allowColumnDefaults' = 'supported')
            """
        )
        session.sql("INSERT INTO delta_evo_target (id, v) VALUES (1, 10), (2, 20)")

        # Multi-column schema-evolving MERGE adding three new columns in one operation.
        session.sql(
            """
            MERGE WITH SCHEMA EVOLUTION INTO delta_evo_target AS t
            USING (
                SELECT 1 AS id, 15 AS v, 'a' AS extra_a, 100 AS extra_b, true AS extra_c
                UNION ALL
                SELECT 3 AS id, 30 AS v, 'c' AS extra_a, 300 AS extra_b, false AS extra_c
            ) AS s
            ON t.id = s.id
            WHEN MATCHED THEN UPDATE SET
                t.v = s.v,
                t.extra_a = s.extra_a,
                t.extra_b = s.extra_b,
                t.extra_c = s.extra_c
            WHEN NOT MATCHED THEN INSERT (id, v, extra_a, extra_b, extra_c)
                VALUES (s.id, s.v, s.extra_a, s.extra_b, s.extra_c)
            """
        )

        rows = sorted(
            [
                (r.id, r.v, r.tag, r.doubled, r.extra_a, r.extra_b, r.extra_c)
                for r in session.sql(
                    "SELECT id, v, tag, doubled, extra_a, extra_b, extra_c FROM delta_evo_target"
                ).collect()
            ],
            key=lambda item: item[0],
        )
        assert rows == [
            (1, 15, "def_tag", 30, "a", 100, True),
            (2, 20, "def_tag", 40, None, None, None),
            (3, 30, "def_tag", 60, "c", 300, False),
        ]

        # Invalid target-only column reference in NOT MATCHED BY TARGET INSERT must fail cleanly.
        with pytest.raises(Exception, match=r"unresolved column|cannot be resolved|not found"):
            session.sql(
                """
                MERGE INTO delta_evo_target AS t
                USING (SELECT 4 AS id, 40 AS v) AS s
                ON t.id = s.id
                WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.id, t.v)
                """
            ).collect()
    finally:
        session.stop()


def test_unified_planner_local_cluster_commands_udfs_and_failure_isolation(tmp_path):
    from concurrent.futures import ThreadPoolExecutor

    from pyspark.sql import SparkSession
    from pyspark.sql.types import LongType

    out_dir = tmp_path / "cluster_parquet"
    with spark_connect_server(envs={"SAIL_PLANNER": "unified", "SAIL_MODE": "local-cluster"}) as server:
        session = SparkSession.builder.remote(server.remote).create()
        try:
            # Driver-only commands.
            session.sql("SET spark.sql.ansi.enabled = true")
            session.range(1, 6).createOrReplaceTempView("cluster_nums")
            table_names = {r.tableName for r in session.sql("SHOW TABLES").collect()}
            assert "cluster_nums" in table_names

            # Worker write and read with dynamic registered and inline Python UDFs.
            session.udf.register("cluster_add", lambda x: x + 100, LongType())
            inline_mul = F.udf(lambda x: x * 2, LongType())
            session.sql("SELECT id, cluster_add(id) AS added FROM cluster_nums").select(
                F.col("id"),
                F.col("added"),
                inline_mul(F.col("id")).alias("doubled"),
            ).write.mode("overwrite").parquet(str(out_dir))

            rows = sorted(
                [(r.id, r.added, r.doubled) for r in session.read.parquet(str(out_dir)).collect()],
                key=lambda item: item[0],
            )
            assert rows == [(i, i + 100, i * 2) for i in range(1, 6)]

            # Failed commands fail explicitly and leave the session clean for subsequent work.
            with pytest.raises(Exception, match=r"unresolved column"):
                session.sql("SELECT nonexistent_col FROM cluster_nums").collect()
            with pytest.raises(Exception, match=r"(?i)divi.*by zero|DIVIDE_BY_ZERO"):
                session.sql("SELECT 1 / 0").collect()
            assert session.sql("SELECT sum(id) AS s FROM cluster_nums").collect()[0].s == 15
        finally:
            session.stop()

        # Repeated concurrent sessions against the same local-cluster unified server.
        def run_session_worker(offset: int) -> int:
            s = SparkSession.builder.remote(server.remote).create()
            try:
                s.udf.register("worker_fn", lambda x, k=offset: x + k, LongType())
                return s.sql("SELECT worker_fn(CAST(10 AS BIGINT)) AS v").collect()[0].v
            finally:
                s.stop()

        with ThreadPoolExecutor(max_workers=3) as pool:
            results = list(pool.map(run_session_worker, [1, 20, 300]))
        assert results == [11, 30, 310]


def test_unified_planner_rollback_to_legacy_and_streaming(remote, monkeypatch):
    from pyspark.sql import SparkSession

    # Unified streaming query lifecycle.
    u_session = SparkSession.builder.remote(remote).create()
    try:
        q = u_session.readStream.format("rate").load().writeStream.format("console").queryName("u-stream-1").start()
        try:
            assert q.isActive
            q.explain()
            q.processAllAvailable()
        finally:
            q.stop()
        assert not q.isActive
        unified_val = u_session.sql("SELECT sum(id) AS s FROM range(10)").collect()[0].s
    finally:
        u_session.stop()

    # Rollback to explicit legacy planner for subsequent operations produces identical results.
    with spark_connect_server(envs={"SAIL_PLANNER": "legacy"}) as legacy_server:
        l_session = SparkSession.builder.remote(legacy_server.remote).create()
        try:
            legacy_val = l_session.sql("SELECT sum(id) AS s FROM range(10)").collect()[0].s
            assert legacy_val == unified_val == 45
        finally:
            l_session.stop()

    # Default planner with no SAIL_PLANNER override remains legacy.
    monkeypatch.delenv("SAIL_PLANNER", raising=False)
    with spark_connect_server() as default_server:
        d_session = SparkSession.builder.remote(default_server.remote).create()
        try:
            explain_df = d_session.sql("EXPLAIN EXTENDED SELECT 1")
            plan_text = "\n".join(str(r[0]) for r in explain_df.collect())
            assert "Analyzed Unified Plan" not in plan_text
        finally:
            d_session.stop()
