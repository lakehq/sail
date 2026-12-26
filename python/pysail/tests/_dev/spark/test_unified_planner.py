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
