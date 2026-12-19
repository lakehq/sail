# SPDX-License-Identifier: Apache-2.0

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F  # noqa: N812

from pysail.spark import SparkConnectServer

pytestmark = [
    pytest.mark.spark(skip_if_jvm=True, reason="exercises Sail unified query planner"),
]


def _start_spark_session(monkeypatch, planner_mode: str):
    monkeypatch.setenv("SAIL_PLANNER", planner_mode)
    server = SparkConnectServer()
    server.start(background=True)
    _, port = server.listening_address
    spark = SparkSession.builder.remote(f"sc://localhost:{port}").create()
    return server, spark


def test_unified_planner_parquet_scan_filter_project(monkeypatch, tmp_path, capsys):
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

    server, spark = _start_spark_session(monkeypatch, "unified")
    try:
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
    finally:
        spark.stop()
        server.stop()


def test_unified_planner_csv_and_json(monkeypatch, tmp_path):
    csv_path = tmp_path / "items.csv"
    csv_path.write_text("item_id,label\n1,alpha\n2,beta\n3,gamma\n", encoding="utf-8")

    json_path = tmp_path / "events.json"
    json_path.write_text(
        '{"k": 10, "v": "x"}\n{"k": 20, "v": "y"}\n{"k": 30, "v": null}\n',
        encoding="utf-8",
    )

    server, spark = _start_spark_session(monkeypatch, "unified")
    try:
        csv_df = (
            spark.read.option("header", "true")
            .csv(str(csv_path))
            .filter(F.col("item_id") != "2")
            .select(F.col("label"))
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
    finally:
        spark.stop()
        server.stop()
