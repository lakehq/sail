# SPDX-License-Identifier: Apache-2.0

"""Spark's hidden `_metadata` column of file sources.

The expectations were verified against Spark 4.3.0 (classic and Spark Connect).
The `_metadata` struct of Parquet files also has a trailing `row_index` field in Spark,
which Sail does not support, so the tests only compare the leading common fields.
"""

from __future__ import annotations

from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyspark.errors import AnalysisException
from pyspark.sql import Window
from pyspark.sql import functions as F  # noqa: N812
from pyspark.sql.types import LongType, StringType, TimestampType

from pysail.testing.spark.session import spark_connect_server, spark_session_factory

METADATA_FIELDS = [
    "file_path",
    "file_name",
    "file_size",
    "file_block_start",
    "file_block_length",
    "file_modification_time",
]
SPLIT_ROW_COUNT = 16_384
SPLIT_ROW_GROUP_SIZE = 512
SPLIT_PAYLOAD_SIZE = 512


@pytest.fixture
def two_files(tmp_path):
    """Two Parquet files `a.parquet` (ids 1, 2) and `b.parquet` (ids 3, 4) in one directory."""
    directory = tmp_path / "two files #1"
    directory.mkdir()
    for name, ids in [("a.parquet", [1, 2]), ("b.parquet", [3, 4])]:
        pq.write_table(pa.table({"id": ids, "v": [f"v{i}" for i in ids]}), directory / name)
    return directory


@pytest.fixture
def other_file(tmp_path):
    directory = tmp_path / "other"
    directory.mkdir()
    pq.write_table(pa.table({"id": [2, 3, 9], "w": ["x", "y", "z"]}), directory / "c.parquet")
    return directory


def file_names(dataframe, column="_metadata.file_name"):
    return sorted(row[0] for row in dataframe.select(column).collect())


def test_metadata_is_hidden(spark, two_files):
    df = spark.read.parquet(str(two_files))
    assert df.columns == ["id", "v"]
    assert df.select("*").columns == ["id", "v"]
    assert "_metadata" not in df.schema.names
    assert spark.read.parquet(str(two_files)).selectExpr("*").columns == ["id", "v"]


def test_metadata_struct_type(spark, two_files):
    df = spark.read.parquet(str(two_files)).select("_metadata")
    struct = df.schema["_metadata"].dataType
    assert [field.name for field in struct.fields][:6] == METADATA_FIELDS
    types = [field.dataType for field in struct.fields][:6]
    assert types == [StringType(), StringType(), LongType(), LongType(), LongType(), TimestampType()]
    assert not any(field.nullable for field in struct.fields[:6])


def test_metadata_values(spark, two_files):
    df = spark.read.parquet(str(two_files)).select("id", "_metadata.*")
    rows = {row.id: row for row in df.collect()}
    for ids, name in [((1, 2), "a.parquet"), ((3, 4), "b.parquet")]:
        path = two_files / name
        for i in ids:
            row = rows[i]
            # Spark formats local files as `file:/path` here, but as `file:///path` in `input_file_name()`.
            assert row.file_path == "file:/" + path.as_uri().removeprefix("file:///")
            assert row.file_name == name
            assert row.file_size == path.stat().st_size
            assert (row.file_block_start, row.file_block_length) == (0, path.stat().st_size)
            assert abs(row.file_modification_time.timestamp() - path.stat().st_mtime) < 1


def test_metadata_path_is_uri_encoded(spark, two_files):
    # The directory name has a space and a hash sign.
    row = spark.read.parquet(str(two_files)).select("_metadata.file_path", "_metadata.file_name").first()
    assert "two%20files%20%231" in row.file_path
    assert row.file_name in {"a.parquet", "b.parquet"}


def test_metadata_file_path_matches_input_file_name(spark, two_files):
    df = spark.read.parquet(str(two_files))
    rows = df.select("_metadata.file_path", F.input_file_name().alias("name")).collect()
    assert len(rows) == 4
    for row in rows:
        assert row.file_path.startswith("file:/")
        assert not row.file_path.startswith("file://")
        assert row.name == "file://" + row.file_path.removeprefix("file:")


def test_metadata_block_matches_input_file_block(spark, tmp_path):
    data_file = tmp_path / "split.parquet"
    payloads = [f"{index:08d}-{'x' * SPLIT_PAYLOAD_SIZE}" for index in range(SPLIT_ROW_COUNT)]
    pq.write_table(
        pa.table({"id": range(SPLIT_ROW_COUNT), "payload": payloads}),
        data_file,
        row_group_size=SPLIT_ROW_GROUP_SIZE,
        compression="NONE",
        use_dictionary=False,
    )
    df = spark.read.parquet(str(data_file)).select(
        "_metadata.file_block_start",
        "_metadata.file_block_length",
        "_metadata.file_size",
        F.input_file_block_start().alias("block_start"),
        F.input_file_block_length().alias("block_length"),
    )
    rows = df.groupBy(df.columns).count().collect()
    assert sum(row["count"] for row in rows) == SPLIT_ROW_COUNT
    for row in rows:
        assert row.file_block_start == row.block_start
        assert row.file_block_length == row.block_length
        assert row.file_size == data_file.stat().st_size


def test_data_column_named_metadata_wins(spark, tmp_path):
    directory = tmp_path / "data_metadata"
    directory.mkdir()
    pq.write_table(pa.table({"id": [1], "_metadata": [42]}), directory / "m.parquet")
    df = spark.read.parquet(str(directory))
    assert df.columns == ["id", "_metadata"]
    assert df.select("_metadata").collect()[0][0] == 42


def test_metadata_in_expressions(spark, two_files):
    rows = spark.sql(
        f"SELECT id FROM parquet.`{two_files}` "  # noqa: S608
        "WHERE _metadata.file_name = 'b.parquet' ORDER BY _metadata.file_size, id"
    ).collect()
    assert [row.id for row in rows] == [3, 4]
    df = spark.read.parquet(str(two_files))
    assert df.where(F.col("_metadata.file_name") == "a.parquet").count() == 2
    assert df.groupBy("_metadata.file_name").count().orderBy("file_name").collect()[0]["count"] == 2
    assert sorted(
        (row.id, row.name) for row in df.select("id", F.col("_metadata").getField("file_name").alias("name")).collect()
    ) == [(1, "a.parquet"), (2, "a.parquet"), (3, "b.parquet"), (4, "b.parquet")]


def test_metadata_column_api(spark, two_files):
    df = spark.read.parquet(str(two_files))
    rows = df.select("id", df.metadataColumn("_metadata")["file_name"].alias("name")).collect()
    assert sorted((row.id, row.name) for row in rows) == [
        (1, "a.parquet"),
        (2, "a.parquet"),
        (3, "b.parquet"),
        (4, "b.parquet"),
    ]


def test_metadata_through_sql_table_and_aliases(spark, two_files):
    table = "fm_table_alias"
    spark.sql(f"CREATE TABLE {table} USING parquet LOCATION '{two_files}'")
    try:
        for query in [
            f"SELECT _metadata.file_name FROM {table}",  # noqa: S608
            f"SELECT {table}._metadata.file_name FROM {table}",  # noqa: S608
            f"SELECT t._metadata.file_name FROM {table} t",  # noqa: S608
            f"SELECT t._metadata.file_name FROM {table} AS t",  # noqa: S608
            f"SELECT t._metadata.file_name FROM (SELECT * FROM {table}) t",  # noqa: S608
            f"SELECT _metadata.file_name FROM (SELECT id FROM {table}) t",  # noqa: S608
            f"SELECT t._metadata.file_name FROM {table} AS t(a, b)",  # noqa: S608
            f"SELECT _metadata.file_name FROM (SELECT * FROM {table} WHERE id > 0)",  # noqa: S608
        ]:
            assert [row[0] for row in spark.sql(query).collect()].count("a.parquet") == 2, query
        with pytest.raises(AnalysisException):
            spark.sql(f"SELECT t._metadata FROM (SELECT id, count(*) AS c FROM {table} GROUP BY id) t").collect()  # noqa: S608
    finally:
        spark.sql(f"DROP TABLE {table}")


# Operations that keep the hidden column, as in Spark 4.3.
KEPT = {
    "select": lambda df: df.select("id"),
    "select_star": lambda df: df.select("*"),
    "with_column": lambda df: df.withColumn("x", F.lit(1)),
    "with_columns_renamed": lambda df: df.withColumnsRenamed({"id": "k"}),
    "drop": lambda df: df.drop("v"),
    "filter": lambda df: df.filter("id > 1"),
    "order_by": lambda df: df.orderBy("id"),
    "limit": lambda df: df.limit(10),
    "repartition": lambda df: df.repartition(2),
    "window": lambda df: df.withColumn("r", F.row_number().over(Window.orderBy("id"))),
    "explode": lambda df: df.withColumn("e", F.explode(F.array(F.lit(1), F.lit(2)))),
    "to_df": lambda df: df.toDF("a", "b"),
    "distinct": lambda df: df.distinct(),
    "drop_duplicates": lambda df: df.dropDuplicates(["id"]),
    "alias": lambda df: df.alias("t"),
    "select_alias": lambda df: df.select("id").alias("t"),
    "to_df_alias_filter": lambda df: df.filter("id > 0").alias("t"),
}
# Operations that drop the hidden column.
DROPPED = {
    "group_by": lambda df: df.groupBy("id").count(),
    "union": lambda df: df.union(df),
    "union_by_name": lambda df: df.unionByName(df),
    "intersect": lambda df: df.intersect(df),
    "except_all": lambda df: df.exceptAll(df),
    "using_join": lambda df: df.join(df.select("id"), "id"),
    "map_in_pandas": lambda df: df.mapInPandas(lambda batches: batches, df.schema),
    "map_in_arrow": lambda df: df.mapInArrow(lambda batches: batches, df.schema),
}


@pytest.mark.parametrize("method", ["mapInPandas", "mapInArrow"])
def test_map_udfs_over_file_source(spark, two_files, method):
    df = spark.read.parquet(str(two_files))
    mapped = getattr(df, method)(lambda batches: batches, df.schema)
    assert mapped.columns == ["id", "v"]
    assert sorted(row.id for row in mapped.collect()) == [1, 2, 3, 4]


@pytest.mark.parametrize("operation", KEPT)
def test_metadata_is_kept(spark, two_files, operation):
    df = KEPT[operation](spark.read.parquet(str(two_files)))
    assert "_metadata" not in df.columns
    names = file_names(df)
    assert set(names) == {"a.parquet", "b.parquet"} or operation in {"filter", "limit"}
    assert names, operation


@pytest.mark.parametrize("operation", DROPPED)
def test_metadata_is_dropped(spark, two_files, operation):
    df = DROPPED[operation](spark.read.parquet(str(two_files)))
    with pytest.raises(AnalysisException):
        df.select("_metadata.file_name").collect()


def test_metadata_is_dropped_by_views_and_ctes(spark, two_files):
    spark.read.parquet(str(two_files)).createOrReplaceTempView("fm_view")
    try:
        with pytest.raises(AnalysisException):
            spark.sql("SELECT _metadata.file_name FROM fm_view").collect()
    finally:
        spark.catalog.dropTempView("fm_view")
    with pytest.raises(AnalysisException):
        spark.sql(f"WITH c AS (SELECT * FROM parquet.`{two_files}`) SELECT _metadata.file_name FROM c").collect()  # noqa: S608
    with pytest.raises(AnalysisException):
        spark.sql(
            f"SELECT _metadata.file_name FROM (SELECT * FROM parquet.`{two_files}` UNION ALL "  # noqa: S608
            f"SELECT * FROM parquet.`{two_files}`)"
        ).collect()


def test_metadata_from_both_sides_of_a_join(spark, two_files, other_file):
    left = spark.read.parquet(str(two_files)).alias("l")
    right = spark.read.parquet(str(other_file)).alias("r")
    joined = left.join(right, F.col("l.id") == F.col("r.id"))
    rows = joined.select("l.id", "l._metadata.file_name", "r._metadata.file_name").collect()
    assert sorted((row[0], row[1], row[2]) for row in rows) == [
        (2, "a.parquet", "c.parquet"),
        (3, "b.parquet", "c.parquet"),
    ]
    with pytest.raises(AnalysisException, match=r"AMBIGUOUS_REFERENCE|ambiguous"):
        joined.select("_metadata.file_name").collect()
    crossed = left.crossJoin(right)
    assert crossed.select("l._metadata.file_name", "r._metadata.file_name").count() == 12
    with pytest.raises(AnalysisException, match=r"AMBIGUOUS_REFERENCE|ambiguous"):
        crossed.select("_metadata").collect()
    # Plan IDs of the DataFrames disambiguate as well.
    left = spark.read.parquet(str(two_files))
    right = spark.read.parquet(str(other_file))
    rows = left.join(right, left["id"] == right["id"]).select(left["_metadata.file_name"], right["_metadata.file_name"])
    assert sorted(tuple(row) for row in rows.collect()) == [("a.parquet", "c.parquet"), ("b.parquet", "c.parquet")]


def test_metadata_of_outer_join_is_null_for_unmatched_rows(spark, two_files, other_file):
    left = spark.read.parquet(str(two_files)).alias("l")
    right = spark.read.parquet(str(other_file)).alias("r")
    rows = left.join(right, F.col("l.id") == F.col("r.id"), "left").select("l.id", "r._metadata.file_name").collect()
    assert sorted((row[0], row[1]) for row in rows) == [(1, None), (2, "c.parquet"), (3, "c.parquet"), (4, None)]


def test_metadata_of_semi_and_anti_joins_is_from_the_left(spark, two_files, other_file):
    left = spark.read.parquet(str(two_files)).alias("l")
    right = spark.read.parquet(str(other_file)).alias("r")
    for how, ids in [("left_semi", [2, 3]), ("left_anti", [1, 4])]:
        joined = left.join(right, F.col("l.id") == F.col("r.id"), how)
        assert sorted(row[0] for row in joined.select("l.id").collect()) == ids
        assert len(joined.select("l._metadata.file_name").collect()) == len(ids)
        with pytest.raises(AnalysisException):
            joined.select("r._metadata.file_name").collect()


def test_metadata_is_dropped_by_natural_and_using_joins(spark, two_files, other_file):
    spark.read.parquet(str(two_files)).createOrReplaceTempView("fm_l")
    spark.read.parquet(str(other_file)).createOrReplaceTempView("fm_r")
    try:
        with pytest.raises(AnalysisException):
            spark.sql(
                f"SELECT _metadata.file_name FROM parquet.`{two_files}` a JOIN parquet.`{other_file}` b USING (id)"  # noqa: S608
            ).collect()
        with pytest.raises(AnalysisException):
            spark.sql(
                f"SELECT _metadata.file_name FROM parquet.`{two_files}` a NATURAL JOIN parquet.`{other_file}` b"  # noqa: S608
            ).collect()
    finally:
        spark.catalog.dropTempView("fm_l")
        spark.catalog.dropTempView("fm_r")


def test_sql_join_with_metadata_from_both_sides(spark, two_files, other_file):
    rows = spark.sql(
        "SELECT a.id, a._metadata.file_name AS l, b._metadata.file_name AS r "  # noqa: S608
        f"FROM parquet.`{two_files}` a JOIN parquet.`{other_file}` b ON a.id = b.id ORDER BY a.id"
    ).collect()
    assert [tuple(row) for row in rows] == [(2, "a.parquet", "c.parquet"), (3, "b.parquet", "c.parquet")]
    with pytest.raises(AnalysisException, match=r"AMBIGUOUS_REFERENCE|ambiguous"):
        spark.sql(
            f"SELECT _metadata.file_name FROM parquet.`{two_files}` a JOIN parquet.`{other_file}` b ON a.id = b.id"  # noqa: S608
        ).collect()


def test_metadata_with_input_file_functions(spark, two_files):
    df = spark.read.parquet(str(two_files))
    rows = df.select(
        "id", "_metadata.file_name", F.input_file_name().alias("ifn"), F.input_file_block_start().alias("s")
    ).collect()
    assert len(rows) == 4
    for row in rows:
        assert row.ifn.endswith("/" + row.file_name)
        assert row.s == 0


def test_metadata_in_json_csv_and_text_sources(spark, tmp_path):
    json_dir = tmp_path / "json"
    json_dir.mkdir()
    (json_dir / "j.json").write_text('{"id": 1}\n{"id": 2}\n', encoding="utf-8")
    csv_dir = tmp_path / "csv"
    csv_dir.mkdir()
    (csv_dir / "c.csv").write_text("id\n1\n2\n", encoding="utf-8")
    text_dir = tmp_path / "text"
    text_dir.mkdir()
    (text_dir / "t.txt").write_text("a\nb\n", encoding="utf-8")
    assert file_names(spark.read.json(str(json_dir))) == ["j.json", "j.json"]
    assert file_names(spark.read.option("header", "true").csv(str(csv_dir))) == ["c.csv", "c.csv"]
    assert file_names(spark.read.text(str(text_dir))) == ["t.txt", "t.txt"]


def test_non_file_sources_have_no_metadata(spark):
    with pytest.raises(AnalysisException):
        spark.range(3).select("_metadata").collect()
    with pytest.raises(AnalysisException):
        spark.createDataFrame([(1,)], ["a"]).select("_metadata").collect()


@pytest.mark.spark(skip_if_jvm=True, reason="Tests the Sail query plan")
def test_unreferenced_metadata_is_not_computed(spark, two_files):
    spark.read.parquet(str(two_files)).createOrReplaceTempView("fm_plan")
    try:
        plan = spark.sql("EXPLAIN EXTENDED SELECT id FROM fm_plan WHERE id > 1 ORDER BY id LIMIT 3").collect()[0][0]
        assert "file_metadata" not in plan
        plan = spark.sql(
            f"EXPLAIN EXTENDED SELECT id FROM parquet.`{two_files}` WHERE _metadata.file_name = 'a.parquet'"  # noqa: S608
        ).collect()[0][0]
        assert "file_metadata" in plan
    finally:
        spark.catalog.dropTempView("fm_plan")


@pytest.mark.spark(skip_if_jvm=True, reason="Sail local-cluster mode")
def test_metadata_in_local_cluster_mode(two_files, other_file):
    with (
        spark_connect_server(envs={"SAIL_MODE": "local-cluster"}) as server,
        spark_session_factory(server.remote) as sessions,
    ):
        spark = sessions.create()
        df = spark.read.parquet(str(two_files))
        rows = df.select("id", "_metadata.file_name", "_metadata.file_size").orderBy("id").collect()
        assert [(row.id, row.file_name) for row in rows] == [
            (1, "a.parquet"),
            (2, "a.parquet"),
            (3, "b.parquet"),
            (4, "b.parquet"),
        ]
        assert all(row.file_size == (Path(two_files) / row.file_name).stat().st_size for row in rows)
        joined = df.alias("l").join(spark.read.parquet(str(other_file)).alias("r"), F.col("l.id") == F.col("r.id"))
        rows = joined.select("l.id", "l._metadata.file_name", "r._metadata.file_name").collect()
        assert sorted(tuple(row) for row in rows) == [(2, "a.parquet", "c.parquet"), (3, "b.parquet", "c.parquet")]
        assert sorted(row[0] for row in df.repartition(3).select("_metadata.file_name").collect()) == [
            "a.parquet",
            "a.parquet",
            "b.parquet",
            "b.parquet",
        ]
