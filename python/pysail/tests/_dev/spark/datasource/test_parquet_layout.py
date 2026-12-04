# SPDX-License-Identifier: Apache-2.0

import datetime
import decimal
import math
import os
import re

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyarrow import ipc
from pyspark.sql import Row
from pyspark.sql import functions as F  # noqa: N812

from pysail.testing.spark.utils.common import is_jvm_spark

_CLUSTER = os.environ.get("SAIL_MODE") in ("local-cluster", "kubernetes-cluster")

_UUID = r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}"
# A file in a partition directory has a dot before its counter, as it has for Spark.
_PART_FILE_RE = re.compile(
    rf"^part-(?P<partition>\d{{5,}})-(?P<uuid>{_UUID})[-.]c(?P<counter>\d{{3}})(?:\.[a-z0-9]+)?\.parquet$"
)


def data_files(path):
    """Returns the data files under the path, relative to the path."""
    return sorted(p.relative_to(path) for p in path.rglob("*") if p.is_file() and not p.name.startswith(("_", ".")))


def sorting_columns(pf, *, include_nulls=False):
    cols = pf.metadata.row_group(0).sorting_columns or ()
    if include_nulls:
        return [(sc.column_index, sc.descending, sc.nulls_first) for sc in cols]
    return [(sc.column_index, sc.descending) for sc in cols]


def write_ids(path):
    ids = set()
    for file in data_files(path):
        m = _PART_FILE_RE.match(file.name)
        assert m is not None, file
        ids.add(m.group("uuid"))
    return ids


def assert_success_marker(path):
    marker = path / "_SUCCESS"
    assert marker.is_file()
    assert marker.stat().st_size == 0
    assert [p for p in path.rglob("_SUCCESS") if p != marker] == []


def test_parquet_write_file_names(spark, tmp_path):
    path = tmp_path / "names"
    spark.range(0, 100, 1, 4).repartition(4).write.parquet(str(path))
    files = data_files(path)
    partitions = sorted(_PART_FILE_RE.match(f.name).group("partition") for f in files)
    assert partitions == ["00000", "00001", "00002", "00003"]
    assert {_PART_FILE_RE.match(f.name).group("counter") for f in files} == {"000"}
    assert len(write_ids(path)) == 1
    assert_success_marker(path)
    assert spark.read.parquet(str(path)).count() == 100


def test_parquet_write_single_partition(spark, tmp_path):
    path = tmp_path / "single"
    spark.range(0, 100, 1, 4).coalesce(1).write.parquet(str(path))
    assert len(data_files(path)) == 1
    assert_success_marker(path)


def test_parquet_append_adds_files_of_another_write(spark, tmp_path):
    path = tmp_path / "append"
    spark.range(0, 10, 1, 2).repartition(2).write.parquet(str(path))
    before = {f: (path / f).read_bytes() for f in data_files(path)}
    (first,) = write_ids(path)

    spark.range(10, 20, 1, 2).repartition(2).write.mode("append").parquet(str(path))
    after = data_files(path)
    assert len(after) == 4
    assert len(write_ids(path)) == 2
    assert first in write_ids(path)
    for file, content in before.items():
        assert (path / file).read_bytes() == content
    assert_success_marker(path)
    assert sorted(r.id for r in spark.read.parquet(str(path)).collect()) == list(range(20))


def test_parquet_overwrite_leaves_only_the_new_write(spark, tmp_path):
    path = tmp_path / "overwrite"
    spark.range(0, 10, 1, 2).repartition(2).write.parquet(str(path))
    (first,) = write_ids(path)
    spark.range(0, 3).write.mode("append").json(str(path))
    (path / "stray.txt").write_text("stray")
    (path / ".hidden").write_text("hidden")
    (path / "nested").mkdir()
    (path / "nested" / "old.parquet").write_bytes(b"old")

    spark.range(10, 20, 1, 2).repartition(2).write.mode("overwrite").parquet(str(path))
    files = [p.relative_to(path) for p in path.rglob("*") if p.is_file()]
    assert sorted(f for f in files if f.name != "_SUCCESS") == data_files(path)
    assert len(data_files(path)) == 2
    (second,) = write_ids(path)
    assert second != first
    assert_success_marker(path)
    assert sorted(r.id for r in spark.read.parquet(str(path)).collect()) == list(range(10, 20))


def test_parquet_max_records_per_file(spark, tmp_path):
    path = tmp_path / "records"
    spark.range(0, 5, 1, 1).write.option("maxRecordsPerFile", 2).parquet(str(path))
    files = data_files(path)
    assert [pq.read_metadata(path / f).num_rows for f in files] == [2, 2, 1]
    assert [_PART_FILE_RE.match(f.name).group("counter") for f in files] == ["000", "001", "002"]
    assert len(write_ids(path)) == 1
    assert_success_marker(path)
    assert sorted(r.id for r in spark.read.parquet(str(path)).collect()) == list(range(5))

    conf_path = tmp_path / "records_conf"
    override_path = tmp_path / "records_override"
    reset_path = tmp_path / "records_reset"
    spark.conf.set("spark.sql.files.maxRecordsPerFile", "2")
    try:
        spark.range(0, 5, 1, 1).coalesce(1).write.parquet(str(conf_path))
        assert [pq.read_metadata(conf_path / f).num_rows for f in data_files(conf_path)] == [2, 2, 1]
        spark.range(0, 5, 1, 1).coalesce(1).write.option("maxRecordsPerFile", 0).parquet(str(override_path))
        assert [pq.read_metadata(override_path / f).num_rows for f in data_files(override_path)] == [5]
    finally:
        spark.sql("RESET spark.sql.files.maxRecordsPerFile")
    spark.range(0, 5, 1, 1).coalesce(1).write.parquet(str(reset_path))
    assert [pq.read_metadata(reset_path / f).num_rows for f in data_files(reset_path)] == [5]


def test_parquet_write_without_success_file(spark, tmp_path):
    path = tmp_path / "no_marker"
    df = spark.range(0, 5, 1, 1)
    df.write.option("mapreduce.fileoutputcommitter.marksuccessfuljobs", "false").parquet(str(path))
    assert len(data_files(path)) == 1
    assert not (path / "_SUCCESS").exists()
    assert sorted(r.id for r in spark.read.parquet(str(path)).collect()) == list(range(5))


def test_parquet_partitioned_write_layout(spark, tmp_path):
    path = tmp_path / "partitioned"
    df = spark.range(0, 20, 1, 2).withColumn("k", F.col("id") % 2)
    df.write.partitionBy("k").parquet(str(path))
    files = data_files(path)
    assert {str(f.parent) for f in files} == {"k=0", "k=1"}
    assert all(re.fullmatch(rf"part-\d{{5}}-{_UUID}\.c000(\.[a-z0-9]+)?\.parquet", f.name) for f in files), files
    assert len(write_ids(path)) == 1
    assert_success_marker(path)
    # The schema gives the type of the partition column, which is otherwise read as a string.
    actual = sorted((r.id, r.k) for r in spark.read.schema("id LONG, k LONG").parquet(str(path)).collect())
    assert actual == [(i, i % 2) for i in range(20)]


def check_partitioned_rows(spark, path, rows, keys):
    files = data_files(path)
    assert {str(f.parent) for f in files} == {f"p={i}" for i in range(keys)}
    actual = sorted((r.id, r.p) for r in spark.read.schema("id LONG, p LONG").parquet(str(path)).collect())
    assert actual == [(i, i % keys) for i in range(rows)]
    return files


def test_parquet_partitioned_write_file_count(spark, tmp_path):
    rows, keys = 100_000, 500
    df = spark.range(0, rows, 1, 4).selectExpr("id", f"id % {keys} AS p")

    path = tmp_path / "default"
    df.write.partitionBy("p").parquet(str(path))
    files = check_partitioned_rows(spark, path, rows, keys)
    if is_jvm_spark():
        # Spark writes one file for each key in each task.
        assert keys <= len(files) <= 4 * keys
    else:
        # The rows of each key are written by one task, however many tasks there are.
        assert len(files) == keys
    assert_success_marker(path)

    # One partition is written by one task, which writes one file for each key.
    path = tmp_path / "coalesce"
    df.coalesce(1).write.partitionBy("p").parquet(str(path))
    assert len(check_partitioned_rows(spark, path, rows, keys)) == keys

    # The partitions that the query asks for are kept, and each of them has rows of every key.
    path = tmp_path / "repartition"
    df.repartition(3).write.partitionBy("p").parquet(str(path))
    assert len(check_partitioned_rows(spark, path, rows, keys)) == 3 * keys


_QUERY_PARTITIONS = pytest.mark.parametrize(
    ("partitions", "tasks"),
    [
        (lambda df: df.repartition(3), 3),
        (lambda df: df.repartition(3, "id"), 3),
        (lambda df: df.repartitionByRange(5, "id"), 5),
        (lambda df: df.coalesce(2), 2),
        (lambda df: df.coalesce(1), 1),
    ],
    ids=["repartition(3)", "repartition(3, id)", "repartitionByRange(5, id)", "coalesce(2)", "coalesce(1)"],
)
_ROW_OPERATIONS = pytest.mark.parametrize(
    "operation",
    [
        lambda df: df,
        lambda df: df.selectExpr("id + 0 AS id", "p"),
        lambda df: df.filter("id >= 0"),
        lambda df: df.filter("id >= 0").selectExpr("id + 0 AS id", "p").sortWithinPartitions("id"),
    ],
    ids=["none", "projection", "filter", "filter, projection, sort"],
)


@_QUERY_PARTITIONS
@_ROW_OPERATIONS
def test_parquet_write_has_one_file_for_each_partition_of_query(spark, tmp_path, partitions, tasks, operation):
    # The partitions that the query asks for are written by one task each, also when filters
    # and projections follow the repartition, and whatever the number of threads is.
    rows = 200_000
    df = spark.range(0, rows, 1, 8).selectExpr("id", "id % 50 AS p")
    path = tmp_path / "table"
    operation(partitions(df)).write.parquet(str(path))
    assert len(data_files(path)) == tasks
    assert spark.read.parquet(str(path)).count() == rows


@_QUERY_PARTITIONS
@_ROW_OPERATIONS
def test_parquet_partitioned_write_has_one_file_for_each_key_in_each_partition_of_query(
    spark, tmp_path, partitions, tasks, operation
):
    rows, keys = 200_000, 50
    df = spark.range(0, rows, 1, 8).selectExpr("id", f"id % {keys} AS p")
    path = tmp_path / "table"
    operation(partitions(df)).write.partitionBy("p").parquet(str(path))
    # Each partition of the query has rows of every key.
    assert len(check_partitioned_rows(spark, path, rows, keys)) == tasks * keys


@pytest.mark.parametrize(
    "partitions",
    [lambda df: df.repartition("p"), lambda df: df.repartition(3, "p"), lambda df: df.repartitionByRange(5, "p")],
    ids=["repartition(p)", "repartition(3, p)", "repartitionByRange(5, p)"],
)
@_ROW_OPERATIONS
def test_parquet_partitioned_write_keeps_keys_together_as_query_does(spark, tmp_path, partitions, operation):
    rows, keys = 200_000, 50
    df = spark.range(0, rows, 1, 8).selectExpr("id", f"id % {keys} AS p")
    path = tmp_path / "table"
    operation(partitions(df)).write.partitionBy("p").parquet(str(path))
    assert len(check_partitioned_rows(spark, path, rows, keys)) == keys


_QUERIES_WITHOUT_PARTITIONS = pytest.mark.parametrize(
    "query",
    [
        lambda df: df,
        lambda df: df.selectExpr("id + 0 AS id", "p"),
        lambda df: df.filter("id >= 0"),
        lambda df: df.groupBy("id", "p").count().drop("count"),
        lambda df: df.join(df.selectExpr("id AS other"), F.col("id") == F.col("other")).drop("other"),
        lambda df: df.repartition(3).groupBy("id", "p").count().drop("count"),
    ],
    ids=["none", "projection", "filter", "aggregate", "join", "aggregate of repartition(3)"],
)


@_QUERIES_WITHOUT_PARTITIONS
@pytest.mark.skipif(is_jvm_spark(), reason="Spark writes one file for each partition that it executes")
def test_parquet_partitioned_write_has_one_file_for_each_key(spark, tmp_path, query):
    # The rows of each key are written by one task when the query does not define the partitions.
    rows, keys = 200_000, 50
    df = spark.range(0, rows, 1, 8).selectExpr("id", f"id % {keys} AS p")
    path = tmp_path / "table"
    query(df).write.partitionBy("p").parquet(str(path))
    assert len(check_partitioned_rows(spark, path, rows, keys)) == keys


@_QUERIES_WITHOUT_PARTITIONS
@pytest.mark.skipif(is_jvm_spark(), reason="Spark writes one file for each partition that it executes")
@pytest.mark.skipif(_CLUSTER, reason="the tasks of a cluster each write a file")
def test_parquet_write_has_one_file_when_query_does_not_define_partitions(spark, tmp_path, query):
    # One task writes the data in local mode, whatever the number of threads is.
    rows = 200_000
    df = spark.range(0, rows, 1, 8).selectExpr("id", "id % 50 AS p")
    path = tmp_path / "table"
    query(df).write.parquet(str(path))
    assert len(data_files(path)) == 1
    assert spark.read.parquet(str(path)).count() == rows


@pytest.mark.skipif(is_jvm_spark(), reason="Spark writes one sorted file for each partition that it executes")
@pytest.mark.skipif(_CLUSTER, reason="the tasks of a cluster each write a file")
def test_parquet_write_of_sorted_partitions_has_one_sorted_file(spark, tmp_path):
    rows = 200_000
    df = spark.range(0, rows, 1, 8).selectExpr("id", "(id * 7919) % 100003 AS v")
    path = tmp_path / "table"
    df.sortWithinPartitions("v").write.parquet(str(path))
    (file,) = data_files(path)
    values = pq.read_table(path / file).column("v").to_pylist()
    assert len(values) == rows
    assert values == sorted(values)


@pytest.mark.parametrize("use_broadcast_hint", [True, False], ids=["explicit_broadcast", "auto_broadcast"])
@pytest.mark.parametrize("how", ["inner", "left"])
def test_parquet_write_preserves_repartition_across_broadcast_join(spark, tmp_path, use_broadcast_hint, how):
    rows, keys = 200_000, 20
    large = spark.range(0, rows, 1, 8).selectExpr("id", "id % 10 AS k", f"id % {keys} AS p")
    small = spark.range(0, 10, 1, 1).selectExpr("id AS k", "id * 10 AS w")
    rhs = F.broadcast(small) if use_broadcast_hint else small
    joined = large.repartition(4).join(rhs, "k", how).select("id", "p")

    plain_path = tmp_path / "plain"
    joined.write.parquet(str(plain_path))
    assert len(data_files(plain_path)) == 4
    assert spark.read.parquet(str(plain_path)).count() == rows

    part_path = tmp_path / "part"
    joined.write.partitionBy("p").parquet(str(part_path))
    assert len(check_partitioned_rows(spark, part_path, rows, keys)) == 4 * keys


def test_parquet_write_coalesce_above_projection_keeps_upstream_partitions_and_sort(spark, tmp_path):
    # coalesce(10) over 4 upstream partitions with a projection must write 4 files.
    rows = 200_000
    coalesced_path = tmp_path / "coalesce10"
    spark.range(0, rows, 1, 4).selectExpr("id + 1 AS id").coalesce(10).write.parquet(str(coalesced_path))
    assert len(data_files(coalesced_path)) == 4
    assert spark.read.parquet(str(coalesced_path)).count() == rows

    # A 1-partition sortWithinPartitions -> projection -> coalesce(1) keeps sort
    # without inserting a duplicate SortExec.
    sorted_rows = 100_000
    sorted_df = (
        spark.range(0, sorted_rows, 1, 1)
        .selectExpr("(id * 7919) % 100003 AS id")
        .sortWithinPartitions("id")
        .selectExpr("id + 1 AS id")
        .coalesce(1)
    )
    sorted_path = tmp_path / "sorted_coalesce1"
    sorted_df.write.parquet(str(sorted_path))
    (file,) = data_files(sorted_path)
    values = pq.read_table(sorted_path / file).column("id").to_pylist()
    assert len(values) == sorted_rows
    assert values == sorted(values)

    if not is_jvm_spark():
        explain_dir = tmp_path / "explain_tbl"
        try:
            sorted_df.createOrReplaceTempView("v_sorted_coalesce1")
            spark.sql(f"CREATE TABLE t_sorted_coalesce1 (id BIGINT) USING PARQUET LOCATION '{explain_dir}'")
            explain_rows = spark.sql(
                "EXPLAIN INSERT INTO t_sorted_coalesce1 SELECT id FROM v_sorted_coalesce1"
            ).collect()
            plan_text = "\n".join(str(r[0]) for r in explain_rows)
            assert plan_text.count("SortExec") == 1, plan_text
            assert "RepartitionExec" not in plan_text, plan_text
        finally:
            spark.sql("DROP VIEW IF EXISTS v_sorted_coalesce1")
            spark.sql("DROP TABLE IF EXISTS t_sorted_coalesce1")


@pytest.mark.skipif(is_jvm_spark(), reason="Arrow IPC Int8 dictionary test is specific to Sail")
@pytest.mark.skipif(_CLUSTER, reason="local single-writer merge path")
def test_parquet_sorted_local_write_of_int8_dictionary_across_partitions(spark, tmp_path):
    src_dir = tmp_path / "arrow_src"
    src_dir.mkdir()
    arrow_schema = pa.schema([("id", pa.int64()), ("tag", pa.dictionary(pa.int8(), pa.string()))])
    expected = []
    # 8 files x 30 unique strings = 240 total distinct strings (> 127 Int8 max key).
    for p in range(8):
        ids = [i * 8 + p for i in range(30)]
        tags = [f"part-{p}-val-{i:02d}" for i in range(30)]
        expected.extend(zip(ids, tags, strict=True))
        batch = pa.RecordBatch.from_arrays(
            [
                pa.array(ids, type=pa.int64()),
                pa.DictionaryArray.from_arrays(pa.array(list(range(30)), type=pa.int8()), pa.array(tags)),
            ],
            schema=arrow_schema,
        )
        with ipc.new_file(src_dir / f"part-{p}.arrow", arrow_schema) as writer:
            writer.write_batch(batch)
    expected.sort(key=lambda pair: pair[0])

    out_dir = tmp_path / "parquet_out"
    spark.read.format("arrow").load(str(src_dir)).sortWithinPartitions("id").write.parquet(str(out_dir))
    (file,) = data_files(out_dir)
    table = pq.read_table(out_dir / file)
    actual = list(zip(table.column("id").to_pylist(), table.column("tag").to_pylist(), strict=True))
    assert actual == expected


def test_parquet_write_preserves_repartition_across_union_subquery_and_cte(spark, tmp_path):
    rows = 100_000
    # UnionExec: 3 + 2 = 5 output files.
    df1 = spark.range(0, rows, 1, 8).repartition(3).selectExpr("id + 1 AS id")
    df2 = spark.range(rows, 2 * rows, 1, 8).repartition(2).filter("id >= 0")
    union_path = tmp_path / "union"
    df1.union(df2).write.parquet(str(union_path))
    assert len(data_files(union_path)) == 5
    assert spark.read.parquet(str(union_path)).count() == 2 * rows

    try:
        spark.range(0, rows, 1, 8).repartition(4).createOrReplaceTempView("v_repart4")
        spark.range(0, rows, 1, 8).createOrReplaceTempView("v_base")
        spark.range(0, 5, 1, 1).createOrReplaceTempView("v_small")

        # ScalarSubqueryExec: preserves repartition(4) -> 4 files.
        sq_path = tmp_path / "scalar_subquery"
        spark.sql("SELECT id + 1 AS id FROM v_repart4 WHERE id >= (SELECT min(id) FROM v_small)").write.parquet(
            str(sq_path)
        )
        assert len(data_files(sq_path)) == 4
        assert spark.read.parquet(str(sq_path)).count() == rows

        # CTE (both multi-reference shared CTE and repartitioned CTE): preserves 4 files.
        cte_path = tmp_path / "cte_shared"
        spark.sql(
            "WITH s AS (SELECT id FROM v_small) "
            "SELECT id + 1 AS id FROM v_repart4 "
            "WHERE id >= (SELECT min(id) FROM s) AND id <= (SELECT max(id) + 1000000 FROM s)"
        ).write.parquet(str(cte_path))
        assert len(data_files(cte_path)) == 4
        assert spark.read.parquet(str(cte_path)).count() == rows

        cte_repart_path = tmp_path / "cte_repart"
        spark.sql(
            "WITH r AS (SELECT /*+ REPARTITION(4) */ id + 1 AS id FROM v_base) SELECT id + 1 AS id FROM r WHERE id >= 0"
        ).write.parquet(str(cte_repart_path))
        assert len(data_files(cte_repart_path)) == 4
        assert spark.read.parquet(str(cte_repart_path)).count() == rows
    finally:
        spark.sql("DROP VIEW IF EXISTS v_repart4")
        spark.sql("DROP VIEW IF EXISTS v_base")
        spark.sql("DROP VIEW IF EXISTS v_small")


@pytest.mark.skipif(is_jvm_spark(), reason="Sail option")
def test_parquet_partitioned_write_with_more_keys_than_open_files(spark, tmp_path):
    rows, keys = 20_000, 500
    df = spark.range(0, rows, 1, 4).selectExpr("id", f"id % {keys} AS p")
    for name, data in [("one_task", df.coalesce(1)), ("tasks", df)]:
        path = tmp_path / name
        data.write.option("maxOpenFilesPerTask", 3).partitionBy("p").parquet(str(path))
        assert len(check_partitioned_rows(spark, path, rows, keys)) == keys

    # The rows of each key are next to each other in the sorted input.
    path = tmp_path / "sorted"
    df.orderBy("p", "id").write.option("maxOpenFilesPerTask", 1).partitionBy("p").parquet(str(path))
    files = check_partitioned_rows(spark, path, rows, keys)
    assert len(files) == keys
    for file in files[:10]:
        ids = pq.read_table(path / file).column("id").to_pylist()
        assert ids == sorted(ids)


@pytest.mark.parametrize(
    "key",
    [
        "CAST(id % 5 AS INT)",
        "concat('k', CAST(id % 5 AS STRING))",
        "date_add(DATE'2020-01-01', CAST(id % 5 AS INT))",
        "CAST(id % 5 AS DECIMAL(8, 2))",
        "timestamp_seconds(1600000000 + (id % 5) * 86400)",
        "CAST(concat('k', CAST(id % 5 AS STRING)) AS BINARY)",
        "CAST(id % 5 AS DOUBLE) / 2",
        "id % 2 = 0",
    ],
    ids=["int", "string", "date", "decimal", "timestamp", "binary", "double", "boolean"],
)
def test_parquet_partitioned_write_keeps_sort(spark, tmp_path, key):
    # The rows of each file are in the order of the sort of the query,
    # whichever data type the partition column has.
    df = spark.range(0, 20_000, 1, 4).selectExpr("id", f"{key} AS p", "(id * 7919) % 10007 AS v")
    for name, data in [
        ("within_partitions", df.sortWithinPartitions("p", "v")),
        ("total", df.orderBy("p", "v")),
        ("one_partition", df.coalesce(1).sortWithinPartitions("p", "v")),
    ]:
        path = tmp_path / name
        data.write.partitionBy("p").parquet(str(path))
        files = data_files(path)
        assert files, name
        rows = 0
        for file in files:
            values = pq.ParquetFile(path / file).read(columns=["v"]).column("v").to_pylist()
            assert values == sorted(values), (name, file)
            rows += len(values)
        assert rows == 20_000, name


def test_parquet_empty_write(spark, tmp_path):
    path = tmp_path / "empty"
    spark.createDataFrame([], schema="id LONG, value STRING").write.parquet(str(path))
    assert_success_marker(path)
    df = spark.read.parquet(str(path))
    assert df.schema.simpleString() == "struct<id:bigint,value:string>"
    assert df.collect() == []


def test_parquet_empty_partitioned_write(spark, tmp_path):
    path = tmp_path / "empty_partitioned"
    spark.createDataFrame([], schema="id LONG, k INT").write.partitionBy("k").parquet(str(path))
    assert_success_marker(path)
    assert data_files(path) == []


@pytest.mark.parametrize(
    ("compression", "suffix", "codec"),
    [
        ("uncompressed", ".parquet", "UNCOMPRESSED"),
        ("zstd", ".zstd.parquet", "ZSTD"),
        ("gzip", ".gz.parquet", "GZIP"),
        ("snappy", ".snappy.parquet", "SNAPPY"),
        # PyArrow reports the LZ4_RAW codec as LZ4.
        ("lz4_raw", ".lz4raw.parquet", "LZ4"),
        # The codec of the file is not checked for the LZ4 codec with the Hadoop framing,
        # since PyArrow versions report it with different names.
        ("lz4", ".lz4hadoop.parquet", None),
        ("brotli", ".br.parquet", "BROTLI"),
    ],
)
def test_parquet_write_compression_in_file_name(spark, tmp_path, compression, suffix, codec):
    path = tmp_path / "compression"
    # Pass `compression` to `parquet()` directly because PySpark 3.5's `DataFrameWriter.parquet`
    # unconditionally calls `self.option("compression", compression)` and wipes any prior option (SPARK-50537).
    spark.range(0, 10, 1, 1).write.parquet(str(path), compression=compression)
    (file,) = data_files(path)
    assert _PART_FILE_RE.match(file.name) is not None
    assert re.fullmatch(rf"part-00000-{_UUID}-c000{re.escape(suffix)}", file.name) is not None
    if codec is not None:
        assert pq.ParquetFile(path / file).metadata.row_group(0).column(0).compression == codec
    assert sorted(r.id for r in spark.read.parquet(str(path)).collect()) == list(range(10))


@pytest.mark.spark(
    version=">=4",
    reason="PySpark 3.5 DataFrameWriter.parquet overwrites the compression option with None (SPARK-50537)",
)
@pytest.mark.parametrize(
    ("compression", "suffix", "codec"),
    [
        ("uncompressed", ".parquet", "UNCOMPRESSED"),
        ("gzip", ".gz.parquet", "GZIP"),
    ],
)
def test_parquet_write_compression_option(spark, tmp_path, compression, suffix, codec):
    path = tmp_path / "compression"
    spark.range(0, 10, 1, 1).write.option("compression", compression).parquet(str(path))
    (file,) = data_files(path)
    assert _PART_FILE_RE.match(file.name) is not None
    assert re.fullmatch(rf"part-00000-{_UUID}-c000{re.escape(suffix)}", file.name) is not None
    assert pq.ParquetFile(path / file).metadata.row_group(0).column(0).compression == codec
    assert sorted(r.id for r in spark.read.parquet(str(path)).collect()) == list(range(10))


def test_parquet_sorted_write_reads_back_in_file_name_order(spark, tmp_path):
    path = tmp_path / "sorted"
    spark.range(0, 1000, 1, 4).orderBy(F.col("id").desc()).write.parquet(str(path))
    values = []
    for file in data_files(path):
        values.extend(pq.read_table(path / file).column("id").to_pylist())
    assert values == list(range(999, -1, -1))
    assert_success_marker(path)


def test_parquet_sort_by_after_multi_leaf_nested_columns(spark, tmp_path):
    df = spark.sql(
        "SELECT named_struct('a', id, 'd', id) AS s, "
        "map(id, id * 10) AS m, "
        "CASE id WHEN 1 THEN 30 WHEN 2 THEN 10 ELSE 20 END AS d, "
        "id AS x "
        "FROM VALUES (3), (1), (2) AS t(id)"
    ).coalesce(1)
    for name, sorted_df in [
        ("within_partitions", df.sortWithinPartitions("x")),
        ("order_by", df.orderBy("x")),
    ]:
        path = tmp_path / name
        sorted_df.write.parquet(str(path))
        (file,) = data_files(path)
        assert pq.read_table(path / file).column("x").to_pylist() == [1, 2, 3]
        rows = spark.read.parquet(str(path)).select("d", "x").orderBy("d").collect()
        assert [(r.d, r.x) for r in rows] == [(10, 2), (20, 3), (30, 1)]


def test_parquet_failed_write_has_no_success_marker(spark, tmp_path):
    path = tmp_path / "failed"
    df = spark.range(0, 10, 1, 2).select(F.raise_error(F.lit("write failure")).alias("x"))
    with pytest.raises(Exception, match="write failure"):
        df.write.parquet(str(path))
    assert not (path / "_SUCCESS").exists()


@pytest.mark.skipif(is_jvm_spark(), reason="Spark keeps the files of failed tasks in a temporary directory")
def test_parquet_write_with_failed_input_task_publishes_nothing(spark, tmp_path):
    # The task that fails is not a writer task in cluster mode. Its rows reach
    # the writer tasks through an exchange, which can end for them like a complete input.
    rows = 20000
    df = spark.range(0, rows, 1, 4).selectExpr(
        f"CASE WHEN id = {rows - 1} THEN raise_error('input failure') ELSE id END AS id",
        "id % 4 AS k",
    )
    for i, writer in enumerate([df.write.partitionBy("k"), df.repartition(4).write]):
        path = tmp_path / f"input-{i}"
        with pytest.raises(Exception, match="input failure"):
            writer.parquet(str(path))
        assert not (path / "_SUCCESS").exists()
        assert data_files(path) == []


@pytest.mark.skipif(is_jvm_spark(), reason="Spark does not create a table at a location that has files")
def test_parquet_create_table_as_select_is_complete_when_it_returns(spark, tmp_path):
    path = tmp_path / "ctas"
    failed = tmp_path / "ctas-failed"
    try:
        spark.sql(
            f"CREATE TABLE parquet_layout_ctas USING parquet LOCATION '{path}' AS "  # noqa: S608
            "SELECT id FROM range(100)"
        )
        assert_success_marker(path)
        assert spark.table("parquet_layout_ctas").count() == 100
        spark.sql("INSERT INTO parquet_layout_ctas SELECT id FROM range(100, 150)")
        assert spark.table("parquet_layout_ctas").count() == 150
        assert len(write_ids(path)) == 2

        # The error is not always the one of the write in cluster mode, where the tasks
        # are attempted again and the table then exists.
        with pytest.raises(Exception, match=r"write failure|already exists"):
            spark.sql(
                f"CREATE TABLE parquet_layout_ctas_failed USING parquet LOCATION '{failed}' AS "  # noqa: S608
                "SELECT CASE WHEN id >= 0 THEN raise_error('write failure') ELSE id END AS id FROM range(10)"
            )
        assert not (failed / "_SUCCESS").exists()
        assert data_files(failed) == []
    finally:
        spark.sql("DROP TABLE IF EXISTS parquet_layout_ctas")
        spark.sql("DROP TABLE IF EXISTS parquet_layout_ctas_failed")


@pytest.mark.skipif(is_jvm_spark(), reason="Sail writes its own version to the file metadata")
def test_parquet_write_file_metadata(spark, tmp_path):
    path = tmp_path / "metadata"
    spark.createDataFrame([Row(id=1, value="a")]).coalesce(1).write.parquet(str(path))
    (file,) = data_files(path)
    metadata = pq.ParquetFile(path / file).metadata
    assert metadata.created_by.startswith("sail version")
    assert b"ARROW:schema" in metadata.metadata
    assert metadata.row_group(0).column(0).compression == "ZSTD"


def test_parquet_write_preserves_hidden_sort_order(spark, tmp_path):
    rows = 5000
    df = spark.range(0, rows, 1, 4).selectExpr("id", "(id * 7919) % 20011 AS v")

    def sort_key(i):
        return (i * 7919) % 20011

    drop_path = tmp_path / "swp_drop"
    df.sortWithinPartitions("v").select("id").write.parquet(str(drop_path))
    drop_files = data_files(drop_path)
    assert len(drop_files) == 4
    total = 0
    for file in drop_files:
        keys = [sort_key(x) for x in pq.read_table(drop_path / file).column("id").to_pylist()]
        assert keys == sorted(keys), file
        total += len(keys)
    assert total == rows

    expr_path = tmp_path / "swp_expr"
    df.sortWithinPartitions("v").selectExpr("id", "v + 1 AS v2").write.parquet(str(expr_path))
    expr_files = data_files(expr_path)
    assert len(expr_files) == 4
    total = 0
    for file in expr_files:
        vals = pq.read_table(expr_path / file).column("v2").to_pylist()
        assert vals == sorted(vals), file
        total += len(vals)
    assert total == rows

    small = spark.range(0, 5, 1, 1).selectExpr("id AS k", "id * 10 AS w")
    df_k = spark.range(0, rows, 1, 4).selectExpr("id", "id % 5 AS k", "(id * 7919) % 20011 AS v")
    bcast_path = tmp_path / "bcast_swp_drop"
    df_k.join(F.broadcast(small), "k").sortWithinPartitions("v").select("id").write.parquet(str(bcast_path))
    bcast_files = data_files(bcast_path)
    assert len(bcast_files) == 4
    total = 0
    for file in bcast_files:
        keys = [sort_key(x) for x in pq.read_table(bcast_path / file).column("id").to_pylist()]
        assert keys == sorted(keys), file
        total += len(keys)
    assert total == rows

    global_path = tmp_path / "orderby_drop"
    df.orderBy("v").select("id").write.parquet(str(global_path))
    global_files = data_files(global_path)
    if not _CLUSTER and not is_jvm_spark():
        assert len(global_files) == 1
    global_keys = []
    for file in global_files:
        global_keys.extend(sort_key(x) for x in pq.read_table(global_path / file).column("id").to_pylist())
    assert len(global_keys) == rows
    assert global_keys == sorted(global_keys)

    # Single-file >1 MiB scans split by `repartition_file_scans` keep per-file sort order.
    scan_rows = 10_000
    src_pq = tmp_path / "single_src_pq"
    src_pq.mkdir()
    ids = list(range(scan_rows))
    vs = [sort_key(i) for i in ids]
    pads = [f"{i:08d}-" + ("x" * 240) for i in ids]
    pq_tbl = pa.table(
        {
            "id": pa.array(ids, type=pa.int64()),
            "v": pa.array(vs, type=pa.int64()),
            "pad": pa.array(pads, type=pa.string()),
        }
    )
    pq.write_table(pq_tbl, src_pq / "single.parquet", row_group_size=2500, compression="none")
    out_pq = tmp_path / "single_out_pq"
    spark.read.parquet(str(src_pq)).sortWithinPartitions("v").select("id").write.parquet(str(out_pq))
    pq_files = data_files(out_pq)
    assert pq_files
    total = 0
    for file in pq_files:
        keys = [sort_key(x) for x in pq.read_table(out_pq / file).column("id").to_pylist()]
        assert keys == sorted(keys), file
        total += len(keys)
    assert total == scan_rows

    csv_rows = 6000
    src_csv = tmp_path / "single_src_csv"
    src_csv.mkdir()
    (src_csv / "single.csv").write_text(
        "id,v,pad\n" + "".join(f"{i},{sort_key(i)},{'y' * 240}\n" for i in range(csv_rows))
    )
    out_csv = tmp_path / "single_out_csv"
    (
        spark.read.option("header", "true")
        .schema("id BIGINT, v BIGINT, pad STRING")
        .csv(str(src_csv))
        .sortWithinPartitions("v")
        .select("id")
        .write.parquet(str(out_csv))
    )
    csv_files = data_files(out_csv)
    assert csv_files
    total = 0
    for file in csv_files:
        keys = [sort_key(x) for x in pq.read_table(out_csv / file).column("id").to_pylist()]
        assert keys == sorted(keys), file
        total += len(keys)
    assert total == csv_rows


@pytest.mark.skipif(is_jvm_spark(), reason="Sail option maxOpenFilesPerTask")
def test_parquet_partitioned_write_colliding_directory_values_keep_sort(spark, tmp_path):
    cases = [
        (
            "string",
            "SELECT p, v FROM VALUES "
            "('other', 0), "
            "('__HIVE_DEFAULT_PARTITION__', 1), "
            "(CAST(NULL AS STRING), 2), "
            "('__HIVE_DEFAULT_PARTITION__', 3), "
            "(CAST(NULL AS STRING), 4) AS t(p, v)",
            "p=__HIVE_DEFAULT_PARTITION__",
        ),
        (
            "float",
            "SELECT p, v FROM VALUES "
            "(CAST(1.0 AS FLOAT), 0), "
            "(CAST('NaN' AS FLOAT), 1), "
            "(-CAST('NaN' AS FLOAT), 2), "
            "(CAST('NaN' AS FLOAT), 3), "
            "(-CAST('NaN' AS FLOAT), 4) AS t(p, v)",
            "p=NaN",
        ),
        (
            "double",
            "SELECT p, v FROM VALUES "
            "(CAST(1.0 AS DOUBLE), 0), "
            "(CAST('NaN' AS DOUBLE), 1), "
            "(-CAST('NaN' AS DOUBLE), 2), "
            "(CAST('NaN' AS DOUBLE), 3), "
            "(-CAST('NaN' AS DOUBLE), 4) AS t(p, v)",
            "p=NaN",
        ),
    ]
    for case_name, sql_query, subdir in cases:
        base_df = spark.sql(sql_query)
        for layout_name, ordered_df in [
            ("orderby", base_df.orderBy("v")),
            ("swp", base_df.repartition(1).sortWithinPartitions("v")),
        ]:
            for mof in [100, 1]:
                out = tmp_path / f"{case_name}_{layout_name}_mof{mof}"
                ordered_df.write.option("maxOpenFilesPerTask", mof).partitionBy("p").parquet(str(out))
                pfiles = sorted((out / subdir).glob("*.parquet"))
                v_per_file = [pq.ParquetFile(f).read(columns=["v"]).column("v").to_pylist() for f in pfiles]
                assert v_per_file == [[1, 2, 3, 4]], (case_name, layout_name, mof, v_per_file)

    clustered_path = tmp_path / "clustered"
    spark.sql(
        "SELECT p, v FROM VALUES "
        "(CAST(NULL AS STRING), 10), "
        "(CAST(NULL AS STRING), 20), "
        "('a', 1), "
        "('__HIVE_DEFAULT_PARTITION__', 5), "
        "('__HIVE_DEFAULT_PARTITION__', 15) AS t(p, v)"
    ).orderBy("p", "v").write.partitionBy("p").parquet(str(clustered_path))
    files = data_files(clustered_path)
    assert len(files) == 3, files
    counters = sorted(_PART_FILE_RE.match(f.name).group("counter") for f in files)
    assert counters == ["000", "001", "002"]
    for file in files:
        vals = pq.ParquetFile(clustered_path / file).read(columns=["v"]).column("v").to_pylist()
        assert vals == sorted(vals), (file, vals)


def test_parquet_write_preserves_sort_and_partitions_across_joins_unions_and_shared_ctes(spark, tmp_path):
    def assert_files_sorted(root, cols):
        files = data_files(root)
        assert files, root
        total = 0
        for file in files:
            tbl = pq.read_table(root / file, columns=cols)
            rows = list(zip(*(tbl.column(c).to_pylist() for c in cols), strict=True))
            assert rows == sorted(rows), (root, file)
            total += len(rows)
        return len(files), total

    small = spark.range(0, 5, 1, 1).selectExpr("id AS k")
    base = spark.range(0, 4000, 1, 4).selectExpr("id % 7 AS k", "(id * 7919) % 20011 AS v", "id")

    # Broadcast left_semi above sortWithinPartitions + monotonic_id / rand(0) and orderBy + limit.
    p_mono = tmp_path / "semi_mono"
    (
        base.sortWithinPartitions("v", "id")
        .withColumn("mid", F.monotonically_increasing_id())
        .join(F.broadcast(small), "k", "left_semi")
        .write.parquet(str(p_mono))
    )
    assert_files_sorted(p_mono, ["v", "id"])

    p_rand = tmp_path / "semi_rand"
    (
        base.sortWithinPartitions("v", "id")
        .withColumn("r", F.rand(0))
        .join(F.broadcast(small), "k", "left_semi")
        .write.parquet(str(p_rand))
    )
    assert_files_sorted(p_rand, ["v", "id"])

    p_lim = tmp_path / "semi_orderby_limit"
    base.orderBy("v", "id").limit(3000).join(F.broadcast(small), "k", "left_semi").write.parquet(str(p_lim))
    assert_files_sorted(p_lim, ["v", "id"])

    # Union of sorted inputs (plain and partitionBy).
    u1 = spark.range(0, 200, 1, 2).selectExpr("id", "CAST((id * 37) % 199 AS BIGINT) AS v", "id % 4 AS p")
    u2 = spark.range(200, 400, 1, 2).selectExpr("id", "CAST((id * 37) % 199 AS BIGINT) AS v", "id % 4 AS p")
    u_df = u1.sortWithinPartitions("v", "id").unionAll(u2.sortWithinPartitions("v", "id"))
    u_plain = tmp_path / "union_plain"
    u_df.write.parquet(str(u_plain))
    _, u_rows = assert_files_sorted(u_plain, ["v", "id"])
    assert u_rows == 400
    u_part = tmp_path / "union_part"
    u_df.write.partitionBy("p").parquet(str(u_part))
    _, up_rows = assert_files_sorted(u_part, ["v", "id"])
    assert up_rows == 400

    # Partial-prefix hidden sort keeps per-partition sorted files instead of merging on prefix alone.
    partial_out = tmp_path / "partial_hidden_swp"
    (
        spark.range(0, 400, 1, 4)
        .selectExpr("id % 5 AS a", "(id * 7919) % 1009 AS b", "id")
        .sortWithinPartitions("a", "b", "id")
        .selectExpr("a", "b + 1 AS b2", "id")
        .write.parquet(str(partial_out))
    )
    p_fc, p_rows = assert_files_sorted(partial_out, ["a", "b2", "id"])
    assert p_fc == 4
    assert p_rows == 400

    # Shared CTEs: REPARTITION(3, id), REPARTITION(3) + partitionBy, COALESCE(2), and SORT BY + 1-row CROSS JOIN.
    cte_hash = tmp_path / "cte_hash_repart3"
    spark.sql(
        "WITH c AS ("
        "  SELECT /*+ REPARTITION(3, id) */ id, id % 4 AS k, rand(0) AS r FROM range(0, 600, 1, 4)"
        ") "
        "SELECT a.id, a.k, a.r, b.mx FROM c a CROSS JOIN (SELECT max(r) AS mx FROM c) b"
    ).write.parquet(str(cte_hash))
    assert len(data_files(cte_hash)) == 3

    cte_part = tmp_path / "cte_repart3_partby"
    spark.sql(
        "WITH c AS ("
        "  SELECT /*+ REPARTITION(3) */ id, id % 4 AS k, rand(0) AS r FROM range(0, 600, 1, 4)"
        ") "
        "SELECT a.id, a.k, a.r, b.mx FROM c a CROSS JOIN (SELECT max(r) AS mx FROM c) b"
    ).write.partitionBy("k").parquet(str(cte_part))
    assert len(data_files(cte_part)) == 12

    cte_coal = tmp_path / "cte_coalesce2"
    spark.sql(
        "WITH c AS ("
        "  SELECT /*+ COALESCE(2) */ id, rand(0) AS r FROM range(0, 600, 1, 4)"
        ") "
        "SELECT a.id, a.r, b.mx FROM c a CROSS JOIN (SELECT max(r) AS mx FROM c) b"
    ).write.parquet(str(cte_coal))
    assert len(data_files(cte_coal)) == 2

    cte_coal4 = tmp_path / "cte_coalesce4"
    spark.sql(
        "WITH c AS ("
        "  SELECT /*+ COALESCE(4) */ id, rand(0) AS r FROM range(0, 600, 1, 4)"
        ") "
        "SELECT a.id, a.r, b.mx FROM c a CROSS JOIN (SELECT max(r) AS mx FROM c) b"
    ).write.parquet(str(cte_coal4))
    assert len(data_files(cte_coal4)) == 4

    repart_hidden_part = tmp_path / "repart3_swp_hidden_proj_partby"
    (
        spark.range(0, 600, 1, 4)
        .repartition(3)
        .selectExpr("id % 4 AS k", "(id * 7919) % 20011 AS v", "id")
        .sortWithinPartitions("v", "id")
        .selectExpr("k", "v + 1 AS v2", "id")
        .write.partitionBy("k")
        .parquet(str(repart_hidden_part))
    )
    assert len(data_files(repart_hidden_part)) == 12

    if not is_jvm_spark():
        _, rhp_rows = assert_files_sorted(repart_hidden_part, ["v2", "id"])
        assert rhp_rows == 600

        cte_sort = tmp_path / "cte_sort_cross"
        spark.sql(
            "WITH c AS ("
            "  SELECT id, (id * 7919) % 20011 AS v, rand(0) AS r FROM range(0, 600, 1, 4) SORT BY v ASC, id ASC"
            ") "
            "SELECT a.id, a.v, a.r, b.mx FROM c a CROSS JOIN (SELECT max(r) AS mx FROM c) b"
        ).write.parquet(str(cte_sort))
        _, cs_rows = assert_files_sorted(cte_sort, ["v", "id"])
        assert cs_rows == 600


@pytest.mark.skipif(is_jvm_spark(), reason="Arrow IPC RunEndEncoded(Int16) source is specific to Sail")
def test_parquet_partitioned_write_run_end_encoded_int16_large_batch(spark, tmp_path):
    src = tmp_path / "ree_src"
    src.mkdir()
    for b in range(3):
        ree = pa.RunEndEncodedArray.from_arrays(
            pa.array([10_000, 20_000], type=pa.int16()),
            pa.array([b * 10 + 1, b * 10 + 2], type=pa.int32()),
        )
        struct_ree = pa.StructArray.from_arrays([ree], names=["inner_r"])
        tbl = pa.table(
            {
                "id": pa.array(range(b * 20_000, (b + 1) * 20_000), type=pa.int64()),
                "r": ree,
                "s": struct_ree,
                "p": pa.array([i % 3 for i in range(20_000)], type=pa.int32()),
            }
        )
        with pa.OSFile(str(src / f"part_{b}.arrow"), "wb") as sink, ipc.new_file(sink, tbl.schema) as writer:
            writer.write_table(tbl)

    list_src = tmp_path / "ree_list_src"
    list_src.mkdir()
    for b in range(3):
        child_ree = pa.RunEndEncodedArray.from_arrays(
            pa.array([10_000, 20_000], type=pa.int16()),
            pa.array([b + 1, b + 2], type=pa.int32()),
        )
        list_arr = pa.ListArray.from_arrays(pa.array(range(0, 20_001, 100), type=pa.int32()), child_ree)
        tbl = pa.table({"l": list_arr, "p": pa.array([i % 3 for i in range(200)], type=pa.int32())})
        with pa.OSFile(str(list_src / f"part_{b}.arrow"), "wb") as sink, ipc.new_file(sink, tbl.schema) as writer:
            writer.write_table(tbl)

    # Default options (`batch_size = 8192`, `max_open_files_per_task = 100`) with 104 partitions
    # sends > 32,767 `RunEndEncoded(Int16, Int32)` rows into `Overflow`.
    default_src = tmp_path / "ree_default_overflow_src"
    default_src.mkdir()
    for b in range(3):
        ree = pa.RunEndEncodedArray.from_arrays(
            pa.array([10_000, 20_000], type=pa.int16()),
            pa.array([b * 10 + 1, b * 10 + 2], type=pa.int32()),
        )
        p_vals = [i if i < 100 else 100 + (i % 4) for i in range(20_000)]
        tbl = pa.table({"r": ree, "p": pa.array(p_vals, type=pa.int32())})
        with pa.OSFile(str(default_src / f"part_{b}.arrow"), "wb") as sink, ipc.new_file(sink, tbl.schema) as writer:
            writer.write_table(tbl)
    out_default = tmp_path / "ree_default_overflow_out"
    spark.read.format("arrow").load(str(default_src)).coalesce(1).write.partitionBy("p").parquet(str(out_default))
    assert spark.read.parquet(str(out_default)).count() == 60_000

    spark.sql("SET datafusion.execution.batch_size = 50000")
    try:
        for mof in [100, 1]:
            out_scalar = tmp_path / f"ree_out_{mof}"
            (
                spark.read.format("arrow")
                .load(str(src))
                .coalesce(1)
                .write.option("maxOpenFilesPerTask", mof)
                .partitionBy("p")
                .parquet(str(out_scalar))
            )
            assert spark.read.parquet(str(out_scalar)).count() == 60_000

            out_list = tmp_path / f"ree_list_out_{mof}"
            (
                spark.read.format("arrow")
                .load(str(list_src))
                .coalesce(1)
                .write.option("maxOpenFilesPerTask", mof)
                .partitionBy("p")
                .parquet(str(out_list))
            )
            assert spark.read.parquet(str(out_list)).count() == 600
    finally:
        spark.sql("RESET datafusion.execution.batch_size")


@pytest.mark.skipif(is_jvm_spark(), reason="DataFusion session Parquet encoding setting")
def test_parquet_session_encoding_propagates_and_validates_at_plan_time(spark, tmp_path):
    try:
        for name, query, wver, enc, expected_enc in [
            ("v2_plain", "SELECT id FROM range(100)", "2.0", "plain", "PLAIN"),
            ("v1_delta", "SELECT id FROM range(100)", "1.0", "delta_binary_packed", "DELTA_BINARY_PACKED"),
            (
                "v1_bss",
                "SELECT CAST(id * 1.25 AS DOUBLE) AS d FROM range(100)",
                "1.0",
                "byte_stream_split",
                "BYTE_STREAM_SPLIT",
            ),
        ]:
            out = tmp_path / name
            spark.sql(f"SET datafusion.execution.parquet.writer_version = '{wver}'")
            spark.sql("SET datafusion.execution.parquet.dictionary_enabled = false")
            spark.sql(f"SET datafusion.execution.parquet.encoding = '{enc}'")
            spark.sql(query).coalesce(1).write.parquet(str(out))
            (file,) = data_files(out)
            encodings = {str(e) for e in pq.read_metadata(out / file).row_group(0).column(0).encodings}
            assert expected_enc in encodings, (name, encodings)
            spark.sql("RESET datafusion.execution.parquet.encoding")
            spark.sql("RESET datafusion.execution.parquet.dictionary_enabled")
            spark.sql("RESET datafusion.execution.parquet.writer_version")

        # Dictionary fallback encoding and physical-type mismatch fail at plan time
        # before input rows are evaluated and leave no output directory.
        bad_dict_out = tmp_path / "bad_rle_dict"
        spark.sql("SET datafusion.execution.parquet.encoding = 'rle_dictionary'")
        with pytest.raises(Exception, match="Dictionary encoding can not be used as fallback encoding"):
            spark.sql("SELECT 1 / (id - id) AS x FROM range(1, 5)").write.parquet(str(bad_dict_out))
        assert not bad_dict_out.exists()

        bad_type_out = tmp_path / "bad_delta_on_utf8"
        spark.sql("SET datafusion.execution.parquet.encoding = 'delta_binary_packed'")
        with pytest.raises(Exception, match="Encoding DELTA_BINARY_PACKED is not supported"):
            spark.sql("SELECT concat('s', CAST(1 / (id - id) AS STRING)) AS s FROM range(1, 5)").write.parquet(
                str(bad_type_out)
            )
        assert not bad_type_out.exists()
    finally:
        spark.sql("RESET datafusion.execution.parquet.encoding")
        spark.sql("RESET datafusion.execution.parquet.dictionary_enabled")
        spark.sql("RESET datafusion.execution.parquet.writer_version")


@pytest.mark.skipif(
    is_jvm_spark() or os.name != "posix" or (hasattr(os, "geteuid") and os.geteuid() == 0),
    reason="Checks Sail commit rollback on POSIX directory permissions",
)
def test_parquet_undo_inaccessible_partition_preserves_table_and_success_marker(spark, tmp_path):
    tbl = tmp_path / "tbl"
    spark.sql("SELECT 0 AS p, 10 AS v").write.mode("overwrite").partitionBy("p").parquet(str(tbl))
    assert_success_marker(tbl)

    p2 = tbl / "p=2"
    p2.mkdir()
    orig_mode = p2.stat().st_mode
    try:
        # 1. Zero files published on `append` (`chmod 0000` on target partition `p=2`).
        p2.chmod(0)
        with pytest.raises(Exception, match=r"(?i)permission denied|could not be published") as exc_info:
            spark.sql("SELECT 2 AS p, 30 AS v").write.mode("append").partitionBy("p").parquet(str(tbl))
        assert "commit state unknown" not in str(exc_info.value).lower()

        # 2. Partial publish on `append` (`p=1` published & rolled back, `p=2` never published).
        with pytest.raises(Exception, match=r"(?i)permission denied|could not be published") as exc_info:
            (
                spark.sql("SELECT 1 AS p, 20 AS v UNION ALL SELECT 2 AS p, 30 AS v")
                .repartition(2, "p")
                .write.mode("append")
                .partitionBy("p")
                .parquet(str(tbl))
            )
        assert "commit state unknown" not in str(exc_info.value).lower()

        # 3. Partial publish on `overwrite` (`chmod 0444` allows listing empty `p=2` in step 1
        #    while denying `rename` and `unlink` inside `p=2` in step 2 / `undo`).
        p2.chmod(0o444)
        with pytest.raises(Exception, match=r"(?i)permission denied|could not be published") as exc_info:
            (
                spark.sql("SELECT 1 AS p, 20 AS v UNION ALL SELECT 2 AS p, 30 AS v")
                .repartition(2, "p")
                .write.mode("overwrite")
                .partitionBy("p")
                .parquet(str(tbl))
            )
        assert "commit state unknown" not in str(exc_info.value).lower()
    finally:
        p2.chmod(orig_mode)
    p2.rmdir()

    assert_success_marker(tbl)
    assert [f.parent.name for f in data_files(tbl)] == ["p=0"]
    assert [p.name for p in tbl.iterdir() if p.name.startswith("_staged-")] == []
    assert [(int(r.p), r.v) for r in spark.read.parquet(str(tbl)).select("p", "v").collect()] == [(0, 10)]


@pytest.mark.skipif(is_jvm_spark(), reason="Arrow IPC source with scale > precision decimal is specific to Sail")
def test_parquet_write_rejects_invalid_arrow_decimal_at_plan_time(spark, tmp_path):
    src = tmp_path / "src"
    src.mkdir()
    dec_gt = pa.Array.from_buffers(
        pa.decimal128(4, 6),
        2,
        [None, pa.py_buffer((42).to_bytes(16, "little", signed=True) * 2)],
    )
    tbl = pa.table(
        {
            "id": pa.array([1, 2], type=pa.int64()),
            "d": dec_gt,
            "s": pa.StructArray.from_arrays([dec_gt], names=["inner_d"]),
            "p": pa.array([0, 1], type=pa.int32()),
        }
    )
    with pa.OSFile(str(src / "part0.arrow"), "wb") as sink, ipc.new_file(sink, tbl.schema) as writer:
        writer.write_table(tbl)

    df = spark.read.format("arrow").load(str(src))

    # Rejects at query planning time before evaluating `100 / (id - id)`.
    out_poison = tmp_path / "out_poison"
    with pytest.raises(Exception, match=r"Parquet write does not support the data type Decimal128\(4, 6\) of column d"):
        df.select("id", "d").where("100 / (id - id) > 0").write.parquet(str(out_poison))
    assert not out_poison.exists()

    # Rejects 0-row partitioned write rather than silently writing `_SUCCESS`.
    out_zero_part = tmp_path / "out_zero_part"
    with pytest.raises(Exception, match=r"Parquet write does not support the data type Decimal128\(4, 6\) of column d"):
        df.select("id", "d", "p").where("id < 0").write.partitionBy("p").parquet(str(out_zero_part))
    assert not out_zero_part.exists()

    # Rejects nested invalid decimal (`in column s`) at plan time.
    out_nested = tmp_path / "out_nested"
    with pytest.raises(Exception, match=r"Parquet write does not support the data type Decimal128\(4, 6\) in column s"):
        df.select("id", "s").where("100 / (id - id) > 0").write.parquet(str(out_nested))
    assert not out_nested.exists()

    # Rejects 0-batch Arrow IPC with malformed RunEndEncoded(Utf8, Int64) cleanly at plan time
    # on both file columns and `partitionBy` columns without panicking.
    ree_src = tmp_path / "ree_src"
    ree_src.mkdir()
    valid_schema = pa.schema(
        [
            pa.field("id", pa.int64(), nullable=True),
            pa.field(
                "r",
                pa.struct([pa.field("run_ends", pa.utf8(), nullable=False), pa.field("values", pa.int64())]),
                nullable=True,
            ),
        ]
    )
    buf_sink = pa.BufferOutputStream()
    with ipc.new_stream(buf_sink, valid_schema):
        pass
    raw_ipc = bytearray(buf_sink.getvalue().to_pybytes())
    patched_ipc = None
    for idx, b_val in enumerate(raw_ipc):
        if b_val == 13:
            cand = bytearray(raw_ipc)
            cand[idx] = 22
            try:
                ipc.open_stream(bytes(cand))
            except Exception as exc:  # noqa: BLE001
                if "run end" in str(exc).lower() or "int16" in str(exc).lower():
                    patched_ipc = bytes(cand)
                    break
    assert patched_ipc is not None
    (ree_src / "bad_ree.arrow").write_bytes(patched_ipc)

    df_ree = spark.read.format("arrow").load(str(ree_src))
    ree_err_file = r"Parquet write does not support the data type RunEndEncoded\(non-null Utf8, Int64\) of column r"
    out_ree_file = tmp_path / "out_ree_file"
    with pytest.raises(Exception, match=ree_err_file):
        df_ree.write.parquet(str(out_ree_file))
    assert not out_ree_file.exists()

    ree_err_part = (
        r"Parquet write does not support the data type RunEndEncoded\(non-null Utf8, Int64\) of partition column r"
    )
    out_ree_part = tmp_path / "out_ree_part"
    with pytest.raises(Exception, match=ree_err_part):
        df_ree.write.partitionBy("r").parquet(str(out_ree_part))
    assert not out_ree_part.exists()


@pytest.mark.skipif(is_jvm_spark(), reason="Checks Sail Parquet row-group and slab sizing invariants")
def test_parquet_row_group_sizing_with_large_rows_and_shifting_column_skew(spark, tmp_path):
    # 12 rows of ~2.5 MiB each on a 2-column schema (slab_bytes = 2 MiB, < 128 MiB cap)
    # must pack into a single 12-row row group rather than sealing 12 separate 1-row row groups.
    large_rows_out = tmp_path / "large_rows"
    spark.sql(
        "SELECT id, concat(lpad(CAST(id AS STRING), 4, '0'), repeat('x', 2621440)) AS payload FROM range(0, 12, 1, 1)"
    ).coalesce(1).write.parquet(str(large_rows_out))
    (large_file,) = data_files(large_rows_out)
    large_meta = pq.read_metadata(large_rows_out / large_file)
    assert large_meta.num_rows == 12
    assert large_meta.num_row_groups == 1
    actual_len = spark.read.parquet(str(large_rows_out)).selectExpr("sum(length(payload)) AS n").collect()[0].n
    assert actual_len == 12 * 2_621_444

    # Shifting column skew across row groups (`c1..c3` heavy in rows 0..1400, then `c0` heavy
    # in rows 1400..4200 at 100 KiB/row) must reset per-column byte tracking on row-group seal and cap
    # `c0` near 128 MiB (~1,310 rows/row group) instead of letting file-wide skew triple the cap.
    skew_out = tmp_path / "shifting_skew"
    spark.sql(
        "SELECT "
        "CASE WHEN id < 1400 THEN '' ELSE repeat(chr(65 + CAST(id % 4 AS INT)), 102400) END AS c0, "
        "CASE WHEN id < 1400 THEN repeat(chr(69 + CAST(id % 4 AS INT)), 102400) ELSE '' END AS c1, "
        "CASE WHEN id < 1400 THEN repeat(chr(73 + CAST(id % 4 AS INT)), 102400) ELSE '' END AS c2, "
        "CASE WHEN id < 1400 THEN repeat(chr(77 + CAST(id % 4 AS INT)), 102400) ELSE '' END AS c3 "
        "FROM range(0, 4200, 1, 1)"
    ).coalesce(1).write.parquet(str(skew_out))
    (skew_file,) = data_files(skew_out)
    skew_meta = pq.read_metadata(skew_out / skew_file)
    rg_rows = [skew_meta.row_group(i).num_rows for i in range(skew_meta.num_row_groups)]
    assert sum(rg_rows) == 4200
    assert len(rg_rows) == 4, rg_rows
    assert all(r <= 1400 for r in rg_rows), rg_rows


@pytest.mark.skipif(is_jvm_spark(), reason="Checks Sail Parquet sizing on sub-additive Arrow types")
def test_parquet_sub_additive_arrow_types_sizing_and_readback(spark, tmp_path):
    # 1. RunEndEncoded(Int32, Utf8) under default settings must slice uniformly instead of
    #    dumping a mega-slab that overflows Arrow StringArray i32 offsets.
    ree_src = tmp_path / "ree_src"
    ree_src.mkdir()
    run_ends = pa.array([(i + 1) * 164 if i < 99 else 16_384 for i in range(100)], type=pa.int32())
    ree_vals = pa.array([f"{i:04d}-" + ("R" * (300 * 1024 - 5)) for i in range(100)], type=pa.string())
    ree_tbl = pa.table({"r": pa.RunEndEncodedArray.from_arrays(run_ends, ree_vals)})
    with pa.OSFile(str(ree_src / "part0.arrow"), "wb") as sink, ipc.new_file(sink, ree_tbl.schema) as writer:
        writer.write_table(ree_tbl)
    ree_out = tmp_path / "ree_out"
    spark.read.format("arrow").load(str(ree_src)).write.parquet(str(ree_out))
    ree_metas = [pq.read_metadata(ree_out / f) for f in data_files(ree_out)]
    assert sum(m.num_rows for m in ree_metas) == 16_384
    assert 8 <= sum(m.num_row_groups for m in ree_metas) <= 60

    # 2. Dictionary(Int32, Utf8) with small max_row_group_bytes must not shatter into tiny RGs.
    dict_src = tmp_path / "dict_src"
    dict_src.mkdir()
    dict_vals = pa.array([f"{i:04d}-" + ("D" * (100 * 1024 - 5)) for i in range(100)], type=pa.string())
    dict_indices = pa.array([i % 100 for i in range(40_000)], type=pa.int32())
    dict_tbl = pa.table({"d": pa.DictionaryArray.from_arrays(dict_indices, dict_vals)})
    with pa.OSFile(str(dict_src / "part0.arrow"), "wb") as sink, ipc.new_file(sink, dict_tbl.schema) as writer:
        writer.write_table(dict_tbl)
    dict_out = tmp_path / "dict_out"
    spark.sql("SET datafusion.execution.batch_size = 40000")
    try:
        (
            spark.read.format("arrow")
            .load(str(dict_src))
            .write.option("compression", "lz4_raw")
            .option("max_row_group_bytes", str(8 * 1024 * 1024))
            .parquet(str(dict_out))
        )
    finally:
        spark.sql("RESET datafusion.execution.batch_size")
    dict_metas = [pq.read_metadata(dict_out / f) for f in data_files(dict_out)]
    assert sum(m.num_rows for m in dict_metas) == 40_000
    assert all(m.num_row_groups <= 55 for m in dict_metas), [m.num_row_groups for m in dict_metas]

    # 3. ListView(Utf8) with reused backing values and small max_row_group_bytes must not shatter.
    lv_src = tmp_path / "lv_src"
    lv_src.mkdir()
    lv_vals = pa.array([f"{i:04d}-" + ("L" * (20 * 1024 - 5)) for i in range(1_000)], type=pa.string())
    lv_offsets = pa.array([(i * 7) % 980 for i in range(2_000)], type=pa.int32())
    lv_sizes = pa.array([20] * 2_000, type=pa.int32())
    lv_arr = pa.ListViewArray.from_arrays(lv_offsets, lv_sizes, lv_vals)
    lv_tbl = pa.table({"lv": lv_arr})
    with pa.OSFile(str(lv_src / "part0.arrow"), "wb") as sink, ipc.new_file(sink, lv_tbl.schema) as writer:
        writer.write_table(lv_tbl)
    lv_out = tmp_path / "lv_out"
    (
        spark.read.format("arrow")
        .load(str(lv_src))
        .write.option("compression", "lz4_raw")
        .option("max_row_group_bytes", str(8 * 1024 * 1024))
        .parquet(str(lv_out))
    )
    lv_metas = [pq.read_metadata(lv_out / f) for f in data_files(lv_out)]
    assert sum(m.num_rows for m in lv_metas) == 2_000
    assert all(m.num_row_groups <= 60 for m in lv_metas), [m.num_row_groups for m in lv_metas]

    # 4. Mixed Dictionary + front-loaded skewed Utf8 still refines cleanly around a 5 MiB row.
    mixed_src = tmp_path / "mixed_src"
    mixed_src.mkdir()
    small_dict = pa.DictionaryArray.from_arrays(
        pa.array([i % 4 for i in range(50)], type=pa.int32()),
        pa.array(["alpha", "beta", "gamma", "delta"], type=pa.string()),
    )
    s100k = "a" * (100 * 1024)
    s5m = "b" * (5 * 1024 * 1024)
    skewed_utf8 = pa.array([s100k, s5m] + [s100k] * 48, type=pa.string())
    mixed_tbl = pa.table({"d": small_dict, "s": skewed_utf8})
    with pa.OSFile(str(mixed_src / "part0.arrow"), "wb") as sink, ipc.new_file(sink, mixed_tbl.schema) as writer:
        writer.write_table(mixed_tbl)
    mixed_out = tmp_path / "mixed_out"
    (
        spark.read.format("arrow")
        .load(str(mixed_src))
        .coalesce(1)
        .write.option("compression", "lz4_raw")
        .option("dictionary_enabled", "false")
        .option("max_row_group_bytes", str(2 * 1024 * 1024))
        .parquet(str(mixed_out))
    )
    (mixed_file,) = data_files(mixed_out)
    mixed_meta = pq.read_metadata(mixed_out / mixed_file)
    mixed_rgs = [mixed_meta.row_group(i).num_rows for i in range(mixed_meta.num_row_groups)]
    assert mixed_rgs == [1, 1, 20, 20, 8], mixed_rgs


def _non_byte_array_dict_case(case, n):
    # 1. Default settings (`max_row_group_bytes` unset): non-byte-array Dictionary wrappers
    #    stripped by `file_schema` must still slice proportionally without `Offset overflow error`.
    if case == "dict_struct":
        keys_20 = pa.array([i % 20 for i in range(n)], type=pa.int32())
        u_vals = pa.array([f"{i:04d}-" + ("U" * (500 * 1024 - 5)) for i in range(20)], type=pa.string())
        spec = (
            pa.table({"d": pa.DictionaryArray.from_arrays(keys_20, pa.StructArray.from_arrays([u_vals], names=["s"]))}),
            {},
            10,
            lambda v: v["s"].startswith("0000-"),
            lambda v: v["s"].startswith(f"{(n - 1) % 20:04d}-"),
        )
    elif case == "dict_list":
        keys_20 = pa.array([i % 20 for i in range(n)], type=pa.int32())
        list_vals = pa.array([[f"{i:04d}-" + ("L" * (500 * 1024 - 5))] for i in range(20)], type=pa.list_(pa.string()))
        spec = (
            pa.table({"d": pa.DictionaryArray.from_arrays(keys_20, list_vals)}),
            {},
            10,
            lambda v: v[0].startswith("0000-"),
            lambda v: v[0].startswith(f"{(n - 1) % 20:04d}-"),
        )
    elif case == "dict_map":
        keys_20 = pa.array([i % 20 for i in range(n)], type=pa.int32())
        u_vals = pa.array([f"{i:04d}-" + ("U" * (500 * 1024 - 5)) for i in range(20)], type=pa.string())
        spec = (
            pa.table(
                {
                    "d": pa.DictionaryArray.from_arrays(
                        keys_20,
                        pa.MapArray.from_arrays(
                            pa.array(list(range(21)), type=pa.int32()),
                            pa.array([f"k{i}" for i in range(20)], type=pa.string()),
                            u_vals,
                        ),
                    )
                }
            ),
            {},
            10,
            lambda v: v[0][1].startswith("0000-"),
            lambda v: v[0][1].startswith(f"{(n - 1) % 20:04d}-"),
        )
    elif case == "dict_fsl":
        keys_20 = pa.array([i % 20 for i in range(n)], type=pa.int32())
        fsl_inner = pa.array([f"{i:04d}-" + ("F" * (250 * 1024 - 5)) for i in range(40)], type=pa.string())
        spec = (
            pa.table({"d": pa.DictionaryArray.from_arrays(keys_20, pa.FixedSizeListArray.from_arrays(fsl_inner, 2))}),
            {},
            10,
            lambda v: v[0].startswith("0000-"),
            lambda v: v[0].startswith(f"{((n - 1) % 20) * 2:04d}-"),
        )
    # 2. Explicit `max_row_group_bytes = 2 MiB`: top-level and nested stripped
    #    `Dictionary(Int32, FixedSizeBinary)` must not shatter into tiny row groups.
    elif case == "dict_fsb_1m":
        fsb_1m_vals = pa.array([bytes([65 + i]) * (1024 * 1024) for i in range(10)], type=pa.binary(1024 * 1024))
        d_fsb_1m = pa.DictionaryArray.from_arrays(pa.array([i % 10 for i in range(n)], type=pa.int32()), fsb_1m_vals)
        spec = (
            pa.table({"d": d_fsb_1m}),
            {"compression": "lz4_raw", "max_row_group_bytes": str(2 * 1024 * 1024)},
            100,
            lambda v: v == bytes([65]) * (1024 * 1024),
            lambda v: v == bytes([65 + (n - 1) % 10]) * (1024 * 1024),
        )
    elif case == "struct_dict_fsb_200k":
        fsb_200k_vals = pa.array([bytes([65 + (i % 26)]) * (200 * 1024) for i in range(50)], type=pa.binary(200 * 1024))
        d_fsb_200k = pa.DictionaryArray.from_arrays(
            pa.array([i % 50 for i in range(n)], type=pa.int32()), fsb_200k_vals
        )
        struct_dict_fsb = pa.StructArray.from_arrays([d_fsb_200k], names=["inner"])
        spec = (
            pa.table({"d": struct_dict_fsb}),
            {"compression": "lz4_raw", "max_row_group_bytes": str(2 * 1024 * 1024)},
            100,
            lambda v: v["inner"] == bytes([65]) * (200 * 1024),
            lambda v: v["inner"] == bytes([65 + ((n - 1) % 50) % 26]) * (200 * 1024),
        )
    else:
        msg = f"unknown case: {case}"
        raise ValueError(msg)
    return spec


@pytest.mark.skipif(is_jvm_spark(), reason="Arrow IPC non-byte-array Dictionary source is specific to Sail")
@pytest.mark.parametrize(
    "case",
    ["dict_struct", "dict_list", "dict_map", "dict_fsl", "dict_fsb_1m", "struct_dict_fsb_200k"],
)
def test_parquet_non_byte_array_dictionary_sizing_and_readback(spark, tmp_path, case):
    n = 10_000
    tbl, options, max_rgs, check_first, check_last = _non_byte_array_dict_case(case, n)

    src = tmp_path / f"src_{case}"
    src.mkdir()
    with pa.OSFile(str(src / "part0.arrow"), "wb") as sink, ipc.new_file(sink, tbl.schema) as writer:
        writer.write_table(tbl)

    out = tmp_path / f"out_{case}"
    spark.sql("SET datafusion.execution.batch_size = 20000")
    try:
        writer = spark.read.format("arrow").load(str(src)).write
        for key, value in options.items():
            writer = writer.option(key, value)
        writer.parquet(str(out))
    finally:
        spark.sql("RESET datafusion.execution.batch_size")

    files = data_files(out)
    assert files, case
    meta_rows = 0
    total_rgs = 0
    total = 0
    first_val = None
    last_val = None
    for file in files:
        pf = pq.ParquetFile(out / file)
        meta_rows += pf.metadata.num_rows
        total_rgs += pf.metadata.num_row_groups
        for batch in pf.iter_batches(batch_size=128):
            col = batch.column("d")
            if first_val is None and len(col) > 0:
                first_val = col[0].as_py()
            if len(col) > 0:
                last_val = col[len(col) - 1].as_py()
            total += len(col)
    assert meta_rows == n, (case, meta_rows)
    assert total == n, (case, total)
    assert 1 <= total_rgs <= max_rgs, (case, total_rgs)
    assert check_first(first_val), case
    assert check_last(last_val), case


@pytest.mark.skipif(is_jvm_spark(), reason="Standalone DataFrameWriter.sortBy writes Parquet SortingColumn in Sail")
def test_parquet_write_sort_by_resolution_and_metadata(spark, tmp_path):
    df = spark.createDataFrame(
        [(0, 30, "b"), (1, 10, "c"), (0, 10, "a"), (1, 20, "a"), (0, 20, "z")],
        schema="p INT, x INT, y STRING",
    )

    # Multi-column sortBy writes sorted rows and Parquet SortingColumn metadata.
    out_plain = tmp_path / "sort_plain"
    df.coalesce(1).write.sortBy("x", "y").parquet(str(out_plain))
    (f_plain,) = data_files(out_plain)
    pf_plain = pq.ParquetFile(out_plain / f_plain)
    assert sorting_columns(pf_plain, include_nulls=True) == [(1, False, True), (2, False, True)]
    table_plain = pf_plain.read()
    rows_plain = list(zip(table_plain.column("x").to_pylist(), table_plain.column("y").to_pylist(), strict=True))
    assert rows_plain == sorted(rows_plain)

    # Case-insensitive resolution canonicalizes to the schema field name.
    out_ci = tmp_path / "sort_ci"
    df.coalesce(1).write.sortBy("X").parquet(str(out_ci))
    (f_ci,) = data_files(out_ci)
    pf_ci = pq.ParquetFile(out_ci / f_ci)
    assert sorting_columns(pf_ci) == [(1, False)]
    assert pf_ci.read().column("x").to_pylist() == [10, 10, 20, 20, 30]

    # Literal `#0` column at a non-zero index resolves by name, not internal field id.
    out_hash = tmp_path / "sort_hash_col"
    df.selectExpr("y AS a", "x AS `#0`").coalesce(1).write.sortBy("#0").parquet(str(out_hash))
    (f_hash,) = data_files(out_hash)
    pf_hash = pq.ParquetFile(out_hash / f_hash)
    assert sorting_columns(pf_hash) == [(1, False)]
    assert pf_hash.read().column("#0").to_pylist() == [10, 10, 20, 20, 30]

    # Dotted and space-containing top-level column names resolve; struct subfields do not.
    out_special = tmp_path / "sort_special_names"
    df.selectExpr("x AS `a.b`", "y AS `my col`").coalesce(1).write.sortBy("a.b", "my col").parquet(str(out_special))
    (f_special,) = data_files(out_special)
    pf_special = pq.ParquetFile(out_special / f_special)
    assert sorting_columns(pf_special) == [(0, False), (1, False)]
    tbl_special = pf_special.read()
    special_rows = list(
        zip(tbl_special.column("a.b").to_pylist(), tbl_special.column("my col").to_pylist(), strict=True)
    )
    assert special_rows == sorted(special_rows)

    struct_df = spark.sql("SELECT named_struct('a', id) AS s FROM VALUES (2), (1) AS t(id)")
    with pytest.raises(Exception, match="UNRESOLVED_COLUMN"):
        struct_df.write.sortBy("s.a").parquet(str(tmp_path / "sort_struct_field"))

    # partitionBy + sortBy and repartition/coalesce + sortBy write sorted per-file rows.
    for sub, cols in [("sort_part_x", ("x",)), ("sort_part_px", ("p", "x"))]:
        out_part = tmp_path / sub
        df.write.partitionBy("p").sortBy(*cols).parquet(str(out_part))
        files = data_files(out_part)
        assert len(files) >= 2
        for rel in files:
            pf = pq.ParquetFile(out_part / rel)
            assert sorting_columns(pf) == [(0, False)]
            vals = pf.read().column("x").to_pylist()
            assert vals == sorted(vals)

    out_repart = tmp_path / "sort_repart"
    df.repartition(2).write.sortBy("x").parquet(str(out_repart))
    repart_all = []
    for rel in data_files(out_repart):
        pf = pq.ParquetFile(out_repart / rel)
        assert sorting_columns(pf) == [(1, False)]
        vals = pf.read().column("x").to_pylist()
        assert vals == sorted(vals)
        repart_all.extend(vals)
    assert sorted(repart_all) == [10, 10, 20, 20, 30]

    # Case-insensitive duplicate, missing columns (including zero-arg SQL built-ins), and unorderable types.
    with pytest.raises(Exception, match="COLUMN_ALREADY_EXISTS"):
        df.write.sortBy("x", "X").parquet(str(tmp_path / "sort_dup"))
    for missing in ["missing", "user", "current_date"]:
        with pytest.raises(Exception, match="UNRESOLVED_COLUMN"):
            df.write.sortBy(missing).parquet(str(tmp_path / f"sort_missing_{missing}"))

    map_df = spark.sql("SELECT map('k', 1) AS m")
    with pytest.raises(Exception, match=r"DATATYPE_MISMATCH\.INVALID_ORDERING_TYPE"):
        map_df.write.sortBy("m").parquet(str(tmp_path / "sort_map"))

    variant_df = spark.sql("SELECT parse_json('{\"a\": 1}') AS v")
    with pytest.raises(Exception, match=r"DATATYPE_MISMATCH\.INVALID_ORDERING_TYPE"):
        variant_df.write.sortBy("v").parquet(str(tmp_path / "sort_variant"))

    # Case-sensitive resolution, distinct `(x, X)` columns, and `[AMBIGUOUS_REFERENCE]`.
    previous_cs = spark.conf.get("spark.sql.caseSensitive")
    try:
        spark.conf.set("spark.sql.caseSensitive", "true")
        out_cs = tmp_path / "sort_cs_exact"
        df.coalesce(1).write.sortBy("x").parquet(str(out_cs))
        (f_cs,) = data_files(out_cs)
        assert pq.ParquetFile(out_cs / f_cs).read().column("x").to_pylist() == [10, 10, 20, 20, 30]

        with pytest.raises(Exception, match="UNRESOLVED_COLUMN"):
            df.write.sortBy("X").parquet(str(tmp_path / "sort_cs_mismatch"))

        dual_df = spark.createDataFrame([(2, 1), (1, 3), (1, 2)], schema="x INT, X INT")
        out_dual = tmp_path / "sort_cs_dual"
        dual_df.coalesce(1).write.sortBy("x", "X").parquet(str(out_dual))
        (f_dual,) = data_files(out_dual)
        pf_dual = pq.ParquetFile(out_dual / f_dual)
        assert sorting_columns(pf_dual) == [(0, False), (1, False)]
        tbl_dual = pf_dual.read()
        assert list(zip(tbl_dual.column("x").to_pylist(), tbl_dual.column("X").to_pylist(), strict=True)) == [
            (1, 2),
            (1, 3),
            (2, 1),
        ]

        with pytest.raises(Exception, match="COLUMN_ALREADY_EXISTS"):
            dual_df.write.sortBy("x", "x").parquet(str(tmp_path / "sort_cs_dup"))

        spark.conf.set("spark.sql.caseSensitive", "false")
        with pytest.raises(Exception, match="AMBIGUOUS_REFERENCE"):
            dual_df.write.sortBy("x").parquet(str(tmp_path / "sort_ci_ambiguous"))
    finally:
        spark.conf.set("spark.sql.caseSensitive", previous_cs)


@pytest.mark.skipif(is_jvm_spark(), reason="Arrow dictionary and Parquet SortingColumn sortBy tests are Sail-specific")
def test_parquet_write_sort_by_dictionary_and_arrow_types(spark, tmp_path):
    # 1. Narrow Dictionary(Int8, Utf8) (>127 distinct) across Parquet files: plain, repartition, and already-sorted.
    int8_src = tmp_path / "dict_int8_src"
    int8_src.mkdir()
    for batch_idx in range(3):
        vals = [f"k_{batch_idx:02d}_{i:03d}" for i in range(90, -1, -1)]
        arr = pa.DictionaryArray.from_arrays(
            pa.array(range(len(vals)), type=pa.int8()), pa.array(vals, type=pa.string())
        )
        pq.write_table(pa.table({"x": arr}), int8_src / f"part-{batch_idx}.parquet")

    def assert_sorted_dict_files(dst, expected_count):
        all_vals = []
        for rel in data_files(dst):
            pf = pq.ParquetFile(dst / rel)
            assert sorting_columns(pf) == [(0, False)]
            vals = pf.read().column("x").to_pylist()
            assert vals == sorted(vals)
            all_vals.extend(vals)
        assert len(all_vals) == expected_count

    for sub, mode in [
        ("int8_plain", "plain"),
        ("int8_repart", "repart"),
        ("int8_already_sorted", "already_sorted"),
    ]:
        dst = tmp_path / sub
        src_df = spark.read.parquet(str(int8_src))
        if mode == "repart":
            src_df = src_df.repartition(2)
        elif mode == "already_sorted":
            src_df = src_df.repartition(2).sortWithinPartitions("x")
        src_df.write.sortBy("x").parquet(str(dst))
        assert_sorted_dict_files(dst, 273)

    # 2. Dictionary(UInt8, Utf8) (>255 distinct across 4 Arrow IPC files) as sort key.
    uint8_src = tmp_path / "dict_uint8_src"
    uint8_src.mkdir()
    uint8_schema = pa.schema([("x", pa.dictionary(pa.uint8(), pa.string()))])
    for batch_idx in range(4):
        vals = [f"u_{batch_idx:02d}_{i:03d}" for i in range(89, -1, -1)]
        arr = pa.DictionaryArray.from_arrays(
            pa.array(range(len(vals)), type=pa.uint8()), pa.array(vals, type=pa.string())
        )
        with ipc.new_file(uint8_src / f"part-{batch_idx}.arrow", uint8_schema) as writer:
            writer.write_batch(pa.RecordBatch.from_arrays([arr], schema=uint8_schema))

    uint8_modes = [("uint8_plain", None)] if _CLUSTER else [("uint8_plain", None), ("uint8_repart", 2)]
    for sub, repart in uint8_modes:
        dst = tmp_path / sub
        src_df = spark.read.format("arrow").load(str(uint8_src))
        if repart is not None:
            src_df = src_df.repartition(repart)
        src_df.write.sortBy("x").parquet(str(dst))
        assert_sorted_dict_files(dst, 360)

    # 3. Non-sort dictionary payload + nested Struct/List containing Dictionary(Int8, Utf8) (>127 distinct).
    nested_src = tmp_path / "dict_nested_payload_src"
    nested_src.mkdir()
    d_type = pa.dictionary(pa.int8(), pa.string())
    nested_schema = pa.schema(
        [
            ("x", pa.int32()),
            ("payload", d_type),
            ("st", pa.struct([("d", d_type)])),
            ("ls", pa.list_(d_type)),
        ]
    )
    expected_nested = []
    for batch_idx in range(3):
        n = 60
        xs = [(2 - batch_idx) * 100 + (n - i) for i in range(n)]
        vals = [f"p_{batch_idx:02d}_{i:03d}" for i in range(n)]
        dict_arr = pa.DictionaryArray.from_arrays(pa.array(range(n), type=pa.int8()), pa.array(vals, type=pa.string()))
        st_arr = pa.StructArray.from_arrays([dict_arr], names=["d"])
        ls_arr = pa.ListArray.from_arrays(pa.array(range(n + 1), type=pa.int32()), dict_arr)
        expected_nested.extend((x, v, {"d": v}, [v]) for x, v in zip(xs, vals, strict=True))
        batch = pa.RecordBatch.from_arrays(
            [pa.array(xs, type=pa.int32()), dict_arr, st_arr, ls_arr], schema=nested_schema
        )
        with ipc.new_file(nested_src / f"part-{batch_idx}.arrow", nested_schema) as writer:
            writer.write_batch(batch)

    dst_nested = tmp_path / "dict_nested_out"
    nested_df = spark.read.format("arrow").load(str(nested_src))
    if not _CLUSTER:
        nested_df = nested_df.coalesce(1)
    nested_df.write.sortBy("x").parquet(str(dst_nested))
    actual_nested = []
    for rel in data_files(dst_nested):
        pf_nested = pq.ParquetFile(dst_nested / rel)
        assert sorting_columns(pf_nested) == [(0, False)]
        file_rows = [(row["x"], row["payload"], row["st"], row["ls"]) for row in pf_nested.read().to_pylist()]
        assert [row[0] for row in file_rows] == sorted(row[0] for row in file_rows)
        actual_nested.extend(file_rows)
    assert sorted(actual_nested, key=lambda r: r[0]) == sorted(expected_nested, key=lambda r: r[0])

    # 4. Float/Double special values (NULL, -inf, -0.0, 0.0, +inf, NaN), Decimal, Timestamp, Date, Boolean.
    float_df = spark.createDataFrame(
        [
            (float("nan"), float("nan")),
            (1.0, 1.0),
            (float("-inf"), float("-inf")),
            (None, None),
            (0.0, 0.0),
            (-0.0, -0.0),
            (float("inf"), float("inf")),
            (-1.0, -1.0),
        ],
        schema="f FLOAT, d DOUBLE",
    )
    for col_idx, col_name in [(0, "f"), (1, "d")]:
        out_float = tmp_path / f"sort_{col_name}"
        float_df.coalesce(1).write.sortBy(col_name).parquet(str(out_float))
        (f_float,) = data_files(out_float)
        pf_float = pq.ParquetFile(out_float / f_float)
        assert sorting_columns(pf_float, include_nulls=True) == [(col_idx, False, True)]
        vals = pf_float.read().column(col_name).to_pylist()
        assert vals[0] is None
        assert vals[1] == float("-inf")
        assert vals[2] == -1.0
        assert vals[3] == 0.0
        assert vals[4] == 0.0
        assert vals[5] == 1.0
        assert vals[6] == float("inf")
        assert math.isnan(vals[7])

    typed_df = spark.createDataFrame(
        [
            (
                decimal.Decimal("10.50"),
                datetime.datetime(2025, 5, 1, 12, 0, 0, tzinfo=datetime.timezone.utc),
                datetime.date(2025, 5, 1),
                True,
            ),
            (None, None, None, None),
            (
                decimal.Decimal("-2.25"),
                datetime.datetime(2024, 1, 1, 0, 0, 0, tzinfo=datetime.timezone.utc),
                datetime.date(2024, 1, 1),
                False,
            ),
            (
                decimal.Decimal("0.00"),
                datetime.datetime(2025, 1, 1, 6, 30, 0, tzinfo=datetime.timezone.utc),
                datetime.date(2025, 1, 1),
                False,
            ),
        ],
        schema="dec DECIMAL(10, 2), ts TIMESTAMP, dt DATE, flag BOOLEAN",
    )
    for col_idx, col_name in [(0, "dec"), (1, "ts"), (2, "dt"), (3, "flag")]:
        out_typed = tmp_path / f"sort_{col_name}"
        typed_df.coalesce(1).write.sortBy(col_name).parquet(str(out_typed))
        (f_typed,) = data_files(out_typed)
        pf_typed = pq.ParquetFile(out_typed / f_typed)
        assert sorting_columns(pf_typed, include_nulls=True) == [(col_idx, False, True)]
        vals = pf_typed.read().column(col_name).to_pylist()
        assert vals[0] is None
        assert vals[1:] == sorted(vals[1:])


@pytest.mark.skipif(is_jvm_spark(), reason="Standalone DataFrameWriter.sortBy saveAsTable is a Sail extension")
def test_save_as_table_sort_by_null_ordering_and_append_consistency(spark, tmp_path):
    table = f"t_sort_by_nulls_{re.sub(r'[^a-zA-Z0-9_]', '_', tmp_path.name)}"
    location = tmp_path / "tbl"
    previous_cs = spark.conf.get("spark.sql.caseSensitive")
    try:

        def assert_sorted_x(non_nulls, null_count):
            tbl = spark.read.table(table)
            assert [r.MyCol for r in tbl.orderBy(F.col("MyCol").asc_nulls_first()).collect()] == (
                [None] * null_count + non_nulls
            )
            assert [r.MyCol for r in tbl.orderBy(F.col("MyCol").asc_nulls_last()).collect()] == (
                non_nulls + [None] * null_count
            )

        df1 = spark.createDataFrame(
            [(0, 30, "b"), (1, 10, "c"), (0, None, "z"), (0, 10, "a"), (1, 20, None)],
            schema="p INT, MyCol INT, y STRING",
        )
        # Case-mismatched sortBy("mycol") canonicalizes catalog sort metadata to "MyCol".
        df1.coalesce(1).write.mode("overwrite").format("parquet").option("path", str(location)).sortBy(
            "mycol"
        ).saveAsTable(table)
        assert_sorted_x([10, 10, 20, 30], 1)

        # SaveMode::Ignore on an existing table with valid sortBy returns cleanly without writing new rows or files,
        # while invalid sortBy still fails resolution (consistent with DataFrameWriter.save and prior Sail behavior).
        files_before_ignore = data_files(location)
        df1.write.mode("ignore").format("parquet").option("path", str(location)).sortBy("mycol").saveAsTable(table)
        assert data_files(location) == files_before_ignore
        assert_sorted_x([10, 10, 20, 30], 1)

        with pytest.raises(Exception, match="UNRESOLVED_COLUMN"):
            df1.write.mode("ignore").format("parquet").option("path", str(location)).sortBy("missing").saveAsTable(
                table
            )
        assert data_files(location) == files_before_ignore
        assert_sorted_x([10, 10, 20, 30], 1)

        df2 = spark.createDataFrame(
            [(0, 99, "z"), (0, None, "m"), (0, 5, "a"), (0, 50, "k")],
            schema="p INT, MyCol INT, y STRING",
        )
        df2.coalesce(1).write.mode("append").format("parquet").saveAsTable(table)
        assert_sorted_x([5, 10, 10, 20, 30, 50, 99], 2)

        spark.sql(f"INSERT INTO {table} VALUES (0, 42, 'q'), (0, NULL, 'n'), (0, 1, 'a')")  # noqa: S608
        assert_sorted_x([1, 5, 10, 10, 20, 30, 42, 50, 99], 3)

        # Under caseSensitive=true, case-mismatched append sortBy is rejected while canonical name succeeds.
        spark.conf.set("spark.sql.caseSensitive", "true")
        df3 = spark.createDataFrame([(0, 7, "w"), (0, None, "u")], schema="p INT, MyCol INT, y STRING")
        with pytest.raises(Exception, match="UNRESOLVED_COLUMN"):
            df3.write.mode("append").format("parquet").sortBy("mycol").saveAsTable(table)
        df3.coalesce(1).write.mode("append").format("parquet").sortBy("MyCol").saveAsTable(table)
        assert_sorted_x([1, 5, 7, 10, 10, 20, 30, 42, 50, 99], 4)

        written = data_files(location)
        assert len(written) >= 4
        for rel in written:
            pf = pq.ParquetFile(location / rel)
            assert sorting_columns(pf, include_nulls=True) == [(1, False, True)]
            vals = pf.read().column("MyCol").to_pylist()
            non_nulls = [v for v in vals if v is not None]
            assert vals == [None] * (len(vals) - len(non_nulls)) + sorted(non_nulls)
    finally:
        spark.conf.set("spark.sql.caseSensitive", previous_cs)
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.skipif(is_jvm_spark(), reason="Standalone DataFrameWriter.sortBy saveAsTable is a Sail extension")
def test_parquet_catalog_sort_by_dual_case_insert_case_insensitive(spark, tmp_path):
    table = "parquet_dual_case_sort_by"
    location = tmp_path / "dual_case_sort_by"
    previous_cs = spark.conf.get("spark.sql.caseSensitive")
    try:
        spark.conf.set("spark.sql.caseSensitive", "true")
        df = spark.createDataFrame([(30, 1), (10, 2), (20, 3)], schema="x INT, X INT")
        df.coalesce(1).write.mode("overwrite").format("parquet").option("path", str(location)).sortBy("x").saveAsTable(
            table
        )
        files_after_create = set(data_files(location))
        assert len(files_after_create) == 1

        # Canonical catalog sort_by `"x"` must resolve unambiguously against `(x, X)` under caseSensitive=false.
        spark.conf.set("spark.sql.caseSensitive", "false")
        spark.sql(f"INSERT INTO {table} VALUES (50, 9), (5, 8), (25, 7)")  # noqa: S608

        files_after_insert = set(data_files(location))
        new_files = files_after_insert - files_after_create
        assert len(new_files) >= 1
        inserted_rows = []
        for rel in new_files:
            pf = pq.ParquetFile(location / rel)
            assert sorting_columns(pf, include_nulls=True) == [(0, False, True)]
            x_vals = pf.read().column("x").to_pylist()
            assert x_vals == sorted(x_vals)
            inserted_rows.extend(x_vals)
        assert sorted(inserted_rows) == [5, 25, 50]
    finally:
        spark.conf.set("spark.sql.caseSensitive", previous_cs)
        spark.sql(f"DROP TABLE IF EXISTS {table}")
