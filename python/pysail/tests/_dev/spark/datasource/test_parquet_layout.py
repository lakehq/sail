# SPDX-License-Identifier: Apache-2.0

import re

import pyarrow.parquet as pq
import pytest
from pyspark.sql import Row
from pyspark.sql import functions as F  # noqa: N812

from pysail.testing.spark.utils.common import is_jvm_spark

_UUID = r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}"
# A file in a partition directory has a dot before its counter, as it has for Spark.
_PART_FILE_RE = re.compile(
    rf"^part-(?P<partition>\d{{5,}})-(?P<uuid>{_UUID})[-.]c(?P<counter>\d{{3}})(?:\.[a-z0-9]+)?\.parquet$"
)


def data_files(path):
    """Returns the data files under the path, relative to the path."""
    return sorted(p.relative_to(path) for p in path.rglob("*") if p.is_file() and not p.name.startswith(("_", ".")))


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
    spark.range(0, 100, 1, 4).write.parquet(str(path))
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
    spark.range(0, 10, 1, 2).write.parquet(str(path))
    before = {f: (path / f).read_bytes() for f in data_files(path)}
    (first,) = write_ids(path)

    spark.range(10, 20, 1, 2).write.mode("append").parquet(str(path))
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
    spark.range(0, 10, 1, 2).write.parquet(str(path))
    (first,) = write_ids(path)
    spark.range(0, 3).write.mode("append").json(str(path))
    (path / "stray.txt").write_text("stray")
    (path / ".hidden").write_text("hidden")
    (path / "nested").mkdir()
    (path / "nested" / "old.parquet").write_bytes(b"old")

    spark.range(10, 20, 1, 2).write.mode("overwrite").parquet(str(path))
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


@pytest.mark.parametrize(
    ("partitions", "limit"),
    [
        (lambda df: df, 1),
        (lambda df: df.repartition(3), 3),
        (lambda df: df.repartition(3, "id"), 3),
        (lambda df: df.repartition("p"), 1),
        (lambda df: df.coalesce(2), 2),
    ],
    ids=["plain", "repartition(3)", "repartition(3, id)", "repartition(p)", "coalesce(2)"],
)
@pytest.mark.parametrize(
    "operation",
    [
        lambda df: df.selectExpr("id + 0 AS id", "p"),
        lambda df: df.filter("id >= 0"),
        lambda df: df.groupBy("id", "p").count().drop("count"),
    ],
    ids=["projection", "filter", "aggregate"],
)
@pytest.mark.skipif(is_jvm_spark(), reason="Sail writes one file for each key unless the query defines the partitions")
def test_parquet_partitioned_write_file_count_after_operation(spark, tmp_path, partitions, limit, operation):
    rows, keys = 20_000, 50
    df = spark.range(0, rows, 1, 4).selectExpr("id", f"id % {keys} AS p")
    path = tmp_path / "table"
    operation(partitions(df)).write.partitionBy("p").parquet(str(path))
    files = check_partitioned_rows(spark, path, rows, keys)
    # The rows of a key are written by one task when the rows are repartitioned for the operation,
    # and never by more tasks than the partitions that the query asks for.
    assert keys <= len(files) <= limit * keys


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
        assert rows == 20_000, name  # noqa: PLR2004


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
    spark.range(0, 10, 1, 1).write.option("compression", compression).parquet(str(path))
    (file,) = data_files(path)
    assert _PART_FILE_RE.match(file.name) is not None
    assert file.name.endswith(f"-c000{suffix}")
    if codec is not None:
        assert pq.ParquetFile(path / file).metadata.row_group(0).column(0).compression == codec
    assert sorted(r.id for r in spark.read.parquet(str(path)).collect()) == list(range(10))


def test_parquet_write_uncompressed_file_name(spark, tmp_path):
    path = tmp_path / "uncompressed"
    spark.range(0, 10, 1, 1).write.option("compression", "uncompressed").parquet(str(path))
    (file,) = data_files(path)
    assert re.fullmatch(rf"part-00000-{_UUID}-c000\.parquet", file.name) is not None


def test_parquet_sorted_write_reads_back_in_file_name_order(spark, tmp_path):
    path = tmp_path / "sorted"
    spark.range(0, 1000, 1, 4).orderBy(F.col("id").desc()).write.parquet(str(path))
    values = []
    for file in data_files(path):
        values.extend(pq.read_table(path / file).column("id").to_pylist())
    assert values == list(range(999, -1, -1))
    assert_success_marker(path)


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
