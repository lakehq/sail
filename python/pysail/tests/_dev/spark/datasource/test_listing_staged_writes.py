# SPDX-License-Identifier: Apache-2.0

import time

import pytest
from pyspark.errors.exceptions.connect import SparkConnectGrpcException
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

from pysail.testing.spark.utils.common import is_jvm_spark

_JVM_FORMATS = ["parquet", "csv", "json", "text"]
_SAIL_ONLY_FORMATS = ["arrow", "avro"]
_ALL_FORMATS = _JVM_FORMATS + _SAIL_ONLY_FORMATS

_EXEC_NAMES = {
    "parquet": "ParquetWriteExec",
    "csv": "CsvWriteExec",
    "json": "JsonWriteExec",
    "text": "TextWriteExec",
    "arrow": "ArrowWriteExec",
    "avro": "AvroWriteExec",
}


def _write_df(df, fmt: str, path: str, mode: str = "overwrite", **options):
    writer = df.write.format(fmt).mode(mode)
    for k, v in options.items():
        writer = writer.option(k, v)
    writer.save(path)


def _read_rows(spark, fmt: str, path: str, **options):
    reader = spark.read.format(fmt)
    for k, v in options.items():
        reader = reader.option(k, v)
    return sorted(tuple(r) for r in reader.load(path).collect())


@pytest.mark.parametrize("fmt", _ALL_FORMATS)
def test_staged_overwrite_atomicity_on_failure(spark, tmp_path, fmt):
    if is_jvm_spark():
        pytest.skip("JVM Spark deletes target directory before writing on overwrite")

    target = tmp_path / f"atomic_{fmt}"
    path = str(target)
    if fmt == "text":
        seed = spark.createDataFrame([("keep_1",), ("keep_2",)], ["value"])
    else:
        seed = spark.createDataFrame([(1, "keep_1"), (2, "keep_2")], ["id", "name"])

    write_opts = {"header": "true"} if fmt == "csv" else {}
    _write_df(seed, fmt, path, mode="overwrite", **write_opts)
    assert (target / "_SUCCESS").exists()
    expected = _read_rows(spark, fmt, path, **write_opts)

    # Trigger an arithmetic runtime failure mid-query during mode("overwrite").
    spark.conf.set("spark.sql.ansi.enabled", "true")
    try:
        if fmt == "text":
            bad = spark.range(0, 10, 1, 4).selectExpr("CAST(100 / (id - 5) AS STRING) AS value")
        else:
            bad = spark.range(0, 10, 1, 4).selectExpr("CAST(id AS INT) AS id", "CAST(100 / (id - 5) AS STRING) AS name")
        with pytest.raises(SparkConnectGrpcException):
            _write_df(bad, fmt, path, mode="overwrite", **write_opts)
    finally:
        spark.conf.unset("spark.sql.ansi.enabled")

    # Old files and _SUCCESS must remain completely intact, and all _staged-* files must drain.
    assert (target / "_SUCCESS").exists()
    deadline = time.monotonic() + 5.0
    leftovers = [p.name for p in target.iterdir() if p.name.startswith("_staged-")]
    while leftovers and time.monotonic() < deadline:
        time.sleep(0.05)
        leftovers = [p.name for p in target.iterdir() if p.name.startswith("_staged-")]
    assert leftovers == []
    assert _read_rows(spark, fmt, path, **write_opts) == expected


@pytest.mark.parametrize("fmt", _ALL_FORMATS)
def test_save_modes_append_error_ignore(spark, tmp_path, fmt):
    if fmt in _SAIL_ONLY_FORMATS and is_jvm_spark():
        pytest.skip(f"{fmt} format is Sail-specific in default test env")

    target = tmp_path / f"modes_{fmt}"
    path = str(target)
    write_opts = {"header": "true"} if fmt == "csv" else {}
    if fmt == "text":
        df1 = spark.createDataFrame([("row1",)], ["value"])
        df2 = spark.createDataFrame([("row2",)], ["value"])
    else:
        df1 = spark.createDataFrame([(1, "a")], ["id", "name"])
        df2 = spark.createDataFrame([(2, "b")], ["id", "name"])

    _write_df(df1, fmt, path, mode="error", **write_opts)
    first_rows = _read_rows(spark, fmt, path, **write_opts)

    with pytest.raises(SparkConnectGrpcException):
        _write_df(df2, fmt, path, mode="error", **write_opts)
    assert _read_rows(spark, fmt, path, **write_opts) == first_rows

    _write_df(df2, fmt, path, mode="ignore", **write_opts)
    assert _read_rows(spark, fmt, path, **write_opts) == first_rows

    _write_df(df2, fmt, path, mode="append", **write_opts)
    appended = _read_rows(spark, fmt, path, **write_opts)
    if fmt == "text":
        assert appended == [("row1",), ("row2",)]
    elif fmt == "csv":
        assert appended == [("1", "a"), ("2", "b")]
    else:
        assert appended == [(1, "a"), (2, "b")]


@pytest.mark.parametrize("fmt", ["csv", "json", "text"])
def test_self_referencing_overwrite(spark, tmp_path, fmt):
    if is_jvm_spark():
        pytest.skip("JVM Spark forbids reading and overwriting the same path without staging")

    target = tmp_path / f"self_overwrite_{fmt}"
    path = str(target)
    if fmt == "text":
        seed = spark.createDataFrame([("a",), ("b",), ("c",)], ["value"])
        _write_df(seed, fmt, path, mode="overwrite")
        df = spark.read.text(path).selectExpr("upper(value) AS value")
        _write_df(df, fmt, path, mode="overwrite")
        assert _read_rows(spark, fmt, path) == [("A",), ("B",), ("C",)]
    elif fmt == "csv":
        seed = spark.createDataFrame([(1, "x"), (2, "y")], ["id", "name"])
        _write_df(seed, fmt, path, mode="overwrite", header="true")
        df = spark.read.option("header", "true").csv(path).selectExpr("id", "upper(name) AS name")
        _write_df(df, fmt, path, mode="overwrite", header="true")
        assert _read_rows(spark, fmt, path, header="true") == [("1", "X"), ("2", "Y")]
    else:
        seed = spark.createDataFrame([(1, "x"), (2, "y")], ["id", "name"])
        _write_df(seed, fmt, path, mode="overwrite")
        df = spark.read.json(path).selectExpr("id + 10 AS id", "upper(name) AS name")
        _write_df(df, fmt, path, mode="overwrite")
        rows = sorted((r.id, r.name) for r in spark.read.json(path).collect())
        assert rows == [(11, "X"), (12, "Y")]


@pytest.mark.parametrize("fmt", _ALL_FORMATS)
def test_repartition_multi_file_and_max_records_per_file(spark, tmp_path, fmt):
    if fmt in _SAIL_ONLY_FORMATS and is_jvm_spark():
        pytest.skip(f"{fmt} format is Sail-specific in default test env")

    target = tmp_path / f"multi_{fmt}"
    path = str(target)
    if fmt == "text":
        df = spark.range(0, 10, 1, 1).selectExpr("CAST(id AS STRING) AS value").repartition(4)
    else:
        df = (
            spark.range(0, 10, 1, 1)
            .selectExpr("CAST(id AS INT) AS id", "concat('v', CAST(id AS STRING)) AS name")
            .repartition(4)
        )

    opts = {"header": "true"} if fmt == "csv" else {}
    _write_df(df, fmt, path, mode="overwrite", maxRecordsPerFile="2", **opts)

    part_files = sorted(p for p in target.iterdir() if p.name.startswith("part-"))
    # 10 rows across 4 partitions with maxRecordsPerFile=2 -> at least 5 part files.
    assert len(part_files) >= 5
    if fmt == "csv":
        for pf in part_files:
            lines = pf.read_text(encoding="utf-8").splitlines()
            assert lines[0] == "id,name"

    if fmt == "text":
        got = sorted(r.value for r in spark.read.text(path).collect())
        assert got == sorted(str(i) for i in range(10))
    elif fmt == "csv":
        got = sorted((int(r.id), r.name) for r in spark.read.option("header", "true").csv(path).collect())
        assert got == [(i, f"v{i}") for i in range(10)]
    else:
        got = sorted((int(r.id), r.name) for r in spark.read.format(fmt).load(path).collect())
        assert got == [(i, f"v{i}") for i in range(10)]


@pytest.mark.parametrize("fmt", _ALL_FORMATS)
def test_zero_row_writes_and_write_success_file_option(spark, tmp_path, fmt):
    if fmt in _SAIL_ONLY_FORMATS and is_jvm_spark():
        pytest.skip(f"{fmt} format is Sail-specific in default test env")

    target = tmp_path / f"empty_{fmt}"
    path = str(target)
    if fmt == "text":
        schema = StructType([StructField("value", StringType(), True)])
    else:
        schema = StructType([StructField("id", IntegerType(), True), StructField("name", StringType(), True)])
    empty_df = spark.createDataFrame([], schema=schema)

    opts = {"header": "true"} if fmt == "csv" else {}
    if not is_jvm_spark():
        opts["writeSuccessFile"] = "false"
    _write_df(empty_df, fmt, path, mode="overwrite", **opts)

    if not is_jvm_spark():
        assert not (target / "_SUCCESS").exists()
        part_files = [p for p in target.iterdir() if p.name.startswith("part-")]
        assert len(part_files) == 1
        if fmt == "csv":
            assert part_files[0].read_text(encoding="utf-8") == "id,name\n"

    read_opts = {"header": "true"} if fmt == "csv" else {}
    if fmt in ("json", "text"):
        assert spark.read.schema(schema).format(fmt).load(path).collect() == []
    else:
        assert spark.read.format(fmt).options(**read_opts).load(path).collect() == []

    # Also verify uncompressed 0-row header=false CSV writes a 0-byte part file cleanly.
    if fmt == "csv":
        no_hdr = tmp_path / "empty_csv_no_header"
        _write_df(empty_df, "csv", str(no_hdr), mode="overwrite", header="false")
        if not is_jvm_spark():
            part_files = [p for p in no_hdr.iterdir() if p.name.startswith("part-")]
            assert len(part_files) == 1
            assert part_files[0].stat().st_size == 0
        assert spark.read.schema(schema).csv(str(no_hdr)).collect() == []


@pytest.mark.parametrize("fmt", ["csv", "json", "text"])
@pytest.mark.parametrize(
    ("codec", "ext"),
    [
        ("gzip", ".gz"),
        ("bzip2", ".bz2"),
        ("xz", ".xz"),
        ("zstd", ".zst"),
    ],
)
def test_compressed_staged_writes(spark, tmp_path, fmt, codec, ext):
    if is_jvm_spark() and codec in ("xz", "zstd"):
        pytest.skip(f"JVM Spark codec test skipped for {codec}")

    target = tmp_path / f"comp_{fmt}_{codec}"
    path = str(target)
    if fmt == "text":
        df = spark.createDataFrame([("alpha",), ("beta",), (None,)], ["value"])
        _write_df(df, fmt, path, mode="overwrite", compression=codec)
        files = [p.name for p in target.iterdir() if p.name.startswith("part-")]
        assert len(files) >= 1
        assert all(name.endswith(f".txt{ext}") for name in files)
        got = sorted(r.value for r in spark.read.text(path).collect())
        assert got == ["", "alpha", "beta"]
    elif fmt == "csv":
        df = spark.createDataFrame([(1, "a"), (2, "b")], ["id", "name"])
        _write_df(df, fmt, path, mode="overwrite", header="true", compression=codec)
        files = [p.name for p in target.iterdir() if p.name.startswith("part-")]
        assert len(files) >= 1
        assert all(name.endswith(f".csv{ext}") for name in files)
        got = sorted((int(r.id), r.name) for r in spark.read.option("header", "true").csv(path).collect())
        assert got == [(1, "a"), (2, "b")]
    else:
        df = spark.createDataFrame([(1, "a"), (2, "b")], ["id", "name"])
        _write_df(df, fmt, path, mode="overwrite", compression=codec)
        files = [p.name for p in target.iterdir() if p.name.startswith("part-")]
        assert len(files) >= 1
        assert all(name.endswith(f".json{ext}") for name in files)
        got = sorted((int(r.id), r.name) for r in spark.read.json(path).collect())
        assert got == [(1, "a"), (2, "b")]


@pytest.mark.parametrize("fmt", _ALL_FORMATS)
def test_partitioned_overflow_spill_and_explain_plan(spark, tmp_path, fmt):
    if is_jvm_spark():
        pytest.skip("Sail-specific maxOpenFilesPerTask and EXPLAIN node name check")

    target = tmp_path / f"part_spill_{fmt}"
    path = str(target)
    if fmt == "text":
        df = spark.range(0, 12, 1, 1).selectExpr("CAST(id AS STRING) AS value", "CAST(id % 6 AS INT) AS p")
        writer = df.write.format(fmt).mode("overwrite").partitionBy("p").option("maxOpenFilesPerTask", "2")
        writer.save(path)
        got = sorted((r.value, int(r.p)) for r in spark.read.text(path).collect())
        assert got == sorted((str(i), i % 6) for i in range(12))
    else:
        df = spark.range(0, 12, 1, 1).selectExpr("CAST(id AS INT) AS id", "CAST(id % 6 AS INT) AS p")
        opts = {"header": "true"} if fmt == "csv" else {}
        part_writer = (
            df.coalesce(1).write.format(fmt).mode("overwrite").partitionBy("p").option("maxOpenFilesPerTask", "2")
        )
        if fmt == "csv":
            part_writer = part_writer.option("header", "true")
        part_writer.save(path)
        read_df = spark.read.format(fmt).options(**opts).load(path)
        got = sorted((int(r.id), int(r.p)) for r in read_df.collect())
        assert got == [(i, i % 6) for i in range(12)]

    # Verify EXPLAIN physical plan displays the dedicated format WriteExec + FileWriteCommitExec
    # and zero DataSinkExec / FileDeleteExec / HivePartitionWriteExec.
    explain_target = tmp_path / f"explain_tbl_{fmt}"
    cols = "(value STRING, p INT)" if fmt == "text" else "(id INT, p INT)"
    vals = "('a', 1)" if fmt == "text" else "(1, 1)"
    tbl = f"tbl_explain_{fmt}"
    spark.sql(f"DROP TABLE IF EXISTS {tbl}")
    try:
        spark.sql(f"CREATE TABLE {tbl} {cols} USING {fmt} PARTITIONED BY (p) LOCATION '{explain_target}'")
        plan_rows = spark.sql(f"EXPLAIN EXTENDED INSERT OVERWRITE {tbl} VALUES {vals}").collect()  # noqa: S608
        plan_text = "\n".join(str(r[0]) for r in plan_rows)
        assert _EXEC_NAMES[fmt] in plan_text, plan_text
        assert "FileWriteCommitExec" in plan_text, plan_text
        assert "DataSinkExec" not in plan_text, plan_text
        assert "FileDeleteExec" not in plan_text, plan_text
        assert "HivePartitionWriteExec" not in plan_text, plan_text
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {tbl}")
