# SPDX-License-Identifier: Apache-2.0

"""The hidden `_metadata` column of Delta Lake tables, which Spark exposes as well."""

import json

import pytest
from pyspark.errors import AnalysisException
from pyspark.sql import functions as F  # noqa: N812

from pysail.testing.spark.session import spark_connect_server
from pysail.tests._dev.spark.delta.utils import write_delta_with_row_groups


def _data_files(location):
    return sorted(path for path in location.glob("*.parquet"))


def test_delta_metadata_values(spark, tmp_path):
    location = tmp_path / "delta file metadata"
    spark.createDataFrame([(1,), (2,)], ["id"]).coalesce(1).write.format("delta").save(str(location))
    spark.createDataFrame([(3,), (4,)], ["id"]).coalesce(1).write.format("delta").mode("append").save(str(location))
    files = _data_files(location)
    assert len(files) == 2

    df = spark.read.format("delta").load(str(location))
    assert df.columns == ["id"]
    rows = df.select("id", "_metadata.*", F.input_file_name().alias("ifn")).collect()
    assert len(rows) == 4
    for row in rows:
        data_file = location / row.file_name
        assert data_file in files
        assert row.file_path == "file:/" + data_file.as_uri().removeprefix("file:///")
        assert row.ifn == data_file.as_uri()
        assert row.file_size == data_file.stat().st_size
        assert (row.file_block_start, row.file_block_length) == (0, row.file_size)
    assert len({row.file_name for row in rows}) == 2
    # Each row has the metadata of the file that contains it.
    by_file = {}
    for row in rows:
        by_file.setdefault(row.file_name, set()).add(row.id)
    assert sorted(map(sorted, by_file.values())) == [[1, 2], [3, 4]]


def test_delta_metadata_in_sql_and_aggregations(spark, tmp_path):
    location = tmp_path / "delta_metadata_sql"
    spark.range(4).coalesce(1).write.format("delta").save(str(location))
    spark.range(4, 6).coalesce(1).write.format("delta").mode("append").save(str(location))
    rows = spark.sql(
        f"SELECT _metadata.file_name, count(*) AS n FROM delta.`{location}` GROUP BY _metadata.file_name"  # noqa: S608
    ).collect()
    assert sorted(row.n for row in rows) == [2, 4]
    assert spark.sql(f"SELECT count(*) FROM delta.`{location}` WHERE _metadata.file_size > 0").first()[0] == 6  # noqa: S608
    assert spark.sql(f"SELECT t._metadata.file_name FROM delta.`{location}` t LIMIT 1").count() == 1  # noqa: S608
    with pytest.raises(AnalysisException):
        spark.read.format("delta").load(str(location)).groupBy("id").count().select("_metadata").collect()


def test_delta_metadata_is_not_computed_when_unreferenced(spark, tmp_path):
    location = tmp_path / "delta_metadata_plan"
    spark.range(4).write.format("delta").save(str(location))
    plan = spark.sql(f"EXPLAIN EXTENDED SELECT id FROM delta.`{location}` WHERE id > 1").collect()[0][0]  # noqa: S608
    assert "file_metadata" not in plan


def test_delta_metadata_with_dml(spark, tmp_path):
    location = tmp_path / "delta_metadata_dml"
    spark.range(6).coalesce(1).write.format("delta").save(str(location))
    spark.sql(f"DELETE FROM delta.`{location}` WHERE id = 1")  # noqa: S608
    spark.sql(f"UPDATE delta.`{location}` SET id = id + 100 WHERE id = 2")  # noqa: S608
    df = spark.read.format("delta").load(str(location))
    assert sorted(row.id for row in df.collect()) == [0, 3, 4, 5, 102]
    rows = df.select("id", "_metadata.file_name").collect()
    assert len(rows) == 5
    assert {(location / row.file_name).exists() for row in rows} == {True}


@pytest.fixture(scope="module")
def remote():
    with spark_connect_server(envs={"SAIL_EXECUTION__DEFAULT_PARALLELISM": "4"}) as server:
        yield server.remote


@pytest.mark.parametrize("column_mapping", ["none", "name"])
def test_delta_metadata_block_matches_input_file_block_with_deletion_vectors(spark, tmp_path, column_mapping):
    path = tmp_path / "dv_file_metadata"
    write_delta_with_row_groups(path, column_mapping, include_stats=True, value_padding=512)
    spark.sql(f"DELETE FROM delta.`{path}` WHERE id < 4096 AND id % 7 = 0")  # noqa: S608
    actions = [
        json.loads(line) for line in (path / "_delta_log" / "00000000000000000001.json").read_text().splitlines()
    ]
    assert any(action.get("add", {}).get("deletionVector", {}).get("cardinality", 0) > 0 for action in actions)
    df = spark.read.format("delta").option("metadataAsDataRead", "false").load(str(path))
    rows = df.select(
        "id",
        "_metadata.file_name",
        "_metadata.file_block_start",
        "_metadata.file_block_length",
        F.input_file_block_start().alias("block_start"),
        F.input_file_block_length().alias("block_length"),
    ).collect()
    assert rows
    assert len({(row.file_block_start, row.file_block_length) for row in rows}) > 1
    for row in rows:
        assert (row.file_block_start, row.file_block_length) == (row.block_start, row.block_length)
        assert (path / row.file_name).exists()
