# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608

from __future__ import annotations

import json
from typing import TYPE_CHECKING
from urllib.parse import unquote

import pyarrow.parquet as pq
import pytest
from packaging.version import Version
from pyspark.sql import Row
from pyspark.sql import functions as F  # noqa: N812
from pyspark.sql.types import BooleanType, IntegerType, StructField, StructType

from pysail.testing.spark.utils.sql import escape_sql_identifier

if TYPE_CHECKING:
    from pathlib import Path

    from pyspark.sql import SparkSession

pytestmark = pytest.mark.integration


def _latest_metadata(table_path: Path) -> dict:
    for log_file in sorted((table_path / "_delta_log").glob("*.json"), reverse=True):
        with log_file.open("r", encoding="utf-8") as handle:
            for line in handle:
                action = json.loads(line)
                if "metaData" in action:
                    return action["metaData"]
    message = f"metadata action not found in {table_path / '_delta_log'}"
    raise AssertionError(message)


def _physical_name(metadata: dict, logical_name: str) -> str:
    schema = json.loads(metadata["schemaString"])
    field = next(field for field in schema["fields"] if field["name"] == logical_name)
    return field["metadata"]["delta.columnMapping.physicalName"]


def _latest_add(table_path: Path) -> dict:
    for log_file in sorted((table_path / "_delta_log").glob("*.json"), reverse=True):
        with log_file.open("r", encoding="utf-8") as handle:
            for line in handle:
                action = json.loads(line)
                if "add" in action:
                    return action["add"]
    message = f"add action not found in {table_path / '_delta_log'}"
    raise AssertionError(message)


def _add_parquet_data(table_path: Path, add: dict) -> dict[str, list]:
    data_path = table_path / unquote(add["path"])
    assert data_path.is_file()
    return pq.ParquetFile(data_path).read().to_pydict()


def _partition_values_only_properties(spark: SparkSession) -> str:
    # Delta 4.4 (used with Spark 4.2) writes partition columns into Parquet by default.
    # These regression tests need them absent from the file to exercise log-only values.
    properties = "'delta.columnMapping.mode' = 'name'"
    if Version(spark.version) >= Version("4.2"):
        properties += ", 'delta.writePartitionColumnsToParquet' = 'false'"
    return properties


def _nested_schema(value_field: str) -> StructType:
    return StructType(
        [
            StructField("id", IntegerType(), nullable=True),
            StructField(
                "details",
                StructType(
                    [
                        StructField(value_field, IntegerType(), nullable=True),
                        StructField("active", BooleanType(), nullable=True),
                    ]
                ),
                nullable=True,
            ),
        ]
    )


def test_sail_pruning_uses_only_physical_names_for_mapped_stats(
    delta_jvm_spark: SparkSession,
    spark: SparkSession,
    tmp_path: Path,
) -> None:
    table_path = tmp_path / "delta_spark_mapped_stats_name_collision"
    table_identifier = f"delta.`{escape_sql_identifier(str(table_path))}`"
    delta_jvm_spark.sql(
        f"""
        CREATE TABLE {table_identifier} (
            source_value BIGINT,
            target_value BIGINT
        )
        USING DELTA
        TBLPROPERTIES (
            'delta.columnMapping.mode' = 'name',
            'delta.dataSkippingStatsColumns' = 'source_value'
        )
        """
    )
    metadata = _latest_metadata(table_path)
    source_physical_name = _physical_name(metadata, "source_value")
    target_physical_name = _physical_name(metadata, "target_value")
    assert source_physical_name != target_physical_name

    escaped_renamed_target = escape_sql_identifier(source_physical_name)
    delta_jvm_spark.sql(f"ALTER TABLE {table_identifier} RENAME COLUMN target_value TO `{escaped_renamed_target}`")
    delta_jvm_spark.sql(f"INSERT INTO {table_identifier} VALUES (0, 100)")

    renamed_metadata = _latest_metadata(table_path)
    assert _physical_name(renamed_metadata, source_physical_name) == target_physical_name
    assert renamed_metadata["configuration"]["delta.dataSkippingStatsColumns"] == "source_value"
    add = _latest_add(table_path)
    assert json.loads(add["stats"]) == {
        "numRecords": 1,
        "minValues": {source_physical_name: 0},
        "maxValues": {source_physical_name: 0},
        "nullCount": {source_physical_name: 0},
    }
    assert _add_parquet_data(table_path, add) == {
        source_physical_name: [0],
        target_physical_name: [100],
    }

    renamed_target = F.col(f"`{source_physical_name}`")
    for metadata_as_data in ("false", "true"):
        rows = (
            spark.read.format("delta")
            .option("metadataAsDataRead", metadata_as_data)
            .load(str(table_path))
            .where(renamed_target > F.lit(50))
            .select(renamed_target.alias("target_value"))
            .collect()
        )
        assert [row.target_value for row in rows] == [100], metadata_as_data


def test_sail_replay_preserves_present_null_mapped_partition_value(
    delta_jvm_spark: SparkSession,
    spark: SparkSession,
    tmp_path: Path,
) -> None:
    table_path = tmp_path / "delta_spark_mapped_null_partition_collision"
    table_identifier = f"delta.`{escape_sql_identifier(str(table_path))}`"
    delta_jvm_spark.sql(
        f"""
        CREATE TABLE {table_identifier} (
            id INT,
            source_partition STRING,
            target_partition STRING
        )
        USING DELTA
        PARTITIONED BY (source_partition, target_partition)
        TBLPROPERTIES ({_partition_values_only_properties(delta_jvm_spark)})
        """
    )
    metadata = _latest_metadata(table_path)
    source_physical_name = _physical_name(metadata, "source_partition")
    target_physical_name = _physical_name(metadata, "target_partition")
    assert source_physical_name != target_physical_name

    escaped_target_logical_name = escape_sql_identifier(source_physical_name)
    delta_jvm_spark.sql(
        f"ALTER TABLE {table_identifier} RENAME COLUMN target_partition TO `{escaped_target_logical_name}`"
    )
    delta_jvm_spark.sql(f"INSERT INTO {table_identifier} VALUES (1, '10', CAST(NULL AS STRING))")

    renamed_metadata = _latest_metadata(table_path)
    assert _physical_name(renamed_metadata, source_physical_name) == target_physical_name
    id_physical_name = _physical_name(renamed_metadata, "id")
    add = _latest_add(table_path)
    assert add["partitionValues"] == {
        source_physical_name: "10",
        target_physical_name: None,
    }
    assert _add_parquet_data(table_path, add) == {id_physical_name: [1]}

    oracle_rows = delta_jvm_spark.sql(
        f"""
        SELECT id, source_partition, `{escaped_target_logical_name}` AS target_partition
        FROM {table_identifier}
        """
    ).collect()
    assert [(row.id, row.source_partition, row.target_partition) for row in oracle_rows] == [(1, "10", None)]

    observed = {}
    for source, metadata_as_data in (("eager", "false"), ("replay", "true")):
        frame = spark.read.format("delta").option("metadataAsDataRead", metadata_as_data).load(str(table_path))
        rows = frame.select(
            "id",
            "source_partition",
            F.col(f"`{source_physical_name}`").alias("target_partition"),
        ).collect()
        observed[source] = [(row.id, row.source_partition, row.target_partition) for row in rows]

    assert observed == {
        "eager": [(1, "10", None)],
        "replay": [(1, "10", None)],
    }


def test_sail_preserves_file_values_when_physical_name_matches_partition_logical_name(
    delta_jvm_spark: SparkSession,
    spark: SparkSession,
    tmp_path: Path,
) -> None:
    table_path = tmp_path / "delta_spark_file_partition_name_collision"
    table_identifier = f"delta.`{escape_sql_identifier(str(table_path))}`"
    delta_jvm_spark.sql(
        f"""
        CREATE TABLE {table_identifier} (
            source_value INT,
            target_partition INT
        )
        USING DELTA
        PARTITIONED BY (target_partition)
        TBLPROPERTIES (
            {_partition_values_only_properties(delta_jvm_spark)},
            'delta.dataSkippingStatsColumns' = 'source_value'
        )
        """
    )
    metadata = _latest_metadata(table_path)
    source_physical_name = _physical_name(metadata, "source_value")
    partition_physical_name = _physical_name(metadata, "target_partition")
    assert source_physical_name != partition_physical_name

    escaped_partition_logical_name = escape_sql_identifier(source_physical_name)
    delta_jvm_spark.sql(
        f"ALTER TABLE {table_identifier} RENAME COLUMN target_partition TO `{escaped_partition_logical_name}`"
    )
    delta_jvm_spark.sql(f"INSERT INTO {table_identifier} VALUES (1, 100), (2, 100)")

    renamed_metadata = _latest_metadata(table_path)
    assert _physical_name(renamed_metadata, "source_value") == source_physical_name
    assert _physical_name(renamed_metadata, source_physical_name) == partition_physical_name
    add = _latest_add(table_path)
    assert json.loads(add["stats"]) == {
        "numRecords": 2,
        "minValues": {source_physical_name: 1},
        "maxValues": {source_physical_name: 2},
        "nullCount": {source_physical_name: 0},
    }
    assert add["partitionValues"] == {partition_physical_name: "100"}
    assert _add_parquet_data(table_path, add) == {source_physical_name: [1, 2]}

    oracle_rows = delta_jvm_spark.sql(
        f"""
        SELECT source_value, `{escaped_partition_logical_name}` AS target_partition
        FROM {table_identifier}
        ORDER BY source_value
        """
    ).collect()
    expected = [(1, 100), (2, 100)]
    assert [(row.source_value, row.target_partition) for row in oracle_rows] == expected

    observed = {}
    for source, metadata_as_data in (("eager", "false"), ("replay", "true")):
        frame = spark.read.format("delta").option("metadataAsDataRead", metadata_as_data).load(str(table_path))
        rows = (
            frame.select(
                "source_value",
                F.col(f"`{source_physical_name}`").alias("target_partition"),
            )
            .orderBy("source_value")
            .collect()
        )
        observed[source] = [(row.source_value, row.target_partition) for row in rows]

    assert observed == {
        "eager": expected,
        "replay": expected,
    }


def test_delta_spark_nested_rename_is_readable_and_appendable_by_sail(
    delta_jvm_spark: SparkSession,
    spark: SparkSession,
    tmp_path: Path,
) -> None:
    table_path = tmp_path / "delta_spark_nested_mapping"
    table_identifier = f"delta.`{escape_sql_identifier(str(table_path))}`"
    delta_jvm_spark.sql(
        f"""
        CREATE TABLE {table_identifier} (
            id INT,
            details STRUCT<amount: INT, active: BOOLEAN>
        )
        USING DELTA
        TBLPROPERTIES ('delta.columnMapping.mode' = 'name')
        """
    )
    delta_jvm_spark.sql(
        f"""
        INSERT INTO {table_identifier}
        VALUES
            (1, named_struct('amount', 10, 'active', true)),
            (2, named_struct('amount', 20, 'active', false))
        """
    )
    data_files_before_rename = sorted(table_path.rglob("*.parquet"))

    delta_jvm_spark.sql(f"ALTER TABLE {table_identifier} RENAME COLUMN details.amount TO total")
    assert sorted(table_path.rglob("*.parquet")) == data_files_before_rename

    delta_jvm_spark.sql(
        f"""
        INSERT INTO {table_identifier}
        VALUES (3, named_struct('total', 30, 'active', true))
        """
    )

    frame = spark.read.format("delta").load(str(table_path))
    rows = frame.selectExpr("id", "details.total AS total", "details.active AS active").orderBy("id").collect()
    assert [(row.id, row.total, row.active) for row in rows] == [
        (1, 10, True),
        (2, 20, False),
        (3, 30, True),
    ]
    assert [row.id for row in frame.where("details.total >= 20").select("id").orderBy("id").collect()] == [2, 3]

    append = spark.createDataFrame(
        [Row(id=4, details=Row(total=40, active=False))],
        schema=_nested_schema("total"),
    )
    append.write.format("delta").mode("append").save(str(table_path))

    delta_jvm_spark.catalog.refreshByPath(str(table_path))
    rows = delta_jvm_spark.sql(
        f"""
        SELECT id, details.total AS total, details.active AS active
        FROM {table_identifier}
        ORDER BY id
        """
    ).collect()
    assert [(row.id, row.total, row.active) for row in rows] == [
        (1, 10, True),
        (2, 20, False),
        (3, 30, True),
        (4, 40, False),
    ]


def test_sail_nested_mapping_is_readable_and_appendable_by_delta_spark(
    delta_jvm_spark: SparkSession,
    spark: SparkSession,
    tmp_path: Path,
) -> None:
    table_path = tmp_path / "sail_nested_mapping"
    table_identifier = f"delta.`{escape_sql_identifier(str(table_path))}`"
    source = spark.createDataFrame(
        [
            Row(id=1, details=Row(amount=10, active=True)),
            Row(id=2, details=Row(amount=20, active=False)),
        ],
        schema=_nested_schema("amount"),
    )
    (source.write.format("delta").mode("overwrite").option("delta.columnMapping.mode", "name").save(str(table_path)))

    rows = delta_jvm_spark.sql(
        f"""
        SELECT id, details.amount AS amount, details.active AS active
        FROM {table_identifier}
        ORDER BY id
        """
    ).collect()
    assert [(row.id, row.amount, row.active) for row in rows] == [
        (1, 10, True),
        (2, 20, False),
    ]
    filtered = delta_jvm_spark.sql(
        f"""
        SELECT id
        FROM {table_identifier}
        WHERE details.amount >= 20
        ORDER BY id
        """
    ).collect()
    assert [row.id for row in filtered] == [2]

    delta_jvm_spark.sql(
        f"""
        INSERT INTO {table_identifier}
        VALUES (3, named_struct('amount', 30, 'active', true))
        """
    )

    frame = spark.read.format("delta").load(str(table_path))
    rows = frame.selectExpr("id", "details.amount AS amount", "details.active AS active").orderBy("id").collect()
    assert [(row.id, row.amount, row.active) for row in rows] == [
        (1, 10, True),
        (2, 20, False),
        (3, 30, True),
    ]


@pytest.mark.parametrize("upgrader", ["sail", "delta-spark"])
def test_read_and_append_after_column_mapping_upgrade(delta_jvm_spark, spark, tmp_path, upgrader):
    path = tmp_path / "upgrade"
    identifier = f"delta.`{escape_sql_identifier(str(path))}`"
    spark.range(1).write.format("delta").save(str(path))
    writer, reader = (spark, delta_jvm_spark) if upgrader == "sail" else (delta_jvm_spark, spark)
    writer.sql(
        f"ALTER TABLE {identifier} SET TBLPROPERTIES ('delta.minReaderVersion' = '2', "
        "'delta.minWriterVersion' = '5', 'delta.columnMapping.mode' = 'name')"
    ).collect()
    reader.range(1, 2).write.format("delta").mode("append").save(str(path))
    for session in (writer, reader):
        assert session.sql(f"SELECT id FROM {identifier} ORDER BY id").collect() == [(0,), (1,)]


@pytest.mark.spark(version=">=4.2", reason="Delta Spark 4.4 added the materializePartitionColumns writer feature")
@pytest.mark.parametrize("creator", ["sail", "delta-spark"])
def test_mapped_partition_materialization_across_writers(delta_jvm_spark, spark, tmp_path, creator):
    path = tmp_path / "partition_upgrade"
    identifier = f"delta.`{escape_sql_identifier(str(path))}`"
    first, second = (spark, delta_jvm_spark) if creator == "sail" else (delta_jvm_spark, spark)
    first.sql(
        f"CREATE TABLE {identifier} (id INT, part STRING) USING DELTA PARTITIONED BY (part) "
        "TBLPROPERTIES ('delta.columnMapping.mode'='name', 'delta.writePartitionColumnsToParquet'='false')"
    ).collect()
    metadata = _latest_metadata(path)
    physical_id = _physical_name(metadata, "id")
    physical_part = _physical_name(metadata, "part")
    expected = []
    for index, (writer, materialized) in enumerate([(first, False), (second, True), (first, True), (spark, False)]):
        if index == 1:
            writer.sql(
                f"ALTER TABLE {identifier} SET TBLPROPERTIES ('delta.enableMaterializePartitionColumnsFeature'='true')"
            ).collect()
        if index == 3:
            delta_jvm_spark.sql(f"ALTER TABLE {identifier} DROP FEATURE materializePartitionColumns").collect()
        writer.sql(f"INSERT INTO {identifier} VALUES ({index}, 'p{index}')").collect()
        add = _latest_add(path)
        assert add["partitionValues"] == {physical_part: f"p{index}"}
        physical = {physical_id: [index]}
        if materialized:
            physical[physical_part] = [f"p{index}"]
        assert _add_parquet_data(path, add) == physical
        expected.append((index, f"p{index}"))
        for session in (first, second):
            assert session.sql(f"SELECT id, part FROM {identifier} ORDER BY id").collect() == expected
