# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608
"""Table replacement (`REPLACE TABLE`, `saveAsTable` overwrite, `writeTo` replace) for Delta tables in Unity."""

from __future__ import annotations

import json
import time
import uuid
from typing import TYPE_CHECKING
from urllib.parse import unquote

import pyarrow.parquet as pq
import pytest
import requests
from pyspark.sql.functions import col
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

from pysail.testing.spark.session import spark_session_factory
from pysail.tests._dev.spark.catalog.unity.conftest import (
    _actions,
    _columns,
    _create_table_with_table_api,
    _create_unity_managed_delta_table,
    _delta_api_table,
    _location_to_path,
    _table_location,
    _unity_column,
    _unity_delta_commit_info,
    _unity_table_info,
    _unity_table_parts,
)
from pysail.tests._dev.spark.delta.utils import _commits

if TYPE_CHECKING:
    from pathlib import Path

    from pyspark.sql import SparkSession


def _latest_commit(location: Path) -> tuple[int, list[dict]]:
    """Returns the version and the actions of the latest published commit."""
    commits = _commits(location)
    assert commits, f"no published Delta commit in {location}"
    return max(commits.items())


def _rows(spark: SparkSession, table: str, order_by: str) -> list[tuple]:
    return [tuple(row) for row in spark.sql(f"SELECT * FROM {table} ORDER BY {order_by}").collect()]


def test_save_as_table_overwrite_replaces_managed_delta_table(
    spark: SparkSession, unity_rest_url: str, database: str
) -> None:
    table = f"{database}.t"
    # The table does not exist, so it is created.
    first = spark.createDataFrame([(1, "one"), (2, "two")], schema="id INT, name STRING")
    first.write.format("delta").mode("overwrite").saveAsTable(table)
    created = _unity_table_info(unity_rest_url, table)
    assert created["table_type"] == "MANAGED"
    location = _location_to_path(_table_location(spark, table))
    assert _rows(spark, table, "id") == [(1, "one"), (2, "two")]
    version, _ = _latest_commit(location)

    # The existing table is replaced with one commit.
    second = spark.createDataFrame([(3, "three")], schema="id INT, name STRING")
    second.write.format("delta").mode("overwrite").saveAsTable(table)
    assert _rows(spark, table, "id") == [(3, "three")]
    replaced_version, actions = _latest_commit(location)
    assert replaced_version == version + 1
    assert _actions(actions, "remove")
    assert _actions(actions, "add")

    # The schema is replaced in the Delta log and in the catalog with the same commit.
    third = spark.createDataFrame([("a", 1.5, 7)], schema="key STRING, value DOUBLE, part INT")
    (
        third.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .partitionBy("part")
        .saveAsTable(table)
    )
    assert _rows(spark, table, "key") == [("a", 1.5, 7)]
    schema_version, actions = _latest_commit(location)
    assert schema_version == version + 2
    (metadata,) = _actions(actions, "metaData")
    assert metadata["partitionColumns"] == ["part"]
    assert _columns(unity_rest_url, table) == [("key", "STRING"), ("value", "DOUBLE"), ("part", "INT")]

    replaced = _unity_table_info(unity_rest_url, table)
    assert replaced["table_id"] == created["table_id"]
    assert replaced["storage_location"] == created["storage_location"]
    assert replaced["table_type"] == "MANAGED"

    # The replaced table accepts further writes.
    spark.sql(f"INSERT INTO {table} VALUES ('b', 2.5, 8)")
    assert _rows(spark, table, "key") == [("a", 1.5, 7), ("b", 2.5, 8)]


def test_write_to_replace_managed_delta_table(spark: SparkSession, unity_rest_url: str, database: str) -> None:
    table = f"{database}.t"
    frame = spark.createDataFrame([(1, "one")], schema="id INT, name STRING")
    with pytest.raises(Exception, match="TABLE_OR_VIEW_NOT_FOUND"):
        frame.writeTo(table).using("delta").replace()
    with pytest.raises(Exception, match=r"(?i)not found|does not exist|cannot be found"):
        spark.table(table).collect()

    frame.writeTo(table).using("delta").createOrReplace()
    created = _unity_table_info(unity_rest_url, table)
    location = _location_to_path(_table_location(spark, table))
    assert _rows(spark, table, "id") == [(1, "one")]
    version, _ = _latest_commit(location)

    spark.createDataFrame([(2, "two")], schema="id INT, name STRING").writeTo(table).using("delta").createOrReplace()
    assert _rows(spark, table, "id") == [(2, "two")]
    spark.createDataFrame([(3, "three")], schema="id INT, name STRING").writeTo(table).using("delta").replace()
    assert _rows(spark, table, "id") == [(3, "three")]

    replaced_version, _ = _latest_commit(location)
    assert replaced_version == version + 2
    replaced = _unity_table_info(unity_rest_url, table)
    assert replaced["table_id"] == created["table_id"]
    assert replaced["storage_location"] == created["storage_location"]


def test_sql_replace_managed_delta_table(
    spark: SparkSession,
    unity_rest_url: str,
    unity_uses_delta_api: bool,  # noqa: FBT001
    database: str,
) -> None:
    table = f"{database}.t"
    with pytest.raises(Exception, match=r"(?i)not found|cannot be found"):
        spark.sql(f"REPLACE TABLE {table} (id INT) USING delta")
    with pytest.raises(Exception, match=r"(?i)not found|cannot be found"):
        spark.sql(f"REPLACE TABLE {table} USING delta AS SELECT 1 AS id")

    spark.sql(f"CREATE OR REPLACE TABLE {table} (id INT, name STRING) USING delta TBLPROPERTIES ('team'='a')")
    created = _unity_table_info(unity_rest_url, table)
    assert created["table_type"] == "MANAGED"
    location = _location_to_path(_table_location(spark, table))
    spark.sql(f"INSERT INTO {table} VALUES (1, 'one'), (2, 'two')")
    version, actions = _latest_commit(location)
    (data_file,) = _actions(actions, "add")

    # The statement without a query replaces the metadata and removes the data with one commit.
    spark.sql(
        f"CREATE OR REPLACE TABLE {table} (key STRING, value DOUBLE, part INT) USING delta "
        "PARTITIONED BY (part) COMMENT 'replaced' TBLPROPERTIES ('owner-team'='b')"
    )
    assert _rows(spark, table, "key") == []
    replaced_version, actions = _latest_commit(location)
    assert replaced_version == version + 1
    (metadata,) = _actions(actions, "metaData")
    assert [field["name"] for field in json.loads(metadata["schemaString"])["fields"]] == ["key", "value", "part"]
    assert metadata["partitionColumns"] == ["part"]
    assert metadata["description"] == "replaced"
    assert [action["path"] for action in _actions(actions, "remove")] == [data_file["path"]]
    # The table keeps its identity and its protocol properties, and loses its other properties.
    configuration = metadata["configuration"]
    assert configuration["io.unitycatalog.tableId"] == created["table_id"]
    assert configuration["delta.enableInCommitTimestamps"] == "true"
    assert configuration["owner-team"] == "b"
    assert "team" not in configuration

    replaced = _unity_table_info(unity_rest_url, table)
    assert replaced["table_id"] == created["table_id"]
    assert replaced["storage_location"] == created["storage_location"]
    assert _columns(unity_rest_url, table) == [("key", "STRING"), ("value", "DOUBLE"), ("part", "INT")]
    partition_columns = [c["name"] for c in replaced["columns"] if c.get("partition_index") is not None]
    assert partition_columns == ["part"]
    if unity_uses_delta_api:
        assert replaced["properties"]["owner-team"] == "b"
        assert "team" not in replaced["properties"]
        assert replaced["comment"] == "replaced"

    spark.sql(f"INSERT INTO {table} VALUES ('a', 1.5, 7)")
    assert _rows(spark, table, "key") == [("a", 1.5, 7)]

    spark.sql(f"REPLACE TABLE {table} (id BIGINT) USING delta")
    assert _rows(spark, table, "id") == []
    assert _columns(unity_rest_url, table) == [("id", "LONG")]
    _, actions = _latest_commit(location)
    (metadata,) = _actions(actions, "metaData")
    assert metadata["partitionColumns"] == []
    assert "owner-team" not in metadata["configuration"]
    assert len(_actions(actions, "remove")) == 1

    # The statements with a query replace the data.
    spark.sql(f"CREATE OR REPLACE TABLE {table} USING delta AS SELECT CAST(1 AS BIGINT) AS id")
    assert _rows(spark, table, "id") == [(1,)]
    spark.sql(f"REPLACE TABLE {table} USING delta AS SELECT CAST(id AS BIGINT) AS id FROM range(2, 4)")
    assert _rows(spark, table, "id") == [(2,), (3,)]
    final_version, _ = _latest_commit(location)
    assert final_version == replaced_version + 4
    assert _unity_table_info(unity_rest_url, table)["table_id"] == created["table_id"]


def test_replace_external_delta_table(
    spark: SparkSession, unity_rest_url: str, unity_storage_root: Path, database: str
) -> None:
    table = f"{database}.t"
    path = unity_storage_root / database
    location = path.as_uri()
    spark.sql(f"CREATE TABLE {table} (id INT, name STRING) USING delta LOCATION '{location}'")
    spark.sql(f"INSERT INTO {table} VALUES (1, 'one')")
    created = _unity_table_info(unity_rest_url, table)
    assert created["table_type"] == "EXTERNAL"
    version, _ = _latest_commit(path)

    frame = spark.createDataFrame([(2, "two"), (3, "three")], schema="id INT, name STRING")
    frame.write.format("delta").mode("overwrite").saveAsTable(table)
    assert _rows(spark, table, "id") == [(2, "two"), (3, "three")]
    frame.limit(1).writeTo(table).using("delta").createOrReplace()
    assert spark.table(table).count() == 1
    replaced_version, _ = _latest_commit(path)
    assert replaced_version == version + 2

    spark.sql(f"CREATE OR REPLACE TABLE {table} (id INT, name STRING) USING delta LOCATION '{location}'")
    assert _rows(spark, table, "id") == []
    metadata_version, actions = _latest_commit(path)
    assert metadata_version == version + 3
    assert len(_actions(actions, "metaData")) == 1
    assert len(_actions(actions, "remove")) == 1

    with pytest.raises(Exception, match="different table location"):
        spark.sql(f"CREATE OR REPLACE TABLE {table} (id INT) USING delta LOCATION '{location}_other'")

    # The catalog cannot change the columns of an external table, so the statements
    # that change them are rejected, and the table stays as it is.
    spark.sql(f"INSERT INTO {table} VALUES (4, 'four')")
    other = spark.createDataFrame([("a", 1.5)], schema="key STRING, value DOUBLE")
    with pytest.raises(Exception, match="cannot change the columns"):
        spark.sql(f"CREATE OR REPLACE TABLE {table} (key STRING, value DOUBLE) USING delta LOCATION '{location}'")
    with pytest.raises(Exception, match="cannot change the columns"):
        spark.sql(f"REPLACE TABLE {table} (id INT, name STRING) USING delta PARTITIONED BY (name)")
    with pytest.raises(Exception, match="cannot change the columns"):
        other.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(table)
    with pytest.raises(Exception, match="cannot change the columns"):
        other.writeTo(table).using("delta").createOrReplace()
    with pytest.raises(Exception, match=r"(?i)schema|not found"):
        other.write.format("delta").mode("overwrite").saveAsTable(table)
    assert _latest_commit(path)[0] == metadata_version + 1
    assert _rows(spark, table, "id") == [(4, "four")]
    assert _columns(unity_rest_url, table) == [("id", "INT"), ("name", "STRING")]

    replaced = _unity_table_info(unity_rest_url, table)
    assert replaced["table_id"] == created["table_id"]
    assert replaced["table_type"] == "EXTERNAL"
    assert replaced["storage_location"] == created["storage_location"]


def test_sql_replace_drops_the_delta_properties_of_the_replaced_table(spark: SparkSession, database: str) -> None:
    table = f"{database}.t"
    spark.sql(
        f"CREATE TABLE {table} (id INT) USING delta "
        "TBLPROPERTIES ('delta.appendOnly' = 'true', 'delta.enableChangeDataFeed' = 'true')"
    )
    location = _location_to_path(_table_location(spark, table))
    _, actions = _latest_commit(location)
    (metadata,) = _actions(actions, "metaData")
    assert metadata["configuration"]["delta.appendOnly"] == "true"
    assert metadata["configuration"]["delta.enableChangeDataFeed"] == "true"

    # The properties that the statement does not set are not kept, as in Delta Spark.
    # The table has no data, since an append-only table does not allow the removal.
    spark.sql(f"CREATE OR REPLACE TABLE {table} (id INT) USING delta")
    _, actions = _latest_commit(location)
    (metadata,) = _actions(actions, "metaData")
    assert "delta.appendOnly" not in metadata["configuration"]
    assert "delta.enableChangeDataFeed" not in metadata["configuration"]

    spark.sql(f"INSERT INTO {table} VALUES (3), (4)")
    spark.sql(f"DELETE FROM {table} WHERE id = 3")
    assert _rows(spark, table, "id") == [(4,)]


# The properties with fixed values that Unity Catalog requires on managed Delta table creation.
_UNITY_CREATE_REQUIRED_PROPERTIES = {
    "delta.enableDeletionVectors": "true",
    "delta.checkpointPolicy": "v2",
    "delta.enableInCommitTimestamps": "true",
    "delta.checkpoint.writeStatsAsStruct": "true",
    "delta.checkpoint.writeStatsAsJson": "true",
}

# Properties retained across catalog-managed REPLACE when not explicitly overridden:
# conditional QoL configs (enableDeletionVectors, checkpointPolicy), checkpoint stats configs
# required by Unity Catalog v0.8.0 on protocol-changing commits (writeStatsAsStruct,
# writeStatsAsJson), and unconditional ICT retention.
_RETAINED_REPLACE_PROPERTIES = {
    "delta.enableDeletionVectors": "true",
    "delta.checkpointPolicy": "v2",
    "delta.enableInCommitTimestamps": "true",
    "delta.checkpoint.writeStatsAsStruct": "true",
    "delta.checkpoint.writeStatsAsJson": "true",
}


def _delta_api_table_properties(unity_rest_url: str, table: str) -> dict:
    return _delta_api_table(unity_rest_url, table)["metadata"]["properties"]


def test_sql_replace_keeps_the_unity_required_properties(
    spark: SparkSession,
    unity_rest_url: str,
    unity_uses_delta_api: bool,  # noqa: FBT001
    database: str,
) -> None:
    if not unity_uses_delta_api:
        pytest.skip("the managed table properties are required by the Unity Catalog Delta REST API")
    table = f"{database}.t"
    spark.sql(f"CREATE TABLE {table} (id INT) USING delta TBLPROPERTIES ('team' = 'a')")
    location = _location_to_path(_table_location(spark, table))
    _, actions = _latest_commit(location)
    (metadata,) = _actions(actions, "metaData")
    assert _UNITY_CREATE_REQUIRED_PROPERTIES.items() <= metadata["configuration"].items()

    # REPLACE without explicit QoL/ICT overrides keeps retained QoL + ICT properties without changing protocol.
    spark.sql(f"CREATE OR REPLACE TABLE {table} (id BIGINT) USING delta")
    _, actions = _latest_commit(location)
    assert _actions(actions, "protocol") == []
    (metadata,) = _actions(actions, "metaData")
    assert _RETAINED_REPLACE_PROPERTIES.items() <= metadata["configuration"].items()
    assert "team" not in metadata["configuration"]
    properties = _delta_api_table_properties(unity_rest_url, table)
    assert _RETAINED_REPLACE_PROPERTIES.items() <= properties.items()
    assert "team" not in properties

    # Protocol-changing REPLACE keeps retained QoL + ICT properties and commits cleanly to UC v0.8.0.
    spark.sql(
        f"CREATE OR REPLACE TABLE {table} (id BIGINT) USING delta TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')"
    )
    _, actions = _latest_commit(location)
    (protocol,) = _actions(actions, "protocol")
    assert "changeDataFeed" in protocol["writerFeatures"]
    (metadata,) = _actions(actions, "metaData")
    assert _RETAINED_REPLACE_PROPERTIES.items() <= metadata["configuration"].items()
    properties = _delta_api_table_properties(unity_rest_url, table)
    assert _RETAINED_REPLACE_PROPERTIES.items() <= properties.items()
    assert properties["delta.enableChangeDataFeed"] == "true"

    # Unity Catalog Delta REST API v0.8.0 enforces the 5 fixed managed Delta properties across
    # CREATE, REPLACE, and ALTER (`checkpointPolicy='v2'`, `enableDeletionVectors='true'` unless
    # `enableIcebergCompatV2='true'`, `enableInCommitTimestamps='true'`, `writeStatsAsStruct='true'`,
    # and `writeStatsAsJson='true'`), rejecting conflicting overrides while canonicalizing case.
    bad_prop_match = (
        r"(?i)requires the table property|checkpointPolicy"
        r"|writeStatsAsJson|writeStatsAsStruct|enableDeletionVectors"
    )
    for bad_replace_props in (
        "'delta.checkpointPolicy' = 'classic'",
        "'delta.checkpoint.writeStatsAsJson' = 'false'",
        "'write_stats_as_json' = 'false'",
        "'delta.checkpoint.writeStatsAsStruct' = 'false'",
        "'delta.enableDeletionVectors' = 'false'",
    ):
        with pytest.raises(Exception, match=bad_prop_match):
            spark.sql(f"CREATE OR REPLACE TABLE {table} (id BIGINT) USING delta TBLPROPERTIES ({bad_replace_props})")

    for bad_alter in (
        f"ALTER TABLE {table} SET TBLPROPERTIES ('delta.checkpointPolicy' = 'classic')",
        f"ALTER TABLE {table} SET TBLPROPERTIES ('delta.checkpoint.writeStatsAsJson' = 'false')",
        f"ALTER TABLE {table} UNSET TBLPROPERTIES ('delta.enableDeletionVectors')",
        f"ALTER TABLE {table} UNSET TBLPROPERTIES ('delta.checkpoint.writeStatsAsJson')",
    ):
        with pytest.raises(
            Exception,
            match=r"(?i)requires the table property|checkpointPolicy|writeStatsAsJson|enableDeletionVectors|cannot",
        ):
            spark.sql(bad_alter)

    # Uppercase values and TBLPROPERTIES overriding conflicting OPTIONS aliases canonicalize cleanly.
    spark.sql(
        f"CREATE OR REPLACE TABLE {table} (id BIGINT) USING delta "
        "OPTIONS ('write_stats_as_json' = 'false') "
        "TBLPROPERTIES ('delta.checkpointPolicy' = 'V2', 'delta.checkpoint.writeStatsAsJson' = 'TRUE')"
    )
    _, actions = _latest_commit(location)
    (metadata,) = _actions(actions, "metaData")
    assert _RETAINED_REPLACE_PROPERTIES.items() <= metadata["configuration"].items()
    properties = _delta_api_table_properties(unity_rest_url, table)
    assert _RETAINED_REPLACE_PROPERTIES.items() <= properties.items()

    # Enabling `delta.enableIcebergCompatV2 = 'true'` is rejected until the required
    # `icebergCompatV2` writer feature, column mapping, and writer guarantees are supported.
    compat_table = f"{database}.iceberg_compat_v2_t"
    with pytest.raises(Exception, match=r"(?i)enableIcebergCompatV2|not supported"):
        spark.sql(
            f"CREATE TABLE {compat_table} (id BIGINT) USING delta "
            "TBLPROPERTIES ('delta.enableIcebergCompatV2' = 'true', 'delta.enableDeletionVectors' = 'false')"
        )
    with pytest.raises(Exception, match=r"(?i)enableIcebergCompatV2|not supported"):
        spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('delta.enableIcebergCompatV2' = 'true')")
    with pytest.raises(Exception, match=r"(?i)enableIcebergCompatV2|not supported"):
        spark.sql(
            f"REPLACE TABLE {table} (id BIGINT) USING delta TBLPROPERTIES ('delta.enableIcebergCompatV2' = 'true')"
        )

    # Caller-supplied `io.unitycatalog.tableId` (even matching existing table_id) and reserved
    # `is_managed_location` are rejected on REPLACE TABLE.
    existing_tid = _unity_table_info(unity_rest_url, table)["table_id"]
    with pytest.raises(Exception, match=r"(?i)tableId|cannot"):
        spark.sql(
            f"REPLACE TABLE {table} (id BIGINT) USING delta "
            f"TBLPROPERTIES ('io.unitycatalog.tableId' = '{existing_tid}')"
        )
    with pytest.raises(Exception, match=r"(?i)is_managed_location|reserved|cannot"):
        spark.sql(f"REPLACE TABLE {table} (id BIGINT) USING delta TBLPROPERTIES ('is_managed_location' = 'true')")

    spark.sql(f"INSERT INTO {table} VALUES (1), (2)")
    spark.sql(f"DELETE FROM {table} WHERE id = 1")
    assert _rows(spark, table, "id") == [(2,)]


def _row_ids(adds: list[dict]) -> list[int]:
    return sorted(add["baseRowId"] + offset for add in adds for offset in range(json.loads(add["stats"])["numRecords"]))


def test_sql_replace_enables_and_keeps_row_tracking(spark: SparkSession, database: str) -> None:
    table = f"{database}.t"
    spark.sql(f"CREATE TABLE {table} (id BIGINT) USING delta")
    location = _location_to_path(_table_location(spark, table))
    spark.sql(f"INSERT INTO {table} VALUES (1), (2), (3)")
    before, _ = _latest_commit(location)
    commits = _commits(location)
    configuration = [m for _, a in sorted(commits.items()) for m in _actions(a, "metaData")][-1]["configuration"]
    assert configuration.get("delta.enableRowTracking") != "true"
    # The rows of a table that supports row tracking already have row IDs.
    used = _row_ids([add for actions in commits.values() for add in _actions(actions, "add") if "baseRowId" in add])
    high_water_mark = max(used, default=-1)

    # A REPLACE enables row tracking, as in Delta Spark.
    spark.sql(f"REPLACE TABLE {table} (id BIGINT) USING delta TBLPROPERTIES ('delta.enableRowTracking' = 'true')")
    spark.sql(f"INSERT INTO {table} VALUES (10), (11), (12)")
    assert _rows(spark, table, "id") == [(10,), (11,), (12,)]
    commits = _commits(location)
    protocols = [p for _, a in sorted(commits.items()) for p in _actions(a, "protocol")]
    assert {"rowTracking", "domainMetadata"} <= set(protocols[-1]["writerFeatures"])
    configuration = [m for _, a in sorted(commits.items()) for m in _actions(a, "metaData")][-1]["configuration"]
    assert configuration["delta.enableRowTracking"] == "true"
    row_id_column = configuration["delta.rowTracking.materializedRowIdColumnName"]
    assert row_id_column.startswith("_row-id-col-")
    new = {version: actions for version, actions in commits.items() if version > before}
    adds = [(version, add) for version, actions in new.items() for add in _actions(actions, "add")]
    assert _row_ids([add for _, add in adds]) == [high_water_mark + 1, high_water_mark + 2, high_water_mark + 3]
    assert all(add["defaultRowCommitVersion"] == version for version, add in adds)

    # A REPLACE of the table keeps row tracking, the names of the materialized columns,
    # and the row ID high-water mark.
    spark.sql(f"CREATE OR REPLACE TABLE {table} (id BIGINT) USING delta")
    spark.sql(f"INSERT INTO {table} VALUES (20)")
    version, actions = _latest_commit(location)
    (add,) = _actions(actions, "add")
    assert add["baseRowId"] == high_water_mark + 4
    assert add["defaultRowCommitVersion"] == version
    replaced = _commits(location)[version - 1]
    (metadata,) = _actions(replaced, "metaData")
    assert metadata["configuration"]["delta.enableRowTracking"] == "true"
    assert metadata["configuration"]["delta.rowTracking.materializedRowIdColumnName"] == row_id_column
    assert _rows(spark, table, "id") == [(20,)]


def test_replace_as_select_replaces_the_properties_in_the_data_commit(
    spark: SparkSession,
    unity_rest_url: str,
    unity_uses_delta_api: bool,  # noqa: FBT001
    database: str,
) -> None:
    table = f"{database}.t"
    spark.sql(f"CREATE TABLE {table} (id BIGINT) USING delta COMMENT 'created' TBLPROPERTIES ('team' = 'a')")
    created = _unity_table_info(unity_rest_url, table)
    location = _location_to_path(_table_location(spark, table))
    spark.sql(f"INSERT INTO {table} VALUES (1), (2), (3)")
    version, _ = _latest_commit(location)

    # An overwrite with saveAsTable keeps the table definition, as the Delta V1 writer does.
    spark.createDataFrame([(4,)], schema="id BIGINT").write.format("delta").mode("overwrite").saveAsTable(table)
    overwritten_version, actions = _latest_commit(location)
    assert overwritten_version == version + 1
    assert _actions(actions, "metaData") == []
    assert _rows(spark, table, "id") == [(4,)]
    # The rows of a table that supports row tracking already have row IDs.
    commits = _commits(location)
    used = _row_ids([add for actions in commits.values() for add in _actions(actions, "add") if "baseRowId" in add])
    high_water_mark = max(used, default=-1)

    # The statement replaces the properties and the comment of the table, and enables
    # row tracking, in the commit that replaces the data, as Delta Spark does.
    # Also verify case-insensitive TBLPROPERTIES overrides OPTIONS on REPLACE.
    spark.sql(
        f"REPLACE TABLE {table} USING delta COMMENT 'replaced' "
        "OPTIONS ('custom.case' = 'from_options') "
        "TBLPROPERTIES ('CUSTOM.CASE' = 'from_props', 'delta.enableRowTracking' = 'true', 'owner-team' = 'b') "
        "AS SELECT id FROM range(10, 13)"
    )
    assert _rows(spark, table, "id") == [(10,), (11,), (12,)]
    replaced_version, actions = _latest_commit(location)
    assert replaced_version == overwritten_version + 1
    protocols = [p for _, a in sorted(_commits(location).items()) for p in _actions(a, "protocol")]
    assert {"rowTracking", "domainMetadata"} <= set(protocols[-1]["writerFeatures"])
    (metadata,) = _actions(actions, "metaData")
    assert metadata["description"] == "replaced"
    configuration = metadata["configuration"]
    assert configuration["delta.enableRowTracking"] == "true"
    assert configuration["delta.rowTracking.materializedRowIdColumnName"].startswith("_row-id-col-")
    assert configuration["owner-team"] == "b"
    assert configuration["CUSTOM.CASE"] == "from_props"
    assert "custom.case" not in configuration
    assert "team" not in configuration
    # The table keeps its identity in the catalog and its protocol properties.
    assert configuration["io.unitycatalog.tableId"] == created["table_id"]
    assert configuration["delta.enableInCommitTimestamps"] == "true"
    assert _actions(actions, "remove")
    adds = _actions(actions, "add")
    assert _row_ids(adds) == [high_water_mark + 1, high_water_mark + 2, high_water_mark + 3]
    assert all(add["defaultRowCommitVersion"] == replaced_version for add in adds)
    if unity_uses_delta_api:
        properties = _delta_api_table_properties(unity_rest_url, table)
        assert properties["owner-team"] == "b"
        assert properties["CUSTOM.CASE"] == "from_props"
        assert "custom.case" not in properties
        assert properties["delta.enableRowTracking"] == "true"
        assert "team" not in properties
        assert _RETAINED_REPLACE_PROPERTIES.items() <= properties.items()
        assert _unity_table_info(unity_rest_url, table)["comment"] == "replaced"

    # A replacement without properties keeps row tracking and table comments while dropping other properties.
    spark.createDataFrame([(20,)], schema="id BIGINT").writeTo(table).using("delta").createOrReplace()
    assert _rows(spark, table, "id") == [(20,)]
    _, actions = _latest_commit(location)
    (metadata,) = _actions(actions, "metaData")
    assert metadata.get("description") == "replaced"
    assert metadata["configuration"]["delta.enableRowTracking"] == "true"
    assert "owner-team" not in metadata["configuration"]
    (add,) = _actions(actions, "add")
    assert add["baseRowId"] == high_water_mark + 4

    if unity_uses_delta_api:
        # Delta REST API v0.8.0 rejects `delta.checkpointPolicy = 'classic'` on RTAS while
        # canonicalizing uppercase `'V2'` / `'TRUE'` and retaining required properties.
        with pytest.raises(Exception, match=r"(?i)requires the table property|checkpointPolicy"):
            spark.sql(
                f"CREATE OR REPLACE TABLE {table} USING delta "
                "TBLPROPERTIES ('delta.checkpointPolicy' = 'classic') AS SELECT CAST(30 AS BIGINT) AS id"
            )
        spark.sql(
            f"CREATE OR REPLACE TABLE {table} USING delta "
            "TBLPROPERTIES ('delta.checkpointPolicy' = 'V2', 'delta.checkpoint.writeStatsAsJson' = 'TRUE') "
            "AS SELECT CAST(30 AS BIGINT) AS id"
        )
        assert _rows(spark, table, "id") == [(30,)]
        _, actions = _latest_commit(location)
        (metadata,) = _actions(actions, "metaData")
        assert _RETAINED_REPLACE_PROPERTIES.items() <= metadata["configuration"].items()
        assert metadata["configuration"]["delta.enableRowTracking"] == "true"

    replaced = _unity_table_info(unity_rest_url, table)
    assert replaced["table_id"] == created["table_id"]
    assert replaced["storage_location"] == created["storage_location"]


def _column_mapping(fields: list[dict]) -> dict[str, tuple[str, int, dict]]:
    """Returns the physical name, the column ID and the nested mapping of each column."""
    mapping = {}
    for field in fields:
        metadata = field.get("metadata") or {}
        nested = field["type"].get("fields", []) if isinstance(field["type"], dict) else []
        mapping[field["name"]] = (
            metadata.get("delta.columnMapping.physicalName"),
            metadata.get("delta.columnMapping.id"),
            _column_mapping(nested),
        )
    return mapping


def test_replace_as_select_applies_the_column_mapping_mode(
    spark: SparkSession,
    unity_uses_delta_api: bool,  # noqa: FBT001
    database: str,
) -> None:
    table = f"{database}.t"

    def values(start: int) -> str:
        return (
            f"SELECT * FROM VALUES (CAST({start} AS INT), named_struct('x', {start * 10}, 'y', 'p'), 'a'), "
            f"(CAST({start + 1} AS INT), named_struct('x', {(start + 1) * 10}, 'y', 'q'), 'b') AS t(id, point, grp)"
        )

    spark.sql(f"CREATE TABLE {table} USING delta PARTITIONED BY (grp) AS {values(1)}")
    location = _location_to_path(_table_location(spark, table))
    used_ids: set[int] = set()
    used_names: set[str] = set()
    # The data of each replacement is written with the column mapping of the statement,
    # with new physical names and column IDs, also when the mode stays the same.
    for start, mode in [(3, "name"), (5, "name"), (7, None)]:
        properties = f"TBLPROPERTIES ('delta.columnMapping.mode' = '{mode}')" if mode else ""
        if mode is None and unity_uses_delta_api:
            # UC OSS v0.8.0+ Delta REST API rejects removing column mapping metadata via `set-columns`.
            with pytest.raises(Exception, match=r"(?i)dropped column mapping metadata"):
                spark.sql(
                    f"CREATE OR REPLACE TABLE {table} USING delta PARTITIONED BY (grp) {properties} AS {values(start)}"
                )
            rows = spark.sql(f"SELECT id, point.x, point.y, grp FROM {table} ORDER BY id").collect()
            assert [tuple(row) for row in rows] == [(5, 50, "p", "a"), (6, 60, "q", "b")]
            continue
        spark.sql(f"CREATE OR REPLACE TABLE {table} USING delta PARTITIONED BY (grp) {properties} AS {values(start)}")
        rows = spark.sql(f"SELECT id, point.x, point.y, grp FROM {table} ORDER BY id").collect()
        assert [tuple(row) for row in rows] == [
            (start, start * 10, "p", "a"),
            (start + 1, (start + 1) * 10, "q", "b"),
        ]
        _, actions = _latest_commit(location)
        (metadata,) = _actions(actions, "metaData")
        mapping = _column_mapping(json.loads(metadata["schemaString"])["fields"])
        adds = _actions(actions, "add")
        assert len(adds) == 2
        if mode is None:
            assert not any(key.startswith("delta.columnMapping.") for key in metadata["configuration"])
            assert all(physical is None for physical, _, _ in mapping.values())
            data_columns = {"id": "id", "point": "point", "grp": "grp"}
            nested_columns = ["x", "y"]
        else:
            assert metadata["configuration"]["delta.columnMapping.mode"] == mode
            columns = [*mapping.values(), *mapping["point"][2].values()]
            names = {physical for physical, _, _ in columns}
            ids = {column_id for _, column_id, _ in columns}
            assert all(isinstance(column_id, int) for column_id in ids)
            assert names.isdisjoint(used_names | set(mapping) | {"x", "y"}), (names, used_names)
            assert min(ids) > max(used_ids, default=0), (ids, used_ids)
            assert int(metadata["configuration"]["delta.columnMapping.maxColumnId"]) == max(ids)
            used_ids |= ids
            used_names |= names
            data_columns = {name: mapping[name][0] for name in ("id", "point", "grp")}
            nested_columns = [mapping["point"][2][name][0] for name in ["x", "y"]]
            assert all(set(add["partitionValues"]) == {mapping["grp"][0]} for add in adds)
        for add in adds:
            schema = pq.read_schema(location / unquote(add["path"]))
            assert schema.names == list(data_columns.values()), add["path"]
            assert [field.name for field in schema.field(data_columns["point"]).type] == nested_columns


def test_replace_as_select_replaces_the_schema_and_the_partitioning(
    spark: SparkSession, unity_rest_url: str, database: str
) -> None:
    table = f"{database}.t"

    def partition_columns() -> list[str]:
        columns = sorted(_unity_table_info(unity_rest_url, table).get("columns") or [], key=lambda c: c["position"])
        return [column["name"] for column in columns if column.get("partition_index") is not None]

    spark.sql(
        f"CREATE TABLE {table} (id BIGINT, p STRING) USING delta PARTITIONED BY (p) "
        "TBLPROPERTIES ('delta.enableRowTracking' = 'true')"
    )
    created = _unity_table_info(unity_rest_url, table)
    location = _location_to_path(_table_location(spark, table))
    spark.sql(f"INSERT INTO {table} VALUES (1, 'a'), (2, 'b')")
    version, _ = _latest_commit(location)
    commits = _commits(location)
    table_metadata = [m for _, a in sorted(commits.items()) for m in _actions(a, "metaData")][-1]
    used = _row_ids([add for actions in commits.values() for add in _actions(actions, "add")])
    high_water_mark = max(used)

    # An overwrite with saveAsTable keeps the schema of the table, as the Delta V1 writer does.
    frame = spark.createDataFrame([(7, 1.5)], schema="k INT, v DOUBLE")
    with pytest.raises(Exception, match=r"(?i)schema|not found"):
        frame.write.format("delta").mode("overwrite").saveAsTable(table)
    assert _latest_commit(location)[0] == version
    assert _rows(spark, table, "id") == [(1, "a"), (2, "b")]

    # The statement gives the table the columns of the query and no partitioning, in
    # the commit that replaces the data, as Delta Spark does.
    spark.sql(f"CREATE OR REPLACE TABLE {table} USING delta AS SELECT id, CAST(id + 10 AS INT) AS r FROM range(3)")
    assert _rows(spark, table, "id") == [(0, 10), (1, 11), (2, 12)]
    assert spark.table(table).schema.simpleString() == "struct<id:bigint,r:int>"
    replaced_version, actions = _latest_commit(location)
    assert replaced_version == version + 1
    (metadata,) = _actions(actions, "metaData")
    assert [field["name"] for field in json.loads(metadata["schemaString"])["fields"]] == ["id", "r"]
    assert metadata["partitionColumns"] == []
    assert metadata["id"] == table_metadata["id"]
    assert metadata["configuration"]["io.unitycatalog.tableId"] == created["table_id"]
    # The table keeps row tracking, and the new rows get row IDs after the ones in use.
    assert metadata["configuration"]["delta.enableRowTracking"] == "true"
    assert (
        metadata["configuration"]["delta.rowTracking.materializedRowIdColumnName"]
        == table_metadata["configuration"]["delta.rowTracking.materializedRowIdColumnName"]
    )
    assert len(_actions(actions, "remove")) == 2
    adds = _actions(actions, "add")
    assert all(add["partitionValues"] == {} for add in adds)
    assert min(_row_ids(adds)) == high_water_mark + 1
    assert _columns(unity_rest_url, table) == [("id", "LONG"), ("r", "INT")]
    assert partition_columns() == []

    # The type of a column and the partitioning change with the statement.
    spark.sql(
        f"REPLACE TABLE {table} USING delta PARTITIONED BY (r) "
        "AS SELECT CAST(id AS STRING) AS id, 'x' AS s, CAST(id % 2 AS INT) AS r FROM range(4)"
    )
    assert _rows(spark, table, "id") == [("0", "x", 0), ("1", "x", 1), ("2", "x", 0), ("3", "x", 1)]
    _, actions = _latest_commit(location)
    (metadata,) = _actions(actions, "metaData")
    assert metadata["partitionColumns"] == ["r"]
    assert sorted(add["partitionValues"]["r"] for add in _actions(actions, "add")) == ["0", "1"]
    assert _columns(unity_rest_url, table) == [("id", "STRING"), ("s", "STRING"), ("r", "INT")]
    assert partition_columns() == ["r"]

    # A query with fewer columns leaves the table with the columns of the query.
    spark.sql(f"CREATE OR REPLACE TABLE {table} USING delta AS SELECT CAST(5 AS BIGINT) AS id")
    assert _rows(spark, table, "id") == [(5,)]
    assert _columns(unity_rest_url, table) == [("id", "LONG")]
    assert partition_columns() == []

    # The replacement of a DataFrame does the same.
    frame.writeTo(table).using("delta").createOrReplace()
    assert _rows(spark, table, "k") == [(7, 1.5)]
    assert _columns(unity_rest_url, table) == [("k", "INT"), ("v", "DOUBLE")]
    spark.createDataFrame([("a", 8)], schema="name STRING, part INT").writeTo(table).using("delta").partitionedBy(
        col("part")
    ).replace()
    assert _rows(spark, table, "name") == [("a", 8)]
    assert _columns(unity_rest_url, table) == [("name", "STRING"), ("part", "INT")]
    assert partition_columns() == ["part"]
    assert _latest_commit(location)[0] == version + 5

    replaced = _unity_table_info(unity_rest_url, table)
    assert replaced["table_id"] == created["table_id"]
    assert replaced["storage_location"] == created["storage_location"]

    # The replaced table accepts further writes.
    spark.sql(f"INSERT INTO {table} VALUES ('b', 9)")
    spark.sql(f"UPDATE {table} SET name = 'c' WHERE part = 8")
    assert _rows(spark, table, "name") == [("b", 9), ("c", 8)]


def test_replace_as_select_with_a_new_schema_assigns_new_column_mapping(
    spark: SparkSession,
    unity_uses_delta_api: bool,  # noqa: FBT001
    database: str,
) -> None:
    table = f"{database}.t"
    spark.sql(
        f"CREATE TABLE {table} (id INT, point STRUCT<x: INT, y: STRING>, grp STRING) USING delta "
        "PARTITIONED BY (grp) TBLPROPERTIES ('delta.columnMapping.mode' = 'name')"
    )
    location = _location_to_path(_table_location(spark, table))
    spark.sql(f"INSERT INTO {table} VALUES (1, named_struct('x', 10, 'y', 'p'), 'a')")
    commits = _commits(location)
    metadata = [m for _, a in sorted(commits.items()) for m in _actions(a, "metaData")][-1]
    created = _column_mapping(json.loads(metadata["schemaString"])["fields"])
    created_columns = [*created.values(), *created["point"][2].values()]
    used_ids = {column_id for _, column_id, _ in created_columns}
    used_names = {physical for physical, _, _ in created_columns}

    # The columns of the query get physical names and column IDs that the table has
    # not used, also the column that keeps its name.
    spark.sql(
        f"CREATE OR REPLACE TABLE {table} USING delta PARTITIONED BY (part) "
        "TBLPROPERTIES ('delta.columnMapping.mode' = 'name') "
        "AS SELECT 'k' AS id, named_struct('z', 2.5) AS val, CAST(7 AS INT) AS part"
    )
    rows = spark.sql(f"SELECT id, val.z, part FROM {table}").collect()
    assert [tuple(row) for row in rows] == [("k", 2.5, 7)]
    _, actions = _latest_commit(location)
    (metadata,) = _actions(actions, "metaData")
    mapping = _column_mapping(json.loads(metadata["schemaString"])["fields"])
    assert list(mapping) == ["id", "val", "part"]
    columns = [*mapping.values(), *mapping["val"][2].values()]
    ids = {column_id for _, column_id, _ in columns}
    names = {physical for physical, _, _ in columns}
    assert len(ids) == len(columns)
    assert min(ids) > max(used_ids)
    assert names.isdisjoint(used_names | set(mapping) | {"z"})
    assert metadata["configuration"]["delta.columnMapping.mode"] == "name"
    assert int(metadata["configuration"]["delta.columnMapping.maxColumnId"]) == max(ids)
    assert metadata["partitionColumns"] == ["part"]
    (add,) = _actions(actions, "add")
    assert add["partitionValues"] == {mapping["part"][0]: "7"}
    schema = pq.read_schema(location / unquote(add["path"]))
    assert schema.names == [mapping["id"][0], mapping["val"][0], mapping["part"][0]]
    assert [field.name for field in schema.field(mapping["val"][0]).type] == [mapping["val"][2]["z"][0]]

    # The statement without the property leaves the table without column mapping on legacy UC,
    # while UC OSS v0.8.0+ Delta REST API rejects removing column mapping via `set-columns`.
    if unity_uses_delta_api:
        with pytest.raises(Exception, match=r"(?i)dropped column mapping metadata"):
            spark.sql(f"CREATE OR REPLACE TABLE {table} USING delta AS SELECT CAST(3 AS BIGINT) AS n, 'q' AS id")
        assert [tuple(row) for row in spark.sql(f"SELECT id, val.z, part FROM {table}").collect()] == [("k", 2.5, 7)]
        return

    spark.sql(f"CREATE OR REPLACE TABLE {table} USING delta AS SELECT CAST(3 AS BIGINT) AS n, 'q' AS id")
    assert _rows(spark, table, "n") == [(3, "q")]
    _, actions = _latest_commit(location)
    (metadata,) = _actions(actions, "metaData")
    assert not any(key.startswith("delta.columnMapping.") for key in metadata["configuration"])
    assert metadata["partitionColumns"] == []
    (add,) = _actions(actions, "add")
    assert pq.read_schema(location / unquote(add["path"])).names == ["n", "id"]

    spark.sql(f"INSERT INTO {table} VALUES (4, 'r')")
    assert _rows(spark, table, "n") == [(3, "q"), (4, "r")]


def _table_api_column(
    name: str,
    type_name: str,
    position: int,
    *,
    partition_index: int | None = None,
) -> dict:
    """Build a Unity Catalog Table API column entry with a Spark StructField `type_json`."""
    type_text = type_name.lower()
    spark_type = "integer" if type_name == "INT" else type_text
    column: dict = {
        "name": name,
        "type_name": type_name,
        "type_text": type_text,
        "type_json": json.dumps(
            {"name": name, "type": spark_type, "nullable": True, "metadata": {}},
            separators=(",", ":"),
        ),
        "nullable": True,
        "position": position,
    }
    if partition_index is not None:
        column["partition_index"] = partition_index
    return column


def _register_external_delta_without_log(
    unity_rest_url: str,
    table_name: str,
    location: Path,
    columns: list[dict],
) -> None:
    """Register an external Delta table directly in Unity Catalog with no `_delta_log`."""
    catalog_name, schema_name, name = _unity_table_parts(table_name)
    location.mkdir(parents=True, exist_ok=True)
    response = requests.post(
        f"{unity_rest_url}/tables",
        json={
            "name": name,
            "catalog_name": catalog_name,
            "schema_name": schema_name,
            "table_type": "EXTERNAL",
            "data_source_format": "DELTA",
            "storage_location": location.as_uri(),
            "columns": columns,
        },
        timeout=10,
    )
    response.raise_for_status()
    assert not (location / "_delta_log").exists()


def _write_plain_v0_delta_log(
    location: Path,
    fields: list[dict],
    partition_columns: list[str] | None = None,
) -> None:
    """Write a non-catalog-managed version-0 Delta log at `location`."""
    timestamp = int(time.time() * 1000)
    actions = [
        {
            "commitInfo": {
                "timestamp": timestamp,
                "operation": "CREATE TABLE",
                "operationParameters": {},
                "isolationLevel": "Serializable",
                "isBlindAppend": True,
                "engineInfo": "sail-unity-catalog-test",
            }
        },
        {"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}},
        {
            "metaData": {
                "id": str(uuid.uuid4()),
                "format": {"provider": "parquet", "options": {}},
                "schemaString": json.dumps({"type": "struct", "fields": fields}, separators=(",", ":")),
                "partitionColumns": list(partition_columns or []),
                "configuration": {},
                "createdTime": timestamp,
            }
        },
    ]
    log_dir = location / "_delta_log"
    log_dir.mkdir(parents=True, exist_ok=True)
    with (log_dir / "00000000000000000000.json").open("w", encoding="utf-8") as handle:
        for action in actions:
            handle.write(json.dumps(action, separators=(",", ":")))
            handle.write("\n")


def _register_seeded_cm_table_with_ict_enablement(
    unity_rest_url: str,
    table_name: str,
    *,
    delta_api: bool,
) -> tuple[Path, str, str]:
    """Register a catalog-managed Delta table carrying ICT enablement properties at v0."""
    columns = [_unity_column("id", "INT", 0), _unity_column("name", "STRING", 1)]
    enablement_ts = str(int(time.time() * 1000) - 5_000)
    path, table_id = _create_unity_managed_delta_table(
        table_name,
        unity_rest_url,
        columns,
        delta_api=delta_api,
        extra_properties={
            "delta.inCommitTimestampEnablementVersion": "0",
            "delta.inCommitTimestampEnablementTimestamp": enablement_ts,
        },
    )
    return path, table_id, enablement_ts


def _register_non_cm_managed_delta_table(
    unity_rest_url: str,
    table_name: str,
) -> tuple[Path, str]:
    """Register a managed UC Delta table whose v0 log is NOT catalog-managed."""
    catalog_name, schema_name, name = _unity_table_parts(table_name)
    staging = requests.post(
        f"{unity_rest_url}/staging-tables",
        json={"name": name, "catalog_name": catalog_name, "schema_name": schema_name},
        timeout=10,
    )
    staging.raise_for_status()
    staged = staging.json()
    table_id = staged["id"]
    staging_location = staged["staging_location"]
    path = _location_to_path(staging_location)
    _write_plain_v0_delta_log(
        path,
        [
            {"name": "id", "type": "integer", "nullable": True, "metadata": {}},
            {"name": "name", "type": "string", "nullable": True, "metadata": {}},
        ],
    )
    columns = [_table_api_column("id", "INT", 0), _table_api_column("name", "STRING", 1)]
    _create_table_with_table_api(
        unity_rest_url,
        table_name,
        staging_location,
        columns,
        properties={"io.unitycatalog.tableId": table_id},
    ).raise_for_status()
    return path, table_id


def test_overwrite_and_replace_empty_external_partitioned_table_catalog_fallback(
    spark: SparkSession,
    unity_rest_url: str,
    unity_storage_root: Path,
    database: str,
) -> None:
    """External partitioned UC tables with no `_delta_log` enforce CatalogFallback accurately."""
    part_columns = [
        _table_api_column("id", "INT", 0),
        _table_api_column("p", "STRING", 1, partition_index=0),
    ]

    # 1. Rejection matrix: every invalid overwrite/replace must fail BEFORE bootstrapping `_delta_log`.
    reject_table = f"{database}.ext_fallback_reject"
    reject_path = unity_storage_root / database / "ext_fallback_reject"
    _register_external_delta_without_log(unity_rest_url, reject_table, reject_path, part_columns)

    valid_df = spark.createDataFrame([(1, "a"), (2, "b")], schema="id INT, p STRING")
    wrong_type_df = spark.createDataFrame([(1, "a")], schema="id BIGINT, p STRING")
    subset_df = spark.createDataFrame([(1,)], schema="id INT")

    with pytest.raises(Exception, match=r"(?i)cannot change the columns|partition column mismatch"):
        valid_df.write.format("delta").mode("overwrite").partitionBy("id").saveAsTable(reject_table)
    assert not (reject_path / "_delta_log").exists()

    with pytest.raises(Exception, match="cannot change the columns"):
        (valid_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(reject_table))
    assert not (reject_path / "_delta_log").exists()

    with pytest.raises(Exception, match="cannot change the columns"):
        (
            wrong_type_df.write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .partitionBy("p")
            .saveAsTable(reject_table)
        )
    assert not (reject_path / "_delta_log").exists()

    with pytest.raises(Exception, match="cannot change the columns"):
        spark.sql(f"REPLACE TABLE {reject_table} (id INT, p STRING) USING delta")
    assert not (reject_path / "_delta_log").exists()

    with pytest.raises(Exception, match="cannot change the columns"):
        spark.sql(f"REPLACE TABLE {reject_table} (id INT, p STRING) USING delta PARTITIONED BY (id)")
    assert not (reject_path / "_delta_log").exists()

    with pytest.raises(Exception, match="cannot change the columns"):
        (subset_df.write.format("delta").mode("overwrite").option("mergeSchema", "true").saveAsTable(reject_table))
    assert not (reject_path / "_delta_log").exists()

    # 2. Success matrix: each valid CatalogFallback mode bootstraps a non-CM v0 partitioned Delta log.
    success_cases = [
        (
            "plain_overwrite",
            lambda tbl: valid_df.write.format("delta").mode("overwrite").saveAsTable(tbl),
            [(1, "a"), (2, "b")],
            ["p"],
        ),
        (
            "uppercase_df_col",
            lambda tbl: (
                spark.createDataFrame([(3, "c")], schema="id INT, P STRING")
                .write.format("delta")
                .mode("overwrite")
                .saveAsTable(tbl)
            ),
            [(3, "c")],
            ["P"],
        ),
        (
            "explicit_partition_by_ci",
            lambda tbl: valid_df.write.format("delta").mode("overwrite").partitionBy("P").saveAsTable(tbl),
            [(1, "a"), (2, "b")],
            ["p"],
        ),
        (
            "overwrite_schema_with_partition_by",
            lambda tbl: (
                valid_df.write.format("delta")
                .mode("overwrite")
                .option("overwriteSchema", "true")
                .partitionBy("p")
                .saveAsTable(tbl)
            ),
            [(1, "a"), (2, "b")],
            ["p"],
        ),
        (
            "sql_replace_matching_partition",
            lambda tbl: spark.sql(f"REPLACE TABLE {tbl} (id INT, p STRING) USING delta PARTITIONED BY (p)"),
            [],
            ["p"],
        ),
    ]
    for suffix, writer, expected_rows, expected_partitions in success_cases:
        tbl = f"{database}.ext_fb_{suffix}"
        path = unity_storage_root / database / f"ext_fb_{suffix}"
        _register_external_delta_without_log(unity_rest_url, tbl, path, part_columns)
        writer(tbl)
        version, actions = _latest_commit(path)
        assert version == 0, suffix
        (protocol,) = _actions(actions, "protocol")
        assert "catalogManaged" not in (protocol.get("writerFeatures") or []), suffix
        (metadata,) = _actions(actions, "metaData")
        assert [c.lower() for c in metadata["partitionColumns"]] == [c.lower() for c in expected_partitions], suffix
        assert _rows(spark, tbl, "id") == expected_rows, suffix

    # 3. Missing-log `mergeSchema=true` on unpartitioned external table requires exact column match.
    merge_table = f"{database}.ext_fb_merge"
    merge_path = unity_storage_root / database / "ext_fb_merge"
    _register_external_delta_without_log(
        unity_rest_url,
        merge_table,
        merge_path,
        [_table_api_column("a", "STRING", 0), _table_api_column("b", "INT", 1)],
    )
    with pytest.raises(Exception, match="cannot change the columns"):
        (
            spark.createDataFrame([("x",)], schema="a STRING")
            .write.format("delta")
            .mode("overwrite")
            .option("mergeSchema", "true")
            .saveAsTable(merge_table)
        )
    assert not (merge_path / "_delta_log").exists()
    with pytest.raises(Exception, match="cannot change the columns"):
        (
            spark.createDataFrame([(1, "x")], schema="b INT, a STRING")
            .write.format("delta")
            .mode("overwrite")
            .option("mergeSchema", "true")
            .saveAsTable(merge_table)
        )
    assert not (merge_path / "_delta_log").exists()
    (
        spark.createDataFrame([("x", 1)], schema="a STRING, b INT")
        .write.format("delta")
        .mode("overwrite")
        .option("mergeSchema", "true")
        .saveAsTable(merge_table)
    )
    assert _rows(spark, merge_table, "b") == [("x", 1)]


def test_external_partitioned_replace_allows_partition_column_reordering_only(
    spark: SparkSession,
    unity_storage_root: Path,
    database: str,
) -> None:
    """Partitioned external UC tables allow partition-column placement shifts, rejecting data/partition reorder."""
    table = f"{database}.ext_part_order"
    path = unity_storage_root / database / "ext_part_order"
    location = path.as_uri()
    spark.sql(
        f"CREATE TABLE {table} (a INT, b STRING, p1 STRING, p2 INT) USING delta "
        f"PARTITIONED BY (p1, p2) LOCATION '{location}'"
    )
    spark.sql(f"INSERT INTO {table} VALUES (1, 'one', 'x', 10)")

    # Both `(p1, a, p2, b)` and `(a, b, p1, p2)` succeed across empty REPLACE, RTAS, and overwriteSchema.
    spark.sql(f"REPLACE TABLE {table} (p1 STRING, a INT, p2 INT, b STRING) USING delta PARTITIONED BY (p1, p2)")
    spark.sql(
        f"REPLACE TABLE {table} USING delta PARTITIONED BY (p1, p2) AS SELECT 'y' AS p1, 2 AS a, 20 AS p2, 'two' AS b"
    )
    assert _rows(spark, table, "a") == [(2, "two", "y", 20)]

    reordered_part_df = spark.createDataFrame([("z", 3, 30, "three")], schema="p1 STRING, a INT, p2 INT, b STRING")
    (
        reordered_part_df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .partitionBy("p1", "p2")
        .saveAsTable(table)
    )
    assert _rows(spark, table, "a") == [(3, "three", "z", 30)]
    version_before, _ = _latest_commit(path)

    # Non-partition reorder, partition reorder, and partition change must all be rejected.
    with pytest.raises(Exception, match="cannot change the columns"):
        spark.sql(
            f"REPLACE TABLE {table} USING delta PARTITIONED BY (p1, p2) "
            "AS SELECT 'bad' AS b, 4 AS a, 'z' AS p1, 40 AS p2"
        )
    with pytest.raises(Exception, match="cannot change the columns"):
        spark.sql(
            f"REPLACE TABLE {table} USING delta PARTITIONED BY (p2, p1) "
            "AS SELECT 4 AS a, 'bad' AS b, 'z' AS p1, 40 AS p2"
        )
    with pytest.raises(Exception, match="cannot change the columns"):
        spark.sql(
            f"REPLACE TABLE {table} USING delta PARTITIONED BY (a) AS SELECT 4 AS a, 'bad' AS b, 'z' AS p1, 40 AS p2"
        )
    assert _latest_commit(path)[0] == version_before
    assert _rows(spark, table, "a") == [(3, "three", "z", 30)]


def test_catalog_managed_replace_rejects_ict_enablement_and_feature_overrides(
    spark: SparkSession,
    unity_rest_url: str,
    unity_uses_delta_api: bool,  # noqa: FBT001
    database: str,
) -> None:
    """CM REPLACE rejects overrides of ICT enablement, catalogManaged, and tableId properties."""
    # 1. Natural catalog-managed table created via SQL.
    natural = f"{database}.cm_natural_guard"
    spark.sql(f"CREATE TABLE {natural} (id INT, name STRING) USING delta")
    spark.sql(f"INSERT INTO {natural} VALUES (1, 'one')")
    natural_info = _unity_table_info(unity_rest_url, natural)
    natural_loc = _location_to_path(_table_location(spark, natural))
    version_before, _ = _latest_commit(natural_loc)

    bad_props_list = [
        "'delta.feature.catalogManaged' = 'false'",
        "'delta.feature.catalogOwned-preview' = 'supported'",
        "'io.unitycatalog.tableId' = '00000000-0000-0000-0000-000000000000'",
        f"'io.unitycatalog.tableId' = '{natural_info['table_id']}'",
        "'ucTableId' = '00000000-0000-0000-0000-000000000000'",
    ]
    for props in bad_props_list:
        with pytest.raises(
            Exception,
            match=r"(?i)cannot|catalogManaged|catalogOwned|tableId|supported|not supported|coordination",
        ):
            spark.sql(f"REPLACE TABLE {natural} (id INT, name STRING) USING delta TBLPROPERTIES ({props})")
        with pytest.raises(
            Exception,
            match=r"(?i)cannot|catalogManaged|catalogOwned|tableId|supported|not supported|coordination",
        ):
            spark.sql(f"REPLACE TABLE {natural} USING delta TBLPROPERTIES ({props}) AS SELECT 2 AS id, 'two' AS name")
    assert _latest_commit(natural_loc)[0] == version_before
    assert _rows(spark, natural, "id") == [(1, "one")]

    # CM REPLACE rejects conflicting `enableInCommitTimestamps = 'false'` while canonicalizing `'TRUE' -> 'true'`.
    bad_ict_match = r"(?i)enableInCommitTimestamps|requires the table property|inCommitTimestamp|cannot"
    for bad_ict_prop in (
        "'delta.enableInCommitTimestamps' = 'false'",
        "'enable_in_commit_timestamps' = 'false'",
    ):
        with pytest.raises(Exception, match=bad_ict_match):
            spark.sql(f"REPLACE TABLE {natural} (id INT, name STRING) USING delta TBLPROPERTIES ({bad_ict_prop})")
        with pytest.raises(Exception, match=bad_ict_match):
            spark.sql(
                f"REPLACE TABLE {natural} USING delta TBLPROPERTIES ({bad_ict_prop}) AS SELECT 2 AS id, 'two' AS name"
            )

    spark.sql(
        f"REPLACE TABLE {natural} USING delta TBLPROPERTIES ('delta.enableInCommitTimestamps' = 'TRUE') "
        "AS SELECT 2 AS id, 'two' AS name"
    )
    _, actions = _latest_commit(natural_loc)
    (metadata,) = _actions(actions, "metaData")
    assert metadata["configuration"]["delta.enableInCommitTimestamps"] == "true"
    assert _rows(spark, natural, "id") == [(2, "two")]

    # 2. Seeded CM table carrying `delta.inCommitTimestampEnablementVersion` & `Timestamp`.
    seeded = f"{database}.cm_seeded_ict"
    seeded_loc, _, enablement_ts = _register_seeded_cm_table_with_ict_enablement(
        unity_rest_url, seeded, delta_api=unity_uses_delta_api
    )
    spark.sql(f"INSERT INTO {seeded} VALUES (10, 'seed')")

    # User-supplied `inCommitTimestampEnablementVersion` / `Timestamp` on REPLACE are rejected,
    # while clean REPLACE retains existing ICT enablement metadata.
    ict_override_props = [
        "'delta.inCommitTimestampEnablementVersion' = '999'",
        "'in_commit_timestamp_enablement_version' = '999'",
        "'delta.inCommitTimestampEnablementTimestamp' = '9999999999999'",
        "'in_commit_timestamp_enablement_timestamp' = '9999999999999'",
    ]
    for props in ict_override_props:
        with pytest.raises(Exception, match=r"(?i)inCommitTimestampEnablement|in_commit_timestamp_enablement|cannot"):
            spark.sql(f"REPLACE TABLE {seeded} (id INT, name STRING) USING delta TBLPROPERTIES ({props})")
        with pytest.raises(Exception, match=r"(?i)inCommitTimestampEnablement|in_commit_timestamp_enablement|cannot"):
            spark.sql(f"REPLACE TABLE {seeded} USING delta TBLPROPERTIES ({props}) AS SELECT 20 AS id, 'kept' AS name")

    # CM ALTER rejects modifications to all 3 ICT keys (matching CoordinatedCommitsUtils).
    for alter_stmt in [
        f"ALTER TABLE {seeded} SET TBLPROPERTIES ('delta.inCommitTimestampEnablementVersion' = '999')",
        f"ALTER TABLE {seeded} SET TBLPROPERTIES ('delta.inCommitTimestampEnablementTimestamp' = '9999999999999')",
        f"ALTER TABLE {seeded} UNSET TBLPROPERTIES ('delta.inCommitTimestampEnablementVersion')",
        f"ALTER TABLE {seeded} UNSET TBLPROPERTIES ('delta.inCommitTimestampEnablementTimestamp')",
    ]:
        with pytest.raises(
            Exception,
            match=r"(?i)inCommitTimestamp|coordination|cannot|not supported",
        ):
            spark.sql(alter_stmt)

    # Clean empty REPLACE and RTAS both succeed and retain the original ICT enablement metadata.
    spark.sql(f"REPLACE TABLE {seeded} (id INT, name STRING) USING delta")
    _, actions = _latest_commit(seeded_loc)
    (metadata,) = _actions(actions, "metaData")
    assert metadata["configuration"]["delta.inCommitTimestampEnablementVersion"] == "0"
    assert metadata["configuration"]["delta.inCommitTimestampEnablementTimestamp"] == enablement_ts

    spark.sql(f"REPLACE TABLE {seeded} USING delta AS SELECT 30 AS id, 'ok' AS name")
    _, actions = _latest_commit(seeded_loc)
    (metadata,) = _actions(actions, "metaData")
    assert metadata["configuration"]["delta.inCommitTimestampEnablementVersion"] == "0"
    assert metadata["configuration"]["delta.inCommitTimestampEnablementTimestamp"] == enablement_ts
    assert _rows(spark, seeded, "id") == [(30, "ok")]


def test_empty_replace_preserves_metadata_id_column_metadata_and_strips_protocol_properties(
    spark: SparkSession,
    unity_rest_url: str,
    database: str,
) -> None:
    """Empty & query REPLACE preserve metaData.id, strip delta.feature.*, and keep comments."""
    table = f"{database}.cm_meta_id_and_strip"
    spark.sql(
        f"CREATE TABLE {table} (id INT COMMENT 'orig id', name STRING) USING delta "
        "TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')"
    )
    created = _unity_table_info(unity_rest_url, table)
    location = _location_to_path(_table_location(spark, table))
    _, v0_actions = _latest_commit(location)
    (v0_meta,) = _actions(v0_actions, "metaData")
    original_metadata_id = v0_meta["id"]
    detail_before = spark.sql(f"DESCRIBE DETAIL {table}").collect()[0]
    assert detail_before["id"] == original_metadata_id

    # Empty REPLACE with column comments and explicit `delta.feature.*` property.
    spark.sql(
        f"REPLACE TABLE {table} (id INT COMMENT 'replaced id', score DOUBLE COMMENT 'score note') USING delta "
        "TBLPROPERTIES ('delta.feature.changeDataFeed' = 'supported', 'team' = 'b')"
    )
    _, actions = _latest_commit(location)
    (metadata,) = _actions(actions, "metaData")
    assert metadata["id"] == original_metadata_id
    detail_after_empty = spark.sql(f"DESCRIBE DETAIL {table}").collect()[0]
    assert detail_after_empty["id"] == original_metadata_id

    config = metadata["configuration"]
    assert config["io.unitycatalog.tableId"] == created["table_id"]
    assert config["team"] == "b"
    assert not any(
        k.lower().startswith("delta.feature.") or k.lower() in ("delta.minreaderversion", "delta.minwriterversion")
        for k in config
    ), config
    fields = {f["name"]: f for f in json.loads(metadata["schemaString"])["fields"]}
    assert fields["id"]["metadata"].get("comment") == "replaced id"
    assert fields["score"]["metadata"].get("comment") == "score note"

    # Query REPLACE (RTAS) also preserves metaData.id and strips protocol properties.
    spark.sql(
        f"REPLACE TABLE {table} USING delta "
        "TBLPROPERTIES ('delta.feature.changeDataFeed' = 'supported', 'team' = 'c') "
        "AS SELECT CAST(1 AS INT) AS id"
    )
    _, actions = _latest_commit(location)
    (metadata,) = _actions(actions, "metaData")
    assert metadata["id"] == original_metadata_id
    config = metadata["configuration"]
    assert config["team"] == "c"
    assert not any(
        k.lower().startswith("delta.feature.") or k.lower() in ("delta.minreaderversion", "delta.minwriterversion")
        for k in config
    ), config
    assert _rows(spark, table, "id") == [(1,)]


def test_alter_and_replace_on_non_cm_vs_cm_unity_managed_tables(
    spark: SparkSession,
    remote: str,
    unity_rest_url: str,
    unity_uses_delta_api: bool,  # noqa: FBT001
    database: str,
) -> None:
    """Non-CM managed UC table ALTER, ADD CONSTRAINT, and schema-preserving REPLACE."""
    # 1. Non-CM managed UC table: ALTER ICT & ADD CONSTRAINT succeed, schema-changing REPLACE is rejected.
    non_cm = f"{database}.non_cm_managed"
    non_cm_loc, _ = _register_non_cm_managed_delta_table(unity_rest_url, non_cm)

    spark.sql(f"ALTER TABLE {non_cm} SET TBLPROPERTIES ('delta.enableInCommitTimestamps' = 'true')")
    v1, actions = _latest_commit(non_cm_loc)
    assert v1 == 1
    (meta,) = _actions(actions, "metaData")
    assert meta["configuration"]["delta.enableInCommitTimestamps"] == "true"

    spark.sql(f"ALTER TABLE {non_cm} ADD CONSTRAINT id_pos CHECK (id > 0)")
    spark.sql(f"INSERT INTO {non_cm} VALUES (1, 'ok')")
    with pytest.raises(Exception, match="DELTA_VIOLATE_CONSTRAINT_WITH_VALUES"):
        spark.sql(f"INSERT INTO {non_cm} VALUES (0, 'bad')")
    assert _rows(spark, non_cm, "id") == [(1, "ok")]

    # Non-CM managed REPLACE: matching schema succeeds (including non-null SQL literal onto nullable col)
    # and generates a fresh metaData.id UUID (metadata.id preservation is CM-only per Delta Spark).
    non_cm_prev_meta = [
        m for _, actions in sorted(_commits(non_cm_loc).items()) for m in _actions(actions, "metaData")
    ][-1]
    spark.sql(f"REPLACE TABLE {non_cm} (id INT, name STRING) USING delta")
    _, non_cm_rep_actions = _latest_commit(non_cm_loc)
    (non_cm_rep_meta,) = _actions(non_cm_rep_actions, "metaData")
    assert non_cm_rep_meta["id"] != non_cm_prev_meta["id"]
    spark.sql(f"REPLACE TABLE {non_cm} USING delta AS SELECT 2 AS id, 'two' AS name")
    assert _rows(spark, non_cm, "id") == [(2, "two")]
    non_cm_ver, _ = _latest_commit(non_cm_loc)

    # Non-CM managed REPLACE changing columns, nullability, or partitioning is rejected.
    with pytest.raises(Exception, match="cannot change the columns"):
        spark.sql(f"REPLACE TABLE {non_cm} (id BIGINT, name STRING) USING delta")
    with pytest.raises(Exception, match="cannot change the columns"):
        spark.sql(f"REPLACE TABLE {non_cm} (id INT NOT NULL, name STRING) USING delta")
    with pytest.raises(Exception, match="cannot change the columns"):
        spark.sql(f"REPLACE TABLE {non_cm} (id INT, name STRING) USING delta PARTITIONED BY (name)")
    with pytest.raises(Exception, match="cannot change the columns"):
        spark.sql(f"REPLACE TABLE {non_cm} USING delta AS SELECT 3 AS id, 'three' AS name, 1 AS extra")
    not_null_schema = StructType(
        [StructField("id", IntegerType(), nullable=False), StructField("name", StringType(), nullable=True)]
    )
    with pytest.raises(Exception, match="cannot change the columns"):
        (
            spark.createDataFrame([(3, "three")], schema=not_null_schema)
            .write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(non_cm)
        )
    with pytest.raises(Exception, match="cannot change the columns"):
        (
            spark.createDataFrame([(3, "three", "extra")], schema="id INT, name STRING, extra STRING")
            .write.format("delta")
            .mode("overwrite")
            .option("mergeSchema", "true")
            .saveAsTable(non_cm)
        )
    assert _latest_commit(non_cm_loc)[0] == non_cm_ver
    assert _rows(spark, non_cm, "id") == [(2, "two")]

    # 2. Catalog-managed UC table: any SET/UNSET of ICT keys or coordinated props fails, while ADD CONSTRAINT succeeds.
    cm = f"{database}.cm_managed_alter"
    spark.sql(f"CREATE TABLE {cm} (id INT, name STRING) USING delta COMMENT 'orders' TBLPROPERTIES ('team'='sales')")

    for stmt in [
        f"ALTER TABLE {cm} SET TBLPROPERTIES ('delta.enableInCommitTimestamps' = 'true')",
        f"ALTER TABLE {cm} SET TBLPROPERTIES ('delta.enableInCommitTimestamps' = 'false')",
        f"ALTER TABLE {cm} UNSET TBLPROPERTIES ('delta.enableInCommitTimestamps')",
        f"ALTER TABLE {cm} SET TBLPROPERTIES ('io.unitycatalog.tableId' = 'bad-id')",
        f"ALTER TABLE {cm} UNSET TBLPROPERTIES ('io.unitycatalog.tableId')",
        f"ALTER TABLE {cm} SET TBLPROPERTIES ('ucTableId' = 'bad-id')",
        f"ALTER TABLE {cm} SET TBLPROPERTIES ('is_managed_location' = 'true')",
        f"ALTER TABLE {cm} SET TBLPROPERTIES ('delta.feature.catalogManaged' = 'false')",
        f"ALTER TABLE {cm} SET TBLPROPERTIES ('delta.coordinatedCommits.commitCoordinator-preview' = 'none')",
    ]:
        with pytest.raises(
            Exception,
            match=r"(?i)coordination|inCommitTimestamp|cannot|catalogManaged|supported|is_managed_location|reserved",
        ):
            spark.sql(stmt)

    spark.sql(f"INSERT INTO {cm} VALUES (1, 'ok')")
    location = _location_to_path(_table_location(spark, cm))
    constraint = "delta.constraints.id_pos"

    def check_published(version: int, columns: list[str], *, constrained: bool = True) -> None:
        assert _unity_delta_commit_info(unity_rest_url, cm, version)
        info = _unity_table_info(unity_rest_url, cm)
        assert info["comment"] == "orders"
        columns_by_position = sorted(info["columns"], key=lambda column: column["position"])
        assert [(c["name"], c["type_name"]) for c in columns_by_position] == [("id", "INT"), ("name", "STRING")]
        properties = info["properties"]
        assert properties["team"] == "sales"
        assert properties["delta.minReaderVersion"] == "3"
        assert properties["delta.minWriterVersion"] == "7"
        for feature in ("catalogManaged", "clustering", "domainMetadata"):
            assert properties[f"delta.feature.{feature}"] == "supported"
        paths = [[column] for column in columns]
        assert json.loads(properties["clusteringColumns"]) == paths
        if unity_uses_delta_api:
            published = _delta_api_table(unity_rest_url, cm)
            assert published["latest-table-version"] == version
            assert json.loads(published["metadata"]["properties"]["clusteringColumns"]) == paths
            assert published["metadata"]["properties"].get(constraint) == properties.get(constraint)
        if constrained:
            assert properties[constraint] == "id > 0"
            assert properties["delta.feature.checkConstraints"] == "supported"
        else:
            assert constraint not in properties

    spark.sql(f"ALTER TABLE {cm} CLUSTER BY (id)")
    check_published(2, ["id"], constrained=False)
    spark.sql(f"ALTER TABLE {cm} ADD CONSTRAINT id_pos CHECK (id > 0)")
    version, actions = _latest_commit(location)
    assert version == 3
    (metadata,) = _actions(actions, "metaData")
    assert metadata["configuration"][constraint] == "id > 0"
    check_published(version, ["id"])

    with spark_session_factory(remote) as sessions:
        reopened = sessions.create()
        assert reopened.sql(f"DESCRIBE DETAIL {cm}").first().clusteringColumns == ["id"]
        with pytest.raises(Exception, match="DELTA_VIOLATE_CONSTRAINT_WITH_VALUES"):
            reopened.sql(f"INSERT INTO {cm} VALUES (0, 'bad')")
        reopened.sql(f"INSERT INTO {cm} VALUES (2, 'valid')")

        for version, columns in enumerate([["name", "id"], []], start=5):
            keys = f"({', '.join(columns)})" if columns else "NONE"
            spark.sql(f"ALTER TABLE {cm} CLUSTER BY {keys}")
            latest, actions = _latest_commit(location)
            assert latest == version
            check_published(version, columns)
            (domain,) = _actions(actions, "domainMetadata")
            assert domain["domain"] == "delta.clustering"
            assert not domain["removed"]
            paths = [[column] for column in columns]
            assert json.loads(domain["configuration"])["clusteringColumns"] == paths

            reader = sessions.create()
            detail = reader.sql(f"DESCRIBE DETAIL {cm}").first()
            assert {"catalogManaged", "checkConstraints", "clustering", "domainMetadata"} <= set(detail.tableFeatures)
            assert detail.properties[constraint] == "id > 0"
            assert detail.clusteringColumns == columns
            assert _rows(reader, cm, "id") == [(1, "ok"), (2, "valid")]


def test_external_replace_comment_owner_dynamic_overwrite_and_non_delta_rejection(
    spark: SparkSession,
    unity_storage_root: Path,
    database: str,
) -> None:
    """External REPLACE comment/owner/dynamic-overwrite semantics, managed LOCATION/column features, non-Delta rejection."""
    # 1. External partitioned table: REPLACE ignores dynamic partition overwrite mode, strips
    # Spark V2 reserved `owner`, and preserves non-reserved `created_by`/`updated_by` + custom props.
    ext = f"{database}.ext_replace_props"
    ext_path = unity_storage_root / database / "ext_replace_props"
    spark.sql(
        f"CREATE TABLE {ext} (id INT, p STRING) USING delta PARTITIONED BY (p) "
        f"LOCATION '{ext_path.as_uri()}' TBLPROPERTIES ('custom.ext_old' = 'v1')"
    )
    spark.sql(f"INSERT INTO {ext} VALUES (1, 'p1'), (2, 'p2')")

    prev_mode = spark.conf.get("spark.sql.sources.partitionOverwriteMode", "static")
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    try:
        spark.sql(
            f"REPLACE TABLE {ext} USING delta PARTITIONED BY (p) "
            "COMMENT 'new ext comment' "
            "TBLPROPERTIES ('owner' = 'ext_owner', 'created_by' = 'ext_creator', "
            "'updated_by' = 'ext_updater', 'custom.ext_new' = 'v2') "
            "AS SELECT 10 AS id, 'p1' AS p"
        )
    finally:
        spark.conf.set("spark.sql.sources.partitionOverwriteMode", prev_mode)

    assert _rows(spark, ext, "id") == [(10, "p1")]
    _, actions = _latest_commit(ext_path)
    (metadata,) = _actions(actions, "metaData")
    assert metadata["description"] == "new ext comment"
    assert "owner" not in metadata["configuration"]
    assert metadata["configuration"]["created_by"] == "ext_creator"
    assert metadata["configuration"]["updated_by"] == "ext_updater"
    assert metadata["configuration"]["custom.ext_new"] == "v2"
    assert "custom.ext_old" not in metadata["configuration"]

    # Case-insensitive COMMENT property extraction & SQL COMMENT precedence on external REPLACE.
    spark.sql(
        f"REPLACE TABLE {ext} (id INT, p STRING) USING delta PARTITIONED BY (p) TBLPROPERTIES ('COMMENT' = 'upper_ext')"
    )
    _, actions = _latest_commit(ext_path)
    (metadata,) = _actions(actions, "metaData")
    assert metadata["description"] == "upper_ext"
    assert "COMMENT" not in metadata["configuration"]

    spark.sql(
        f"REPLACE TABLE {ext} (id INT, p STRING) USING delta PARTITIONED BY (p) "
        "COMMENT 'explicit_ext' TBLPROPERTIES ('COMMENT' = 'ignored_ext')"
    )
    _, actions = _latest_commit(ext_path)
    (metadata,) = _actions(actions, "metaData")
    assert metadata["description"] == "explicit_ext"
    assert "COMMENT" not in metadata["configuration"]

    # 2. Managed REPLACE: strips system `owner`, encodes column features, rejects `LOCATION`.
    managed = f"{database}.cm_replace_features"
    spark.sql(f"CREATE TABLE {managed} (id INT) USING delta")
    managed_loc = _location_to_path(_table_location(spark, managed))
    spark.sql(
        f"REPLACE TABLE {managed} ("
        "id INT NOT NULL DEFAULT 1 COMMENT 'pk', "
        "doubled INT GENERATED ALWAYS AS (id * 2)"
        ") USING delta COMMENT 'clause_comment' "
        "TBLPROPERTIES ('COMMENT' = 'ignored', 'owner' = 'sys_stripped', "
        "'created_by' = 'user_creator', 'updated_by' = 'user_updater', "
        "'delta.feature.allowColumnDefaults' = 'supported')"
    )
    _, actions = _latest_commit(managed_loc)
    (metadata,) = _actions(actions, "metaData")
    assert metadata["description"] == "clause_comment"
    assert "COMMENT" not in metadata["configuration"]
    assert "owner" not in metadata["configuration"]
    assert metadata["configuration"]["created_by"] == "user_creator"
    assert metadata["configuration"]["updated_by"] == "user_updater"
    fields = {f["name"]: f for f in json.loads(metadata["schemaString"])["fields"]}
    assert fields["id"]["nullable"] is False
    assert fields["id"]["metadata"].get("comment") == "pk"
    assert fields["id"]["metadata"].get("CURRENT_DEFAULT") == "1"
    assert fields["doubled"]["metadata"].get("delta.generationExpression") == "id * 2"

    with pytest.raises(Exception, match="REPLACE with LOCATION on a managed Delta table"):
        spark.sql(
            f"REPLACE TABLE {managed} (id INT) USING delta "
            f"LOCATION '{(unity_storage_root / database / 'forbidden_loc').as_uri()}'"
        )

    # 3. Non-Delta REPLACE is rejected in Unity Catalog (both non-existent and existing targets).
    pq_table = f"{database}.pq_replace_reject"
    pq_loc = (unity_storage_root / database / "pq_replace_reject").as_uri()
    for stmt in [
        f"CREATE OR REPLACE TABLE {pq_table} (id INT) USING parquet LOCATION '{pq_loc}'",
        f"CREATE OR REPLACE TABLE {pq_table} USING parquet LOCATION '{pq_loc}' AS SELECT 1 AS id",
    ]:
        with pytest.raises(Exception, match="Unity Catalog supports REPLACE for Delta tables only"):
            spark.sql(stmt)
    with pytest.raises(Exception, match="Unity Catalog supports REPLACE for Delta tables only"):
        (
            spark.createDataFrame([(1,)], schema="id INT")
            .write.format("parquet")
            .mode("overwrite")
            .option("path", pq_loc)
            .saveAsTable(pq_table)
        )
    spark.sql(f"CREATE TABLE {pq_table} (id INT) USING parquet LOCATION '{pq_loc}'")
    for stmt in [
        f"REPLACE TABLE {pq_table} (id INT) USING parquet LOCATION '{pq_loc}'",
        f"CREATE OR REPLACE TABLE {pq_table} (id INT) USING parquet LOCATION '{pq_loc}'",
        f"CREATE OR REPLACE TABLE {pq_table} USING parquet LOCATION '{pq_loc}' AS SELECT 1 AS id",
    ]:
        with pytest.raises(Exception, match="Unity Catalog supports REPLACE for Delta tables only"):
            spark.sql(stmt)

    # 4. Direct path overwrite of a catalog-managed table without catalog coordination is refused.
    managed_ver, _ = _latest_commit(managed_loc)
    with pytest.raises(Exception, match="catalog-managed Delta writes require a managed catalog table reference"):
        spark.createDataFrame([(1, 2)], schema="id INT, doubled INT").write.format("delta").mode("overwrite").save(
            str(managed_loc)
        )
    assert _latest_commit(managed_loc)[0] == managed_ver

    # 5. External non-CM nested struct nullability & mergeSchema subset/drift validation.
    nested_tbl = f"{database}.ext_nested_struct"
    nested_path = unity_storage_root / database / "ext_nested_struct"
    spark.sql(
        f"CREATE TABLE {nested_tbl} (id INT, s STRUCT<a: INT, b: STRING>) USING delta LOCATION '{nested_path.as_uri()}'"
    )
    spark.sql(f"INSERT INTO {nested_tbl} VALUES (1, named_struct('a', 10, 'b', 'x'))")
    nested_ver, _ = _latest_commit(nested_path)

    tight_nested_schema = StructType(
        [
            StructField("id", IntegerType(), nullable=True),
            StructField(
                "s",
                StructType(
                    [
                        StructField("a", IntegerType(), nullable=False),
                        StructField("b", StringType(), nullable=True),
                    ]
                ),
                nullable=True,
            ),
        ]
    )
    with pytest.raises(Exception, match="cannot change the columns"):
        (
            spark.createDataFrame([(2, (20, "y"))], schema=tight_nested_schema)
            .write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(nested_tbl)
        )
    with pytest.raises(Exception, match="cannot change the columns"):
        (
            spark.createDataFrame([(2, (20, "y", 9))], schema="id INT, s STRUCT<a: INT, b: STRING, c: INT>")
            .write.format("delta")
            .mode("overwrite")
            .option("mergeSchema", "true")
            .saveAsTable(nested_tbl)
        )
    assert _latest_commit(nested_path)[0] == nested_ver
    # Nested struct subset (including case-insensitive field match) under `mergeSchema=true` succeeds.
    (
        spark.createDataFrame([(2, (20,))], schema="id INT, s STRUCT<A: INT>")
        .write.format("delta")
        .mode("overwrite")
        .option("mergeSchema", "true")
        .saveAsTable(nested_tbl)
    )
    assert _rows(spark, nested_tbl, "id") == [(2, (20, None))]
    (
        spark.createDataFrame([(2, (20,))], schema="id INT, s STRUCT<a: INT>")
        .write.format("delta")
        .mode("overwrite")
        .option("mergeSchema", "true")
        .saveAsTable(nested_tbl)
    )
    assert _rows(spark, nested_tbl, "id") == [(2, (20, None))]

    # 6. Self-reading appends record `isBlindAppend = false`; external appends record `isBlindAppend = true`.
    self_tbl = f"{database}.cm_self_read_append"
    other_tbl = f"{database}.cm_other_source"
    spark.sql(f"CREATE TABLE {self_tbl} (id INT) USING delta")
    spark.sql(f"CREATE TABLE {other_tbl} (id INT) USING delta")
    spark.sql(f"INSERT INTO {other_tbl} VALUES (1)")
    self_loc = _location_to_path(_table_location(spark, self_tbl))

    spark.sql(f"INSERT INTO {self_tbl} SELECT id FROM {other_tbl}")
    _, actions = _latest_commit(self_loc)
    (ci,) = _actions(actions, "commitInfo")
    assert ci["isBlindAppend"] is True

    spark.sql(f"INSERT INTO {self_tbl} SELECT id + 10 FROM {self_tbl}")
    _, actions = _latest_commit(self_loc)
    (ci,) = _actions(actions, "commitInfo")
    assert ci["isBlindAppend"] is False
    assert _rows(spark, self_tbl, "id") == [(1,), (11,)]

    # Path-read of an external table appended into the same named table also records `isBlindAppend = false`.
    spark.sql(f"INSERT INTO {ext} SELECT id + 100, p FROM delta.`{ext_path}`")
    _, actions = _latest_commit(ext_path)
    (ci,) = _actions(actions, "commitInfo")
    assert ci["isBlindAppend"] is False


def test_replace_table_column_mapping_metadata_and_commit_info_protocol(
    spark: SparkSession,
    unity_rest_url: str,
    unity_uses_delta_api: bool,  # noqa: FBT001
    database: str,
) -> None:
    # 1. Query REPLACE TABLE on a column-mapped table retains column comments when
    # overwriteSchema is not set, but must not leak old column DEFAULT or other metadata
    # onto same-named replacement columns (both when keeping column mapping and when
    # replacing to an unmapped table).
    cm_tbl = f"{database}.cm_query_replace_meta"
    spark.sql(
        f"CREATE TABLE {cm_tbl} ("
        "id INT DEFAULT 42 COMMENT 'old id comment', "
        "val STRING COMMENT 'old val comment'"
        ") USING delta TBLPROPERTIES ("
        "'delta.columnMapping.mode' = 'name', "
        "'delta.feature.allowColumnDefaults' = 'supported'"
        ")"
    )
    spark.sql(f"INSERT INTO {cm_tbl} VALUES (1, 'a')")
    cm_loc = _location_to_path(_table_location(spark, cm_tbl))
    _, v0_actions = _latest_commit(cm_loc)
    assert v0_actions

    spark.sql(
        f"REPLACE TABLE {cm_tbl} USING delta "
        "TBLPROPERTIES ('delta.columnMapping.mode' = 'name') "
        "AS SELECT 2 AS id, 'b' AS val"
    )
    _, actions = _latest_commit(cm_loc)
    (metadata,) = _actions(actions, "metaData")
    fields = {f["name"]: f for f in json.loads(metadata["schemaString"])["fields"]}
    for name, expected_comment in (("id", "old id comment"), ("val", "old val comment")):
        meta = fields[name]["metadata"]
        assert "delta.columnMapping.id" in meta
        assert "delta.columnMapping.physicalName" in meta
        assert meta.get("comment") == expected_comment
        for leaked_key in (
            "CURRENT_DEFAULT",
            "EXISTS_DEFAULT",
            "delta.generationExpression",
            "delta.identity.start",
            "delta.typeChanges",
        ):
            assert leaked_key not in meta, f"leaked {leaked_key} onto {name}: {meta}"
    assert _rows(spark, cm_tbl, "id") == [(2, "b")]

    cm_to_none = f"{database}.cm_query_replace_to_none"
    spark.sql(
        f"CREATE TABLE {cm_to_none} ("
        "id INT DEFAULT 7 COMMENT 'old id'"
        ") USING delta TBLPROPERTIES ("
        "'delta.columnMapping.mode' = 'name', "
        "'delta.feature.allowColumnDefaults' = 'supported'"
        ")"
    )
    if unity_uses_delta_api:
        # UC OSS v0.8.0+ Delta REST API rejects removing column mapping metadata via `set-columns`.
        with pytest.raises(Exception, match=r"(?i)dropped column mapping metadata"):
            spark.sql(f"REPLACE TABLE {cm_to_none} USING delta AS SELECT 3 AS id")
    else:
        spark.sql(f"REPLACE TABLE {cm_to_none} USING delta AS SELECT 3 AS id")
        cm_to_none_loc = _location_to_path(_table_location(spark, cm_to_none))
        _, actions = _latest_commit(cm_to_none_loc)
        (metadata,) = _actions(actions, "metaData")
        (id_field,) = json.loads(metadata["schemaString"])["fields"]
        assert id_field["metadata"] == {"comment": "old id"}
        assert _rows(spark, cm_to_none, "id") == [(3,)]

    # 2. Empty REPLACE TABLE CommitInfo.operationParameters.protocol records the merged protocol
    # rather than an unmerged fresh protocol that drops existing table features.
    empty_tbl = f"{database}.cm_empty_replace_commit_info_protocol"
    spark.sql(
        f"CREATE TABLE {empty_tbl} (id INT) USING delta "
        "TBLPROPERTIES ('delta.enableRowTracking' = 'true', 'delta.columnMapping.mode' = 'name')"
    )
    empty_loc = _location_to_path(_table_location(spark, empty_tbl))
    # Keep column mapping enabled (required by UC OSS v0.8.0+) while omitting rowTracking so
    # CommitInfo.operationParameters.protocol must still record the merged protocol features.
    spark.sql(f"REPLACE TABLE {empty_tbl} (id INT) USING delta TBLPROPERTIES ('delta.columnMapping.mode' = 'name')")
    _, actions = _latest_commit(empty_loc)
    (ci,) = _actions(actions, "commitInfo")
    ci_protocol = json.loads(ci["operationParameters"]["protocol"])
    assert ci_protocol["minReaderVersion"] == 3
    assert ci_protocol["minWriterVersion"] == 7
    assert {"catalogManaged", "columnMapping", "rowTracking", "domainMetadata"} <= set(ci_protocol["writerFeatures"])
    assert {"catalogManaged", "columnMapping"} <= set(ci_protocol["readerFeatures"])

    # 3. Staged CREATE and REPLACE honor mixed-case DELTA.FEATURE.*, delta.minReaderVersion /
    # delta.minWriterVersion (valid pairs merged & stripped, invalid pairs rejected), and
    # multi-byte UTF-8 option/property keys without panicking.
    proto_tbl = f"{database}.cm_staged_protocol_versions"
    spark.sql(
        f"CREATE TABLE {proto_tbl} (id INT) USING delta "
        "OPTIONS ('éééééé' = 'opt_val') "
        "TBLPROPERTIES ("
        "'DELTA.FEATURE.RowTracking' = 'supported', "
        "'delta.minReaderVersion' = '2', "
        "'delta.minWriterVersion' = '6', "
        "'éééééé' = 'prop_val'"
        ")"
    )
    proto_loc = _location_to_path(_table_location(spark, proto_tbl))
    _, v0_actions = _latest_commit(proto_loc)
    (v0_proto,) = _actions(v0_actions, "protocol")
    (v0_meta,) = _actions(v0_actions, "metaData")
    assert v0_proto["minReaderVersion"] == 3
    assert v0_proto["minWriterVersion"] == 7
    assert {"rowTracking", "domainMetadata", "columnMapping", "identityColumns"} <= set(v0_proto["writerFeatures"])
    assert "columnMapping" in v0_proto["readerFeatures"]
    assert v0_meta["configuration"].get("éééééé") == "prop_val"
    for key in v0_meta["configuration"]:
        low = key.lower()
        assert low not in ("delta.minreaderversion", "delta.minwriterversion")
        if unity_uses_delta_api or low != "delta.feature.catalogmanaged":
            assert not low.startswith("delta.feature."), key

    if unity_uses_delta_api:
        uc_props = _delta_api_table_properties(unity_rest_url, proto_tbl)
        assert uc_props.get("delta.minReaderVersion") == "3"
        assert uc_props.get("delta.minWriterVersion") == "7"
        assert uc_props.get("delta.feature.rowTracking") == "supported"
        assert uc_props.get("delta.feature.columnMapping") == "supported"

    bad_create = f"{database}.cm_staged_invalid_protocol_pair"
    with pytest.raises(Exception, match="minReaderVersion 3 requires minWriterVersion 7"):
        spark.sql(
            f"CREATE TABLE {bad_create} (id INT) USING delta "
            "TBLPROPERTIES ('delta.minReaderVersion' = '3', 'delta.minWriterVersion' = '2')"
        )

    # Catalog-managed REPLACE TABLE also honors mixed-case DELTA.FEATURE.* + minReader/minWriter
    # and rejects invalid reader/writer pairs.
    rep_tbl = f"{database}.cm_replace_protocol_versions"
    spark.sql(f"CREATE TABLE {rep_tbl} (id INT) USING delta")
    rep_loc = _location_to_path(_table_location(spark, rep_tbl))

    with pytest.raises(Exception, match="minReaderVersion 3 requires minWriterVersion 7"):
        spark.sql(
            f"REPLACE TABLE {rep_tbl} (id INT) USING delta "
            "TBLPROPERTIES ('delta.minReaderVersion' = '3', 'delta.minWriterVersion' = '2')"
        )
    with pytest.raises(Exception, match="minReaderVersion 3 requires minWriterVersion 7"):
        spark.sql(
            f"REPLACE TABLE {rep_tbl} USING delta "
            "TBLPROPERTIES ('delta.minReaderVersion' = '3', 'delta.minWriterVersion' = '2') "
            "AS SELECT 1 AS id"
        )

    spark.sql(
        f"REPLACE TABLE {rep_tbl} USING delta "
        "TBLPROPERTIES ("
        "'DELTA.FEATURE.RowTracking' = 'supported', "
        "'delta.minReaderVersion' = '2', "
        "'delta.minWriterVersion' = '5'"
        ") AS SELECT 10 AS id"
    )
    _, rep_actions = _latest_commit(rep_loc)
    (rep_proto,) = _actions(rep_actions, "protocol")
    (rep_meta,) = _actions(rep_actions, "metaData")
    assert {"rowTracking", "domainMetadata", "columnMapping"} <= set(rep_proto["writerFeatures"])
    assert "columnMapping" in rep_proto["readerFeatures"]
    for key in rep_meta["configuration"]:
        low = key.lower()
        assert low not in ("delta.minreaderversion", "delta.minwriterversion")
        assert not low.startswith("delta.feature.")
    assert _rows(spark, rep_tbl, "id") == [(10,)]


def test_overwrite_schema_false_on_new_managed_delta_table(
    spark: SparkSession, unity_rest_url: str, database: str
) -> None:
    """V1 `saveAsTable(mode='overwrite')` accepts `overwriteSchema=false` on brand-new and existing
    Unity Catalog managed Delta tables, while V2 `writeTo(...).createOrReplace()` and SQL
    `CREATE OR REPLACE TABLE ... AS SELECT` still reject `overwriteSchema=false` on brand-new tables."""
    v1_table = f"{database}.v1_overwrite_schema_false"
    first = spark.createDataFrame([(1, "a"), (2, "b")], schema="id INT, v STRING")
    first.write.format("delta").mode("overwrite").option("overwriteSchema", "false").saveAsTable(v1_table)
    created = _unity_table_info(unity_rest_url, v1_table)
    assert created["table_type"] == "MANAGED"
    assert _rows(spark, v1_table, "id") == [(1, "a"), (2, "b")]

    second = spark.createDataFrame([(3, "c")], schema="id INT, v STRING")
    second.write.format("delta").mode("overwrite").option("overwriteSchema", "false").saveAsTable(v1_table)
    assert _rows(spark, v1_table, "id") == [(3, "c")]

    err_pattern = "The option 'overwriteSchema' cannot be set to 'false' when replacing a Delta table"
    v2_table = f"{database}.v2_overwrite_schema_false"
    with pytest.raises(Exception, match=err_pattern):
        first.writeTo(v2_table).using("delta").option("overwriteSchema", "false").createOrReplace()
    with pytest.raises(Exception, match=r"(?i)not found|does not exist|cannot be found"):
        spark.table(v2_table).collect()

    sql_table = f"{database}.sql_overwrite_schema_false"
    with pytest.raises(Exception, match=err_pattern):
        spark.sql(
            f"CREATE OR REPLACE TABLE {sql_table} USING delta "
            "OPTIONS ('overwriteSchema' = 'false') AS SELECT 1 AS id, 'a' AS v"
        ).collect()
    with pytest.raises(Exception, match=r"(?i)not found|does not exist|cannot be found"):
        spark.table(sql_table).collect()
