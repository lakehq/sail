# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608
"""Log-segment replay, time-travel clamping, and checksum guards for Unity Catalog managed Delta tables."""

from __future__ import annotations

import json
import shutil
from datetime import datetime, timezone
from typing import TYPE_CHECKING

import pytest

from pysail.tests._dev.spark.catalog.unity.conftest import (
    _actions,
    _delta_api_table,
    _delta_commit_actions,
    _delta_commit_file,
    _location_to_path,
    _staged_delta_commit_files,
    _table_location,
)

if TYPE_CHECKING:
    from pathlib import Path

    from pyspark.sql import DataFrame, SparkSession


def _rows(spark: SparkSession, query: str) -> list[tuple]:
    return [tuple(row) for row in spark.sql(query).collect()]


def _table_reader(
    spark: SparkSession,
    table: str,
    *,
    metadata_as_data: bool,
    version: int | None = None,
    timestamp: str | None = None,
) -> DataFrame:
    reader = spark.read.option("metadataAsDataRead", str(metadata_as_data).lower())
    if version is not None:
        reader = reader.option("versionAsOf", str(version))
    if timestamp is not None:
        reader = reader.option("timestampAsOf", timestamp)
    return reader.table(table)


def _read_table_rows(
    spark: SparkSession,
    table: str,
    *,
    metadata_as_data: bool,
    version: int | None = None,
    timestamp: str | None = None,
) -> list[tuple]:
    df = _table_reader(
        spark,
        table,
        metadata_as_data=metadata_as_data,
        version=version,
        timestamp=timestamp,
    )
    return [tuple(row) for row in df.orderBy("id").collect()]


def _read_table_count(
    spark: SparkSession,
    table: str,
    *,
    metadata_as_data: bool,
    version: int | None = None,
    timestamp: str | None = None,
) -> int:
    return _table_reader(
        spark,
        table,
        metadata_as_data=metadata_as_data,
        version=version,
        timestamp=timestamp,
    ).count()


def _commit_actions_from_file(path: Path) -> list[dict]:
    with path.open(encoding="utf-8") as f:
        return [json.loads(line) for line in f if line.strip()]


def _in_commit_timestamp_iso(actions: list[dict]) -> str:
    (commit_info,) = _actions(actions, "commitInfo")
    timestamp_ms = commit_info["inCommitTimestamp"]
    return (
        datetime.fromtimestamp(timestamp_ms / 1000, tz=timezone.utc)
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z")
    )


def _uc_commit_versions(unity_rest_url: str, table: str) -> set[int]:
    delta_table = _delta_api_table(unity_rest_url, table)
    return {int(commit["version"]) for commit in delta_table.get("commits") or []}


def _checkpoint_versions(location: Path) -> set[int]:
    log_dir = location / "_delta_log"
    return {int(path.name.split(".", 1)[0]) for path in log_dir.glob("*.checkpoint*")}


def test_checkpointed_table_ignores_deleted_pre_checkpoint_ratified_staged_commits(
    spark: SparkSession,
    unity_rest_url: str,
    unity_uses_delta_api: bool,  # noqa: FBT001
    database: str,
) -> None:
    """Deleting pre-checkpoint staged commits does not break metadata-as-data reads, counts, or DML."""
    if not unity_uses_delta_api:
        pytest.skip("Catalog-managed log-replay tests require Unity Catalog with Delta REST API")

    table = f"{database}.checkpoint_staged_gc"
    spark.sql(
        f"CREATE TABLE {table} (id INT, label STRING) USING delta TBLPROPERTIES ('delta.checkpointInterval' = '2')"
    )
    spark.sql(f"INSERT INTO {table} VALUES (1, 'one')")
    spark.sql(f"INSERT INTO {table} VALUES (2, 'two')")

    location = _location_to_path(_table_location(spark, table))
    assert 2 in _checkpoint_versions(location)
    assert 2 in _uc_commit_versions(unity_rest_url, table)

    # Simulate post-checkpoint metadata cleanup deleting staged commits at or below checkpoint v2.
    for version in (1, 2):
        for staged_file in _staged_delta_commit_files(location, version):
            staged_file.unlink()
    assert _staged_delta_commit_files(location, 1) == []
    assert _staged_delta_commit_files(location, 2) == []
    assert 2 in _uc_commit_versions(unity_rest_url, table)

    expected_v2 = [(1, "one"), (2, "two")]
    assert _rows(spark, f"SELECT id, label FROM {table} ORDER BY id") == expected_v2
    assert _rows(spark, f"SELECT count(*) FROM {table}") == [(2,)]
    for metadata_as_data in (False, True):
        assert _read_table_rows(spark, table, metadata_as_data=metadata_as_data) == expected_v2
        assert _read_table_count(spark, table, metadata_as_data=metadata_as_data) == 2

    # DELETE at checkpointed v2 must replay from checkpoint v2 without touching deleted staged v2.
    spark.sql(f"DELETE FROM {table} WHERE id = 1")
    expected_v3 = [(2, "two")]
    assert _rows(spark, f"SELECT id, label FROM {table} ORDER BY id") == expected_v3
    assert _rows(spark, f"SELECT count(*) FROM {table}") == [(1,)]
    for metadata_as_data in (False, True):
        assert _read_table_rows(spark, table, metadata_as_data=metadata_as_data) == expected_v3
        assert _read_table_count(spark, table, metadata_as_data=metadata_as_data) == 1

    # Advance to checkpoint v4, delete staged v4 while keeping v4 listed by UC, then run UPDATE (v5).
    spark.sql(f"INSERT INTO {table} VALUES (3, 'three')")
    assert 4 in _checkpoint_versions(location)
    assert 4 in _uc_commit_versions(unity_rest_url, table)

    for staged_file in _staged_delta_commit_files(location, 4):
        staged_file.unlink()
    assert _staged_delta_commit_files(location, 4) == []

    expected_v4 = [(2, "two"), (3, "three")]
    for metadata_as_data in (False, True):
        assert _read_table_rows(spark, table, metadata_as_data=metadata_as_data) == expected_v4
        assert _read_table_count(spark, table, metadata_as_data=metadata_as_data) == 2

    spark.sql(f"UPDATE {table} SET label = 'updated' WHERE id = 2")
    expected_v5 = [(2, "updated"), (3, "three")]
    assert _rows(spark, f"SELECT id, label FROM {table} ORDER BY id") == expected_v5
    assert _rows(spark, f"SELECT count(*) FROM {table}") == [(2,)]
    for metadata_as_data in (False, True):
        assert _read_table_rows(spark, table, metadata_as_data=metadata_as_data) == expected_v5
        assert _read_table_count(spark, table, metadata_as_data=metadata_as_data) == 2


def test_timestamp_and_version_time_travel_clamp_unpublished_staged_commits(
    spark: SparkSession,
    unity_rest_url: str,
    unity_uses_delta_api: bool,  # noqa: FBT001
    database: str,
) -> None:
    """TIMESTAMP AS OF and VERSION AS OF never leak rows from newer unpublished staged commits."""
    if not unity_uses_delta_api:
        pytest.skip("Catalog-managed time-travel tests require Unity Catalog with Delta REST API")

    table = f"{database}.time_travel_clamp"
    spark.sql(f"CREATE TABLE {table} (id INT, tag STRING) USING delta")
    spark.sql(f"INSERT INTO {table} VALUES (1, 'v1')")

    location = _location_to_path(_table_location(spark, table))
    v1_ts = _in_commit_timestamp_iso(_delta_commit_actions(location, 1))

    # Obstruct published v2 so both v2 and v3 remain unpublished ratified staged commits in UC.
    blocked_v2 = _delta_commit_file(location, 2)
    blocked_v2.mkdir(parents=True)
    try:
        spark.sql(f"INSERT INTO {table} VALUES (2, 'v2')")
        spark.sql(f"INSERT INTO {table} VALUES (3, 'v3')")

        assert blocked_v2.is_dir()
        assert not _delta_commit_file(location, 3).exists()
        (staged_v2,) = _staged_delta_commit_files(location, 2)
        assert len(_staged_delta_commit_files(location, 3)) == 1
        delta_table = _delta_api_table(unity_rest_url, table)
        assert delta_table["latest-table-version"] == 3
        assert {2, 3}.issubset(_uc_commit_versions(unity_rest_url, table))

        v2_ts = _in_commit_timestamp_iso(_commit_actions_from_file(staged_v2))

        expected_latest = [(1, "v1"), (2, "v2"), (3, "v3")]
        for metadata_as_data in (False, True):
            assert _read_table_rows(spark, table, metadata_as_data=metadata_as_data) == expected_latest
            assert _read_table_count(spark, table, metadata_as_data=metadata_as_data) == 3

        # Time travel to v1 must clamp out unpublished staged commits v2 and v3.
        expected_v1 = [(1, "v1")]
        assert _rows(spark, f"SELECT id, tag FROM {table} TIMESTAMP AS OF '{v1_ts}' ORDER BY id") == expected_v1
        assert _rows(spark, f"SELECT count(*) FROM {table} TIMESTAMP AS OF '{v1_ts}'") == [(1,)]
        assert _rows(spark, f"SELECT id, tag FROM {table} VERSION AS OF 1 ORDER BY id") == expected_v1
        assert _rows(spark, f"SELECT count(*) FROM {table} VERSION AS OF 1") == [(1,)]
        for metadata_as_data in (False, True):
            assert _read_table_rows(spark, table, metadata_as_data=metadata_as_data, timestamp=v1_ts) == expected_v1
            assert _read_table_count(spark, table, metadata_as_data=metadata_as_data, timestamp=v1_ts) == 1
            assert _read_table_rows(spark, table, metadata_as_data=metadata_as_data, version=1) == expected_v1
            assert _read_table_count(spark, table, metadata_as_data=metadata_as_data, version=1) == 1

        # Time travel to v2 must include staged v2 while clamping out staged v3.
        expected_v2 = [(1, "v1"), (2, "v2")]
        assert _rows(spark, f"SELECT id, tag FROM {table} TIMESTAMP AS OF '{v2_ts}' ORDER BY id") == expected_v2
        assert _rows(spark, f"SELECT count(*) FROM {table} TIMESTAMP AS OF '{v2_ts}'") == [(2,)]
        assert _rows(spark, f"SELECT id, tag FROM {table} VERSION AS OF 2 ORDER BY id") == expected_v2
        assert _rows(spark, f"SELECT count(*) FROM {table} VERSION AS OF 2") == [(2,)]
        for metadata_as_data in (False, True):
            assert _read_table_rows(spark, table, metadata_as_data=metadata_as_data, timestamp=v2_ts) == expected_v2
            assert _read_table_count(spark, table, metadata_as_data=metadata_as_data, timestamp=v2_ts) == 2
            assert _read_table_rows(spark, table, metadata_as_data=metadata_as_data, version=2) == expected_v2
            assert _read_table_count(spark, table, metadata_as_data=metadata_as_data, version=2) == 2
    finally:
        if blocked_v2.is_dir():
            shutil.rmtree(blocked_v2)


def test_unpinned_version_as_of_ignores_older_crc_across_ratified_staged_commits(
    spark: SparkSession,
    unity_rest_url: str,
    unity_uses_delta_api: bool,  # noqa: FBT001
    database: str,
) -> None:
    """Unpinned VERSION AS OF with metadataAsDataRead=true skips older .crc files across ratified staged commits."""
    if not unity_uses_delta_api:
        pytest.skip("Catalog-managed checksum-guard tests require Unity Catalog with Delta REST API")

    table = f"{database}.older_crc_guard"
    spark.sql(f"CREATE TABLE {table} (id INT) USING delta TBLPROPERTIES ('delta.columnMapping.mode' = 'name')")
    location = _location_to_path(_table_location(spark, table))
    log_dir = location / "_delta_log"
    v0_actions = _delta_commit_actions(location, 0)
    (v0_protocol,) = _actions(v0_actions, "protocol")
    (v0_metadata,) = _actions(v0_actions, "metaData")

    # Block published v1 so v1 (schema evolution) and v2 (data write) remain ratified staged commits in UC.
    blocked_v1 = _delta_commit_file(location, 1)
    blocked_v1.mkdir(parents=True)
    stale_v1_crc = log_dir / "00000000000000000001.crc"
    try:
        spark.sql(f"ALTER TABLE {table} ADD COLUMNS (extra STRING)")
        spark.sql(f"INSERT INTO {table} VALUES (1, 'from_v2')")

        assert blocked_v1.is_dir()
        assert len(_staged_delta_commit_files(location, 1)) == 1
        assert len(_staged_delta_commit_files(location, 2)) == 1
        assert {1, 2}.issubset(_uc_commit_versions(unity_rest_url, table))

        # Remove any exact v2.crc and plant a stale v1.crc carrying v0's pre-evolution metadata.
        v2_crc = log_dir / "00000000000000000002.crc"
        if v2_crc.exists():
            v2_crc.unlink()
        stale_v1_crc.write_text(
            json.dumps(
                {
                    "tableSizeBytes": 0,
                    "numFiles": 0,
                    "numMetadata": 1,
                    "numProtocol": 1,
                    "domainMetadata": [],
                    "metadata": v0_metadata,
                    "protocol": v0_protocol,
                },
                separators=(",", ":"),
            ),
            encoding="utf-8",
        )

        # Unpinned VERSION AS OF 2 with metadataAsDataRead=true must skip stale 0001.crc and
        # replay ratified staged v1 so column mapping metadata for `extra` is preserved.
        df_metadata = _table_reader(spark, table, metadata_as_data=True, version=2)
        assert [field.name for field in df_metadata.schema.fields] == ["id", "extra"]
        assert [tuple(row) for row in df_metadata.orderBy("id").collect()] == [(1, "from_v2")]
        assert df_metadata.count() == 1

        assert _read_table_rows(spark, table, metadata_as_data=False, version=2) == [(1, "from_v2")]
        assert _rows(spark, f"SELECT id, extra FROM {table} VERSION AS OF 2 ORDER BY id") == [(1, "from_v2")]
    finally:
        if stale_v1_crc.exists():
            stale_v1_crc.unlink()
        if blocked_v1.is_dir():
            shutil.rmtree(blocked_v1)
