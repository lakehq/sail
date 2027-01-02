# SPDX-License-Identifier: Apache-2.0
# ruff: noqa: S608

from __future__ import annotations

import json
import os
import time
from datetime import datetime, timedelta, timezone

import pytest
from pyspark.errors import PySparkException
from pyspark.sql import Row
from pyspark.sql.types import StringType, StructField, StructType

from pysail.testing.spark.utils.sql import escape_sql_string_literal
from pysail.tests._dev.spark.delta.utils import _assert_unchanged, _commits, _effective, _settings, _tree


@pytest.fixture
def restore_table(spark, tmp_path):
    name = "delta_restore_test"
    path = tmp_path / "restore_table"
    spark.sql(
        f"CREATE TABLE {name} (id BIGINT, val STRING) USING delta LOCATION '{escape_sql_string_literal(str(path))}'"
    )
    try:
        yield name, path
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def _read_commit_actions(path, version: int) -> list[dict]:
    log_file = path / "_delta_log" / f"{version:020d}.json"
    return [json.loads(line) for line in log_file.read_text().splitlines() if line.strip()]


# SPDX-SnippetBegin
# SPDX-License-Identifier: Apache-2.0
# SPDX-SnippetComment: Credit: https://github.com/delta-io/delta/blob/a81a18776480a060c33abb5930dc06fbd035a20f/spark/src/test/scala/org/apache/spark/sql/delta/RestoreTableSuiteBase.scala#L171-L252
def test_restore_to_version_basic(spark, restore_table):
    name, path = restore_table
    # v1: insert initial rows
    spark.sql(f"INSERT INTO {name} VALUES (1, 'a'), (2, 'b')").collect()
    # v2: insert more rows
    spark.sql(f"INSERT INTO {name} VALUES (3, 'c')").collect()
    # v3: delete a row
    spark.sql(f"DELETE FROM {name} WHERE id = 1").collect()
    # v4: update a row
    spark.sql(f"UPDATE {name} SET val = 'updated' WHERE id = 2").collect()

    assert spark.table(name).orderBy("id").collect() == [
        Row(id=2, val="updated"),
        Row(id=3, val="c"),
    ]

    # v5: restore to v1
    metrics_df = spark.sql(f"RESTORE TABLE {name} TO VERSION AS OF 1")
    assert [f.name for f in metrics_df.schema.fields] == [
        "table_size_after_restore",
        "num_of_files_after_restore",
        "num_removed_files",
        "num_restored_files",
        "removed_files_size",
        "restored_files_size",
    ]
    metrics = metrics_df.first()
    assert metrics.table_size_after_restore > 0
    assert metrics.num_of_files_after_restore >= 1
    assert metrics.num_removed_files >= 1
    assert metrics.num_restored_files >= 1
    assert metrics.removed_files_size > 0
    assert metrics.restored_files_size > 0

    assert spark.table(name).orderBy("id").collect() == [
        Row(id=1, val="a"),
        Row(id=2, val="b"),
    ]

    # Verify raw Delta log commit actions at v5.
    actions = _read_commit_actions(path, 5)
    commit_infos = [a["commitInfo"] for a in actions if "commitInfo" in a]
    assert len(commit_infos) == 1
    ci = commit_infos[0]
    assert ci["operation"] == "RESTORE"
    assert ci["operationParameters"]["version"] == "1"
    for key in (
        "tableSizeAfterRestore",
        "numOfFilesAfterRestore",
        "numRemovedFiles",
        "numRestoredFiles",
        "removedFilesSize",
        "restoredFilesSize",
    ):
        assert isinstance(ci["operationMetrics"][key], str)
    adds = [a["add"] for a in actions if "add" in a]
    removes = [a["remove"] for a in actions if "remove" in a]
    assert len(adds) == metrics.num_restored_files
    assert len(removes) == metrics.num_removed_files
    assert all(a["dataChange"] is True for a in adds)
    assert all(r["dataChange"] is True and r["deletionTimestamp"] is not None for r in removes)
    assert all(r["extendedFileMetadata"] is True and r["size"] > 0 and r["partitionValues"] == {} for r in removes)

    history = spark.sql(f"DESCRIBE HISTORY {name} LIMIT 1").first()
    assert history.version == 5
    assert history.operation == "RESTORE"
    assert history.operationParameters["version"] == "1"

    # v6: restore after restore (back to v4)
    metrics_v4 = spark.sql(f"RESTORE TABLE {name} TO VERSION AS OF 4").first()
    assert metrics_v4.num_removed_files >= 1
    assert metrics_v4.num_restored_files >= 1
    assert spark.table(name).orderBy("id").collect() == [
        Row(id=2, val="updated"),
        Row(id=3, val="c"),
    ]


# SPDX-SnippetEnd


def test_restore_sql_syntax_variants(spark, restore_table):
    name, path = restore_table
    spark.sql(f"INSERT INTO {name} VALUES (1, 'v1')").collect()
    spark.sql(f"INSERT INTO {name} VALUES (2, 'v2')").collect()

    # Optional TABLE
    spark.sql(f"RESTORE {name} TO VERSION AS OF 1").collect()
    assert spark.table(name).orderBy("id").collect() == [Row(id=1, val="v1")]

    # Optional TO
    spark.sql(f"RESTORE TABLE {name} VERSION AS OF 2").collect()
    assert spark.table(name).orderBy("id").collect() == [
        Row(id=1, val="v1"),
        Row(id=2, val="v2"),
    ]

    # Path-based delta.`path`
    spark.sql(f"RESTORE TABLE delta.`{path}` TO VERSION AS OF 1").collect()
    assert spark.table(name).orderBy("id").collect() == [Row(id=1, val="v1")]

    # String path without TABLE or TO
    escaped = escape_sql_string_literal(str(path))
    spark.sql(f"RESTORE '{escaped}' VERSION AS OF 2").collect()
    assert spark.table(name).orderBy("id").collect() == [
        Row(id=1, val="v1"),
        Row(id=2, val="v2"),
    ]


def test_restore_rejects_invalid_temporal_clauses(spark, restore_table):
    name, path = restore_table
    spark.sql(f"INSERT INTO {name} VALUES (1, 'first')").collect()
    spark.sql(f"INSERT INTO {name} VALUES (2, 'second')").collect()
    before = _tree(path)
    schema = spark.table(name).schema

    versions = ["FALSE", "1.9", "'1'", "1L", "1 + 0", "NULL", "9223372036854775808"]
    for clause, error in [
        *((f"VERSION AS OF {value}", "requires an integer literal") for value in versions),
        ("VERSION 1", "requires AS OF"),
        ("TIMESTAMP '2023-11-14 22:13:20'", "requires AS OF"),
        ("TIMESTAMP AS OF 1700000000L", "requires a string or timestamp expression"),
        ("TIMESTAMP AS OF 1700000000 + 1", "requires a string or timestamp expression"),
    ]:
        with pytest.raises(PySparkException, match=error):
            spark.sql(f"RESTORE TABLE {name} TO {clause}").collect()
        _assert_unchanged(spark, name, path, before, [Row(id=1, val="first"), Row(id=2, val="second")], schema)


@pytest.mark.parametrize("offset", [1, 0, -1], ids=["distinct", "tied", "reversed"])
def test_restore_to_timestamp(spark, restore_table, offset):
    name, path = restore_table
    spark.sql(f"INSERT INTO {name} VALUES (1, 'first')").collect()
    spark.sql(f"INSERT INTO {name} VALUES (2, 'second')").collect()
    base = int(time.time()) - 60
    for version, timestamp in enumerate([base - 1, base, base + offset]):
        os.utime(path / "_delta_log" / f"{version:020d}.json", (timestamp, timestamp))
    v1_ts_str = datetime.fromtimestamp(base, tz=timezone.utc).isoformat()
    assert spark.table(name).orderBy("id").collect() == [
        Row(id=1, val="first"),
        Row(id=2, val="second"),
    ]

    metrics = spark.sql(f"RESTORE TABLE {name} TO TIMESTAMP AS OF '{v1_ts_str}'").first()
    assert metrics.num_removed_files >= 1
    assert spark.table(name).orderBy("id").collect() == [Row(id=1, val="first")]

    history = spark.sql(f"DESCRIBE HISTORY {name} LIMIT 1").first()
    assert history.operation == "RESTORE"
    assert "timestamp" in history.operationParameters


def test_restore_after_schema_and_property_changes(spark, restore_table):
    name, _ = restore_table
    spark.sql(f"INSERT INTO {name} VALUES (1, 'a')").collect()  # v1
    spark.sql(f"ALTER TABLE {name} ADD COLUMNS (extra STRING)").collect()  # v2
    spark.sql(f"ALTER TABLE {name} SET TBLPROPERTIES ('custom.key' = 'custom.val')").collect()  # v3
    spark.sql(f"INSERT INTO {name} VALUES (2, 'b', 'x')").collect()  # v4

    assert spark.table(name).columns == ["id", "val", "extra"]

    spark.sql(f"RESTORE TABLE {name} TO VERSION AS OF 1").collect()
    assert spark.table(name).columns == ["id", "val"]
    assert spark.table(name).orderBy("id").collect() == [Row(id=1, val="a")]

    detail = spark.sql(f"DESCRIBE DETAIL {name}").first()
    assert "custom.key" not in (detail.properties or {})


def test_restore_to_current_version_noop(spark, restore_table):
    name, path = restore_table
    spark.sql(f"INSERT INTO {name} VALUES (1, 'a')").collect()  # v1
    before_commits = _commits(path)

    result = spark.sql(f"RESTORE TABLE {name} TO VERSION AS OF 1")
    assert result.schema == StructType([])
    assert result.collect() == []
    # Other empty maintenance results retain their declared columns.
    dry_run = spark.sql(f"VACUUM {name} DRY RUN")
    assert dry_run.schema == StructType([StructField("path", StringType(), True)])
    assert dry_run.collect() == []
    assert _commits(path) == before_commits
    assert spark.table(name).orderBy("id").collect() == [Row(id=1, val="a")]


@pytest.mark.parametrize("in_commit_timestamps", [False, True], ids=["mtime", "ict"])
def test_restore_timestamp_upper_bound(spark, tmp_path, in_commit_timestamps):
    path = tmp_path / "restore"
    table = f"delta.`{path}`"
    spark.sql(
        f"CREATE TABLE {table} (id INT) USING delta "
        f"TBLPROPERTIES ('delta.enableInCommitTimestamps' = '{str(in_commit_timestamps).lower()}')"
    ).collect()
    spark.sql(f"INSERT INTO {table} VALUES (1)").collect()
    if in_commit_timestamps:
        millis = _effective(path, "commitInfo")["inCommitTimestamp"]
    else:
        base = int(time.time()) - 60
        for version in [0, 1]:
            os.utime(path / "_delta_log" / f"{version:020d}.json", (base, base))
        millis = base * 1000 + 1
    latest = datetime.fromtimestamp(millis / 1000, tz=timezone.utc)
    future = latest + timedelta(milliseconds=1)
    before = _tree(path)

    with pytest.raises(PySparkException, match="DELTA_CANNOT_RESTORE_TIMESTAMP_GREATER"):
        spark.sql(f"RESTORE TABLE {table} TO TIMESTAMP AS OF '{future.isoformat()}'").collect()
    for expression in (f"'{latest.isoformat()}'", f"CAST('{latest.isoformat()}' AS TIMESTAMP)"):
        result = spark.sql(f"RESTORE TABLE {table} TO TIMESTAMP AS OF {expression}")
        assert result.schema == StructType([])
        assert result.collect() == []
    assert _tree(path) == before
    assert spark.table(table).collect() == [Row(id=1)]


@pytest.mark.parametrize(
    ("in_commit_timestamps", "pruned"), [(False, 3), (False, 1), (True, 3)], ids=["mtime", "mtime-partial", "ict"]
)
def test_restore_timestamp_after_log_cleanup(spark, tmp_path, in_commit_timestamps, pruned):
    path = tmp_path / "restore"
    table = f"delta.`{path}`"
    spark.sql(
        f"CREATE TABLE {table} (id INT) USING delta TBLPROPERTIES ("
        f"'delta.enableInCommitTimestamps' = '{str(in_commit_timestamps).lower()}', 'delta.checkpointInterval' = '3')"
    ).collect()
    for value in range(1, 6):
        spark.sql(f"INSERT INTO {table} VALUES ({value})").collect()
    log = path / "_delta_log"
    assert (log / f"{3:020d}.checkpoint.parquet").is_file()
    for version in range(pruned):
        (log / f"{version:020d}.json").unlink()
        (log / f"{version:020d}.crc").unlink(missing_ok=True)

    if in_commit_timestamps:
        millis = next(
            action["commitInfo"]["inCommitTimestamp"] for action in _commits(path)[3] if "commitInfo" in action
        )
    else:
        # Unreplayable JSON files with the same mtime as the checkpoint must not shift later timestamps.
        millis = (int(time.time()) - 60) * 1000
        for version in range(pruned, 6):
            ns = (millis + max(0, version - 3)) * 1_000_000
            os.utime(log / f"{version:020d}.json", ns=(ns, ns))
        latest = datetime.fromtimestamp((millis + 2) / 1000, tz=timezone.utc).isoformat()
        before = _tree(path)
        assert spark.sql(f"RESTORE TABLE {table} TO TIMESTAMP AS OF '{latest}'").collect() == []
        assert _tree(path) == before

    timestamp = datetime.fromtimestamp(millis / 1000, tz=timezone.utc).isoformat()
    result = spark.sql(f"RESTORE TABLE {table} TO TIMESTAMP AS OF '{timestamp}'").first()
    assert result.num_removed_files == 2
    assert spark.table(table).orderBy("id").collect() == [Row(id=1), Row(id=2), Row(id=3)]
    assert _effective(path, "commitInfo")["operation"] == "RESTORE"


def test_restore_respects_latest_deleted_file_retention(spark, tmp_path):
    path = tmp_path / "restore"
    table = f"delta.`{path}`"
    spark.sql(f"CREATE TABLE {table} (id INT) USING delta TBLPROPERTIES ('delta.enableInCommitTimestamps' = 'false')")
    spark.sql(f"INSERT INTO {table} VALUES (1)")
    spark.sql(f"INSERT INTO {table} VALUES (2)")
    spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('delta.deletedFileRetentionDuration' = 'interval 1 day')")
    base = int(time.time()) - 2 * 86400
    for version in range(4):
        os.utime(path / "_delta_log" / f"{version:020d}.json", (base + version, base + version))
    before = _tree(path)
    schema = spark.table(table).schema
    old = datetime.fromtimestamp(base + 1, tz=timezone.utc).isoformat()
    latest = datetime.fromtimestamp(base + 3, tz=timezone.utc).isoformat()

    for clause in ("VERSION AS OF 1", f"TIMESTAMP AS OF '{old}'"):
        with pytest.raises(
            PySparkException, match="DELTA_UNSUPPORTED_TIME_TRAVEL_BEYOND_DELETED_FILE_RETENTION_DURATION"
        ):
            spark.sql(f"RESTORE TABLE {table} TO {clause}").collect()
        _assert_unchanged(spark, table, path, before, [Row(id=1), Row(id=2)], schema)

    for clause in ("VERSION AS OF 3", f"TIMESTAMP AS OF '{latest}'"):
        assert spark.sql(f"RESTORE TABLE {table} TO {clause}").collect() == []
        assert _tree(path) == before

    with _settings(
        spark, **{"spark.databricks.delta.vacuum.enforceTimeTravelWithinDeletedFileRetentionDuration": "false"}
    ):
        spark.sql(f"RESTORE TABLE {table} TO VERSION AS OF 1").collect()
    assert spark.table(table).collect() == [Row(id=1)]


@pytest.mark.parametrize("checkpoint_interval", [3, 10], ids=["checkpoint", "replay"])
def test_restore_retention_uses_target_commit_timestamp(spark, tmp_path, checkpoint_interval):
    path = tmp_path / "restore"
    table = f"delta.`{path}`"
    spark.sql(
        f"CREATE TABLE {table} (id INT) USING delta TBLPROPERTIES ("
        f"'delta.enableInCommitTimestamps' = 'true', 'delta.checkpointInterval' = '{checkpoint_interval}')"
    )
    spark.sql(f"INSERT INTO {table} VALUES (1)")
    spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('delta.enableInCommitTimestamps' = 'false')")
    spark.sql(f"INSERT INTO {table} VALUES (2)")
    log = path / "_delta_log"
    assert (log / f"{3:020d}.checkpoint.parquet").is_file() == (checkpoint_interval == 3)
    # The target has a recent in-commit timestamp even though its file time is outside retention.
    for version in [0, 1]:
        old = int(time.time()) - 9 * 86400 + version
        os.utime(log / f"{version:020d}.json", (old, old))

    spark.sql(f"RESTORE TABLE {table} TO VERSION AS OF 1").collect()
    assert spark.table(table).collect() == [Row(id=1)]
    assert _effective(path, "metaData")["configuration"]["delta.enableInCommitTimestamps"] == "true"


def test_restore_preserves_current_in_commit_timestamp_enablement(spark, tmp_path):
    path = tmp_path / "restore"
    table = f"delta.`{path}`"
    spark.sql(f"CREATE TABLE {table} (id INT) USING delta")
    for value, enabled in enumerate(["true", "false", "true"], start=1):
        spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('delta.enableInCommitTimestamps' = '{enabled}')")
        spark.sql(f"INSERT INTO {table} VALUES ({value})")
    metadata = _effective(path, "metaData")["configuration"]
    assert metadata["delta.inCommitTimestampEnablementVersion"] == "5"

    spark.sql(f"RESTORE TABLE {table} TO VERSION AS OF 2").collect()
    assert spark.table(table).collect() == [Row(id=1)]
    restored = _effective(path, "metaData")["configuration"]
    for key in ["delta.inCommitTimestampEnablementVersion", "delta.inCommitTimestampEnablementTimestamp"]:
        assert restored[key] == metadata[key]
    history = spark.sql(f"DESCRIBE HISTORY {table}").collect()
    assert [r.version for r in history] == list(range(7, -1, -1))
    assert history[0].operation == "RESTORE"


def test_restore_partitioned_and_append_only_table(spark, tmp_path):
    name = "delta_restore_part_ao"
    path = tmp_path / "restore_part_ao"
    spark.sql(
        f"CREATE TABLE {name} (id BIGINT, part STRING) USING delta "
        f"PARTITIONED BY (part) "
        f"TBLPROPERTIES ('delta.appendOnly' = 'true') "
        f"LOCATION '{escape_sql_string_literal(str(path))}'"
    )
    try:
        spark.sql(f"INSERT INTO {name} VALUES (1, 'p1'), (2, 'p2')").collect()  # v1
        spark.sql(f"INSERT INTO {name} VALUES (3, 'p1'), (4, 'p3')").collect()  # v2

        # RESTORE is permitted on append-only tables.
        spark.sql(f"RESTORE TABLE {name} TO VERSION AS OF 1").collect()  # v3
        assert spark.table(name).orderBy("id").collect() == [
            Row(id=1, part="p1"),
            Row(id=2, part="p2"),
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_restore_preserves_unrelated_domains(spark, tmp_path):
    path = tmp_path / "domains"
    table = f"delta.`{path}`"
    spark.sql(
        f"CREATE TABLE {table} (id INT) USING delta TBLPROPERTIES ('delta.feature.domainMetadata' = 'supported')"
    ).collect()
    log = path / "_delta_log"

    def write_domains(version, *domains):
        actions = [json.dumps({"domainMetadata": domain}) for domain in domains]
        (log / f"{version:020d}.json").write_text("\n".join(actions) + "\n")

    old = {"domain": "app.old", "configuration": "1", "removed": False}
    initial = {"domain": "app.updated", "configuration": "1", "removed": False}
    updated = {**initial, "configuration": "2"}
    added = {"domain": "app.added", "configuration": "2", "removed": False}
    write_domains(1, old, initial)
    write_domains(2, {**old, "removed": True}, updated, added)
    spark.sql(f"INSERT INTO {table} VALUES (1)").collect()

    assert spark.sql(f"RESTORE TABLE {table} TO VERSION AS OF 1").first().num_removed_files == 1
    assert not any("domainMetadata" in action for action in _read_commit_actions(path, 4))
    checksum = json.loads((log / f"{4:020d}.crc").read_text())
    assert sorted(checksum["domainMetadata"], key=lambda item: item["domain"]) == [added, updated]
    assert spark.table(table).collect() == []


def test_restore_preserves_identity_high_water_mark(spark, tmp_path):
    name = "delta_restore_identity"
    path = tmp_path / "restore_identity"
    spark.sql(
        f"CREATE TABLE {name} (id BIGINT GENERATED ALWAYS AS IDENTITY, val STRING) USING delta "
        f"LOCATION '{escape_sql_string_literal(str(path))}'"
    )
    try:
        spark.sql(f"INSERT INTO {name} (val) VALUES ('a'), ('b')").collect()  # v1: ids 1, 2
        spark.sql(f"INSERT INTO {name} (val) VALUES ('c'), ('d')").collect()  # v2: ids 3, 4
        max_before = max(r.id for r in spark.table(name).collect())

        spark.sql(f"RESTORE TABLE {name} TO VERSION AS OF 1").collect()  # v3
        spark.sql(f"INSERT INTO {name} (val) VALUES ('e')").collect()  # v4: id must be > max_before
        rows = spark.table(name).orderBy("id").collect()
        new_id = next(r.id for r in rows if r.val == "e")
        assert new_id > max_before
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_restore_with_deletion_vectors(spark, tmp_path):
    name = "delta_restore_dv"
    path = tmp_path / "restore_dv"
    spark.sql(
        f"CREATE TABLE {name} (id BIGINT, val STRING) USING delta "
        f"TBLPROPERTIES ('delta.enableDeletionVectors' = 'true') "
        f"LOCATION '{escape_sql_string_literal(str(path))}'"
    )
    try:
        spark.sql(f"INSERT INTO {name} VALUES (1, 'a'), (2, 'b'), (3, 'c')").collect()  # v1
        spark.sql(f"DELETE FROM {name} WHERE id = 2").collect()  # v2 (creates DV)
        assert spark.table(name).orderBy("id").collect() == [
            Row(id=1, val="a"),
            Row(id=3, val="c"),
        ]

        # Restore to v1 (before DV delete)
        spark.sql(f"RESTORE TABLE {name} TO VERSION AS OF 1").collect()
        assert spark.table(name).orderBy("id").collect() == [
            Row(id=1, val="a"),
            Row(id=2, val="b"),
            Row(id=3, val="c"),
        ]

        # Restore to v2 (with DV delete)
        spark.sql(f"RESTORE TABLE {name} TO VERSION AS OF 2").collect()
        assert spark.table(name).orderBy("id").collect() == [
            Row(id=1, val="a"),
            Row(id=3, val="c"),
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


# SPDX-SnippetBegin
# SPDX-License-Identifier: Apache-2.0
# SPDX-SnippetComment: Credit: https://github.com/delta-io/delta/blob/a81a18776480a060c33abb5930dc06fbd035a20f/spark/src/test/scala/org/apache/spark/sql/delta/RestoreTableSuiteBase.scala#L431-L474
@pytest.mark.parametrize("mode", ["name", "id"])
@pytest.mark.parametrize("partitioned", [False, True])
def test_restore_with_column_mapping_and_cdf(spark, tmp_path, mode, partitioned):
    name = "delta_restore_cm_cdf"
    path = tmp_path / "restore_cm_cdf"
    partition_clause = "PARTITIONED BY (val) " if partitioned else ""
    spark.sql(
        f"CREATE TABLE {name} (id BIGINT, val STRING) USING delta "
        f"{partition_clause}"
        f"TBLPROPERTIES ('delta.columnMapping.mode' = '{mode}', 'delta.enableChangeDataFeed' = 'true') "
        f"LOCATION '{escape_sql_string_literal(str(path))}'"
    )
    try:
        spark.sql(f"INSERT INTO {name} VALUES (1, 'a')").collect()  # v1
        spark.sql(f"ALTER TABLE {name} RENAME COLUMN val TO label").collect()  # v2
        spark.sql(f"INSERT INTO {name} VALUES (2, 'b')").collect()  # v3

        spark.sql(f"RESTORE TABLE {name} TO VERSION AS OF 1").collect()  # v4
        assert spark.table(name).columns == ["id", "val"]
        assert spark.table(name).orderBy("id").collect() == [Row(id=1, val="a")]

        # Version 4 removes a file written under the old logical name. Its
        # physical column still supplies the value under the restored name.
        cdf = (
            spark.read.format("delta")
            .option("readChangeFeed", "true")
            .option("startingVersion", "4")
            .option("endingVersion", "4")
            .load(str(path))
            .select("id", "val", "_change_type")
            .collect()
        )
        assert cdf == [Row(id=2, val="b", _change_type="delete")]

        # Including v3 puts the logical rename inside the requested range.
        expected_error = (
            "incompatible partition schema at version 3" if partitioned else "incompatible schema at version 3"
        )
        with pytest.raises(Exception, match=expected_error):
            spark.sql(f"SELECT * FROM table_changes('{name}', 3, 4)").collect()
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


# SPDX-SnippetEnd


# SPDX-SnippetBegin
# SPDX-License-Identifier: Apache-2.0
# SPDX-SnippetComment: Credit: https://github.com/delta-io/delta/blob/a81a18776480a060c33abb5930dc06fbd035a20f/spark/src/test/scala/org/apache/spark/sql/delta/RestoreTableSQLSuite.scala#L106-L139
def test_restore_prior_to_column_mapping_upgrade_fails(spark, restore_table):
    name, path = restore_table
    spark.sql(f"INSERT INTO {name} VALUES (1, 'a')").collect()  # v1 (mode = none)
    spark.sql(
        f"ALTER TABLE {name} SET TBLPROPERTIES ("
        f"'delta.columnMapping.mode' = 'name', "
        f"'delta.minReaderVersion' = '2', "
        f"'delta.minWriterVersion' = '5')"
    ).collect()  # v2 (mode = name)
    before = _tree(path)

    with pytest.raises(Exception, match="column mapping mode"):
        spark.sql(f"RESTORE TABLE {name} TO VERSION AS OF 1").collect()
    assert _tree(path) == before


# SPDX-SnippetEnd


def test_restore_error_cases(spark, restore_table, tmp_path):
    name, _ = restore_table
    spark.sql(f"INSERT INTO {name} VALUES (1, 'a')").collect()  # v1
    spark.sql(f"DELETE FROM {name} WHERE id = 1").collect()  # v2

    # Negative version
    with pytest.raises(Exception, match="negative version"):
        spark.sql(f"RESTORE TABLE {name} TO VERSION AS OF -1").collect()

    # Out-of-range version
    with pytest.raises(Exception, match="latest version"):
        spark.sql(f"RESTORE TABLE {name} TO VERSION AS OF 999").collect()

    # Timestamp before version 0
    with pytest.raises(Exception, match="No version of the Delta table exists"):
        spark.sql(f"RESTORE TABLE {name} TO TIMESTAMP AS OF '1970-01-01 00:00:00'").collect()

    # View target
    spark.sql(f"CREATE OR REPLACE TEMP VIEW v_restore AS SELECT * FROM {name}").collect()
    with pytest.raises(Exception, match="view"):
        spark.sql("RESTORE TABLE v_restore TO VERSION AS OF 0").collect()

    # Non-Delta table (Parquet)
    pq_name = "parquet_not_delta_restore"
    pq_path = tmp_path / "parquet_table"
    spark.sql(f"CREATE TABLE {pq_name} (id BIGINT) USING parquet LOCATION '{escape_sql_string_literal(str(pq_path))}'")
    try:
        with pytest.raises(Exception, match=r"(?i)(delta|parquet|format|not supported|cannot)"):
            spark.sql(f"RESTORE TABLE {pq_name} TO VERSION AS OF 0").collect()
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {pq_name}")

    # Missing physical files after VACUUM RETAIN 0 HOURS
    with _settings(spark, **{"spark.databricks.delta.retentionDurationCheck.enabled": "false"}):
        spark.sql(f"VACUUM {name} RETAIN 0 HOURS").collect()

    with pytest.raises(Exception, match="is missing"):
        spark.sql(f"RESTORE TABLE {name} TO VERSION AS OF 1").collect()


@pytest.mark.integration
def test_restore_delta_spark_interoperability(spark, delta_jvm_spark, tmp_path):
    # Direction 1: Delta-Spark writes -> Sail restores -> Delta-Spark reads & appends -> Sail reads.
    p1 = tmp_path / "spark_to_sail_restore"
    delta_jvm_spark.sql(
        f"CREATE TABLE delta.`{p1}` (id BIGINT, val STRING) USING delta "
        "TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true', 'delta.enableDeletionVectors' = 'true')"
    ).collect()  # v0
    delta_jvm_spark.sql(f"INSERT INTO delta.`{p1}` VALUES (1, 'a'), (2, 'b')").collect()  # v1
    delta_jvm_spark.sql(f"INSERT INTO delta.`{p1}` VALUES (3, 'c')").collect()  # v2
    delta_jvm_spark.sql(f"DELETE FROM delta.`{p1}` WHERE id = 1").collect()  # v3

    metrics = spark.sql(f"RESTORE TABLE delta.`{p1}` TO VERSION AS OF 1").first()  # v4
    assert metrics.num_removed_files >= 1
    assert metrics.num_restored_files >= 1

    # Delta-Spark reads the Sail-restored table and its history.
    assert delta_jvm_spark.sql(f"SELECT * FROM delta.`{p1}` ORDER BY id").collect() == [
        Row(id=1, val="a"),
        Row(id=2, val="b"),
    ]
    changes = (
        delta_jvm_spark.read.format("delta")
        .options(readChangeFeed="true", startingVersion=4, endingVersion=4)
        .load(str(p1))
        .select("id", "_change_type", "_commit_version")
        .collect()
    )
    assert sorted(changes) == [
        Row(id=1, _change_type="insert", _commit_version=4),
        Row(id=3, _change_type="delete", _commit_version=4),
    ]
    jvm_hist = delta_jvm_spark.sql(f"DESCRIBE HISTORY delta.`{p1}` LIMIT 1").first()
    assert jvm_hist.version == 4
    assert jvm_hist.operation == "RESTORE"
    assert jvm_hist.operationParameters["version"] == "1"
    assert jvm_hist.operationMetrics["numRemovedFiles"] == str(metrics.num_removed_files)
    assert jvm_hist.operationMetrics["numRestoredFiles"] == str(metrics.num_restored_files)

    # Delta-Spark appends after Sail restore; Sail reads the combined result.
    delta_jvm_spark.sql(f"INSERT INTO delta.`{p1}` VALUES (4, 'd')").collect()  # v5
    assert spark.read.format("delta").load(str(p1)).orderBy("id").collect() == [
        Row(id=1, val="a"),
        Row(id=2, val="b"),
        Row(id=4, val="d"),
    ]

    # Direction 2: Sail writes -> Delta-Spark restores -> Sail reads & appends -> Delta-Spark reads.
    p2 = tmp_path / "sail_to_spark_restore"
    spark.sql(f"CREATE TABLE delta.`{p2}` (id BIGINT, val STRING) USING delta").collect()  # v0
    spark.sql(f"INSERT INTO delta.`{p2}` VALUES (10, 'x'), (20, 'y')").collect()  # v1
    spark.sql(f"UPDATE delta.`{p2}` SET val = 'z' WHERE id = 10").collect()  # v2

    delta_jvm_spark.sql(f"RESTORE TABLE delta.`{p2}` TO VERSION AS OF 1").collect()  # v3

    assert spark.read.format("delta").load(str(p2)).orderBy("id").collect() == [
        Row(id=10, val="x"),
        Row(id=20, val="y"),
    ]
    sail_hist = spark.sql(f"DESCRIBE HISTORY delta.`{p2}` LIMIT 1").first()
    assert sail_hist.version == 3
    assert sail_hist.operation == "RESTORE"

    spark.sql(f"INSERT INTO delta.`{p2}` VALUES (30, 'w')").collect()  # v4
    assert delta_jvm_spark.sql(f"SELECT * FROM delta.`{p2}` ORDER BY id").collect() == [
        Row(id=10, val="x"),
        Row(id=20, val="y"),
        Row(id=30, val="w"),
    ]


def test_restore_shallow_clone_verifies_source_files(spark, tmp_path):
    source_path = tmp_path / "source space #"
    clone_path = tmp_path / "clone"
    source = f"delta.`{source_path}`"
    clone = f"delta.`{clone_path}`"
    spark.sql(f"CREATE TABLE {source} (id BIGINT) USING delta").collect()
    spark.sql(f"INSERT INTO {source} VALUES (1)").collect()
    spark.sql(f"CREATE TABLE {clone} SHALLOW CLONE {source}").collect()
    spark.sql(f"INSERT OVERWRITE {clone} VALUES (2)").collect()

    spark.sql(f"RESTORE TABLE {clone} TO VERSION AS OF 0").collect()
    assert spark.table(clone).collect() == [Row(id=1)]
    spark.sql(f"RESTORE TABLE {clone} TO VERSION AS OF 1").collect()
    before = _tree(clone_path)
    (source_file,) = source_path.glob("*.parquet")
    source_file.unlink()
    with pytest.raises(Exception, match="is missing"):
        spark.sql(f"RESTORE TABLE {clone} TO VERSION AS OF 0").collect()
    assert _tree(clone_path) == before
    assert spark.table(clone).collect() == [Row(id=2)]
    with _settings(spark, **{"spark.sql.files.ignoreMissingFiles": "true"}):
        assert spark.sql(f"RESTORE TABLE {clone} TO VERSION AS OF 0").first().num_restored_files == 1


@pytest.mark.parametrize("mode", ["name", "id"])
def test_restore_does_not_reuse_column_ids(spark, tmp_path, mode):
    name = f"restore_mapping_{mode}"
    path = tmp_path / "mapped"
    spark.sql(
        f"CREATE TABLE {name} (id BIGINT) USING delta LOCATION '{escape_sql_string_literal(str(path))}' "
        f"TBLPROPERTIES ('delta.columnMapping.mode' = '{mode}')"
    ).collect()
    try:
        spark.sql(f"INSERT INTO {name} VALUES (1)").collect()
        spark.sql(f"ALTER TABLE {name} ADD COLUMNS (old BIGINT)").collect()
        spark.sql(f"RESTORE TABLE {name} TO VERSION AS OF 1").collect()
        assert _effective(path, "metaData")["configuration"]["delta.columnMapping.maxColumnId"] == "2"
        spark.sql(f"ALTER TABLE {name} ADD COLUMNS (fresh BIGINT)").collect()
        metadata = _effective(path, "metaData")
        assert metadata["configuration"]["delta.columnMapping.maxColumnId"] == "3"
        fields = json.loads(metadata["schemaString"])["fields"]
        assert [(f["name"], f["metadata"]["delta.columnMapping.id"]) for f in fields] == [("id", 1), ("fresh", 3)]
        assert spark.table(name).collect() == [Row(id=1, fresh=None)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}").collect()


def test_restore_rounds_identity_watermark_to_restored_sequence(spark, tmp_path):
    path = tmp_path / "identity"
    table = f"delta.`{path}`"
    for operation, start, step, value in [("CREATE", 1, 5, "old"), ("REPLACE", 17, 7, "new")]:
        spark.sql(
            f"{operation} TABLE {table} (id BIGINT GENERATED ALWAYS AS IDENTITY "
            f"(START WITH {start} INCREMENT BY {step}), val STRING) USING delta"
        ).collect()
        spark.sql(f"INSERT INTO {table} (val) VALUES ('{value}')").collect()
    spark.sql(f"RESTORE TABLE {table} TO VERSION AS OF 1").collect()
    fields = json.loads(_effective(path, "metaData")["schemaString"])["fields"]
    assert fields[0]["metadata"]["delta.identity.highWaterMark"] == 21
    spark.sql(f"INSERT INTO {table} (val) VALUES ('restored')").collect()
    assert spark.table(table).orderBy("id").collect() == [Row(id=1, val="old"), Row(id=26, val="restored")]


def test_restore_across_row_tracking_upgrade(spark, tmp_path):
    path = tmp_path / "tracking"
    table = f"delta.`{path}`"
    spark.sql(f"CREATE TABLE {table} (id BIGINT) USING delta").collect()
    spark.sql(f"INSERT INTO {table} VALUES (1)").collect()
    spark.sql(
        f"REPLACE TABLE {table} (id BIGINT) USING delta TBLPROPERTIES ('delta.enableRowTracking'='true')"
    ).collect()
    spark.sql(f"INSERT INTO {table} VALUES (2)").collect()
    tracked = _effective(path, "metaData")["configuration"]
    original = _effective(path, "add")

    spark.sql(f"RESTORE TABLE {table} TO VERSION AS OF 1").collect()
    assert spark.table(table).collect() == [Row(id=1)]
    restored = _effective(path, "metaData")["configuration"]
    assert "delta.enableRowTracking" not in restored
    for key in (
        "delta.rowTracking.materializedRowIdColumnName",
        "delta.rowTracking.materializedRowCommitVersionColumnName",
    ):
        assert restored[key] == tracked[key]
    assert "rowTracking" in _effective(path, "protocol")["writerFeatures"]
    assert _effective(path, "add")["baseRowId"] > original["baseRowId"]

    spark.sql(f"RESTORE TABLE {table} TO VERSION AS OF 3").collect()
    assert spark.table(table).collect() == [Row(id=2)]
    assert _effective(path, "metaData")["configuration"] == tracked
    add = _effective(path, "add")
    assert add["baseRowId"] == original["baseRowId"]
    assert add["defaultRowCommitVersion"] == original["defaultRowCommitVersion"]
