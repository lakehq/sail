# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608

from __future__ import annotations

import bisect
import json
import os
import shutil
from datetime import datetime, timedelta, timezone
from typing import TYPE_CHECKING, Any

import pytest
from pyspark.sql import Row
from pyspark.sql import functions as f

from pysail.testing.spark.utils.sql import escape_sql_identifier, escape_sql_string_literal
from pysail.tests._dev.spark.delta.utils import _settings, _table_name

if TYPE_CHECKING:
    from pathlib import Path

# Delta-Spark 4.5.0 FileSizeHistogramUtils.DEFAULT_BINS (95 boundaries).
_KB = 1024
_MB = 1024 * _KB
_GB = 1024 * _MB
_DEFAULT_FILE_SIZE_BIN_BOUNDARIES: list[int] = [
    0,
    # Power of 2 till 4 MB
    8 * _KB,
    16 * _KB,
    32 * _KB,
    64 * _KB,
    128 * _KB,
    256 * _KB,
    512 * _KB,
    1 * _MB,
    2 * _MB,
    4 * _MB,
    # 4 MB jumps till 40 MB
    8 * _MB,
    12 * _MB,
    16 * _MB,
    20 * _MB,
    24 * _MB,
    28 * _MB,
    32 * _MB,
    36 * _MB,
    40 * _MB,
    # 8 MB jumps till 120 MB
    48 * _MB,
    56 * _MB,
    64 * _MB,
    72 * _MB,
    80 * _MB,
    88 * _MB,
    96 * _MB,
    104 * _MB,
    112 * _MB,
    120 * _MB,
    # 4 MB jumps till 144 MB
    124 * _MB,
    128 * _MB,
    132 * _MB,
    136 * _MB,
    140 * _MB,
    144 * _MB,
    # 16 MB jumps till 576 MB
    160 * _MB,
    176 * _MB,
    192 * _MB,
    208 * _MB,
    224 * _MB,
    240 * _MB,
    256 * _MB,
    272 * _MB,
    288 * _MB,
    304 * _MB,
    320 * _MB,
    336 * _MB,
    352 * _MB,
    368 * _MB,
    384 * _MB,
    400 * _MB,
    416 * _MB,
    432 * _MB,
    448 * _MB,
    464 * _MB,
    480 * _MB,
    496 * _MB,
    512 * _MB,
    528 * _MB,
    544 * _MB,
    560 * _MB,
    576 * _MB,
    # 64 MB jumps till 1408 MB
    640 * _MB,
    704 * _MB,
    768 * _MB,
    832 * _MB,
    896 * _MB,
    960 * _MB,
    1024 * _MB,
    1088 * _MB,
    1152 * _MB,
    1216 * _MB,
    1280 * _MB,
    1344 * _MB,
    1408 * _MB,
    # 128 MB jumps till 2 GB
    1536 * _MB,
    1664 * _MB,
    1792 * _MB,
    1920 * _MB,
    2048 * _MB,
    # 256 MB jumps till 4 GB
    2304 * _MB,
    2560 * _MB,
    2816 * _MB,
    3072 * _MB,
    3328 * _MB,
    3584 * _MB,
    3840 * _MB,
    4 * _GB,
    # Power of 2 till 256 GB
    8 * _GB,
    16 * _GB,
    32 * _GB,
    64 * _GB,
    128 * _GB,
    256 * _GB,
]

_DELETED_RECORD_COUNT_BIN_BOUNDARIES: list[int] = [
    0,
    1,
    10,
    100,
    1_000,
    10_000,
    100_000,
    1_000_000,
    10_000_000,
    2_147_483_647,
]


def _crc_path(table_path: Path, version: int) -> Path:
    return table_path / "_delta_log" / f"{version:020d}.crc"


def _read_crc(table_path: Path, version: int) -> dict[str, Any]:
    path = _crc_path(table_path, version)
    assert path.exists(), f"missing checksum file {path}"
    return json.loads(path.read_text(encoding="utf-8"))


def _latest_version(table_path: Path) -> int:
    versions = [int(path.stem) for path in (table_path / "_delta_log").glob("*.json") if path.stem.isdigit()]
    assert versions, f"no commit json files under {table_path / '_delta_log'}"
    return max(versions)


def _active_adds_at_version(table_path: Path, target_version: int) -> list[dict[str, Any]]:
    def _key(action: dict[str, Any]) -> tuple[str, tuple[str, str, int | None] | None]:
        dv = action.get("deletionVector")
        if dv is None:
            return action["path"], None
        return action["path"], (dv["storageType"], dv["pathOrInlineDv"], dv.get("offset"))

    active: dict[tuple[str, tuple[str, str, int | None] | None], dict[str, Any]] = {}
    for version in range(target_version + 1):
        commit_file = table_path / "_delta_log" / f"{version:020d}.json"
        assert commit_file.exists(), f"missing commit file {commit_file}"
        for line in commit_file.read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            action = json.loads(line)
            if "remove" in action:
                active.pop(_key(action["remove"]), None)
            elif "add" in action:
                active[_key(action["add"])] = action["add"]
    return list(active.values())


def _expected_file_size_histogram(adds: list[dict[str, Any]]) -> dict[str, list[int]]:
    counts = [0] * len(_DEFAULT_FILE_SIZE_BIN_BOUNDARIES)
    total_bytes = [0] * len(_DEFAULT_FILE_SIZE_BIN_BOUNDARIES)
    for add in adds:
        size = add["size"]
        idx = bisect.bisect_right(_DEFAULT_FILE_SIZE_BIN_BOUNDARIES, size) - 1
        assert 0 <= idx < len(_DEFAULT_FILE_SIZE_BIN_BOUNDARIES)
        counts[idx] += 1
        total_bytes[idx] += size
    return {
        "sortedBinBoundaries": _DEFAULT_FILE_SIZE_BIN_BOUNDARIES,
        "fileCounts": counts,
        "totalBytes": total_bytes,
    }


def _expected_deleted_record_counts_histogram(adds: list[dict[str, Any]]) -> dict[str, list[int]]:
    counts = [0] * len(_DELETED_RECORD_COUNT_BIN_BOUNDARIES)
    for add in adds:
        dv = add.get("deletionVector")
        deleted = dv["cardinality"] if dv is not None else 0
        idx = bisect.bisect_right(_DELETED_RECORD_COUNT_BIN_BOUNDARIES, deleted) - 1
        assert 0 <= idx < len(_DELETED_RECORD_COUNT_BIN_BOUNDARIES)
        counts[idx] += 1
    return {"deletedRecordCounts": counts}


def _assert_crc_matches_active_adds(
    table_path: Path,
    version: int,
    *,
    expect_dv_fields: bool,
) -> dict[str, Any]:
    crc = _read_crc(table_path, version)
    adds = _active_adds_at_version(table_path, version)

    assert crc["numFiles"] == len(adds)
    assert crc["tableSizeBytes"] == sum(add["size"] for add in adds)
    assert crc["numMetadata"] == 1
    assert crc["numProtocol"] == 1
    assert crc["fileSizeHistogram"] == _expected_file_size_histogram(adds)

    if expect_dv_fields:
        expected_dvs = sum(1 for add in adds if add.get("deletionVector") is not None)
        expected_deleted = sum(
            add["deletionVector"]["cardinality"] for add in adds if add.get("deletionVector") is not None
        )
        assert crc["numDeletionVectorsOpt"] == expected_dvs
        assert crc["numDeletedRecordsOpt"] == expected_deleted
        assert crc["deletedRecordCountsHistogramOpt"] == _expected_deleted_record_counts_histogram(adds)
    else:
        assert "numDeletionVectorsOpt" not in crc
        assert "numDeletedRecordsOpt" not in crc
        assert "deletedRecordCountsHistogramOpt" not in crc

    return crc


def test_crc_file_size_histogram_across_commit_paths(spark, tmp_path: Path) -> None:
    table_name = _table_name("crc_plain")
    shallow_name = _table_name("crc_shallow_clone")
    table_path = tmp_path / "plain_table"
    shallow_path = tmp_path / "shallow_clone"
    try:
        spark.sql(
            f"CREATE TABLE {table_name} (id INT, payload STRING) USING delta "
            f"LOCATION '{escape_sql_string_literal(str(table_path))}'"
        )
        _assert_crc_matches_active_adds(table_path, 0, expect_dv_fields=False)

        # v1: small file (< 8KB -> bin 0)
        spark.sql(f"INSERT INTO {table_name} VALUES (1, 'a'), (2, 'b')")
        _assert_crc_matches_active_adds(table_path, 1, expect_dv_fields=False)

        # v2: larger file (> 8KB -> bin >= 1) to verify multi-bin histogram accounting
        spark.range(0, 600).selectExpr(
            "CAST(id + 10 AS INT) AS id",
            "REPEAT(CAST(id AS STRING), 40) AS payload",
        ).coalesce(1).write.format("delta").mode("append").save(str(table_path))
        crc_v2 = _assert_crc_matches_active_adds(table_path, 2, expect_dv_fields=False)
        assert any(count > 0 for count in crc_v2["fileSizeHistogram"]["fileCounts"][1:])

        # v3: UPDATE (copy-on-write)
        spark.sql(f"UPDATE {table_name} SET payload = 'updated' WHERE id = 1")
        _assert_crc_matches_active_adds(table_path, 3, expect_dv_fields=False)

        # v4: DELETE (copy-on-write)
        spark.sql(f"DELETE FROM {table_name} WHERE id = 2")
        _assert_crc_matches_active_adds(table_path, 4, expect_dv_fields=False)

        # v5: MERGE (copy-on-write)
        spark.sql(
            f"""
            MERGE INTO {table_name} AS target
            USING (SELECT 1 AS id, 'merged' AS payload UNION ALL SELECT 9999 AS id, 'new' AS payload) AS source
            ON target.id = source.id
            WHEN MATCHED THEN UPDATE SET payload = source.payload
            WHEN NOT MATCHED THEN INSERT (id, payload) VALUES (source.id, source.payload)
            """
        )
        _assert_crc_matches_active_adds(table_path, 5, expect_dv_fields=False)

        # v6: OPTIMIZE compacts multiple files
        spark.sql(f"OPTIMIZE {table_name}")
        _assert_crc_matches_active_adds(table_path, 6, expect_dv_fields=False)

        # v7: ALTER TABLE SET TBLPROPERTIES (metadata-only commit)
        spark.sql(f"ALTER TABLE {table_name} SET TBLPROPERTIES ('custom.key' = 'v7')")
        crc_v7 = _assert_crc_matches_active_adds(table_path, 7, expect_dv_fields=False)
        assert crc_v7["metadata"]["configuration"]["custom.key"] == "v7"

        # v8: RESTORE TABLE TO VERSION AS OF 1
        spark.sql(f"RESTORE TABLE {table_name} TO VERSION AS OF 1")
        crc_v8 = _assert_crc_matches_active_adds(table_path, 8, expect_dv_fields=False)
        assert crc_v8["numFiles"] == _read_crc(table_path, 1)["numFiles"]
        assert crc_v8["tableSizeBytes"] == _read_crc(table_path, 1)["tableSizeBytes"]
        assert crc_v8["fileSizeHistogram"] == _read_crc(table_path, 1)["fileSizeHistogram"]

        # v9: INSERT OVERWRITE
        spark.sql(f"INSERT OVERWRITE {table_name} VALUES (42, 'only')")
        crc_v9 = _assert_crc_matches_active_adds(table_path, 9, expect_dv_fields=False)
        assert crc_v9["numFiles"] == 1

        # SHALLOW CLONE produces a valid v0 .crc file.
        spark.sql(
            f"CREATE TABLE {shallow_name} SHALLOW CLONE {table_name} "
            f"LOCATION '{escape_sql_string_literal(str(shallow_path))}'"
        )
        _assert_crc_matches_active_adds(shallow_path, 0, expect_dv_fields=False)
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {shallow_name}")
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_crc_dv_metrics_and_histogram_full_lifecycle(spark, tmp_path: Path) -> None:
    table_name = _table_name("crc_dv_lifecycle")
    table_path = tmp_path / "dv_table"
    try:
        # v0: CREATE TABLE with DVs enabled
        spark.sql(
            f"""
            CREATE TABLE {table_name} (id INT, grp STRING) USING delta
            LOCATION '{escape_sql_string_literal(str(table_path))}'
            TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')
            """
        )
        crc_v0 = _assert_crc_matches_active_adds(table_path, 0, expect_dv_fields=True)
        assert crc_v0["numDeletionVectorsOpt"] == 0
        assert crc_v0["numDeletedRecordsOpt"] == 0
        assert crc_v0["deletedRecordCountsHistogramOpt"] == {"deletedRecordCounts": [0] * 10}

        # v1 & v2: INSERT two separate files (10 rows in grp='a', 20 rows in grp='b')
        spark.range(0, 10).selectExpr("CAST(id AS INT) AS id", "'a' AS grp").coalesce(1).write.format("delta").mode(
            "append"
        ).save(str(table_path))
        spark.range(100, 120).selectExpr("CAST(id AS INT) AS id", "'b' AS grp").coalesce(1).write.format("delta").mode(
            "append"
        ).save(str(table_path))
        crc_v2 = _assert_crc_matches_active_adds(table_path, 2, expect_dv_fields=True)
        assert crc_v2["numFiles"] == 2
        assert crc_v2["numDeletionVectorsOpt"] == 0
        assert crc_v2["numDeletedRecordsOpt"] == 0
        assert crc_v2["deletedRecordCountsHistogramOpt"]["deletedRecordCounts"] == [2, 0, 0, 0, 0, 0, 0, 0, 0, 0]

        # v3: DELETE 1 row from file 1 -> bin 1 ([1, 9])
        spark.sql(f"DELETE FROM {table_name} WHERE id = 0")
        crc_v3 = _assert_crc_matches_active_adds(table_path, 3, expect_dv_fields=True)
        assert crc_v3["numDeletionVectorsOpt"] == 1
        assert crc_v3["numDeletedRecordsOpt"] == 1
        assert crc_v3["deletedRecordCountsHistogramOpt"]["deletedRecordCounts"] == [1, 1, 0, 0, 0, 0, 0, 0, 0, 0]

        # v4: DELETE 12 rows from file 2 -> bin 2 ([10, 99])
        spark.sql(f"DELETE FROM {table_name} WHERE id >= 100 AND id < 112")
        crc_v4 = _assert_crc_matches_active_adds(table_path, 4, expect_dv_fields=True)
        assert crc_v4["numDeletionVectorsOpt"] == 2
        assert crc_v4["numDeletedRecordsOpt"] == 13
        assert crc_v4["deletedRecordCountsHistogramOpt"]["deletedRecordCounts"] == [0, 1, 1, 0, 0, 0, 0, 0, 0, 0]

        # v5: UPDATE 1 row in file 1 with DV (deletes 1 more row in file 1 + writes a new file)
        spark.sql(f"UPDATE {table_name} SET grp = 'a2' WHERE id = 1")
        crc_v5 = _assert_crc_matches_active_adds(table_path, _latest_version(table_path), expect_dv_fields=True)
        assert crc_v5["numDeletionVectorsOpt"] == 2
        assert crc_v5["numDeletedRecordsOpt"] == 14

        # v6: MERGE updating 1 row in file 2 + inserting a new row
        spark.sql(
            f"""
            MERGE INTO {table_name} AS t
            USING (SELECT 112 AS id, 'b2' AS grp UNION ALL SELECT 999 AS id, 'c' AS grp) AS s
            ON t.id = s.id
            WHEN MATCHED THEN UPDATE SET grp = s.grp
            WHEN NOT MATCHED THEN INSERT (id, grp) VALUES (s.id, s.grp)
            """
        )
        crc_after_merge = _assert_crc_matches_active_adds(
            table_path, _latest_version(table_path), expect_dv_fields=True
        )
        assert crc_after_merge["numDeletionVectorsOpt"] == 2
        assert crc_after_merge["numDeletedRecordsOpt"] == 15

        # REORG TABLE ... APPLY (PURGE) removes all DVs; table still has DVs enabled so DV stats stay at 0.
        spark.sql(f"REORG TABLE {table_name} APPLY (PURGE)")
        v_reorg = _latest_version(table_path)
        crc_reorg = _assert_crc_matches_active_adds(table_path, v_reorg, expect_dv_fields=True)
        assert crc_reorg["numDeletionVectorsOpt"] == 0
        assert crc_reorg["numDeletedRecordsOpt"] == 0
        assert crc_reorg["deletedRecordCountsHistogramOpt"]["deletedRecordCounts"] == [
            crc_reorg["numFiles"],
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
        ]

        # Disabling DV writes while deletionVectors feature remains in protocol preserves DV metrics
        # (matching Delta-Spark 4.5.0 computeDVMetricsWhenDVsNotWritable).
        spark.sql(f"ALTER TABLE {table_name} SET TBLPROPERTIES ('delta.enableDeletionVectors' = 'false')")
        _assert_crc_matches_active_adds(table_path, _latest_version(table_path), expect_dv_fields=True)

        # Dropping deletionVectors feature removes DV readability and omits DV metrics from .crc.
        before_drop = _latest_version(table_path)
        with _settings(spark, **{"spark.databricks.delta.allFilesInCrc.enabled": "true"}):
            spark.sql(f"ALTER TABLE {table_name} DROP FEATURE deletionVectors")
        _assert_crc_matches_active_adds(table_path, _latest_version(table_path), expect_dv_fields=False)
        for version in range(before_drop + 1, _latest_version(table_path) + 1):
            crc = _read_crc(table_path, version)
            assert len(crc["allFiles"]) == crc["numFiles"]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_crc_enabling_deletion_vectors_later_populates_dv_metrics(spark, tmp_path: Path) -> None:
    table_name = _table_name("crc_enable_dv_later")
    table_path = tmp_path / "enable_dv_later"
    try:
        spark.sql(
            f"CREATE TABLE {table_name} (id INT) USING delta LOCATION '{escape_sql_string_literal(str(table_path))}'"
        )
        spark.range(0, 5).selectExpr("CAST(id AS INT) AS id").coalesce(1).write.format("delta").mode("append").save(
            str(table_path)
        )
        spark.range(10, 15).selectExpr("CAST(id AS INT) AS id").coalesce(1).write.format("delta").mode("append").save(
            str(table_path)
        )
        _assert_crc_matches_active_adds(table_path, 0, expect_dv_fields=False)
        _assert_crc_matches_active_adds(table_path, 1, expect_dv_fields=False)
        _assert_crc_matches_active_adds(table_path, 2, expect_dv_fields=False)

        # Enable DVs on existing 2-file table -> immediately emits zero-DV metrics & [2, 0, ...] histogram.
        spark.sql(f"ALTER TABLE {table_name} SET TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')")
        crc_v3 = _assert_crc_matches_active_adds(table_path, 3, expect_dv_fields=True)
        assert crc_v3["numFiles"] == 2
        assert crc_v3["numDeletionVectorsOpt"] == 0
        assert crc_v3["numDeletedRecordsOpt"] == 0
        assert crc_v3["deletedRecordCountsHistogramOpt"]["deletedRecordCounts"] == [2, 0, 0, 0, 0, 0, 0, 0, 0, 0]

        # Delete 2 rows from file 1 -> updates incrementally to [1, 1, 0, ...].
        spark.sql(f"DELETE FROM {table_name} WHERE id IN (0, 1)")
        crc_v4 = _assert_crc_matches_active_adds(table_path, 4, expect_dv_fields=True)
        assert crc_v4["numDeletionVectorsOpt"] == 1
        assert crc_v4["numDeletedRecordsOpt"] == 2
        assert crc_v4["deletedRecordCountsHistogramOpt"]["deletedRecordCounts"] == [1, 1, 0, 0, 0, 0, 0, 0, 0, 0]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_crc_respects_write_checksum_disabled(spark, tmp_path: Path) -> None:
    table_name = _table_name("crc_disabled")
    table_path = tmp_path / "crc_disabled"
    try:
        spark.sql(
            f"""
            CREATE TABLE {table_name} (id INT) USING delta
            LOCATION '{escape_sql_string_literal(str(table_path))}'
            TBLPROPERTIES ('delta.writeChecksumFile.enabled' = 'false')
            """
        )
        spark.sql(f"INSERT INTO {table_name} VALUES (1), (2), (3)")
        spark.sql(f"DELETE FROM {table_name} WHERE id = 2")

        assert list((table_path / "_delta_log").glob("*.crc")) == []
        detail = spark.sql(f"DESCRIBE DETAIL {table_name}").first()
        assert detail.numFiles == 1
        assert detail.sizeInBytes > 0
        assert [row.id for row in spark.sql(f"SELECT id FROM {table_name} ORDER BY id").collect()] == [1, 3]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_crc_reuse_for_empty_table_metadata_as_data_and_detail(spark, tmp_path: Path) -> None:
    table_name = _table_name("crc_empty_fastpath")
    table_path = tmp_path / "empty_fastpath"
    try:
        spark.sql(
            f"CREATE TABLE {table_name} (id INT, part STRING) USING delta PARTITIONED BY (part) "
            f"LOCATION '{escape_sql_string_literal(str(table_path))}'"
        )
        _assert_crc_matches_active_adds(table_path, 0, expect_dv_fields=False)

        detail = spark.sql(f"DESCRIBE DETAIL {table_name}").first()
        assert detail.numFiles == 0
        assert detail.sizeInBytes == 0

        df = spark.read.format("delta").option("metadataAsDataRead", "true").load(str(table_path))
        assert df.isEmpty() is True
        assert df.select().limit(1).collect() == []
        assert df.selectExpr("COUNT(*) AS cnt", "MIN(id) AS mn", "MAX(id) AS mx").collect() == [
            Row(cnt=0, mn=None, mx=None)
        ]
        assert df.groupBy("part").count().collect() == []
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


@pytest.mark.parametrize(
    "tamper_mode",
    [
        "missing",
        "corrupt_json",
        "negative_num_files",
        "histogram_mismatch",
        "stale_metadata",
        "legacy_histogram_opt",
        "with_all_files",
    ],
)
def test_crc_fallback_and_legacy_compatibility(spark, tmp_path: Path, tamper_mode: str) -> None:
    table_name = _table_name(f"crc_{tamper_mode}")
    table_path = tmp_path / f"table_{tamper_mode}"
    try:
        spark.sql(
            f"CREATE TABLE {table_name} (id INT) USING delta LOCATION '{escape_sql_string_literal(str(table_path))}'"
        )
        spark.sql(f"INSERT INTO {table_name} VALUES (1), (2)")

        crc_file = _crc_path(table_path, 1)
        original_crc = _read_crc(table_path, 1)
        expected_adds = _active_adds_at_version(table_path, 1)
        expected_files = len(expected_adds)
        expected_size = sum(add["size"] for add in expected_adds)

        if tamper_mode == "missing":
            crc_file.unlink()
        elif tamper_mode == "corrupt_json":
            crc_file.write_text("{truncated json", encoding="utf-8")
        elif tamper_mode == "negative_num_files":
            bad = dict(original_crc)
            bad["numFiles"] = -1
            crc_file.write_text(json.dumps(bad), encoding="utf-8")
        elif tamper_mode == "histogram_mismatch":
            bad = dict(original_crc)
            bad_hist = dict(original_crc["fileSizeHistogram"])
            bad_hist["fileCounts"] = [99, *bad_hist["fileCounts"][1:]]
            bad["fileSizeHistogram"] = bad_hist
            crc_file.write_text(json.dumps(bad), encoding="utf-8")
        elif tamper_mode == "stale_metadata":
            bad = dict(original_crc)
            bad_meta = dict(original_crc["metadata"])
            bad_meta["description"] = "stale-description"
            bad["metadata"] = bad_meta
            # Claim an empty table with a consistent histogram so validate_invariants()
            # passes and authoritative reads/commits must reject the CRC via its
            # metadata cross-check against the Delta log.
            bad["numFiles"] = 0
            bad["tableSizeBytes"] = 0
            bad_hist = dict(original_crc["fileSizeHistogram"])
            bin_count = len(bad_hist["sortedBinBoundaries"])
            bad_hist["fileCounts"] = [0] * bin_count
            bad_hist["totalBytes"] = [0] * bin_count
            bad["fileSizeHistogram"] = bad_hist
            crc_file.write_text(json.dumps(bad), encoding="utf-8")
        elif tamper_mode == "legacy_histogram_opt":
            legacy = dict(original_crc)
            legacy["histogramOpt"] = legacy.pop("fileSizeHistogram")
            crc_file.write_text(json.dumps(legacy), encoding="utf-8")
        elif tamper_mode == "with_all_files":
            enriched = dict(original_crc)
            enriched["allFiles"] = expected_adds
            crc_file.write_text(json.dumps(enriched), encoding="utf-8")

        if tamper_mode != "stale_metadata":
            # DESCRIBE DETAIL uses the `.crc` header fast path for self-consistent CRCs
            # and falls back to log replay whenever the CRC is missing or fails invariants.
            detail = spark.sql(f"DESCRIBE DETAIL {table_name}").first()
            assert detail.numFiles == expected_files
            assert detail.sizeInBytes == expected_size

        # Both eager and metadataAsDataRead scans must reject corrupted/stale CRCs
        # (including self-consistent stale-metadata CRCs claiming numFiles=0) and return exact rows.
        for metadata_as_data in ("false", "true"):
            df = spark.read.format("delta").option("metadataAsDataRead", metadata_as_data).load(str(table_path))
            assert df.isEmpty() is False
            assert df.count() == 2
            rows = df.orderBy("id").collect()
            assert [row.id for row in rows] == [1, 2]

        # Subsequent commit must fall back safely (or reuse legacy/valid CRC) and emit a valid v2 .crc.
        spark.sql(f"INSERT INTO {table_name} VALUES (3)")
        crc_v2 = _assert_crc_matches_active_adds(table_path, 2, expect_dv_fields=False)
        assert crc_v2["numFiles"] == expected_files + 1
        detail_v2 = spark.sql(f"DESCRIBE DETAIL {table_name}").first()
        assert detail_v2.numFiles == expected_files + 1
        assert detail_v2.description != "stale-description"
        assert [row.id for row in spark.sql(f"SELECT id FROM {table_name} ORDER BY id").collect()] == [1, 2, 3]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


@pytest.mark.parametrize("enable_dv", [False, True], ids=["plain", "dv"])
def test_crc_shallow_clone_replace_readded_file(spark, tmp_path: Path, *, enable_dv: bool) -> None:
    src_name = _table_name(f"crc_clone_src_{'dv' if enable_dv else 'plain'}")
    dst_name = _table_name(f"crc_clone_dst_{'dv' if enable_dv else 'plain'}")
    src_path = tmp_path / f"src_{'dv' if enable_dv else 'plain'}"
    dst_path = tmp_path / f"dst_{'dv' if enable_dv else 'plain'}"
    dv_clause = " TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')" if enable_dv else ""
    try:
        spark.sql(
            f"CREATE TABLE {src_name} (id INT, v STRING) USING delta "
            f"LOCATION '{escape_sql_string_literal(str(src_path))}'{dv_clause}"
        )
        spark.sql(f"INSERT INTO {src_name} VALUES (1, 'a'), (2, 'b'), (3, 'c')")
        if enable_dv:
            spark.sql(f"DELETE FROM {src_name} WHERE id = 2")

        spark.sql(
            f"CREATE TABLE {dst_name} SHALLOW CLONE {src_name} "
            f"LOCATION '{escape_sql_string_literal(str(dst_path))}'{dv_clause}"
        )
        crc0 = _assert_crc_matches_active_adds(dst_path, 0, expect_dv_fields=enable_dv)

        # Simulate a metadata-only Add replacement on the source table (e.g. COMPUTE STATS)
        # that updates Add metadata without rewriting the underlying Parquet/DV files.
        src_ver = _latest_version(src_path)
        src_adds = _active_adds_at_version(src_path, src_ver)
        assert len(src_adds) >= 1
        recomputed_lines = [
            json.dumps(
                {
                    "commitInfo": {
                        "timestamp": 1_700_000_000_000,
                        "operation": "COMPUTE STATS",
                        "operationParameters": {},
                        "readVersion": src_ver,
                        "isBlindAppend": False,
                    }
                }
            )
        ]
        for add in src_adds:
            updated_add = dict(add)
            updated_add["dataChange"] = False
            updated_add["modificationTime"] = add["modificationTime"] + 1_000
            tags = dict(add.get("tags") or {})
            tags["recomputed"] = "true"
            updated_add["tags"] = tags
            recomputed_lines.append(json.dumps({"add": updated_add}))
        next_src_commit = src_path / "_delta_log" / f"{src_ver + 1:020d}.json"
        next_src_commit.write_text("\n".join(recomputed_lines) + "\n", encoding="utf-8")

        # Replace the shallow clone destination: clone emits replacement Add(s) with no Remove.
        spark.sql(
            f"CREATE OR REPLACE TABLE {dst_name} SHALLOW CLONE delta.`{escape_sql_identifier(str(src_path))}` "
            f"LOCATION '{escape_sql_string_literal(str(dst_path))}'{dv_clause}"
        )
        dst_v1_actions = [
            json.loads(line)
            for line in (dst_path / "_delta_log" / "00000000000000000001.json").read_text(encoding="utf-8").splitlines()
            if line.strip()
        ]
        assert any("add" in action for action in dst_v1_actions)
        assert not any("remove" in action for action in dst_v1_actions)

        crc1 = _assert_crc_matches_active_adds(dst_path, 1, expect_dv_fields=enable_dv)
        assert crc1["numFiles"] == crc0["numFiles"]
        assert crc1["tableSizeBytes"] == crc0["tableSizeBytes"]
        assert crc1["fileSizeHistogram"] == crc0["fileSizeHistogram"]
        if enable_dv:
            assert crc1["numDeletionVectorsOpt"] == crc0["numDeletionVectorsOpt"]
            assert crc1["numDeletedRecordsOpt"] == crc0["numDeletedRecordsOpt"]
            assert crc1["deletedRecordCountsHistogramOpt"] == crc0["deletedRecordCountsHistogramOpt"]

        detail = spark.sql(f"DESCRIBE DETAIL {dst_name}").first()
        assert detail.numFiles == crc1["numFiles"]
        assert detail.sizeInBytes == crc1["tableSizeBytes"]

        expected_rows = (
            [Row(id=1, v="a"), Row(id=3, v="c")]
            if enable_dv
            else [
                Row(id=1, v="a"),
                Row(id=2, v="b"),
                Row(id=3, v="c"),
            ]
        )
        assert spark.sql(f"SELECT id, v FROM {dst_name} ORDER BY id").collect() == expected_rows

        # Subsequent write must keep CRC and DESCRIBE DETAIL accurate.
        spark.sql(f"INSERT INTO {dst_name} VALUES (4, 'd')")
        crc2 = _assert_crc_matches_active_adds(dst_path, 2, expect_dv_fields=enable_dv)
        assert crc2["numFiles"] == crc1["numFiles"] + 1
        detail2 = spark.sql(f"DESCRIBE DETAIL {dst_name}").first()
        assert detail2.numFiles == crc2["numFiles"]
        assert detail2.sizeInBytes == crc2["tableSizeBytes"]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {dst_name}")
        spark.sql(f"DROP TABLE IF EXISTS {src_name}")


def _write_stale_empty_crc(table_path: Path, version: int) -> None:
    crc_file = _crc_path(table_path, version)
    original_crc = _read_crc(table_path, version)
    bad = dict(original_crc)
    bad_meta = dict(original_crc["metadata"])
    bad_meta["description"] = "stale-description"
    bad["metadata"] = bad_meta
    bad["numFiles"] = 0
    bad["tableSizeBytes"] = 0
    bad_hist = dict(original_crc["fileSizeHistogram"])
    bin_count = len(bad_hist["sortedBinBoundaries"])
    bad_hist["fileCounts"] = [0] * bin_count
    bad_hist["totalBytes"] = [0] * bin_count
    bad["fileSizeHistogram"] = bad_hist
    crc_file.write_text(json.dumps(bad), encoding="utf-8")


def _set_distinct_commit_mtimes(table_path: Path, versions: list[int]) -> dict[int, str]:
    now = datetime.now(tz=timezone.utc).replace(microsecond=0)
    timestamps: dict[int, str] = {}
    total = len(versions)
    for idx, version in enumerate(versions):
        commit_dt = now - timedelta(seconds=(total - idx) * 30)
        ts_sec = commit_dt.timestamp()
        commit_file = table_path / "_delta_log" / f"{version:020d}.json"
        os.utime(commit_file, (ts_sec, ts_sec))
        timestamps[version] = commit_dt.isoformat()
    return timestamps


def test_crc_stale_metadata_time_travel_metadata_as_data_read(spark, tmp_path: Path) -> None:
    """Fresh-cache time-travel metadataAsDataRead queries must reject stale self-consistent CRCs."""
    setup_table = _table_name("crc_tt_setup")
    sql_tt_table = _table_name("crc_tt_sql")
    detail_first_table = _table_name("crc_tt_detail_first")
    setup_path = tmp_path / "setup"
    df_version_path = tmp_path / "cold_df_version"
    df_ts_path = tmp_path / "cold_df_timestamp"
    sql_path = tmp_path / "cold_sql"
    detail_first_path = tmp_path / "cold_detail_first"
    try:
        spark.sql(
            f"CREATE TABLE {setup_table} (id INT) USING delta LOCATION '{escape_sql_string_literal(str(setup_path))}'"
        )
        spark.sql(f"INSERT INTO {setup_table} VALUES (1), (2)")
        spark.sql(f"INSERT INTO {setup_table} VALUES (3)")

        # Create completely cold copies never seen by this session's DeltaSnapshotCache,
        # and poison v1.crc with self-consistent stale metadata claiming an empty table.
        for path in (df_version_path, df_ts_path, sql_path):
            shutil.copytree(setup_path, path)
            _write_stale_empty_crc(path, 1)

        # 1. DataFrame versionAsOf with metadataAsDataRead=true on a cold path.
        df_v1 = (
            spark.read.format("delta")
            .option("versionAsOf", 1)
            .option("metadataAsDataRead", "true")
            .load(str(df_version_path))
        )
        assert df_v1.isEmpty() is False
        assert df_v1.count() == 2
        assert [r.id for r in df_v1.orderBy("id").collect()] == [1, 2]
        agg_v1 = df_v1.agg(f.min("id").alias("min_id"), f.max("id").alias("max_id")).first()
        assert (agg_v1.min_id, agg_v1.max_id) == (1, 2)

        # 2. DataFrame timestampAsOf with metadataAsDataRead=true on a cold path.
        ts_by_version = _set_distinct_commit_mtimes(df_ts_path, [0, 1, 2])
        df_ts1 = (
            spark.read.format("delta")
            .option("timestampAsOf", ts_by_version[1])
            .option("metadataAsDataRead", "true")
            .load(str(df_ts_path))
        )
        assert df_ts1.isEmpty() is False
        assert df_ts1.count() == 2
        assert [r.id for r in df_ts1.orderBy("id").collect()] == [1, 2]
        agg_ts1 = df_ts1.agg(f.min("id").alias("min_id"), f.max("id").alias("max_id")).first()
        assert (agg_ts1.min_id, agg_ts1.max_id) == (1, 2)

        # 3. SQL VERSION AS OF / TIMESTAMP AS OF on a cold table with metadataAsDataRead='true'.
        sql_ts_by_version = _set_distinct_commit_mtimes(sql_path, [0, 1, 2])
        spark.sql(
            f"CREATE TABLE {sql_tt_table} USING delta "
            f"LOCATION '{escape_sql_string_literal(str(sql_path))}' "
            "OPTIONS (metadataAsDataRead 'true')"
        )
        sql_v1_agg = spark.sql(
            f"SELECT COUNT(*) AS cnt, MIN(id) AS min_id, MAX(id) AS max_id FROM {sql_tt_table} VERSION AS OF 1"
        ).first()
        assert (sql_v1_agg.cnt, sql_v1_agg.min_id, sql_v1_agg.max_id) == (2, 1, 2)
        assert [r.id for r in spark.sql(f"SELECT id FROM {sql_tt_table} VERSION AS OF 1 ORDER BY id").collect()] == [
            1,
            2,
        ]
        assert len(spark.sql(f"SELECT 1 FROM {sql_tt_table} VERSION AS OF 1 LIMIT 1").collect()) == 1

        sql_ts1_agg = spark.sql(
            f"SELECT COUNT(*) AS cnt, MIN(id) AS min_id, MAX(id) AS max_id "
            f"FROM {sql_tt_table} TIMESTAMP AS OF '{escape_sql_string_literal(sql_ts_by_version[1])}'"
        ).first()
        assert (sql_ts1_agg.cnt, sql_ts1_agg.min_id, sql_ts1_agg.max_id) == (2, 1, 2)
        assert [
            r.id
            for r in spark.sql(
                f"SELECT id FROM {sql_tt_table} TIMESTAMP AS OF "
                f"'{escape_sql_string_literal(sql_ts_by_version[1])}' ORDER BY id"
            ).collect()
        ] == [1, 2]

        # 4. Warming DeltaSnapshotCache via DESCRIBE DETAIL (non-authoritative ExactChecksum)
        # must not poison subsequent metadataAsDataRead=true latest or versionAsOf reads.
        spark.sql(
            f"CREATE TABLE {detail_first_table} (id INT) USING delta "
            f"LOCATION '{escape_sql_string_literal(str(detail_first_path))}'"
        )
        spark.sql(f"INSERT INTO {detail_first_table} VALUES (1), (2)")
        detail_cold_path = tmp_path / "cold_detail_first_copy"
        shutil.copytree(detail_first_path, detail_cold_path)
        _write_stale_empty_crc(detail_cold_path, 1)

        detail_row = spark.sql(f"DESCRIBE DETAIL delta.`{escape_sql_identifier(str(detail_cold_path))}`").first()
        assert detail_row.numFiles == 0
        assert detail_row.description == "stale-description"

        for df_after_detail in (
            spark.read.format("delta").option("metadataAsDataRead", "true").load(str(detail_cold_path)),
            spark.read.format("delta")
            .option("versionAsOf", 1)
            .option("metadataAsDataRead", "true")
            .load(str(detail_cold_path)),
        ):
            assert df_after_detail.isEmpty() is False
            assert df_after_detail.count() == 2
            assert [r.id for r in df_after_detail.orderBy("id").collect()] == [1, 2]
            agg = df_after_detail.agg(f.min("id").alias("min_id"), f.max("id").alias("max_id")).first()
            assert (agg.min_id, agg.max_id) == (1, 2)
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {detail_first_table}")
        spark.sql(f"DROP TABLE IF EXISTS {sql_tt_table}")
        spark.sql(f"DROP TABLE IF EXISTS {setup_table}")


def test_crc_previous_version_with_matching_header_cannot_decide_scan_results(spark, tmp_path: Path) -> None:
    setup = tmp_path / "setup"
    table = _table_name("crc_previous")
    try:
        spark.sql(
            f"CREATE TABLE {table} (id INT, p INT) USING delta PARTITIONED BY (p) "
            f"LOCATION '{escape_sql_string_literal(str(setup))}'"
        )
        spark.sql(f"INSERT INTO {table} VALUES (1, 1), (2, 1)")
        spark.sql(f"INSERT INTO {table} VALUES (3, 2)")
        # Appends leave the header unchanged. Neither an empty CRC nor an older
        # allFiles list proves which files belong to the requested version.
        path = tmp_path / "cold"
        shutil.copytree(setup, path)
        previous = _read_crc(path, 1)
        previous["allFiles"] = _active_adds_at_version(path, 1)
        _crc_path(path, 2).write_text(json.dumps(previous), encoding="utf-8")
        shutil.copyfile(_crc_path(path, 0), _crc_path(path, 1))

        reader = spark.read.format("delta").option("metadataAsDataRead", "true")
        latest = reader.load(str(path))
        assert latest.count() == 3
        assert [row.id for row in latest.orderBy("id").collect()] == [1, 2, 3]
        assert latest.filter("p = 2").count() == 1
        assert latest.groupBy("p").count().orderBy("p").collect() == [Row(p=1, count=2), Row(p=2, count=1)]
        historical = reader.option("versionAsOf", 1).load(str(path))
        assert historical.isEmpty() is False
        assert historical.count() == 2
        assert historical.filter("p = 1").count() == 2
        assert historical.groupBy("p").count().collect() == [Row(p=1, count=2)]
        assert [row.id for row in historical.orderBy("id").collect()] == [1, 2]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize("operation", ["optimize", "purge"])
def test_crc_previous_version_cannot_skip_maintenance(spark, tmp_path: Path, operation: str) -> None:
    purge = operation == "purge"
    setup = tmp_path / "setup"
    path = tmp_path / "cold"
    spark.range(10, numPartitions=1).write.format("delta").option("delta.enableDeletionVectors", "true").save(
        str(setup)
    )
    if purge:
        spark.sql(f"DELETE FROM delta.`{escape_sql_identifier(str(setup))}` WHERE id = 0").collect()
    else:
        spark.range(10, 15, numPartitions=1).write.format("delta").mode("append").save(str(setup))
    shutil.copytree(setup, path)
    shutil.copyfile(_crc_path(path, 0), _crc_path(path, 1))
    table = f"delta.`{escape_sql_identifier(str(path))}`"
    command = f"REORG TABLE {table} APPLY (PURGE)" if purge else f"OPTIMIZE {table}"
    metrics = spark.sql(command).first().metrics
    assert metrics.numFilesRemoved == (1 if purge else 2)
    [add] = _active_adds_at_version(path, 2)
    assert add.get("deletionVector") is None
    assert [row.id for row in spark.read.format("delta").load(str(path)).orderBy("id").collect()] == list(
        range(1, 10) if purge else range(15)
    )


def test_crc_dv_append_preserves_transaction_history_when_previous_crc_omits_it(spark, tmp_path: Path) -> None:
    path = tmp_path / "dv_txns"

    def append(app_id: str, start: int) -> None:
        (
            spark.range(start, start + 3)
            .coalesce(1)
            .write.format("delta")
            .mode("append")
            .options(txnAppId=app_id, txnVersion=1)
            .save(str(path))
        )

    spark.sql(
        f"CREATE TABLE delta.`{escape_sql_identifier(str(path))}` (id BIGINT) USING delta "
        "TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')"
    )
    append("first", 0)
    spark.sql(f"DELETE FROM delta.`{escape_sql_identifier(str(path))}` WHERE id = 0")
    crc = _assert_crc_matches_active_adds(path, 2, expect_dv_fields=True)
    assert crc["numDeletionVectorsOpt"] == 1
    # Delta-Spark can include allFiles while omitting the optional transaction list.
    crc["allFiles"] = _active_adds_at_version(path, 2)
    crc.pop("setTransactions", None)
    _crc_path(path, 2).write_text(json.dumps(crc), encoding="utf-8")

    append("second", 3)
    result = _assert_crc_matches_active_adds(path, 3, expect_dv_fields=True)
    if result.get("setTransactions") is not None:
        assert sorted((txn["appId"], txn["version"]) for txn in result["setTransactions"]) == [
            ("first", 1),
            ("second", 1),
        ]
    append("first", 0)
    assert _latest_version(path) == 3
    assert [r.id for r in spark.read.format("delta").load(str(path)).orderBy("id").collect()] == [1, 2, 3, 4, 5]


@pytest.mark.parametrize("metric", ["size", "deleted"])
def test_crc_append_rebuilds_impossible_histogram(spark, tmp_path: Path, metric: str) -> None:
    path = tmp_path / metric
    spark.range(10).coalesce(1).write.format("delta").option("delta.enableDeletionVectors", "true").save(str(path))
    spark.sql(f"DELETE FROM delta.`{escape_sql_identifier(str(path))}` WHERE id = 0")
    crc = _assert_crc_matches_active_adds(path, 1, expect_dv_fields=True)
    assert crc["numDeletedRecordsOpt"] == 1
    if metric == "size":
        histogram = crc["fileSizeHistogram"]
        assert histogram["fileCounts"][0] == 1
        for key in ("fileCounts", "totalBytes"):
            histogram[key][1], histogram[key][0] = histogram[key][0], 0
    else:
        crc["numDeletedRecordsOpt"] = 999
    _crc_path(path, 1).write_text(json.dumps(crc), encoding="utf-8")
    spark.range(10, 11).write.format("delta").mode("append").save(str(path))
    _assert_crc_matches_active_adds(path, 2, expect_dv_fields=True)


def test_crc_omits_expiring_transactions(spark, tmp_path: Path) -> None:
    path = tmp_path / "expiry"
    for version in range(2):
        spark.range(1).write.format("delta").mode("append").options(
            **{"delta.setTransactionRetentionDuration": "interval 0 seconds", "txnAppId": "app", "txnVersion": "1"}
        ).save(str(path))
        assert _read_crc(path, version).get("setTransactions") is None
    assert spark.read.format("delta").load(str(path)).count() == 2


@pytest.mark.parametrize("operation", ["append", "delete"])
def test_crc_dv_baseline_matches_available_files(spark, tmp_path: Path, operation: str) -> None:
    setup = tmp_path / "setup"
    path = tmp_path / "cold"
    source = f"delta.`{escape_sql_identifier(str(setup))}`"
    target = f"delta.`{escape_sql_identifier(str(path))}`"
    spark.sql(
        f"CREATE TABLE {source} (id BIGINT, p INT) USING delta PARTITIONED BY (p) "
        "TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')"
    )
    spark.range(1, 7).selectExpr("id", "int(id > 3) AS p").coalesce(1).write.format("delta").mode("append").save(
        str(setup)
    )
    spark.sql(f"DELETE FROM {source} WHERE id = 2")
    shutil.copytree(setup, path)
    # The DV update changes neither the data files' sizes nor their count.
    old = _read_crc(path, 1)
    if operation == "append":
        old["allFiles"] = _active_adds_at_version(path, 2)
    _crc_path(path, 2).write_text(json.dumps(old), encoding="utf-8")
    if operation == "delete":
        spark.sql(f"DELETE FROM {target} WHERE id = 5")
    else:
        spark.sql(f"INSERT INTO {target} VALUES (7, 2)")
    result = _assert_crc_matches_active_adds(path, 3, expect_dv_fields=True)
    assert result["numDeletedRecordsOpt"] == (2 if operation == "delete" else 1)


@pytest.mark.parametrize("invalid", ["schema", "mapping", "partition", "duplicate_file"])
def test_crc_detail_and_append_reject_invalid_header_or_files(spark, tmp_path: Path, invalid: str) -> None:
    setup = tmp_path / "setup"
    path = tmp_path / "cold"
    spark.range(3).coalesce(1).write.format("delta").save(str(setup))
    shutil.copytree(setup, path)
    crc = _read_crc(path, 0)
    original_size = crc["tableSizeBytes"]
    if invalid == "schema":
        crc["metadata"]["schemaString"] = "{invalid"
    elif invalid == "mapping":
        crc["metadata"]["configuration"]["delta.columnMapping.mode"] = "name"
    elif invalid == "partition":
        crc["metadata"]["partitionColumns"] = ["missing"]
    else:
        files = _active_adds_at_version(path, 0) * 2
        crc.update(allFiles=files, numFiles=2, tableSizeBytes=2 * original_size)
        crc["fileSizeHistogram"] = _expected_file_size_histogram(files)
    _crc_path(path, 0).write_text(json.dumps(crc), encoding="utf-8")

    target = f"delta.`{escape_sql_identifier(str(path))}`"
    detail = spark.sql(f"DESCRIBE DETAIL {target}").first()
    assert (detail.numFiles, detail.sizeInBytes, detail.partitionColumns) == (1, original_size, [])
    spark.sql(f"INSERT INTO {target} VALUES (3)")
    _assert_crc_matches_active_adds(path, 1, expect_dv_fields=False)
    assert [r.id for r in spark.read.format("delta").load(str(path)).orderBy("id").collect()] == list(range(4))


@pytest.mark.parametrize("omitted", ["file_size_histogram", "dv_metrics_all", "dv_histogram_only"])
def test_crc_append_rebuilds_omitted_histogram_and_dv_metrics(spark, tmp_path: Path, omitted: str) -> None:
    path = tmp_path / omitted
    target = f"delta.`{escape_sql_identifier(str(path))}`"
    enable_dv = omitted != "file_size_histogram"
    writer = spark.range(10).coalesce(1).write.format("delta")
    if enable_dv:
        writer = writer.option("delta.enableDeletionVectors", "true")
    writer.save(str(path))

    if enable_dv:
        spark.sql(f"DELETE FROM {target} WHERE id IN (0, 1)")
    prev_version = _latest_version(path)

    crc = _read_crc(path, prev_version)
    if omitted == "file_size_histogram":
        crc.pop("fileSizeHistogram", None)
    elif omitted == "dv_metrics_all":
        crc.pop("numDeletedRecordsOpt", None)
        crc.pop("numDeletionVectorsOpt", None)
        crc.pop("deletedRecordCountsHistogramOpt", None)
    else:
        crc.pop("deletedRecordCountsHistogramOpt", None)
    _crc_path(path, prev_version).write_text(json.dumps(crc), encoding="utf-8")

    # Plain append rebuilds the omitted metrics from the log, and the next append preserves them.
    spark.sql(f"INSERT INTO {target} VALUES (10)")
    rebuilt = _assert_crc_matches_active_adds(path, prev_version + 1, expect_dv_fields=enable_dv)
    if enable_dv:
        assert rebuilt["numDeletionVectorsOpt"] == 1
        assert rebuilt["numDeletedRecordsOpt"] == 2

    spark.sql(f"INSERT INTO {target} VALUES (11)")
    next_crc = _assert_crc_matches_active_adds(path, prev_version + 2, expect_dv_fields=enable_dv)
    if enable_dv:
        assert next_crc["numDeletionVectorsOpt"] == 1
        assert next_crc["numDeletedRecordsOpt"] == 2


def _expected_crc_files(path: Path, version: int) -> list[dict[str, Any]]:
    return [{**add, "dataChange": False} for add in _active_adds_at_version(path, version)]


def test_crc_all_files_thresholds_and_fallback(spark, tmp_path: Path) -> None:
    path = tmp_path / "thresholds"
    prefix = "spark.databricks.delta.allFilesInCrc."

    def append(version: int, *, included: bool) -> None:
        spark.range(version, version + 1, numPartitions=1).write.mode("append").format("delta").save(str(path))
        crc = _assert_crc_matches_active_adds(path, version, expect_dv_fields=False)
        if included:
            assert sorted(crc["allFiles"], key=lambda add: add["path"]) == sorted(
                _expected_crc_files(path, version), key=lambda add: add["path"]
            )
        else:
            assert "allFiles" not in crc

    with _settings(spark, **{prefix + "enabled": "true", prefix + "thresholdNumFiles": "2"}):
        append(0, included=True)
        append(1, included=True)
        append(2, included=False)
        with _settings(spark, **{prefix + "thresholdNumFiles": "10"}):
            # An existing fallback to full replay can seed a new complete list.
            _crc_path(path, 2).unlink()
            append(3, included=True)
            with _settings(spark, **{prefix + "thresholdIndexedCols": "31"}):
                append(4, included=False)
    append(5, included=False)
    assert [r.id for r in spark.read.format("delta").load(str(path)).orderBy("id").collect()] == list(range(6))


def test_crc_all_files_reconciles_dv_updates_and_removes(spark, tmp_path: Path) -> None:
    path = tmp_path / "actions"
    table = f"delta.`{escape_sql_identifier(str(path))}`"
    with _settings(spark, **{"spark.databricks.delta.allFilesInCrc.enabled": "true"}):
        spark.sql(
            f"CREATE TABLE {table} (id BIGINT) USING delta TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')"
        )
        spark.range(10, numPartitions=1).write.format("delta").mode("append").save(str(path))
        spark.sql(f"DELETE FROM {table} WHERE id < 5")
        spark.sql(f"DELETE FROM {table} WHERE id = 7")
        spark.sql(f"TRUNCATE TABLE {table}")
    for version in range(5):
        crc = _assert_crc_matches_active_adds(path, version, expect_dv_fields=True)
        assert crc["allFiles"] == _expected_crc_files(path, version)
    assert _read_crc(path, 3)["numDeletedRecordsOpt"] == 6
    assert _read_crc(path, 4)["allFiles"] == []


@pytest.mark.parametrize(
    ("settings", "included"),
    [
        ({"delta.dataSkippingStatsColumns": "s.a"}, True),
        ({"delta.dataSkippingStatsColumns": "s"}, False),
        ({"delta.dataSkippingNumIndexedCols": "-1"}, False),
        ({"delta.dataSkippingNumIndexedCols": "1"}, True),
        (
            {
                "delta.dataSkippingNumIndexedCols": "1",
                "delta.checkpoint.writeStatsAsJson": "false",
                "delta.checkpoint.writeStatsAsStruct": "false",
            },
            False,
        ),
    ],
)
def test_crc_all_files_indexed_columns(spark, tmp_path: Path, settings, included) -> None:
    path = tmp_path / "indexed"
    prefix = "spark.databricks.delta.allFilesInCrc."
    with _settings(spark, **{prefix + "enabled": "true", prefix + "thresholdIndexedCols": "1"}):
        frame = spark.range(1).selectExpr("named_struct('a', id, 'b', id + 1) AS s")
        frame.write.format("delta").options(**settings).save(str(path))
    crc = _read_crc(path, 0)
    assert ("allFiles" in crc) is included


@pytest.mark.integration
def test_crc_all_files_cross_engine_append(spark, delta_jvm_spark, tmp_path: Path) -> None:
    path = tmp_path / "shared"
    with _settings(spark, **{"spark.databricks.delta.allFilesInCrc.enabled": "true"}):
        spark.range(4, numPartitions=1).write.format("delta").save(str(path))
        assert _read_crc(path, 0)["allFiles"] == _expected_crc_files(path, 0)
        assert sorted(delta_jvm_spark.read.format("delta").load(str(path)).collect()) == [(i,) for i in range(4)]
        jvm = delta_jvm_spark._jvm  # noqa: SLF001
        log = jvm.org.apache.spark.sql.delta.DeltaLog.forTable(delta_jvm_spark._jsparkSession, str(path))  # noqa: SLF001
        state = log.snapshot()
        assert state.validateFileListAgainstCRC(state.checksumOpt().get(), jvm.scala.Option.empty())
        delta_jvm_spark.range(4, 8, numPartitions=1).write.format("delta").mode("append").save(str(path))
        replay = spark.read.format("delta").option("metadataAsDataRead", "true").load(str(path))
        assert replay.orderBy("id").collect() == [(i,) for i in range(8)]
        spark.range(8, 12, numPartitions=1).write.format("delta").mode("append").save(str(path))
        assert sorted(delta_jvm_spark.read.format("delta").load(str(path)).collect()) == [(i,) for i in range(12)]


def test_crc_all_files_does_not_propagate_stale_dv(spark, tmp_path: Path) -> None:
    path = tmp_path / "stale_dv"
    table = f"delta.`{escape_sql_identifier(str(path))}`"
    with _settings(spark, **{"spark.databricks.delta.allFilesInCrc.enabled": "true"}):
        spark.range(9, numPartitions=1).write.format("delta").option("delta.enableDeletionVectors", "true").save(
            str(path)
        )
        spark.sql(f"DELETE FROM {table} WHERE id < 6").collect()
        shutil.copyfile(_crc_path(path, 0), _crc_path(path, 1))
        spark.range(9, 11, numPartitions=1).write.format("delta").mode("append").save(str(path))
    crc = _assert_crc_matches_active_adds(path, 2, expect_dv_fields=True)
    assert crc["numDeletedRecordsOpt"] == 6
    assert sorted(crc["allFiles"], key=lambda add: add["path"]) == sorted(
        _expected_crc_files(path, 2), key=lambda add: add["path"]
    )


def test_crc_all_files_omits_dropped_column_stats(spark, tmp_path: Path) -> None:
    path = tmp_path / "mapped"
    table = _table_name("crc_drop")
    try:
        with _settings(spark, **{"spark.databricks.delta.allFilesInCrc.enabled": "true"}):
            spark.sql(
                f"CREATE TABLE {table} (id BIGINT, token STRING) USING delta "
                f"LOCATION '{escape_sql_string_literal(str(path))}' TBLPROPERTIES ('delta.columnMapping.mode'='name')"
            )
            spark.sql(f"INSERT INTO {table} VALUES (1, 'secret')")
            assert "secret" in json.dumps(_read_crc(path, 1)["allFiles"])
            spark.sql(f"ALTER TABLE {table} DROP COLUMN token")
            spark.sql(f"INSERT INTO {table} VALUES (2)")
            for version in (2, 3):
                assert "allFiles" not in _read_crc(path, version)
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize("limit", [1, 2])
def test_crc_all_files_counts_required_clustering_columns(spark, tmp_path: Path, limit) -> None:
    path = tmp_path / "clustered"
    table = _table_name("crc_cluster")
    prefix = "spark.databricks.delta.allFilesInCrc."
    try:
        with _settings(spark, **{prefix + "enabled": "true", prefix + "thresholdIndexedCols": str(limit)}):
            spark.sql(
                f"CREATE TABLE {table} USING delta CLUSTER BY (other) "
                f"LOCATION '{escape_sql_string_literal(str(path))}' "
                "TBLPROPERTIES ('delta.dataSkippingStatsColumns'='id') "
                "AS SELECT id, id+1 AS other FROM range(5)"
            )
        version = _latest_version(path)
        (add,) = _active_adds_at_version(path, version)
        assert set(json.loads(add["stats"])["nullCount"]) == {"id", "other"}
        assert ("allFiles" in _read_crc(path, version)) == (limit == 2)
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_crc_all_files_respects_historical_stats_width(spark, tmp_path: Path) -> None:
    path = tmp_path / "historical"
    table = _table_name("crc_historical")
    prefix = "spark.databricks.delta.allFilesInCrc."
    try:
        with _settings(spark, **{prefix + "enabled": "true", prefix + "thresholdIndexedCols": "1"}):
            spark.sql(
                f"CREATE TABLE {table} USING delta LOCATION '{escape_sql_string_literal(str(path))}' "
                "TBLPROPERTIES ('delta.dataSkippingNumIndexedCols'='-1') "
                "AS SELECT id, id+1 AS other FROM range(5)"
            )
            assert "allFiles" not in _read_crc(path, _latest_version(path))
            spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('delta.dataSkippingNumIndexedCols'='1')")
            assert "allFiles" not in _read_crc(path, _latest_version(path))
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")
