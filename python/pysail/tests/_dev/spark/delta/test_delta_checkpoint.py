# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import json
import os
import shutil
import time
from contextlib import nullcontext
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import pytest
from pyspark.sql import Row
from pyspark.sql.types import LongType, StringType, StructField, StructType

from pysail.testing._dev.spark.utils.jvm import classic_spark_mode
from pysail.testing.spark.utils.sql import escape_sql_string_literal
from pysail.tests._dev.spark.delta.utils import _active_files, _commits


def _read_first_commit_metadata(table_path: Path) -> dict:
    log_file = table_path / "_delta_log" / "00000000000000000000.json"
    with log_file.open("r", encoding="utf-8") as f:
        for line in f:
            obj = json.loads(line)
            if "metaData" in obj:
                return obj["metaData"]
    msg = f"metaData action not found in first delta log: {log_file}"
    raise AssertionError(msg)


def _checkpoint_file(table_path: Path, version: int) -> Path:
    matches = sorted((table_path / "_delta_log").glob(f"{version:020d}.checkpoint*.parquet"))
    assert len(matches) == 1, f"expected one checkpoint for version {version}, found {matches}"
    return matches[0]


def _v2_checkpoint_sidecar(table_path: Path, version: int) -> Path:
    log_path = table_path / "_delta_log"
    manifests = sorted(log_path.glob(f"{version:020d}.checkpoint.*.json"))
    assert len(manifests) == 1, f"expected one V2 manifest for version {version}, found {manifests}"
    sidecars = []
    with manifests[0].open("r", encoding="utf-8") as manifest:
        for line in manifest:
            action = json.loads(line)
            if "sidecar" in action:
                sidecars.append(log_path / "_sidecars" / Path(action["sidecar"]["path"]).name)
    assert len(sidecars) == 1, f"expected one V2 sidecar, found {sidecars}"
    assert sidecars[0].is_file()
    return sidecars[0]


def _write_checkpoint_replacement(checkpoint: Path, table: pa.Table, **write_options) -> None:
    replacement = checkpoint.with_name(f"{checkpoint.stem}.replacement.parquet")
    pq.write_table(table, replacement, **write_options)
    replacement.replace(checkpoint)


def _drop_null_checkpoint_action(checkpoint: Path, action_name: str) -> None:
    table = pq.read_table(checkpoint)
    action = table.column(action_name)
    assert action.null_count == table.num_rows
    _write_checkpoint_replacement(checkpoint, table.drop([action_name]))


def _drop_null_checkpoint_add_field(checkpoint: Path, field_name: str) -> None:
    table = pq.read_table(checkpoint)
    add_index = table.schema.get_field_index("add")
    add = table.column(add_index).combine_chunks()
    field_index = add.type.get_field_index(field_name)
    assert field_index >= 0
    assert add.field(field_index).null_count == len(add)

    fields = [field for field in add.type if field.name != field_name]
    columns = [add.field(index) for index, field in enumerate(add.type) if field.name != field_name]
    replacement_add = pa.StructArray.from_arrays(columns, fields=fields, mask=pc.is_null(add))
    table_columns = [table.column(index) for index in range(table.num_columns)]
    table_columns[add_index] = pa.chunked_array([replacement_add])
    table_fields = list(table.schema)
    table_fields[add_index] = pa.field("add", replacement_add.type, nullable=True)
    _write_checkpoint_replacement(
        checkpoint,
        pa.Table.from_arrays(
            table_columns,
            schema=pa.schema(table_fields, metadata=table.schema.metadata),
        ),
    )


def _add_protocol_to_first_file_action(checkpoint: Path) -> None:
    table = pq.read_table(checkpoint)
    add = table.column("add").combine_chunks()
    first_add = next(index for index, present in enumerate(add.is_valid().to_pylist()) if present)
    protocol_index = table.schema.get_field_index("protocol")
    protocol_field = table.schema.field(protocol_index)
    values = [None] * table.num_rows
    values[first_add] = {
        "minReaderVersion": 1,
        "minWriterVersion": 2,
        "readerFeatures": None,
        "writerFeatures": None,
    }
    protocol = pa.array(values, type=protocol_field.type)
    _write_checkpoint_replacement(
        checkpoint,
        table.set_column(protocol_index, protocol_field, protocol),
    )


def _require_legacy_partition_values_parsed(checkpoint: Path) -> None:
    table = pq.read_table(checkpoint)
    add_index = table.schema.get_field_index("add")
    add = table.column(add_index).combine_chunks()
    parsed_index = add.type.get_field_index("partitionValues_parsed")
    assert parsed_index >= 0

    fields = list(add.type)
    parsed_field = fields[parsed_index]
    fields[parsed_index] = pa.field(
        parsed_field.name,
        parsed_field.type,
        nullable=False,
        metadata=parsed_field.metadata,
    )
    columns = [add.field(index) for index in range(len(add.type))]
    parsed = columns[parsed_index]
    columns[parsed_index] = pa.array(
        [{} if value is None else value for value in parsed.to_pylist()],
        type=parsed.type,
    )
    replacement_add = pa.StructArray.from_arrays(columns, fields=fields, mask=pc.is_null(add))

    table_columns = [table.column(index) for index in range(table.num_columns)]
    table_columns[add_index] = pa.chunked_array([replacement_add])
    table_fields = list(table.schema)
    table_fields[add_index] = pa.field("add", replacement_add.type, nullable=True)
    _write_checkpoint_replacement(
        checkpoint,
        pa.Table.from_arrays(
            table_columns,
            schema=pa.schema(table_fields, metadata=table.schema.metadata),
        ),
    )
    assert not pq.read_schema(checkpoint).field("add").type.field("partitionValues_parsed").nullable


def _write_partitioned_history_through_json_commit(spark, table_path: Path) -> None:
    initial = spark.createDataFrame(
        [
            Row(id=1, category="A", value=10),
            Row(id=2, category="B", value=20),
        ]
    )
    (
        initial.write.format("delta")
        .mode("overwrite")
        .option("delta.checkpointInterval", "2")
        .option("delta.checkpoint.writeStatsAsStruct", "true")
        .partitionBy("category")
        .save(str(table_path))
    )

    for row in [
        Row(id=3, category="A", value=30),
        Row(id=4, category="B", value=40),
        Row(id=5, category="C", value=50),
    ]:
        spark.createDataFrame([row]).write.format("delta").mode("append").save(str(table_path))

    _checkpoint_file(table_path, 2)
    assert (table_path / "_delta_log" / "00000000000000000003.json").is_file()


def _assert_struct_tree_nullable(field: pa.Field, path: str) -> None:
    assert field.nullable, f"checkpoint field {path} must be nullable"
    if pa.types.is_struct(field.type):
        for child in field.type:
            _assert_struct_tree_nullable(child, f"{path}.{child.name}")


def _write_checkpoint_with_compacted_tail(
    table_path: Path, tail: str, *, ict_enablement_version: int | None = None
) -> int:
    log_path = table_path / "_delta_log"
    log_path.mkdir(parents=True)
    latest = {"checkpoint-only": 0, "compaction-only": 2}.get(tail, 3)
    names = ["old", "first", "middle", "new"]
    schema = StructType([StructField("id", LongType()), StructField("value", StringType())])
    protocol = {"minReaderVersion": 1, "minWriterVersion": 2}
    metadata = {
        "id": "checkpoint-compacted-tail",
        "format": {"provider": "parquet", "options": {}},
        "schemaString": schema.json(),
        "partitionColumns": [],
        "configuration": {},
        "createdTime": 0,
    }
    base_time = 1_700_000_000
    ict_protocol = {"minReaderVersion": 1, "minWriterVersion": 7, "writerFeatures": ["inCommitTimestamp"]}
    ict_configuration = {"delta.enableInCommitTimestamps": "true"}
    if ict_enablement_version is not None and ict_enablement_version > 0:
        ict_configuration.update(
            {
                "delta.inCommitTimestampEnablementVersion": str(ict_enablement_version),
                "delta.inCommitTimestampEnablementTimestamp": str((base_time + 10 * ict_enablement_version) * 1000),
            }
        )
    ict_metadata = {**metadata, "configuration": ict_configuration}
    if ict_enablement_version == 0:
        protocol, metadata = ict_protocol, ict_metadata
    commits = []
    for version in range(latest + 1):
        file = table_path / f"{names[version]}.parquet"
        pq.write_table(pa.table({"id": [version], "value": [names[version]]}), file)
        actions = (
            [{"protocol": protocol}, {"metaData": metadata}]
            if version == 0
            else [{"remove": {"path": f"{names[version - 1]}.parquet", "dataChange": True}}]
        )
        uses_ict = ict_enablement_version is not None and version >= ict_enablement_version
        if uses_ict:
            actions.insert(0, {"commitInfo": {"inCommitTimestamp": (base_time + 10 * version) * 1000}})
            if version == ict_enablement_version and version > 0:
                actions.extend([{"protocol": ict_protocol}, {"metaData": ict_metadata}])
        actions.append(
            {
                "add": {
                    "path": file.name,
                    "partitionValues": {},
                    "size": file.stat().st_size,
                    "modificationTime": 0,
                    "dataChange": True,
                    "stats": json.dumps({"numRecords": 1}),
                }
            }
        )
        commits.append(actions)
        commit_path = log_path / f"{version:020d}.json"
        commit_path.write_text("".join(json.dumps(action) + "\n" for action in actions), encoding="utf-8")
        # ICT, ordinary commit mtime, and compaction mtime are deliberately distinct.
        timestamp = base_time + 10 * version + (200 if uses_ict else 0)
        os.utime(commit_path, (timestamp, timestamp))

    string_map = pa.map_(pa.string(), pa.string())
    checkpoint_schema = pa.schema(
        [
            (
                "protocol",
                pa.struct(
                    [
                        ("minReaderVersion", pa.int32()),
                        ("minWriterVersion", pa.int32()),
                        ("writerFeatures", pa.list_(pa.string())),
                    ]
                ),
            ),
            (
                "metaData",
                pa.struct(
                    [
                        ("id", pa.string()),
                        ("format", pa.struct([("provider", pa.string()), ("options", string_map)])),
                        ("schemaString", pa.string()),
                        ("partitionColumns", pa.list_(pa.string())),
                        ("configuration", string_map),
                        ("createdTime", pa.int64()),
                    ]
                ),
            ),
            (
                "add",
                pa.struct(
                    [
                        ("path", pa.string()),
                        ("partitionValues", string_map),
                        ("size", pa.int64()),
                        ("modificationTime", pa.int64()),
                        ("dataChange", pa.bool_()),
                        ("stats", pa.string()),
                    ]
                ),
            ),
        ]
    )
    pq.write_table(
        pa.Table.from_pylist([action for action in commits[0] if "commitInfo" not in action], schema=checkpoint_schema),
        log_path / "00000000000000000000.checkpoint.parquet",
    )
    (log_path / "_last_checkpoint").write_text(json.dumps({"version": 0, "size": 3}), encoding="utf-8")
    if "compaction" in tail:
        start, end = (2, 3) if tail == "commit-then-compaction" else (1, 2)
        # Reconcile the covered commits, retaining tombstones but only the final add.
        covered_actions = [action for version in range(start, end + 1) for action in commits[version]]
        compacted = [action for action in covered_actions if "remove" in action]
        for key in ["protocol", "metaData"]:
            last_action = next((action for action in reversed(covered_actions) if key in action), None)
            if last_action is not None:
                compacted.append(last_action)
        compacted.append(commits[end][-1])
        compaction_path = log_path / f"{start:020d}.{end:020d}.compacted.json"
        compaction_path.write_text("".join(json.dumps(action) + "\n" for action in compacted), encoding="utf-8")
        os.utime(compaction_path, (base_time + 100, base_time + 100))
    return latest


# SPDX-SnippetBegin
# SPDX-License-Identifier: Apache-2.0
# SPDX-SnippetAttributionText: Credit: https://github.com/delta-io/delta/blob/88c008d55b38fb8f49a9a80982004cb5b06a2b59/spark/src/test/scala/org/apache/spark/sql/delta/DeltaLogMinorCompactionSuite.scala
@pytest.mark.parametrize("metadata_as_data", ["false", "true"])
@pytest.mark.parametrize(
    "tail",
    ["compaction-then-commit", "commit-then-compaction", "checkpoint-only", "commit-only", "compaction-only"],
)
def test_checkpoint_replays_compacted_and_ordinary_tail(spark, tmp_path: Path, tail: str, metadata_as_data: str):
    # Compacted deltas at either end after a checkpoint.
    latest = _write_checkpoint_with_compacted_tail(tmp_path, tail)
    names = ["old", "first", "middle", "new"]
    # Retained JSON supports reads inside a compaction; obsolete data files expose skipped removes.
    for version in [*range(latest + 1), None]:
        reader = spark.read.format("delta").option("metadataAsDataRead", metadata_as_data)
        if version is not None:
            reader = reader.option("versionAsOf", version)
        expected_version = latest if version is None else version
        assert reader.load(str(tmp_path)).orderBy("id").collect() == [
            Row(id=expected_version, value=names[expected_version])
        ], f"tail={tail}, version={version}, metadataAsDataRead={metadata_as_data}"


# SPDX-SnippetEnd


# SPDX-SnippetBegin
# SPDX-License-Identifier: Apache-2.0
# SPDX-SnippetAttributionText: Credit: https://github.com/delta-io/delta/blob/88c008d55b38fb8f49a9a80982004cb5b06a2b59/spark/src/test/scala/org/apache/spark/sql/delta/DeltaTimeTravelSuite.scala
# SPDX-SnippetAttributionText: Credit: https://github.com/delta-io/delta/blob/88c008d55b38fb8f49a9a80982004cb5b06a2b59/spark/src/test/scala/org/apache/spark/sql/delta/InCommitTimestampSuite.scala
@pytest.mark.parametrize("metadata_as_data", ["false", "true"])
@pytest.mark.parametrize("tail", ["compaction-then-commit", "commit-then-compaction"])
@pytest.mark.parametrize(
    "ict_enablement_version",
    [pytest.param(None, id="mtime"), pytest.param(0, id="ict"), pytest.param(2, id="ict-transition")],
)
def test_checkpoint_compacted_tail_uses_original_commit_timestamps(
    spark, tmp_path: Path, tail: str, metadata_as_data: str, ict_enablement_version: int | None
):
    # Exact and between-commit timestamps use ICT rather than mtime, including the enablement boundary.
    _write_checkpoint_with_compacted_tail(tmp_path, tail, ict_enablement_version=ict_enablement_version)
    names = ["old", "first", "middle", "new"]
    for after_latest in [False, True]:
        if after_latest:
            latest = spark.read.format("delta").option("metadataAsDataRead", metadata_as_data).load(str(tmp_path))
            assert latest.collect() == [Row(id=3, value="new")]
        # Timestamp reads precede any explicit latest/version read of this table.
        for offset in [15, 10, 20, 25, 30]:
            timestamp = datetime.fromtimestamp(1_700_000_000 + offset, tz=timezone.utc).isoformat()
            expected_version = offset // 10
            reader = spark.read.format("delta").option("metadataAsDataRead", metadata_as_data)
            assert reader.option("timestampAsOf", timestamp).load(str(tmp_path)).collect() == [
                Row(id=expected_version, value=names[expected_version])
            ], f"tail={tail}, timestamp={timestamp}, after_latest={after_latest}"


# SPDX-SnippetEnd


@pytest.mark.parametrize("metadata_as_data", ["false", "true"])
@pytest.mark.parametrize("tail", ["compaction-then-commit", "commit-then-compaction"])
def test_checkpoint_compacted_tail_version_reads_do_not_require_original_commits(
    spark, tmp_path: Path, tail: str, metadata_as_data: str
):
    _write_checkpoint_with_compacted_tail(tmp_path, tail)
    start, end = (1, 2) if tail == "compaction-then-commit" else (2, 3)
    for version in range(start, end + 1):
        (tmp_path / "_delta_log" / f"{version:020d}.json").unlink()
    names = ["old", "first", "middle", "new"]
    for version in [end, 3, None]:
        reader = spark.read.format("delta").option("metadataAsDataRead", metadata_as_data)
        if version is not None:
            reader = reader.option("versionAsOf", version)
        expected_version = 3 if version is None else version
        assert reader.load(str(tmp_path)).collect() == [Row(id=expected_version, value=names[expected_version])]


@pytest.mark.parametrize("metadata_as_data", ["false", "true"])
def test_time_travel_before_latest_checkpoint(spark, tmp_path: Path, metadata_as_data: str):
    spark.range(0).write.format("delta").option("delta.checkpointInterval", "10").save(str(tmp_path))
    for value in range(21):
        spark.range(value, value + 1).write.format("delta").mode("append").save(str(tmp_path))
    hint = json.loads((tmp_path / "_delta_log" / "_last_checkpoint").read_text())
    checkpoint_version = 20
    assert hint["version"] == checkpoint_version
    _checkpoint_file(tmp_path, checkpoint_version)

    # Read an early version first, then every boundary including checkpoints and latest.
    early_version = 3
    for version in [early_version, *[v for v in range(22) if v != early_version]]:
        rows = (
            spark.read.format("delta")
            .option("metadataAsDataRead", metadata_as_data)
            .option("versionAsOf", version)
            .load(str(tmp_path))
            .orderBy("id")
            .collect()
        )
        assert rows == [Row(id=value) for value in range(version)], f"version={version}"


@pytest.mark.parametrize("metadata_as_data", ["false", "true"])
@pytest.mark.parametrize(
    "hint", [None, "malformed", 0, 2, 20, -1], ids=["absent", "malformed", "stale", "missing", "future", "negative"]
)
def test_checkpoint_hint_is_only_a_listing_hint(spark, tmp_path: Path, metadata_as_data: str, hint):
    _write_checkpoint_with_compacted_tail(tmp_path, "commit-only")
    log_path = tmp_path / "_delta_log"
    # A usable older checkpoint must still work after its original JSON has been pruned.
    (log_path / "00000000000000000000.json").unlink()
    hint_path = log_path / "_last_checkpoint"
    if hint is None:
        hint_path.unlink()
    else:
        hint_path.write_text("{" if hint == "malformed" else json.dumps({"version": hint, "size": 3}))
    rows = (
        spark.read.format("delta")
        .option("metadataAsDataRead", metadata_as_data)
        .option("versionAsOf", 3)
        .load(str(tmp_path))
        .collect()
    )
    assert rows == [Row(id=3, value="new")]


@pytest.mark.parametrize("metadata_as_data", ["false", "true"])
@pytest.mark.parametrize("exact_checksum", [False, True], ids=["replay-header", "checksum-header"])
@pytest.mark.parametrize("missing_version", [0, 2, 3], ids=["prefix", "interior", "tail"])
def test_time_travel_rejects_uncovered_commits(
    spark, tmp_path: Path, metadata_as_data: str, missing_version: int, *, exact_checksum: bool
):
    _write_checkpoint_with_compacted_tail(tmp_path, "commit-only")
    log_path = tmp_path / "_delta_log"
    if exact_checksum:
        actions = [json.loads(line) for line in (log_path / "00000000000000000000.json").read_text().splitlines()]
        checksum = {
            "tableSizeBytes": 0,
            "numFiles": 1,
            "numMetadata": 1,
            "numProtocol": 1,
            "metadata": next(action["metaData"] for action in actions if "metaData" in action),
            "protocol": next(action["protocol"] for action in actions if "protocol" in action),
        }
        (log_path / "00000000000000000003.crc").write_text(json.dumps(checksum))
    # Keep a later commit so a missing tail is a replay gap, not a nonexistent target version.
    (log_path / "00000000000000000004.json").write_bytes((log_path / "00000000000000000003.json").read_bytes())
    if missing_version == 0:
        _checkpoint_file(tmp_path, 0).unlink()
    (log_path / f"{missing_version:020d}.json").unlink()
    with pytest.raises(Exception, match="Missing commit file"):
        (
            spark.read.format("delta")
            .option("metadataAsDataRead", metadata_as_data)
            .option("versionAsOf", 3)
            .load(str(tmp_path))
            .collect()
        )


@pytest.mark.parametrize("metadata_as_data", ["false", "true"])
def test_future_ending_compaction_cannot_cover_historical_gap(spark, tmp_path: Path, metadata_as_data: str):
    _write_checkpoint_with_compacted_tail(tmp_path, "compaction-then-commit")
    (tmp_path / "_delta_log" / "00000000000000000001.json").unlink()
    reader = spark.read.format("delta").option("metadataAsDataRead", metadata_as_data)
    # The selected compaction covers the missing JSON at its endpoint, but not inside its range.
    assert reader.option("versionAsOf", 2).load(str(tmp_path)).collect() == [Row(id=2, value="middle")]
    with pytest.raises(Exception, match="Missing commit file"):
        reader.option("versionAsOf", 1).load(str(tmp_path)).collect()


def test_delta_write_to_table_properties_materialize_metadata(spark, tmp_path: Path):
    """Test that .writeTo().tableProperty() materializes Delta table properties on first commit.

    This exercises the DataFrame API code path (.writeTo + .tableProperty), which is distinct
    from the SQL DDL path (TBLPROPERTIES) covered by checkpoint_properties.feature.
    """
    base = tmp_path / "delta_write_to_checkpoint"
    table_name = "delta_write_to_checkpoint"

    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    try:
        spark.createDataFrame([Row(id=1), Row(id=2)]).writeTo(table_name).using("delta").option(
            "path",
            str(base),
        ).tableProperty("delta.checkpointInterval", "3").create()

        actual = spark.sql(f"SELECT * FROM {table_name} ORDER BY id").collect()  # noqa: S608
        assert [row.id for row in actual] == [1, 2]

        metadata = _read_first_commit_metadata(base)
        assert metadata.get("configuration", {}).get("delta.checkpointInterval") == "3"
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_delta_write_option_routes_table_property_to_metadata(spark, tmp_path: Path):
    """Test that Delta table properties can be passed through DataFrame write options.

    This covers the path-based DataFrame API (`.write.option(...).save(...)`), where Delta table
    properties arrive mixed in with transient write options and must be routed into the first
    `metaData.configuration` action for a new table.
    """
    base = tmp_path / "delta_write_option_checkpoint"

    df = spark.createDataFrame([Row(id=1), Row(id=2)])
    (df.write.format("delta").mode("overwrite").option("delta.checkpointInterval", "3").save(str(base)))

    actual = spark.read.format("delta").load(str(base)).orderBy("id").collect()
    assert [row.id for row in actual] == [1, 2]

    metadata = _read_first_commit_metadata(base)
    assert metadata.get("configuration", {}).get("delta.checkpointInterval") == "3"


def test_partitioned_overwrite_after_checkpoint_and_json_commit(spark, tmp_path: Path):
    table_path = tmp_path / "delta_checkpoint_partitioned_overwrite"

    def overwrite(version: int) -> None:
        row = Row(id=version, category=f"category-{version % 2}", value=version * 10)
        writer = spark.createDataFrame([row]).write.format("delta").mode("overwrite").partitionBy("category")
        if version == 0:
            writer = writer.option("delta.checkpointInterval", "2").option(
                "delta.checkpoint.writeStatsAsStruct", "true"
            )
        writer.save(str(table_path))

    for version in range(4):
        overwrite(version)

    _checkpoint_file(table_path, 2)
    assert (table_path / "_delta_log" / "00000000000000000003.json").is_file()

    overwrite(4)

    rows = spark.read.format("delta").load(str(table_path)).select("id", "category", "value").collect()
    assert rows == [Row(id=4, category="category-0", value=40)]


@pytest.mark.parametrize("mutation", ["replace_where", "delete"])
def test_partitioned_mutation_after_checkpoint_and_json_commit(spark, tmp_path: Path, mutation: str):
    table_path = tmp_path / f"delta_checkpoint_{mutation}"
    table_name = f"delta_checkpoint_{mutation}"
    spark.sql(f"DROP TABLE IF EXISTS {table_name}").collect()

    try:
        _write_partitioned_history_through_json_commit(spark, table_path)

        if mutation == "replace_where":
            replacement = spark.createDataFrame([Row(id=10, category="A", value=100)])
            (
                replacement.write.format("delta")
                .mode("overwrite")
                .option("replaceWhere", "category = 'A'")
                .save(str(table_path))
            )
            expected_ids = [2, 4, 5, 10]
        else:
            location = escape_sql_string_literal(str(table_path))
            spark.sql(f"CREATE TABLE {table_name} USING DELTA LOCATION '{location}'").collect()
            spark.sql(f"DELETE FROM {table_name} WHERE category = 'A'")  # noqa: S608
            expected_ids = [2, 4, 5]

        actual_ids = [row.id for row in spark.read.format("delta").load(str(table_path)).orderBy("id").collect()]
        assert actual_ids == expected_ids
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}").collect()


def test_checkpoint_parsed_fields_are_recursively_nullable(spark, tmp_path: Path):
    table_path = tmp_path / "delta_checkpoint_nullable_parsed_fields"
    table_schema = StructType(
        [
            StructField("id", LongType(), nullable=False),
            StructField("category", StringType(), nullable=False),
            StructField("value", LongType(), nullable=False),
        ]
    )

    for version in range(3):
        frame = spark.createDataFrame(
            [(version, f"category-{version % 2}", version * 10)],
            schema=table_schema,
        )
        writer = frame.write.format("delta").mode("overwrite" if version == 0 else "append")
        if version == 0:
            writer = (
                writer.option("delta.checkpointInterval", "2")
                .option("delta.checkpoint.writeStatsAsStruct", "true")
                .partitionBy("category")
            )
        writer.save(str(table_path))

    checkpoint = pq.read_table(_checkpoint_file(table_path, 2))
    add_field = checkpoint.schema.field("add")
    stats_parsed = add_field.type.field("stats_parsed")
    partition_values_parsed = add_field.type.field("partitionValues_parsed")

    _assert_struct_tree_nullable(stats_parsed, "add.stats_parsed")
    _assert_struct_tree_nullable(partition_values_parsed, "add.partitionValues_parsed")

    add_array = checkpoint.column("add").combine_chunks()
    partition_values_array = add_array.field(add_array.type.get_field_index("partitionValues_parsed"))
    assert add_array.null_count > 0
    assert partition_values_array.null_count >= add_array.null_count


def test_legacy_nonnullable_parsed_checkpoint_replays_json_tail(spark, tmp_path: Path):
    table_path = tmp_path / "delta_checkpoint_legacy_nonnullable_parsed"
    _write_partitioned_history_through_json_commit(spark, table_path)

    _require_legacy_partition_values_parsed(_checkpoint_file(table_path, 2))

    replayed_ids = [
        row.id
        for row in (
            spark.read.format("delta")
            .option("metadataAsDataRead", "true")
            .load(str(table_path))
            .orderBy("id")
            .collect()
        )
    ]
    assert replayed_ids == [1, 2, 3, 4, 5]

    replacement = spark.createDataFrame([Row(id=10, category="A", value=100)])
    (replacement.write.format("delta").mode("overwrite").option("replaceWhere", "category = 'A'").save(str(table_path)))
    actual_ids = [row.id for row in spark.read.format("delta").load(str(table_path)).orderBy("id").collect()]
    assert actual_ids == [2, 4, 5, 10]


def test_v2_sparse_legacy_sidecar_replays_json_tail(spark, tmp_path: Path):
    table_path = tmp_path / "delta_v2_sparse_legacy_sidecar"
    table_name = "delta_v2_sparse_legacy_sidecar"
    location = escape_sql_string_literal(str(table_path))
    spark.sql(f"DROP TABLE IF EXISTS {table_name}").collect()

    try:
        spark.sql(
            f"""
            CREATE TABLE {table_name} (id BIGINT, category STRING)
            USING DELTA
            PARTITIONED BY (category)
            LOCATION '{location}'
            OPTIONS (metadataAsDataRead 'true')
            TBLPROPERTIES (
              'delta.checkpointInterval' = '2',
              'delta.checkpointPolicy' = 'v2',
              'delta.checkpoint.writeStatsAsStruct' = 'true'
            )
            """
        ).collect()
        spark.sql(f"INSERT INTO {table_name} VALUES (1, 'A'), (2, 'B')")  # noqa: S608
        spark.sql(f"INSERT INTO {table_name} VALUES (3, 'A')")  # noqa: S608
        spark.sql(f"INSERT INTO {table_name} VALUES (4, 'C')")  # noqa: S608
        assert (table_path / "_delta_log" / "00000000000000000003.json").is_file()

        spark.sql(f"DROP TABLE {table_name}").collect()
        sidecar = _v2_checkpoint_sidecar(table_path, 2)
        _require_legacy_partition_values_parsed(sidecar)
        _drop_null_checkpoint_add_field(sidecar, "deletionVector")

        spark.sql(
            f"""
            CREATE TABLE {table_name}
            USING DELTA
            LOCATION '{location}'
            OPTIONS (metadataAsDataRead 'true')
            """
        ).collect()
        actual_ids = [row.id for row in spark.sql(f"SELECT id FROM {table_name} ORDER BY id").collect()]  # noqa: S608
        assert actual_ids == [1, 2, 3, 4]

        spark.sql(f"DELETE FROM {table_name} WHERE category = 'A'")  # noqa: S608
        remaining_ids = [
            row.id
            for row in spark.sql(f"SELECT id FROM {table_name} ORDER BY id").collect()  # noqa: S608
        ]
        assert remaining_ids == [2, 4]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}").collect()


def test_metadata_as_data_ignores_extra_protocol_in_sidecar(spark, tmp_path: Path):
    table_path = tmp_path / "delta_v2_sidecar_extra_protocol"
    table_name = "delta_v2_sidecar_extra_protocol"
    location = escape_sql_string_literal(str(table_path))
    spark.sql(f"DROP TABLE IF EXISTS {table_name}").collect()

    try:
        spark.sql(
            f"""
            CREATE TABLE {table_name} (id BIGINT)
            USING DELTA
            LOCATION '{location}'
            TBLPROPERTIES (
              'delta.checkpointInterval' = '1',
              'delta.checkpointPolicy' = 'v2'
            )
            """
        ).collect()
        spark.sql(f"INSERT INTO {table_name} VALUES (1)")  # noqa: S608
        spark.sql(f"DROP TABLE {table_name}").collect()

        sidecar = _v2_checkpoint_sidecar(table_path, 1)
        _add_protocol_to_first_file_action(sidecar)

        rows = spark.read.format("delta").option("metadataAsDataRead", "true").load(str(table_path)).collect()
        assert [row.id for row in rows] == [1]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}").collect()


@pytest.mark.parametrize("omitted_action", ["add", "remove"])
def test_sparse_checkpoint_action_schema_replays_json_tail(
    spark,
    tmp_path: Path,
    omitted_action: str,
):
    table_path = tmp_path / f"delta_checkpoint_missing_{omitted_action}"
    table_name = f"delta_checkpoint_missing_{omitted_action}"
    location = escape_sql_string_literal(str(table_path))
    spark.sql(f"DROP TABLE IF EXISTS {table_name}").collect()

    try:
        spark.sql(
            f"""
            CREATE TABLE {table_name} (id BIGINT, category STRING)
            USING DELTA
            PARTITIONED BY (category)
            LOCATION '{location}'
            TBLPROPERTIES ('delta.checkpointInterval' = '2')
            """
        ).collect()
        if omitted_action == "add":
            spark.sql(f"INSERT INTO {table_name} VALUES (1, 'A'), (2, 'B')")  # noqa: S608
            spark.sql(f"DELETE FROM {table_name} WHERE TRUE")  # noqa: S608
            spark.sql(f"INSERT INTO {table_name} VALUES (3, 'C')")  # noqa: S608
            expected_ids = [3]
        else:
            spark.sql(f"INSERT INTO {table_name} VALUES (1, 'A')")  # noqa: S608
            spark.sql(f"INSERT INTO {table_name} VALUES (2, 'B'), (3, 'C')")  # noqa: S608
            spark.sql(f"DELETE FROM {table_name} WHERE id = 1")  # noqa: S608
            expected_ids = [2, 3]
        spark.sql(f"DROP TABLE {table_name}").collect()

        _drop_null_checkpoint_action(_checkpoint_file(table_path, 2), omitted_action)

        driver_ids = [row.id for row in spark.read.format("delta").load(str(table_path)).orderBy("id").collect()]
        metadata_ids = [
            row.id
            for row in (
                spark.read.format("delta")
                .option("metadataAsDataRead", "true")
                .load(str(table_path))
                .orderBy("id")
                .collect()
            )
        ]
        assert driver_ids == expected_ids
        assert metadata_ids == expected_ids
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}").collect()


@pytest.mark.parametrize("write_stats_as_struct", ["false", "true"])
def test_checkpoint_without_json_stats_supports_filter_and_delete(
    spark,
    tmp_path: Path,
    write_stats_as_struct: str,
):
    suffix = write_stats_as_struct
    table_path = tmp_path / f"delta_checkpoint_without_json_stats_{suffix}"
    table_name = f"delta_checkpoint_without_json_stats_{suffix}"
    location = escape_sql_string_literal(str(table_path))
    spark.sql(f"DROP TABLE IF EXISTS {table_name}").collect()

    try:
        spark.sql(
            f"""
            CREATE TABLE {table_name} (id BIGINT, category STRING, value BIGINT)
            USING DELTA
            PARTITIONED BY (category)
            LOCATION '{location}'
            TBLPROPERTIES (
              'delta.checkpointInterval' = '2',
              'delta.checkpoint.writeStatsAsJson' = 'false',
              'delta.checkpoint.writeStatsAsStruct' = '{suffix}'
            )
            """
        ).collect()
        spark.sql(f"INSERT INTO {table_name} VALUES (1, 'A', 10)")  # noqa: S608
        spark.sql(f"INSERT INTO {table_name} VALUES (2, 'B', 20)")  # noqa: S608
        checkpoint = _checkpoint_file(table_path, 2)
        add_fields = {field.name for field in pq.read_schema(checkpoint).field("add").type}
        assert "stats" not in add_fields
        assert ("stats_parsed" in add_fields) is (write_stats_as_struct == "true")
        spark.sql(f"INSERT INTO {table_name} VALUES (3, 'C', 30)")  # noqa: S608
        spark.sql(f"DROP TABLE {table_name}").collect()

        filtered_ids = [
            row.id
            for row in (
                spark.read.format("delta")
                .option("metadataAsDataRead", "true")
                .load(str(table_path))
                .where("value >= 20")
                .orderBy("id")
                .collect()
            )
        ]
        assert filtered_ids == [2, 3]

        spark.sql(f"CREATE TABLE {table_name} USING DELTA LOCATION '{location}'").collect()
        spark.sql(f"DELETE FROM {table_name} WHERE value = 20")  # noqa: S608
        remaining_ids = [row.id for row in spark.table(table_name).orderBy("id").collect()]
        assert remaining_ids == [1, 3]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}").collect()


def test_deletion_vector_transition_after_checkpoint_preserves_json_field(
    spark,
    tmp_path: Path,
):
    table_path = tmp_path / "delta_checkpoint_deletion_vector_transition"
    table_name = "delta_checkpoint_deletion_vector_transition"
    location = escape_sql_string_literal(str(table_path))
    spark.sql(f"DROP TABLE IF EXISTS {table_name}").collect()

    try:
        spark.sql(
            f"""
            CREATE TABLE {table_name} (id BIGINT, value STRING)
            USING DELTA
            LOCATION '{location}'
            TBLPROPERTIES ('delta.checkpointInterval' = '2')
            """
        ).collect()
        spark.sql(f"INSERT INTO {table_name} VALUES (1, 'A'), (2, 'B'), (3, 'C')")  # noqa: S608
        spark.sql(f"INSERT INTO {table_name} VALUES (4, 'D')")  # noqa: S608
        checkpoint = _checkpoint_file(table_path, 2)
        _drop_null_checkpoint_add_field(checkpoint, "deletionVector")

        spark.sql(
            f"ALTER TABLE {table_name} SET TBLPROPERTIES "
            "('delta.enableDeletionVectors' = 'true', 'delta.checkpointInterval' = '10')"
        ).collect()
        spark.sql(f"DELETE FROM {table_name} WHERE id = 2")  # noqa: S608

        delete_commit = table_path / "_delta_log" / "00000000000000000004.json"
        actions = [json.loads(line) for line in delete_commit.read_text(encoding="utf-8").splitlines()]
        assert any(action.get("add", {}).get("deletionVector") for action in actions)

        driver_ids = [row.id for row in spark.table(table_name).orderBy("id").collect()]
        metadata_ids = [
            row.id
            for row in (
                spark.read.format("delta")
                .option("metadataAsDataRead", "true")
                .load(str(table_path))
                .orderBy("id")
                .collect()
            )
        ]
        assert driver_ids == [1, 3, 4]
        assert metadata_ids == [1, 3, 4]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}").collect()


def _write_commit(path, version, actions):
    (path / "_delta_log" / f"{version:020d}.json").write_text(
        "".join(json.dumps(action) + "\n" for action in actions), encoding="utf-8"
    )


def _reopen_both(spark, delta_jvm_spark, path, destination, expected):
    # A new path prevents either engine from serving an already cached pre-cleanup snapshot.
    shutil.copytree(path, destination)
    for session in [spark, delta_jvm_spark]:
        with classic_spark_mode() if session is delta_jvm_spark else nullcontext():
            assert session.read.format("delta").load(str(destination)).orderBy("id").collect() == expected


# SPDX-SnippetBegin
# SPDX-License-Identifier: Apache-2.0
# SPDX-SnippetComment: Credit: https://github.com/delta-io/delta/blob/v4.4.1/spark/src/test/scala/org/apache/spark/sql/delta/DeltaRetentionSuite.scala#L305-L408
@pytest.mark.integration
@pytest.mark.parametrize(
    ("action_kind", "property_name"),
    [("remove", "deletedFileRetentionDuration"), ("txn", "setTransactionRetentionDuration"), ("txn", None)],
)
def test_checkpoint_retention_filters_expired_actions(spark, delta_jvm_spark, tmp_path, action_kind, property_name):
    path = tmp_path / "retention"
    writer = spark.range(1).coalesce(1).write.format("delta").option("delta.checkpointInterval", "4")
    if property_name:
        writer = writer.option(f"delta.{property_name}", "interval 1 day")
    writer.save(str(path))
    spark.range(1, 2).coalesce(1).write.format("delta").mode("append").save(str(path))
    files = _active_files(path)
    expected_file_count = 2
    assert len(files) == expected_file_count
    now = int(time.time() * 1000)
    if action_kind == "remove":
        actions = [
            {"remove": {"path": file.path, "deletionTimestamp": timestamp, "dataChange": True}}
            for file, timestamp in zip(files, [0, now], strict=True)
        ]
        expected_actions = [{"path": files[1].path, "deletionTimestamp": now}]
        expected_rows = [Row(id=2), Row(id=3)]
    else:
        actions = [
            {"txn": {"appId": app, "version": 1, "lastUpdated": timestamp}}
            for app, timestamp in [("ancient", 0), ("two-days-old", now - 2 * 86_400_000), ("live", now)]
        ]
        actions.append({"txn": {"appId": "undated", "version": 1}})
        expected_actions = [
            action["txn"] for action in actions if not property_name or action["txn"]["appId"] == "live"
        ]
        expected_rows = [Row(id=i) for i in range(4)]
    _write_commit(path, 2, actions)
    for value in [2, 3]:
        spark.range(value, value + 1).coalesce(1).write.format("delta").mode("append").save(str(path))
    checkpoint = pq.read_table(_checkpoint_file(path, 4))
    actual = [row for row in checkpoint.column(action_kind).to_pylist() if row is not None]
    if action_kind == "txn":
        actual.sort(key=lambda txn: txn["appId"])
        expected_actions.sort(key=lambda txn: txn["appId"])
    # Checkpoint replay may normalize dataChange; retention depends on identity and time.
    assert [
        {key: value for key, value in row.items() if value is not None and key != "dataChange"} for row in actual
    ] == expected_actions
    # Force reopen through checkpoint, not the original action JSON.
    for version in range(4):
        for suffix in ["json", "crc"]:
            (path / "_delta_log" / f"{version:020d}.{suffix}").unlink(missing_ok=True)
    _reopen_both(spark, delta_jvm_spark, path, tmp_path / "reopened", expected_rows)


# SPDX-SnippetEnd


def _age_logs(path, through):
    for file in (path / "_delta_log").iterdir():
        if file.name[:20].isdigit() and int(file.name[:20]) <= through:
            os.utime(file, (1_600_000_000, 1_600_000_000))


# SPDX-SnippetBegin
# SPDX-License-Identifier: Apache-2.0
# SPDX-SnippetComment: Credit: https://github.com/delta-io/delta/blob/v4.4.1/spark/src/test/scala/org/apache/spark/sql/delta/DeltaRetentionSuite.scala#L606-L826
@pytest.mark.integration
@pytest.mark.parametrize("incomplete", [False, True], ids=["live-version-base", "incomplete-base"])
def test_cleanup_preserves_history_needed_by_live_versions(spark, delta_jvm_spark, tmp_path, incomplete):
    path = tmp_path / "cleanup"
    spark.range(0).write.format("delta").option("delta.checkpointInterval", "2").option(
        "delta.logRetentionDuration", "interval 1 day"
    ).option("delta.deletedFileRetentionDuration", "interval 1 day").save(str(path))
    for value in range(1, 4):
        spark.range(value, value + 1).write.format("delta").mode("append").save(str(path))
    checkpoint = _checkpoint_file(path, 2)
    if incomplete:
        # One of two declared parts is absent; the surviving part is not a usable checkpoint.
        checkpoint.rename(checkpoint.with_name("00000000000000000002.checkpoint.0000000001.0000000002.parquet"))
        (path / "_delta_log" / "_last_checkpoint").write_text(json.dumps({"version": 2, "size": 4, "parts": 2}))
    _age_logs(path, 2)
    spark.range(4, 5).write.format("delta").mode("append").save(str(path))
    assert set(_commits(path)) == (set(range(5)) if incomplete else {2, 3, 4})
    if not incomplete:
        assert checkpoint.is_file()
    _checkpoint_file(path, 4)
    _reopen_both(spark, delta_jvm_spark, path, tmp_path / "reopened", [Row(id=i) for i in range(1, 5)])
    historical_reader = delta_jvm_spark.newSession()
    historical_reader.conf.set(
        "spark.databricks.delta.vacuum.enforceTimeTravelWithinDeletedFileRetentionDuration", "false"
    )
    for version in range(0 if incomplete else 2, 5):
        for session in [spark, historical_reader]:
            with classic_spark_mode() if session is historical_reader else nullcontext():
                assert session.read.format("delta").option("versionAsOf", version).load(
                    str(tmp_path / "reopened")
                ).orderBy("id").collect() == [Row(id=i) for i in range(1, version + 1)]


# SPDX-SnippetEnd


# SPDX-SnippetBegin
# SPDX-License-Identifier: Apache-2.0
# SPDX-SnippetComment: Credit: https://github.com/delta-io/delta/blob/v4.4.1/spark/src/test/scala/org/apache/spark/sql/delta/DeltaRetentionSuite.scala#L421-L537
@pytest.mark.integration
def test_v2_cleanup_retains_live_sidecars_and_removes_expired_orphans(spark, delta_jvm_spark, tmp_path):
    path = tmp_path / "sidecars"
    spark.range(0).write.format("delta").option("delta.checkpointInterval", "1").option(
        "delta.checkpointPolicy", "v2"
    ).option("delta.logRetentionDuration", "interval 1 day").option(
        "delta.deletedFileRetentionDuration", "interval 1 day"
    ).save(str(path))
    for value in range(1, 4):
        spark.range(value, value + 1).write.format("delta").mode("append").save(str(path))
    sidecars = {version: _v2_checkpoint_sidecar(path, version) for version in range(1, 4)}
    sidecar_dir = path / "_delta_log" / "_sidecars"
    expired = sidecar_dir / "expired-orphan.parquet"
    recent = sidecar_dir / "recent-orphan.parquet"
    shutil.copyfile(sidecars[1], expired)
    shutil.copyfile(sidecars[1], recent)
    _age_logs(path, 2)
    for file in [sidecars[1], sidecars[2], expired]:
        os.utime(file, (1_600_000_000, 1_600_000_000))
    live_bytes = sidecars[2].read_bytes()
    spark.range(4, 5).write.format("delta").mode("append").save(str(path))
    assert set(_commits(path)) == {2, 3, 4}
    assert not sidecars[1].exists()
    assert not expired.exists()
    assert recent.is_file()
    assert sidecars[2].read_bytes() == live_bytes
    sidecars[4] = _v2_checkpoint_sidecar(path, 4)
    assert set(sidecar_dir.glob("*.parquet")) == {sidecars[2], sidecars[3], sidecars[4], recent}
    _reopen_both(spark, delta_jvm_spark, path, tmp_path / "reopened", [Row(id=i) for i in range(1, 5)])


# SPDX-SnippetEnd


@pytest.mark.parametrize("metadata_as_data", ["false", "true"])
def test_checkpoint_int96_stats_prune_far_dated_timestamps(spark, tmp_path: Path, metadata_as_data: str):
    # Spark writes timestamps as INT96 by default, including the typed stats of a checkpoint.
    # Values outside the nanosecond range (about 1677-09-21 to 2262-04-11) must keep their order.
    # The metadata-as-data case reads only the JSON `add.stats`, so it guards against regressions.
    table_path = tmp_path / "delta_checkpoint_int96_stats"
    timestamps = ["1500-01-01 00:00:00", "2020-01-01 00:00:00", "2021-06-15 12:00:00", "9999-12-31 23:59:59"]
    for version, ts in enumerate([*timestamps, "2022-01-01 00:00:00"]):
        writer = spark.sql(f"SELECT {version + 1} AS id, TIMESTAMP'{ts}' AS ts").write.format("delta")
        if version == 0:
            writer = (
                writer.mode("overwrite")
                .option("delta.checkpointInterval", "4")
                .option("delta.checkpoint.writeStatsAsStruct", "true")
                .option("delta.checkpoint.writeStatsAsJson", "false")
            )
        else:
            writer = writer.mode("append")
        writer.save(str(table_path))

    checkpoint = _checkpoint_file(table_path, 4)
    table = pq.read_table(checkpoint)
    assert table.column("add").type.get_field_index("stats") < 0
    # Like Spark, store no Arrow schema, which would otherwise tell readers the original unit.
    _write_checkpoint_replacement(checkpoint, table, use_deprecated_int96_timestamps=True, store_schema=False)
    schema = pq.ParquetFile(checkpoint).schema
    physical_types = {schema.column(i).path: schema.column(i).physical_type for i in range(len(schema))}
    assert physical_types["add.stats_parsed.minValues.ts"] == "INT96"
    assert physical_types["add.stats_parsed.maxValues.ts"] == "INT96"

    df = spark.read.format("delta").option("metadataAsDataRead", metadata_as_data).load(str(table_path))
    assert [
        row.id for row in df.where("ts >= TIMESTAMP'2021-01-01 00:00:00'").select("id").orderBy("id").collect()
    ] == [3, 4, 5]
    assert [row.id for row in df.where("ts < TIMESTAMP'1600-01-01 00:00:00'").select("id").collect()] == [1]


def _rewrite_checkpoint_stats_as_legacy_int96(checkpoint: Path) -> None:
    table = pq.read_table(checkpoint)
    add_index = table.schema.get_field_index("add")
    add = table.column(add_index).combine_chunks()
    assert add.type.get_field_index("stats") < 0

    def replace(struct: pa.StructArray, name: str, child: pa.Array) -> pa.StructArray:
        fields = list(struct.type)
        children = [child if field.name == name else struct.field(i) for i, field in enumerate(fields)]
        return pa.StructArray.from_arrays(children, fields=fields, mask=pc.is_null(struct))

    stats = add.field("stats_parsed")
    for bound in ["minValues", "maxValues"]:
        ts = stats.field(bound).field("ts")
        # In UTC, Spark's legacy hybrid calendar stores 1500-01-01 as 1500-01-10.
        ancient = pc.less(ts, pa.scalar(datetime(1582, 10, 15, tzinfo=timezone.utc), ts.type))
        legacy_ts = pc.if_else(ancient, pc.add(ts, pa.scalar(timedelta(days=9))), ts)
        stats = replace(stats, bound, replace(stats.field(bound), "ts", legacy_ts))
    table = table.set_column(add_index, "add", replace(add, "stats_parsed", stats))
    # Like Spark, store no Arrow schema and mark the INT96 values as legacy in the footer.
    replacement = checkpoint.with_name(f"{checkpoint.stem}.replacement.parquet")
    with pq.ParquetWriter(
        replacement, table.schema, use_deprecated_int96_timestamps=True, store_schema=False
    ) as writer:
        writer.write_table(table)
        writer.add_key_value_metadata(
            {
                "org.apache.spark.version": "3.5.0",
                "org.apache.spark.legacyINT96": "",
                "org.apache.spark.timeZone": "UTC",
            }
        )
    replacement.replace(checkpoint)
    schema = pq.ParquetFile(checkpoint).schema
    physical_types = {schema.column(i).path: schema.column(i).physical_type for i in range(len(schema))}
    assert physical_types["add.stats_parsed.minValues.ts"] == "INT96"
    assert physical_types["add.stats_parsed.maxValues.ts"] == "INT96"


@pytest.mark.parametrize("checkpoint_policy", ["classic", "v2"])
def test_checkpoint_legacy_int96_stats_keep_ancient_rows(spark, tmp_path: Path, checkpoint_policy: str):
    # Spark rebases INT96 values marked as legacy in the footer when it reads them, which moves
    # values before 1900. The stored bounds must not skip a file that has matching rows.
    table_path = tmp_path / "delta_checkpoint_legacy_int96_stats"
    for version, ts in enumerate(["1500-01-01 00:00:00", "2000-01-01 00:00:00"]):
        writer = spark.sql(f"SELECT {version + 1} AS id, TIMESTAMP'{ts}' AS ts").write.format("delta")
        if version == 0:
            writer = (
                writer.mode("overwrite")
                .option("delta.checkpointInterval", "1")
                .option("delta.checkpointPolicy", checkpoint_policy)
                .option("delta.checkpoint.writeStatsAsStruct", "true")
                .option("delta.checkpoint.writeStatsAsJson", "false")
            )
        else:
            writer = writer.mode("append")
        writer.save(str(table_path))

    checkpoint = _v2_checkpoint_sidecar(table_path, 1) if checkpoint_policy == "v2" else _checkpoint_file(table_path, 1)
    _rewrite_checkpoint_stats_as_legacy_int96(checkpoint)

    df = spark.read.format("delta").option("metadataAsDataRead", "false").load(str(table_path))
    predicate = "ts NOT BETWEEN TIMESTAMP'1500-01-09 00:00:00' AND TIMESTAMP'1500-01-11 00:00:00'"
    assert [row.id for row in df.where(predicate).select("id").orderBy("id").collect()] == [1, 2]
