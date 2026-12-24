# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608

"""Writes and checkpoints for clustered tables (`clustering` table feature).

Sail does not cluster data. It adds files that are not clustered, keeps the clustering
columns, and writes statistics for them (in both commit JSON and checkpoint `stats_parsed`),
which is what the Delta protocol requires.
"""

from __future__ import annotations

import json
from typing import TYPE_CHECKING

import pyarrow.parquet as pq
import pytest
from pyspark.sql import Row

from pysail.testing.spark.utils.sql import escape_sql_string_literal
from pysail.tests._dev.spark.delta.utils import _commits, _effective, _table_name, _tree

if TYPE_CHECKING:
    from pathlib import Path


def _clustering_columns(path: Path) -> list[list[str]]:
    """The clustering columns of the last commit that sets them."""
    return next(
        json.loads(action["domainMetadata"]["configuration"])["clusteringColumns"]
        for _, actions in sorted(_commits(path).items(), reverse=True)
        for action in reversed(actions)
        if action.get("domainMetadata", {}).get("domain") == "delta.clustering"
    )


def _resolve_physical_path(path: Path, logical_path: list[str]) -> list[str]:
    """Resolves a logical column path to its physical path in the latest metadata schema."""
    fields = json.loads(_effective(path, "metaData")["schemaString"])["fields"]
    physical: list[str] = []
    for index, segment in enumerate(logical_path):
        field = next(f for f in fields if f["name"].casefold() == segment.casefold())
        physical.append((field.get("metadata") or {}).get("delta.columnMapping.physicalName", field["name"]))
        if index + 1 < len(logical_path):
            fields = field["type"]["fields"]
    return physical


def _inject_clustering_commit(path: Path, clustering_columns: list[list[str]]) -> int:
    """Commits the `clustering` writer feature and `delta.clustering` domain metadata."""
    protocol = _effective(path, "protocol")
    features = set(protocol.get("writerFeatures") or ["appendOnly", "invariants"])
    updated_protocol = {
        **protocol,
        "minWriterVersion": max(7, protocol.get("minWriterVersion", 2)),
        "writerFeatures": sorted(features | {"clustering", "domainMetadata"}),
    }
    domain = {
        "domain": "delta.clustering",
        "configuration": json.dumps({"clusteringColumns": clustering_columns}),
        "removed": False,
    }
    version = max(_commits(path)) + 1
    (path / "_delta_log" / f"{version:020d}.json").write_text(
        json.dumps({"protocol": updated_protocol}) + "\n" + json.dumps({"domainMetadata": domain}) + "\n",
        encoding="utf-8",
    )
    return version


def _checkpoint_parquet(path: Path, version: int, policy: str) -> Path:
    log_path = path / "_delta_log"
    if policy == "classic":
        matches = sorted(log_path.glob(f"{version:020d}.checkpoint*.parquet"))
        assert len(matches) == 1, f"expected one classic checkpoint for v{version}, found {matches}"
        return matches[0]
    manifests = sorted(log_path.glob(f"{version:020d}.checkpoint.*.json"))
    assert len(manifests) == 1, f"expected one V2 checkpoint manifest for v{version}, found {manifests}"
    sidecars = []
    for line in manifests[0].read_text(encoding="utf-8").splitlines():
        action = json.loads(line)
        if "sidecar" in action:
            sidecars.append(log_path / "_sidecars" / action["sidecar"]["path"].rsplit("/", 1)[-1])
    assert len(sidecars) == 1, f"expected one V2 sidecar for v{version}, found {sidecars}"
    assert sidecars[0].is_file()
    return sidecars[0]


def _read_checkpoint_adds_stats_parsed(path: Path, version: int, policy: str) -> tuple[set[str], list[dict]]:
    """Reads a `writeStatsAsStruct=true, writeStatsAsJson=false` checkpoint (or v2 sidecar)
    and returns `(stats_parsed_field_names, non_null_add_actions)`."""
    parquet_path = _checkpoint_parquet(path, version, policy)
    table = pq.read_table(parquet_path)
    add_type = table.schema.field("add").type
    add_field_names = {field.name for field in add_type}
    assert "stats" not in add_field_names, add_field_names
    assert "stats_parsed" in add_field_names, add_field_names
    stats_parsed_field_names = {field.name for field in add_type.field("stats_parsed").type}
    adds = [row["add"] for row in table.to_pylist() if row.get("add") is not None]
    assert adds
    return stats_parsed_field_names, adds


def _prune_json_commits_through(path: Path, version: int) -> None:
    """Removes JSON commit files and CRC files through `version` so reads must use the checkpoint."""
    log_path = path / "_delta_log"
    for v in range(version + 1):
        for suffix in (".json", ".crc"):
            candidate = log_path / f"{v:020d}{suffix}"
            if candidate.exists():
                candidate.unlink()


def _create_clustered_checkpoint_table(
    spark,
    path: Path,
    cols_ddl: str,
    clustering_logical_paths: list[list[str]],
    *,
    policy: str,
    extra_properties: dict[str, str] | None = None,
    inserts: list[str],
) -> tuple[int, list[list[str]]]:
    """Creates a table with `writeStatsAsStruct=true, writeStatsAsJson=false`, injects
    `delta.clustering`, executes `inserts` so the final insert triggers a checkpoint,
    and returns `(checkpoint_version, physical_clustering_paths)`."""
    name = _table_name("clustered_ckpt")
    checkpoint_version = 1 + len(inserts)
    props = {
        "delta.checkpointInterval": str(checkpoint_version),
        "delta.checkpointPolicy": policy,
        "delta.checkpoint.writeStatsAsStruct": "true",
        "delta.checkpoint.writeStatsAsJson": "false",
        **(extra_properties or {}),
    }
    props_sql = ", ".join(
        f"'{escape_sql_string_literal(k)}' = '{escape_sql_string_literal(v)}'" for k, v in props.items()
    )
    spark.sql(
        f"CREATE TABLE {name} ({cols_ddl}) USING delta "
        f"LOCATION '{escape_sql_string_literal(str(path))}' TBLPROPERTIES ({props_sql})"
    ).collect()
    try:
        physical_paths = [_resolve_physical_path(path, logical) for logical in clustering_logical_paths]
        _inject_clustering_commit(path, physical_paths)
        for values_sql in inserts:
            spark.sql(f"INSERT INTO {name} VALUES {values_sql}").collect()
        return checkpoint_version, physical_paths
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}").collect()


@pytest.fixture
def clustered_table(spark, tmp_path):
    """A table that another engine clusters by `key`, which is not among the columns that
    the table collects statistics for by position."""
    name = _table_name("clustered_writes")
    path = tmp_path / "clustered"
    spark.sql(
        f"CREATE TABLE {name} (id BIGINT, key BIGINT, value STRING) USING delta "
        f"LOCATION '{escape_sql_string_literal(str(path))}' "
        "TBLPROPERTIES ('delta.dataSkippingNumIndexedCols' = '1')"
    ).collect()
    try:
        spark.sql(f"INSERT INTO {name} VALUES (1, 10, 'a'), (2, 20, 'b')").collect()
        _inject_clustering_commit(path, [["key"]])
        yield name, path
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}").collect()


def test_clustered_table_is_written_and_stays_clustered(spark, clustered_table):
    name, path = clustered_table
    versions = set(_commits(path))
    assert spark.sql(f"DESCRIBE DETAIL {name}").first().clusteringColumns == ["key"]

    spark.sql(f"INSERT INTO {name} VALUES (3, 30, 'c'), (4, 40, 'd')").collect()
    spark.sql(f"UPDATE {name} SET value = 'B' WHERE id = 2").collect()
    spark.sql(f"DELETE FROM {name} WHERE id = 1").collect()
    spark.sql(
        f"MERGE INTO {name} t USING (SELECT 4 AS id, 44 AS key, 'D' AS value) s ON t.id = s.id "
        "WHEN MATCHED THEN UPDATE SET key = s.key, value = s.value"
    ).collect()
    expected = [Row(id=2, key=20, value="B"), Row(id=3, key=30, value="c"), Row(id=4, key=44, value="D")]
    assert spark.table(name).orderBy("id").collect() == expected

    # The commits keep the clustering columns, and add files that are not clustered, with
    # statistics for the clustering columns after the columns that are indexed by position.
    assert _clustering_columns(path) == [["key"]]
    written = [
        action["add"]
        for version, actions in _commits(path).items()
        if version not in versions
        for action in actions
        if "add" in action
    ]
    assert written
    for add in written:
        assert add.get("clusteringProvider") is None
        stats = json.loads(add["stats"])
        assert set(stats["minValues"]) == {"id", "key"}
        assert set(stats["maxValues"]) == {"id", "key"}
    assert spark.sql(f"DESCRIBE DETAIL {name}").first().clusteringColumns == ["key"]

    spark.sql(f"INSERT OVERWRITE {name} VALUES (5, 50, 'e')").collect()
    assert _clustering_columns(path) == [["key"]]
    assert spark.table(name).collect() == [Row(id=5, key=50, value="e")]


def test_clustered_table_cannot_be_partitioned_and_is_unclustered_without_the_column(spark, clustered_table):
    name, path = clustered_table
    rows = spark.table(name).orderBy("id").collect()
    versions = set(_commits(path))
    parquet_before = sorted(p.relative_to(path) for p in path.rglob("*.parquet"))

    df = spark.createDataFrame([(7, 70, "g")], "id BIGINT, key BIGINT, value STRING")
    with pytest.raises(Exception, match="cannot be partitioned"):
        (
            df.write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .partitionBy("value")
            .save(str(path))
        )
    assert set(_commits(path)) == versions
    assert sorted(p.relative_to(path) for p in path.rglob("*.parquet")) == parquet_before
    assert spark.table(name).orderBy("id").collect() == rows

    # An overwrite of the table with a schema without the clustering column leaves the
    # table without clustering columns, as a table that Delta Spark replaces.
    df.drop("key").write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(str(path))
    assert _clustering_columns(path) == []
    assert "clustering" in _effective(path, "protocol")["writerFeatures"]
    assert spark.read.format("delta").load(str(path)).collect() == [Row(id=7, value="g")]
    assert spark.sql(f"DESCRIBE DETAIL delta.`{path}`").first().clusteringColumns == []


def test_replace_table_resets_clustering_including_empty_table_and_mapped(spark, tmp_path):
    # 1. Empty clustered table: empty CREATE OR REPLACE TABLE AS SELECT must still commit
    # and reset `delta.clustering` to [].
    empty_name = _table_name("clustered_empty_replace")
    empty_path = tmp_path / "clustered_empty_replace"
    spark.sql(
        f"CREATE TABLE {empty_name} (id BIGINT, key BIGINT) USING delta "
        f"LOCATION '{escape_sql_string_literal(str(empty_path))}'"
    ).collect()
    try:
        _inject_clustering_commit(empty_path, [["key"]])
        before_empty = max(_commits(empty_path))
        assert spark.sql(f"DESCRIBE DETAIL {empty_name}").first().clusteringColumns == ["key"]

        spark.sql(
            f"CREATE OR REPLACE TABLE {empty_name} USING delta "
            f"LOCATION '{escape_sql_string_literal(str(empty_path))}' "
            "AS SELECT CAST(1 AS BIGINT) AS id, CAST(10 AS BIGINT) AS key WHERE 1 = 0"
        ).collect()
        assert max(_commits(empty_path)) == before_empty + 1
        assert _clustering_columns(empty_path) == []
        assert spark.sql(f"DESCRIBE DETAIL {empty_name}").first().clusteringColumns == []
        assert spark.table(empty_name).collect() == []

        # Non-empty: INSERT OVERWRITE preserves clustering, while CREATE OR REPLACE resets it.
        _inject_clustering_commit(empty_path, [["key"]])
        spark.sql(f"INSERT INTO {empty_name} VALUES (1, 10)").collect()
        spark.sql(f"INSERT OVERWRITE {empty_name} VALUES (2, 20)").collect()
        assert _clustering_columns(empty_path) == [["key"]]

        spark.sql(
            f"CREATE OR REPLACE TABLE {empty_name} USING delta "
            f"LOCATION '{escape_sql_string_literal(str(empty_path))}' "
            "AS SELECT CAST(3 AS BIGINT) AS id, CAST(30 AS BIGINT) AS key"
        ).collect()
        assert _clustering_columns(empty_path) == []
        assert spark.table(empty_name).collect() == [Row(id=3, key=30)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {empty_name}").collect()

    # 2. Column-mapped clustered table: REPLACE TABLE without CLUSTER BY resets delta.clustering to [].
    mapped_name = _table_name("clustered_mapped_replace")
    mapped_path = tmp_path / "clustered_mapped_replace"
    spark.sql(
        f"CREATE TABLE {mapped_name} (id BIGINT, key BIGINT) USING delta "
        f"LOCATION '{escape_sql_string_literal(str(mapped_path))}' "
        "TBLPROPERTIES ('delta.columnMapping.mode' = 'name')"
    ).collect()
    try:
        physical_key = _resolve_physical_path(mapped_path, ["key"])
        _inject_clustering_commit(mapped_path, [physical_key])
        assert spark.sql(f"DESCRIBE DETAIL {mapped_name}").first().clusteringColumns == ["key"]

        spark.sql(
            f"CREATE OR REPLACE TABLE {mapped_name} USING delta "
            f"LOCATION '{escape_sql_string_literal(str(mapped_path))}' "
            "TBLPROPERTIES ('delta.columnMapping.mode' = 'name') "
            "AS SELECT CAST(5 AS BIGINT) AS id, CAST(50 AS BIGINT) AS key"
        ).collect()
        assert _clustering_columns(mapped_path) == []
        assert spark.sql(f"DESCRIBE DETAIL {mapped_name}").first().clusteringColumns == []
        assert spark.table(mapped_name).collect() == [Row(id=5, key=50)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {mapped_name}").collect()


@pytest.mark.parametrize(
    ("select_expr", "expected_key"),
    [
        ("named_struct('x', 1)", Row(x=1)),
        ("array(1, 2)", [1, 2]),
        ("map('k', 1)", {"k": 1}),
        ("CAST('abc' AS BINARY)", bytearray(b"abc")),
        ("true", True),
    ],
    ids=["struct", "array", "map", "binary", "boolean"],
)
def test_overwrite_schema_changing_clustering_column_to_non_eligible_type_resets_clustering(
    spark, tmp_path, select_expr, expected_key
):
    name = _table_name("clustered_type_reset")
    path = tmp_path / "clustered_type_reset"
    spark.sql(
        f"CREATE TABLE {name} (id BIGINT, key BIGINT) USING delta LOCATION '{escape_sql_string_literal(str(path))}'"
    ).collect()
    try:
        spark.sql(f"INSERT INTO {name} VALUES (1, 10)").collect()
        _inject_clustering_commit(path, [["key"]])
        assert _clustering_columns(path) == [["key"]]

        df = spark.sql(f"SELECT CAST(2 AS BIGINT) AS id, {select_expr} AS key")
        df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(str(path))
        assert _clustering_columns(path) == []
        assert spark.sql(f"DESCRIBE DETAIL delta.`{path}`").first().clusteringColumns == []
        rows = spark.read.format("delta").load(str(path)).collect()
        assert len(rows) == 1
        assert rows[0].id == 2
        assert rows[0].key == expected_key
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}").collect()


def test_clustering_feature_creation_and_guard_rejections(spark, tmp_path):
    # 1. Creating a table with `delta.feature.clustering = supported` auto-adds `domainMetadata`
    # and writes an empty `delta.clustering` domain.
    created_name = _table_name("clustered_created")
    created_path = tmp_path / "clustered_created"
    spark.sql(
        f"CREATE TABLE {created_name} (id BIGINT, key BIGINT) USING delta "
        f"LOCATION '{escape_sql_string_literal(str(created_path))}' "
        "TBLPROPERTIES ('delta.feature.clustering' = 'supported')"
    ).collect()
    try:
        protocol = _effective(created_path, "protocol")
        assert protocol["minWriterVersion"] == 7
        assert {"clustering", "domainMetadata"} <= set(protocol["writerFeatures"])
        assert _clustering_columns(created_path) == []
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {created_name}").collect()

    # 2. Enabling clustering on an existing non-clustered table is refused.
    plain_name = _table_name("clustered_plain")
    plain_path = tmp_path / "clustered_plain"
    spark.sql(
        f"CREATE TABLE {plain_name} (id BIGINT) USING delta LOCATION '{escape_sql_string_literal(str(plain_path))}'"
    ).collect()
    try:
        with pytest.raises(Exception, match=r"(?i)(clustering|unsupported|not supported)"):
            spark.sql(
                f"ALTER TABLE {plain_name} SET TBLPROPERTIES ('delta.feature.clustering' = 'supported')"
            ).collect()
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {plain_name}").collect()

    # 3. ALTER TABLE DROP COLUMNS and conditional replaceWhere dropping a clustering column are rejected.
    mapped_name = _table_name("clustered_drop_guard")
    mapped_path = tmp_path / "clustered_drop_guard"
    spark.sql(
        f"CREATE TABLE {mapped_name} (id BIGINT, key BIGINT, value STRING) USING delta "
        f"LOCATION '{escape_sql_string_literal(str(mapped_path))}' "
        "TBLPROPERTIES ('delta.columnMapping.mode' = 'name')"
    ).collect()
    try:
        spark.sql(f"INSERT INTO {mapped_name} VALUES (1, 10, 'a')").collect()
        physical_key = _resolve_physical_path(mapped_path, ["key"])
        _inject_clustering_commit(mapped_path, [physical_key])
        with pytest.raises(Exception, match=r"clustering columns") as drop_exc:
            spark.sql(f"ALTER TABLE {mapped_name} DROP COLUMNS (key)").collect()
        assert "key" in str(drop_exc.value)
        assert physical_key[0] not in str(drop_exc.value)
        with pytest.raises(Exception, match=r"(?i)(clustering columns|overwriteSchema|replaceWhere|schema)"):
            (
                spark.createDataFrame([(1, "b")], "id BIGINT, value STRING")
                .write.format("delta")
                .mode("overwrite")
                .option("replaceWhere", "id = 1")
                .option("overwriteSchema", "true")
                .save(str(mapped_path))
            )
        assert _clustering_columns(mapped_path) == [physical_key]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {mapped_name}").collect()

    # Hand-crafted protocol with `clustering` but missing `domainMetadata` is refused on write.
    broken_path = tmp_path / "clustered_missing_dm"
    spark.createDataFrame([(1,)], "id BIGINT").write.format("delta").save(str(broken_path))
    broken_protocol = {
        **_effective(broken_path, "protocol"),
        "minWriterVersion": 7,
        "writerFeatures": ["clustering"],
    }
    (broken_path / "_delta_log" / "00000000000000000001.json").write_text(
        json.dumps({"protocol": broken_protocol}) + "\n", encoding="utf-8"
    )
    with pytest.raises(Exception, match=r"(?i)domainMetadata|domain metadata"):
        spark.createDataFrame([(2,)], "id BIGINT").write.format("delta").mode("append").save(str(broken_path))


def test_early_write_validation_leaves_zero_orphan_parquet_files(spark, tmp_path):
    # 1. CTAS with clustering + PARTITIONED BY leaves 0 Parquet files.
    p1 = tmp_path / "ctas_clustered_part"
    t1 = _table_name("ctas_clustered_part")
    try:
        with pytest.raises(Exception, match="cannot be partitioned"):
            spark.sql(
                f"CREATE TABLE {t1} USING delta PARTITIONED BY (p) "
                f"LOCATION '{escape_sql_string_literal(str(p1))}' "
                "TBLPROPERTIES ('delta.feature.clustering' = 'supported') "
                "AS SELECT 1 AS id, 'x' AS p"
            ).collect()
        assert list(p1.rglob("*.parquet")) == []
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {t1}").collect()

    # 2. DDL REPLACE TABLE and DataFrame overwriteSchema with PARTITIONED BY on a clustered
    # table both fail with `cannot be partitioned` and leave 0 new Parquet files.
    p2 = tmp_path / "replace_clustered_part"
    t2 = _table_name("replace_clustered_part")
    spark.sql(
        f"CREATE TABLE {t2} (id BIGINT, key BIGINT, value STRING) USING delta "
        f"LOCATION '{escape_sql_string_literal(str(p2))}'"
    ).collect()
    try:
        spark.sql(f"INSERT INTO {t2} VALUES (1, 10, 'a')").collect()
        _inject_clustering_commit(p2, [["key"]])
        before = sorted(p.relative_to(p2) for p in p2.rglob("*.parquet"))
        with pytest.raises(Exception, match="cannot be partitioned"):
            spark.sql(
                f"REPLACE TABLE {t2} (id BIGINT, key BIGINT, value STRING) USING delta PARTITIONED BY (value) "
                f"LOCATION '{escape_sql_string_literal(str(p2))}'"
            ).collect()
        with pytest.raises(Exception, match="cannot be partitioned"):
            (
                spark.createDataFrame([(2, 20, "b")], "id BIGINT, key BIGINT, value STRING")
                .write.format("delta")
                .mode("overwrite")
                .option("overwriteSchema", "true")
                .partitionBy("value")
                .save(str(p2))
            )
        assert sorted(p.relative_to(p2) for p in p2.rglob("*.parquet")) == before
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {t2}").collect()

    # 3. CTAS upgrading to an unsupported writer feature leaves 0 Parquet files, and a table with
    # both known unsupported and unknown future writer features reports them on write while remaining readable.
    p3 = tmp_path / "ctas_unsupported_feature"
    t3 = _table_name("ctas_unsupported_feature")
    try:
        with pytest.raises(Exception, match=r"Unsupported table features required.*icebergCompatV2"):
            spark.sql(
                f"CREATE TABLE {t3} USING delta LOCATION '{escape_sql_string_literal(str(p3))}' "
                "TBLPROPERTIES ('delta.feature.icebergCompatV2' = 'supported') "
                "AS SELECT 1 AS id"
            ).collect()
        assert list(p3.rglob("*.parquet")) == []
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {t3}").collect()

    p4 = tmp_path / "unknown_writer_features"
    spark.createDataFrame([(1,)], "id BIGINT").write.format("delta").save(str(p4))
    protocol = {
        "minReaderVersion": 3,
        "minWriterVersion": 7,
        "readerFeatures": ["vacuumProtocolCheck"],
        "writerFeatures": ["vacuumProtocolCheck", "icebergCompatV2", "futureFeature"],
    }
    (p4 / "_delta_log" / "00000000000000000001.json").write_text(
        json.dumps({"protocol": protocol}) + "\n", encoding="utf-8"
    )
    assert spark.read.format("delta").load(str(p4)).collect() == [Row(id=1)]
    before_p4 = sorted(p.relative_to(p4) for p in p4.rglob("*.parquet"))
    with pytest.raises(Exception, match=r"Unsupported table features required") as exc_info:
        spark.createDataFrame([(2,)], "id BIGINT").write.format("delta").mode("append").save(str(p4))
    assert "icebergCompatV2" in str(exc_info.value)
    assert "futureFeature" in str(exc_info.value)
    assert sorted(p.relative_to(p4) for p in p4.rglob("*.parquet")) == before_p4


def test_clustering_preserves_unicode_stats_and_field_annotation_column_mapping(spark, tmp_path):
    # 1. Unicode column names in `delta.dataSkippingStatsColumns` and `delta.clustering` are
    # matched case-insensitively on unmapped tables.
    unicode_path = tmp_path / "unicode_stats"
    unicode_name = _table_name("unicode_stats")
    spark.sql(
        f"CREATE TABLE {unicode_name} (id BIGINT, `Café` BIGINT, `Éclair` BIGINT, tail STRING) USING delta "
        f"LOCATION '{escape_sql_string_literal(str(unicode_path))}' "
        "TBLPROPERTIES ('delta.dataSkippingStatsColumns' = '`café`')"
    ).collect()
    try:
        _inject_clustering_commit(unicode_path, [["éclair"]])
        spark.sql(f"INSERT INTO {unicode_name} VALUES (1, 10, 100, 'a'), (2, 20, 200, 'b')").collect()
        adds = [action["add"] for actions in _commits(unicode_path).values() for action in actions if "add" in action]
        assert adds
        stats = json.loads(adds[-1]["stats"])
        assert set(stats["minValues"]) == {"Café", "Éclair"}
        assert set(stats["maxValues"]) == {"Café", "Éclair"}
        assert set(stats["nullCount"]) == {"Café", "Éclair"}
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {unicode_name}").collect()

    # 2. Field-annotated column mapping without an explicit `delta.columnMapping.mode` property
    # resolves physical clustering names cleanly without falsely resetting `delta.clustering`.
    ann_path = tmp_path / "field_annotated_cm"
    ann_name = _table_name("field_annotated_cm")
    spark.sql(
        f"CREATE TABLE {ann_name} (id BIGINT, key BIGINT) USING delta "
        f"LOCATION '{escape_sql_string_literal(str(ann_path))}' "
        "TBLPROPERTIES ('delta.columnMapping.mode' = 'name')"
    ).collect()
    try:
        physical_key = _resolve_physical_path(ann_path, ["key"])
        metadata = _effective(ann_path, "metaData")
        config_without_mode = {k: v for k, v in metadata["configuration"].items() if k != "delta.columnMapping.mode"}
        protocol = _effective(ann_path, "protocol")
        writer_features = sorted(set(protocol.get("writerFeatures") or []) | {"clustering", "domainMetadata"})
        v1 = max(_commits(ann_path)) + 1
        (ann_path / "_delta_log" / f"{v1:020d}.json").write_text(
            json.dumps({"protocol": {**protocol, "minWriterVersion": 7, "writerFeatures": writer_features}})
            + "\n"
            + json.dumps({"metaData": {**metadata, "configuration": config_without_mode}})
            + "\n"
            + json.dumps(
                {
                    "domainMetadata": {
                        "domain": "delta.clustering",
                        "configuration": json.dumps({"clusteringColumns": [physical_key]}),
                        "removed": False,
                    }
                }
            )
            + "\n",
            encoding="utf-8",
        )
        spark.sql(f"ALTER TABLE {ann_name} SET TBLPROPERTIES ('custom.tag' = 'ok')").collect()
        assert _clustering_columns(ann_path) == [physical_key]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {ann_name}").collect()


@pytest.mark.parametrize("checkpoint_policy", ["classic", "v2"])
def test_checkpoint_stats_parsed_includes_clustering_column_beyond_num_indexed_cols(
    spark, tmp_path: Path, checkpoint_policy: str
):
    path = tmp_path / f"ckpt_beyond_32_{checkpoint_policy}"
    cols_ddl = ", ".join(f"c{i} BIGINT" for i in range(35))
    row1 = "(" + ", ".join(str(i + 1) for i in range(35)) + ")"
    row2 = "(" + ", ".join(str(100 + i) for i in range(35)) + ")"
    ckpt_version, _ = _create_clustered_checkpoint_table(
        spark,
        path,
        cols_ddl,
        [["c34"]],
        policy=checkpoint_policy,
        inserts=[row1, row2],
    )
    _, adds = _read_checkpoint_adds_stats_parsed(path, ckpt_version, checkpoint_policy)
    expected_keys = {f"c{i}" for i in range(32)} | {"c34"}
    c34_mins = sorted(add["stats_parsed"]["minValues"]["c34"] for add in adds)
    c34_maxs = sorted(add["stats_parsed"]["maxValues"]["c34"] for add in adds)
    for add in adds:
        sp = add["stats_parsed"]
        assert set(sp["minValues"]) == expected_keys
        assert set(sp["maxValues"]) == expected_keys
        assert set(sp["nullCount"]) == expected_keys
        assert "c32" not in sp["minValues"]
        assert "c33" not in sp["minValues"]
    assert c34_mins == [35, 134]
    assert c34_maxs == [35, 134]

    _prune_json_commits_through(path, ckpt_version)
    for metadata_as_data in ("true", "false"):
        rows = (
            spark.read.format("delta")
            .option("metadataAsDataRead", metadata_as_data)
            .load(str(path))
            .where("c34 = 134")
            .select("c0", "c34")
            .collect()
        )
        assert rows == [Row(c0=100, c34=134)]


@pytest.mark.parametrize("checkpoint_policy", ["classic", "v2"])
def test_checkpoint_stats_parsed_includes_clustering_column_when_num_indexed_cols_is_zero(
    spark, tmp_path: Path, checkpoint_policy: str
):
    path = tmp_path / f"ckpt_zero_indexed_{checkpoint_policy}"
    ckpt_version, _ = _create_clustered_checkpoint_table(
        spark,
        path,
        "id BIGINT, key BIGINT, value STRING",
        [["key"]],
        policy=checkpoint_policy,
        extra_properties={"delta.dataSkippingNumIndexedCols": "0"},
        inserts=["(1, 10, 'a'), (2, 20, 'b')", "(3, 30, 'c'), (4, 40, 'd')"],
    )
    _, adds = _read_checkpoint_adds_stats_parsed(path, ckpt_version, checkpoint_policy)
    for add in adds:
        sp = add["stats_parsed"]
        assert set(sp["minValues"]) == {"key"}
        assert set(sp["maxValues"]) == {"key"}
        assert set(sp["nullCount"]) == {"key"}
    assert sorted(
        (add["stats_parsed"]["minValues"]["key"], add["stats_parsed"]["maxValues"]["key"]) for add in adds
    ) == [
        (10, 20),
        (30, 40),
    ]

    _prune_json_commits_through(path, ckpt_version)
    for metadata_as_data in ("true", "false"):
        rows = (
            spark.read.format("delta")
            .option("metadataAsDataRead", metadata_as_data)
            .load(str(path))
            .where("key = 30")
            .orderBy("id")
            .collect()
        )
        assert rows == [Row(id=3, key=30, value="c")]


@pytest.mark.parametrize("checkpoint_policy", ["classic", "v2"])
def test_checkpoint_stats_parsed_unions_data_skipping_stats_columns_and_clustering_column(
    spark, tmp_path: Path, checkpoint_policy: str
):
    path = tmp_path / f"ckpt_stats_cols_union_{checkpoint_policy}"
    cols_ddl = ", ".join(f"c{i} BIGINT" for i in range(35))
    row1 = "(" + ", ".join(str(i + 1) for i in range(35)) + ")"
    row2 = "(" + ", ".join(str(100 + i) for i in range(35)) + ")"
    ckpt_version, _ = _create_clustered_checkpoint_table(
        spark,
        path,
        cols_ddl,
        [["c34"]],
        policy=checkpoint_policy,
        extra_properties={"delta.dataSkippingStatsColumns": "c0"},
        inserts=[row1, row2],
    )
    # Also verify commit JSON stats did not collect c1..c31.
    json_adds = [action["add"] for actions in _commits(path).values() for action in actions if "add" in action]
    assert json_adds
    for add in json_adds:
        stats = json.loads(add["stats"])
        assert set(stats["minValues"]) == {"c0", "c34"}
        assert set(stats["maxValues"]) == {"c0", "c34"}
        assert set(stats["nullCount"]) == {"c0", "c34"}

    _, adds = _read_checkpoint_adds_stats_parsed(path, ckpt_version, checkpoint_policy)
    for add in adds:
        sp = add["stats_parsed"]
        assert set(sp["minValues"]) == {"c0", "c34"}
        assert set(sp["maxValues"]) == {"c0", "c34"}
        assert set(sp["nullCount"]) == {"c0", "c34"}
    assert sorted(add["stats_parsed"]["minValues"]["c0"] for add in adds) == [1, 100]
    assert sorted(add["stats_parsed"]["minValues"]["c34"] for add in adds) == [35, 134]

    _prune_json_commits_through(path, ckpt_version)
    for metadata_as_data in ("true", "false"):
        df = spark.read.format("delta").option("metadataAsDataRead", metadata_as_data).load(str(path))
        assert df.where("c34 = 134").select("c0", "c34").collect() == [Row(c0=100, c34=134)]
        assert df.where("c0 = 1").select("c0", "c34").collect() == [Row(c0=1, c34=35)]


@pytest.mark.parametrize("checkpoint_policy", ["classic", "v2"])
@pytest.mark.parametrize("mode", ["name", "id"])
def test_checkpoint_stats_parsed_clustering_column_mapping(spark, tmp_path: Path, checkpoint_policy: str, mode: str):
    path = tmp_path / f"ckpt_cm_{mode}_{checkpoint_policy}"
    ckpt_version, physical_paths = _create_clustered_checkpoint_table(
        spark,
        path,
        "id BIGINT, key BIGINT, value STRING",
        [["key"]],
        policy=checkpoint_policy,
        extra_properties={
            "delta.dataSkippingNumIndexedCols": "1",
            "delta.columnMapping.mode": mode,
        },
        inserts=["(1, 10, 'a'), (2, 20, 'b')", "(3, 30, 'c'), (4, 40, 'd')"],
    )
    phys_id = _resolve_physical_path(path, ["id"])[0]
    phys_key = physical_paths[0][0]
    assert phys_key != "key"

    _, adds = _read_checkpoint_adds_stats_parsed(path, ckpt_version, checkpoint_policy)
    for add in adds:
        sp = add["stats_parsed"]
        assert set(sp["minValues"]) == {phys_id, phys_key}
        assert set(sp["maxValues"]) == {phys_id, phys_key}
        assert set(sp["nullCount"]) == {phys_id, phys_key}
        assert "key" not in sp["minValues"]
    assert sorted(
        (add["stats_parsed"]["minValues"][phys_key], add["stats_parsed"]["maxValues"][phys_key]) for add in adds
    ) == [(10, 20), (30, 40)]

    _prune_json_commits_through(path, ckpt_version)
    for metadata_as_data in ("true", "false"):
        rows = (
            spark.read.format("delta")
            .option("metadataAsDataRead", metadata_as_data)
            .load(str(path))
            .where("key = 40")
            .collect()
        )
        assert rows == [Row(id=4, key=40, value="d")]


@pytest.mark.parametrize("checkpoint_policy", ["classic", "v2"])
@pytest.mark.parametrize("mapped", [False, True], ids=["unmapped", "name-mapped"])
def test_checkpoint_stats_parsed_nested_struct_clustering_column(
    spark, tmp_path: Path, checkpoint_policy: str, *, mapped: bool
):
    path = tmp_path / f"ckpt_nested_{mapped}_{checkpoint_policy}"
    extra = {"delta.dataSkippingNumIndexedCols": "1"}
    if mapped:
        extra["delta.columnMapping.mode"] = "name"
    ckpt_version, physical_paths = _create_clustered_checkpoint_table(
        spark,
        path,
        "id BIGINT, s STRUCT<x: INT, y: BIGINT>, tail STRING",
        [["s", "y"]],
        policy=checkpoint_policy,
        extra_properties=extra,
        inserts=[
            "(1, named_struct('x', 100, 'y', 10L), 'a')",
            "(2, named_struct('x', 200, 'y', 20L), 'b')",
        ],
    )
    phys_id = _resolve_physical_path(path, ["id"])[0]
    phys_s, phys_y = physical_paths[0]

    _, adds = _read_checkpoint_adds_stats_parsed(path, ckpt_version, checkpoint_policy)
    for add in adds:
        sp = add["stats_parsed"]
        assert set(sp["minValues"]) == {phys_id, phys_s}
        assert set(sp["maxValues"]) == {phys_id, phys_s}
        assert set(sp["nullCount"]) == {phys_id, phys_s}
        assert set(sp["minValues"][phys_s]) == {phys_y}
        assert set(sp["maxValues"][phys_s]) == {phys_y}
        assert set(sp["nullCount"][phys_s]) == {phys_y}
    assert sorted(add["stats_parsed"]["minValues"][phys_s][phys_y] for add in adds) == [10, 20]

    _prune_json_commits_through(path, ckpt_version)
    for metadata_as_data in ("true", "false"):
        rows = (
            spark.read.format("delta")
            .option("metadataAsDataRead", metadata_as_data)
            .load(str(path))
            .where("s.y = 20")
            .select("id", "s.x", "s.y", "tail")
            .collect()
        )
        assert rows == [Row(id=2, x=200, y=20, tail="b")]


@pytest.mark.parametrize("checkpoint_policy", ["classic", "v2"])
def test_checkpoint_stats_parsed_non_eligible_clustering_types(spark, tmp_path: Path, checkpoint_policy: str):
    path = tmp_path / f"ckpt_non_eligible_{checkpoint_policy}"
    ckpt_version, _ = _create_clustered_checkpoint_table(
        spark,
        path,
        "id BIGINT, flag BOOLEAN, payload BINARY",
        [["flag"], ["payload"]],
        policy=checkpoint_policy,
        extra_properties={"delta.dataSkippingNumIndexedCols": "0"},
        inserts=[
            "(1, true, CAST('a' AS BINARY)), (2, NULL, CAST('b' AS BINARY))",
            "(3, false, NULL)",
        ],
    )
    sp_fields, adds = _read_checkpoint_adds_stats_parsed(path, ckpt_version, checkpoint_policy)
    assert "minValues" not in sp_fields
    assert "maxValues" not in sp_fields
    assert "nullCount" in sp_fields
    null_counts = sorted(
        (add["stats_parsed"]["nullCount"]["flag"], add["stats_parsed"]["nullCount"]["payload"]) for add in adds
    )
    assert null_counts == [(0, 1), (1, 0)]

    _prune_json_commits_through(path, ckpt_version)
    for metadata_as_data in ("true", "false"):
        df = spark.read.format("delta").option("metadataAsDataRead", metadata_as_data).load(str(path))
        assert [row.id for row in df.orderBy("id").collect()] == [1, 2, 3]
        assert [row.id for row in df.where("flag IS NULL").collect()] == [2]
        assert [row.id for row in df.where("payload IS NULL").collect()] == [3]


def test_v2_checkpoint_stats_parsed_round_trips_clustering_stats_across_checkpoints(spark, tmp_path: Path):
    """A subsequent V2 checkpoint preserves clustering-column `stats_parsed` carried from an earlier
    `writeStatsAsStruct=true, writeStatsAsJson=false` V2 checkpoint even after earlier JSON commits are pruned."""
    path = tmp_path / "v2_ckpt_round_trip_stats_parsed"
    name = _table_name("v2_ckpt_round_trip")
    spark.sql(
        f"CREATE TABLE {name} (id BIGINT, key BIGINT, value STRING) USING delta "
        f"LOCATION '{escape_sql_string_literal(str(path))}' "
        "TBLPROPERTIES ("
        "'delta.dataSkippingNumIndexedCols' = '0', "
        "'delta.checkpointPolicy' = 'v2', "
        "'delta.checkpoint.writeStatsAsStruct' = 'true', "
        "'delta.checkpoint.writeStatsAsJson' = 'false', "
        "'delta.checkpointInterval' = '1'"
        ")"
    ).collect()
    try:
        _inject_clustering_commit(path, [["key"]])
        # v2 triggers the first V2 checkpoint after clustering is enabled.
        spark.sql(f"INSERT INTO {name} VALUES (1, 10, 'a'), (2, 20, 'b')").collect()
        ckpt1 = max(_commits(path))
        assert ckpt1 == 2
        # Remove v0 and v1 JSONs so v3's checkpoint must reconstruct v2's file stats from v2's V2 checkpoint.
        _prune_json_commits_through(path, ckpt1 - 1)

        spark.sql(f"INSERT INTO {name} VALUES (3, 30, 'c'), (4, 40, 'd')").collect()
        ckpt2 = max(_commits(path))
        assert ckpt2 == 3

        _, adds = _read_checkpoint_adds_stats_parsed(path, ckpt2, "v2")
        assert len(adds) == 2
        assert sorted(
            (add["stats_parsed"]["minValues"]["key"], add["stats_parsed"]["maxValues"]["key"]) for add in adds
        ) == [(10, 20), (30, 40)]

        _prune_json_commits_through(path, ckpt2)
        for metadata_as_data in ("true", "false"):
            rows = (
                spark.read.format("delta")
                .option("metadataAsDataRead", metadata_as_data)
                .load(str(path))
                .where("key = 20")
                .collect()
            )
            assert rows == [Row(id=2, key=20, value="b")]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}").collect()


def test_nested_stats_column_path_does_not_match_flat_column(spark, tmp_path: Path):
    """A nested `dataSkippingStatsColumns` path (`s.y`) must not collect stats for a flat column `s`."""
    path = tmp_path / "flat_s_nested_stats_col"
    name = _table_name("flat_s_nested_stats_col")
    spark.sql(
        f"CREATE TABLE {name} (s BIGINT, other BIGINT) USING delta "
        f"LOCATION '{escape_sql_string_literal(str(path))}' "
        "TBLPROPERTIES ("
        "'delta.dataSkippingStatsColumns' = 's.y', "
        "'delta.checkpointInterval' = '1', "
        "'delta.checkpoint.writeStatsAsStruct' = 'true', "
        "'delta.checkpoint.writeStatsAsJson' = 'false'"
        ")"
    ).collect()
    try:
        spark.sql(f"INSERT INTO {name} VALUES (10, 20), (30, 40)").collect()
        json_adds = [action["add"] for actions in _commits(path).values() for action in actions if "add" in action]
        assert len(json_adds) == 1
        stats = json.loads(json_adds[0]["stats"])
        assert stats["numRecords"] == 2
        assert not stats.get("minValues")
        assert not stats.get("maxValues")
        assert not stats.get("nullCount")

        sp_fields, adds = _read_checkpoint_adds_stats_parsed(path, 1, "classic")
        assert sp_fields == {"numRecords", "tightBounds"}
        assert "minValues" not in sp_fields
        assert "maxValues" not in sp_fields
        assert "nullCount" not in sp_fields
        assert adds[0]["stats_parsed"]["numRecords"] == 2
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}").collect()


def test_clustering_stats_path_matching_case_sensitivity_and_unicode(spark, tmp_path: Path):
    """Clustering physical paths match case-insensitively (including Unicode) both with
    column mapping disabled and under ``columnMapping.mode = 'name'`` (including ``none -> name`` upgrades)."""
    # 1. Unmapped table: lowercase ASCII + Unicode clustering paths match mixed-case nested fields.
    unmapped_path = tmp_path / "clust_case_unicode_unmapped"
    unmapped_name = _table_name("clust_case_unicode_unmapped")
    spark.sql(
        f"CREATE TABLE {unmapped_name} (`Parent` STRUCT<`Child`: BIGINT>, `Café` STRUCT<`Über`: BIGINT>, other BIGINT) "
        f"USING delta LOCATION '{escape_sql_string_literal(str(unmapped_path))}' "
        "TBLPROPERTIES ("
        "'delta.dataSkippingNumIndexedCols' = '0', "
        "'delta.checkpointInterval' = '2', "
        "'delta.checkpoint.writeStatsAsStruct' = 'true', "
        "'delta.checkpoint.writeStatsAsJson' = 'false'"
        ")"
    ).collect()
    try:
        _inject_clustering_commit(unmapped_path, [["parent", "child"], ["café", "über"]])
        spark.sql(
            f"INSERT INTO {unmapped_name} VALUES "
            "(named_struct('Child', 10L), named_struct('Über', 100L), 1L), "
            "(named_struct('Child', 30L), named_struct('Über', 200L), 2L)"
        ).collect()
        (add_v2,) = [a["add"] for a in _commits(unmapped_path)[2] if "add" in a]
        stats_v2 = json.loads(add_v2["stats"])
        assert stats_v2["minValues"] == {"Parent": {"Child": 10}, "Café": {"Über": 100}}
        assert stats_v2["maxValues"] == {"Parent": {"Child": 30}, "Café": {"Über": 200}}
        assert "other" not in stats_v2["nullCount"]

        _, ckpt_adds = _read_checkpoint_adds_stats_parsed(unmapped_path, 2, "classic")
        assert ckpt_adds[0]["stats_parsed"]["minValues"] == {"Parent": {"Child": 10}, "Café": {"Über": 100}}
        assert ckpt_adds[0]["stats_parsed"]["maxValues"] == {"Parent": {"Child": 30}, "Café": {"Über": 200}}
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {unmapped_name}").collect()

    # 2. Name-mapped table: case-mismatched physical clustering paths still match case-insensitively.
    mapped_path = tmp_path / "clust_case_mapped"
    mapped_name = _table_name("clust_case_mapped")
    spark.sql(
        f"CREATE TABLE {mapped_name} (`Parent` STRUCT<`Child`: BIGINT>, other BIGINT) "
        f"USING delta LOCATION '{escape_sql_string_literal(str(mapped_path))}' "
        "TBLPROPERTIES ("
        "'delta.columnMapping.mode' = 'name', "
        "'delta.dataSkippingNumIndexedCols' = '0'"
        ")"
    ).collect()
    try:
        phys_parent, phys_child = _resolve_physical_path(mapped_path, ["Parent", "Child"])
        upper_case = [phys_parent.upper(), phys_child.upper()]
        assert upper_case != [phys_parent, phys_child]
        _inject_clustering_commit(mapped_path, [upper_case])
        spark.sql(f"INSERT INTO {mapped_name} VALUES (named_struct('Child', 10L), 1L)").collect()
        (add_upper,) = [a["add"] for a in _commits(mapped_path)[2] if "add" in a]
        stats_upper = json.loads(add_upper["stats"])
        assert stats_upper["minValues"] == {phys_parent: {phys_child: 10}}
        assert stats_upper["maxValues"] == {phys_parent: {phys_child: 10}}
        assert "other" not in stats_upper["nullCount"]

        detail_row = spark.sql(f"DESCRIBE DETAIL {mapped_name}").first()
        assert detail_row is not None
        assert list(detail_row["clusteringColumns"]) == ["Parent.Child"]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {mapped_name}").collect()

    # 3. `none -> name` column-mapping upgrade with case-mismatched `delta.clustering` (`[["id"]]` vs `ID`).
    upgrade_path = tmp_path / "clust_upgrade_none_to_name"
    upgrade_name = _table_name("clust_upgrade_none_to_name")
    spark.sql(
        f"CREATE TABLE {upgrade_name} (`ID` BIGINT, other BIGINT) "
        f"USING delta LOCATION '{escape_sql_string_literal(str(upgrade_path))}' "
        "TBLPROPERTIES ('delta.dataSkippingNumIndexedCols' = '0')"
    ).collect()
    try:
        _inject_clustering_commit(upgrade_path, [["id"]])
        spark.sql(f"ALTER TABLE {upgrade_name} SET TBLPROPERTIES ('delta.columnMapping.mode' = 'name')").collect()

        detail_row = spark.sql(f"DESCRIBE DETAIL {upgrade_name}").first()
        assert detail_row is not None
        assert list(detail_row["clusteringColumns"]) == ["ID"]

        spark.sql(f"INSERT INTO {upgrade_name} VALUES (7L, 100L), (19L, 200L)").collect()
        commits = _commits(upgrade_path)
        latest_adds = [a["add"] for a in commits[max(commits)] if "add" in a]
        assert len(latest_adds) == 1
        stats = json.loads(latest_adds[0]["stats"])
        assert stats["minValues"] == {"ID": 7}
        assert stats["maxValues"] == {"ID": 19}
        assert stats["nullCount"] == {"ID": 0}

        # Schema evolution adding an unrelated column must succeed (clustering column still present).
        spark.sql(f"ALTER TABLE {upgrade_name} ADD COLUMNS (note STRING)").collect()
        # Dropping the clustering column must still be rejected despite the case difference.
        with pytest.raises(Exception, match=r"(?i)clustering"):
            spark.sql(f"ALTER TABLE {upgrade_name} DROP COLUMN `ID`").collect()
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {upgrade_name}").collect()


def test_dml_and_replace_where_planning_validation_writes_zero_orphan_parquet_files(spark, tmp_path: Path):
    """UPDATE, DELETE, MERGE, TRUNCATE, and OverwriteIf (`replaceWhere`) must reject invalid
    targets at planning time (unsupported writer protocol, clustering violation, invalid
    row-tracking state) without writing a single orphan `.parquet` file."""
    cases = [
        ("unsupported_protocol", r"(?i)unsupported|feature"),
        ("clustering_missing_dm", r"(?i)domainMetadata|domain metadata|clustering"),
        ("invalid_row_tracking", r"(?i)rowTracking|row tracking|RowTracking"),
    ]
    for label, err_pattern in cases:
        name = _table_name(f"early_dml_{label}")
        path = tmp_path / f"early_dml_{label}"
        spark.sql(
            f"CREATE TABLE {name} (id BIGINT, value STRING) USING delta "
            f"LOCATION '{escape_sql_string_literal(str(path))}'"
        ).collect()
        try:
            spark.sql(f"INSERT INTO {name} VALUES (1, 'a'), (2, 'b')").collect()
            if label == "unsupported_protocol":
                bad_action: dict[str, object] = {
                    "protocol": {
                        "minReaderVersion": 3,
                        "minWriterVersion": 7,
                        "readerFeatures": ["vacuumProtocolCheck"],
                        "writerFeatures": ["vacuumProtocolCheck", "icebergCompatV2", "futureFeature"],
                    }
                }
            elif label == "clustering_missing_dm":
                proto = _effective(path, "protocol")
                bad_action = {
                    "protocol": {
                        **proto,
                        "minWriterVersion": 7,
                        "writerFeatures": ["clustering"],
                    }
                }
            else:
                meta = _effective(path, "metaData")
                bad_action = {
                    "metaData": {
                        **meta,
                        "configuration": {**meta.get("configuration", {}), "delta.enableRowTracking": "true"},
                    }
                }
            next_v = max(_commits(path)) + 1
            (path / "_delta_log" / f"{next_v:020d}.json").write_text(
                json.dumps(bad_action) + "\n",
                encoding="utf-8",
            )

            parquet_before = sorted(p.relative_to(path) for p in path.rglob("*.parquet"))
            commits_before = set(_commits(path))
            assert parquet_before

            for stmt in [
                f"UPDATE {name} SET value = 'updated' WHERE id = 1",
                f"DELETE FROM {name} WHERE id = 1",
                (
                    f"MERGE INTO {name} AS t USING (SELECT 1L AS id, 'm' AS value UNION ALL SELECT 3L, 'c') AS s "
                    "ON t.id = s.id WHEN MATCHED THEN UPDATE SET value = s.value WHEN NOT MATCHED THEN INSERT *"
                ),
                f"TRUNCATE TABLE {name}",
                f"INSERT INTO {name} REPLACE WHERE id = 1 SELECT 1L AS id, 'rw' AS value",
            ]:
                with pytest.raises(Exception, match=err_pattern):
                    spark.sql(stmt).collect()
                assert sorted(p.relative_to(path) for p in path.rglob("*.parquet")) == parquet_before, (label, stmt)
                assert set(_commits(path)) == commits_before, (label, stmt)

            with pytest.raises(Exception, match=err_pattern):
                (
                    spark.createDataFrame([(1, "df_rw")], "id BIGINT, value STRING")
                    .write.format("delta")
                    .mode("overwrite")
                    .option("replaceWhere", "id = 1")
                    .save(str(path))
                )
            assert sorted(p.relative_to(path) for p in path.rglob("*.parquet")) == parquet_before, label
            assert set(_commits(path)) == commits_before, label
        finally:
            spark.sql(f"DROP TABLE IF EXISTS {name}").collect()


def test_overwrite_schema_resets_clustering_and_stats_cleanly(spark, tmp_path: Path):
    """`overwriteSchema=true` preserves clustering and clustering stats when clustering columns
    survive, and clears clustering and avoids stale clustering stats when clustering columns are
    renamed or dropped."""
    name = _table_name("overwrite_schema_clust_stats")
    path = tmp_path / "overwrite_schema_clust_stats"
    spark.sql(
        f"CREATE TABLE {name} (id BIGINT, key BIGINT, value STRING) USING delta "
        f"LOCATION '{escape_sql_string_literal(str(path))}' "
        "TBLPROPERTIES ('delta.dataSkippingNumIndexedCols' = '0')"
    ).collect()
    try:
        spark.sql(f"INSERT INTO {name} VALUES (1, 10, 'a')").collect()
        _inject_clustering_commit(path, [["key"]])

        # 1. Keeping `key` while adding `extra` preserves clustering and collects `key` stats.
        (
            spark.createDataFrame(
                [(2, 20, "b", "x"), (3, 30, "c", "y")],
                "id BIGINT, key BIGINT, value STRING, extra STRING",
            )
            .coalesce(1)
            .write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .save(str(path))
        )
        assert _clustering_columns(path) == [["key"]]
        (add_kept,) = [a["add"] for a in _commits(path)[max(_commits(path))] if "add" in a]
        stats_kept = json.loads(add_kept["stats"])
        assert stats_kept["minValues"] == {"key": 20}
        assert stats_kept["maxValues"] == {"key": 30}

        # 2. Renaming `key` -> `key_renamed` clears clustering to [] and emits no stale `key` stats.
        (
            spark.createDataFrame([(4, 40, "d")], "id BIGINT, key_renamed BIGINT, value STRING")
            .coalesce(1)
            .write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .save(str(path))
        )
        assert _clustering_columns(path) == []
        (add_renamed,) = [a["add"] for a in _commits(path)[max(_commits(path))] if "add" in a]
        stats_renamed = json.loads(add_renamed["stats"])
        assert not stats_renamed.get("minValues")
        assert not stats_renamed.get("maxValues")
        assert not stats_renamed.get("nullCount")
        assert spark.read.format("delta").load(str(path)).collect() == [Row(id=4, key_renamed=40, value="d")]

        # 3. Re-cluster on `id`, then drop `id` via overwriteSchema=true -> clears clustering cleanly.
        _inject_clustering_commit(path, [["id"]])
        (
            spark.createDataFrame([(50, "e")], "key_renamed BIGINT, value STRING")
            .coalesce(1)
            .write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .save(str(path))
        )
        assert _clustering_columns(path) == []
        (add_dropped,) = [a["add"] for a in _commits(path)[max(_commits(path))] if "add" in a]
        stats_dropped = json.loads(add_dropped["stats"])
        assert not stats_dropped.get("minValues")
        assert not stats_dropped.get("maxValues")
        assert not stats_dropped.get("nullCount")
        assert spark.read.format("delta").load(str(path)).collect() == [Row(key_renamed=50, value="e")]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}").collect()


def test_explicit_column_mapping_none_preserved_and_clustering_errors_report_logical_names(spark, tmp_path: Path):
    """Explicit `delta.columnMapping.mode = 'none'` is preserved (even when schema fields carry
    column-mapping annotations) rather than being overridden to `'name'`, and clustering error
    messages on `mode = 'name'` tables report logical column names rather than physical UUIDs."""
    # 1. Explicit `'delta.columnMapping.mode' = 'none'` on a normal table preserves `'none'`.
    plain_name = _table_name("cm_explicit_none")
    plain_path = tmp_path / "cm_explicit_none"
    spark.sql(
        f"CREATE TABLE {plain_name} (id BIGINT, key BIGINT) USING delta "
        f"LOCATION '{escape_sql_string_literal(str(plain_path))}' "
        "TBLPROPERTIES ('delta.columnMapping.mode' = 'none')"
    ).collect()
    try:
        assert _effective(plain_path, "metaData")["configuration"]["delta.columnMapping.mode"] == "none"
        assert "columnMapping" not in (_effective(plain_path, "protocol").get("writerFeatures") or [])
        spark.sql(f"INSERT INTO {plain_name} VALUES (1, 10)").collect()
        assert spark.table(plain_name).collect() == [Row(id=1, key=10)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {plain_name}").collect()

    # 2. Explicit `'delta.columnMapping.mode' = 'none'` with field-level columnMapping annotations
    # must stay in `'none'` mode (logical Parquet names, logical stats keys, logical clustering).
    ann_name = _table_name("cm_explicit_none_annotated")
    ann_path = tmp_path / "cm_explicit_none_annotated"
    spark.sql(
        f"CREATE TABLE {ann_name} (id BIGINT, key BIGINT) USING delta "
        f"LOCATION '{escape_sql_string_literal(str(ann_path))}' "
        "TBLPROPERTIES ('delta.dataSkippingNumIndexedCols' = '0')"
    ).collect()
    try:
        meta = _effective(ann_path, "metaData")
        annotated_schema = {
            "type": "struct",
            "fields": [
                {
                    "name": "id",
                    "type": "long",
                    "nullable": True,
                    "metadata": {
                        "delta.columnMapping.id": 1,
                        "delta.columnMapping.physicalName": "col-explicit-none-id",
                    },
                },
                {
                    "name": "key",
                    "type": "long",
                    "nullable": True,
                    "metadata": {
                        "delta.columnMapping.id": 2,
                        "delta.columnMapping.physicalName": "col-explicit-none-key",
                    },
                },
            ],
        }
        proto = _effective(ann_path, "protocol")
        writer_features = sorted(
            set(proto.get("writerFeatures") or ["appendOnly", "invariants"]) | {"clustering", "domainMetadata"}
        )
        v1 = max(_commits(ann_path)) + 1
        (ann_path / "_delta_log" / f"{v1:020d}.json").write_text(
            json.dumps({"protocol": {**proto, "minWriterVersion": 7, "writerFeatures": writer_features}})
            + "\n"
            + json.dumps(
                {
                    "metaData": {
                        **meta,
                        "schemaString": json.dumps(annotated_schema),
                        "configuration": {
                            **meta["configuration"],
                            "delta.columnMapping.mode": "none",
                        },
                    }
                }
            )
            + "\n"
            + json.dumps(
                {
                    "domainMetadata": {
                        "domain": "delta.clustering",
                        "configuration": json.dumps({"clusteringColumns": [["key"]]}),
                        "removed": False,
                    }
                }
            )
            + "\n",
            encoding="utf-8",
        )

        assert _effective(ann_path, "metaData")["configuration"]["delta.columnMapping.mode"] == "none"
        spark.sql(f"INSERT INTO {ann_name} VALUES (1, 10), (2, 20)").collect()
        (add_v2,) = [a["add"] for a in _commits(ann_path)[max(_commits(ann_path))] if "add" in a]
        stats_v2 = json.loads(add_v2["stats"])
        assert stats_v2["minValues"] == {"key": 10}
        assert stats_v2["maxValues"] == {"key": 20}
        assert "col-explicit-none-key" not in stats_v2["minValues"]
        assert spark.sql(f"DESCRIBE DETAIL {ann_name}").first().clusteringColumns == ["key"]
        assert spark.table(ann_name).orderBy("id").collect() == [Row(id=1, key=10), Row(id=2, key=20)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {ann_name}").collect()

    # 3. Clustering error messages on a column-mapped (`mode = 'name'`) table report logical names
    # (both top-level `key` and nested `s.y`) instead of physical `col-<uuid>` names.
    mapped_name = _table_name("cm_logical_clust_err")
    mapped_path = tmp_path / "cm_logical_clust_err"
    spark.sql(
        f"CREATE TABLE {mapped_name} (id BIGINT, key BIGINT, s STRUCT<x: INT, y: BIGINT>, value STRING) USING delta "
        f"LOCATION '{escape_sql_string_literal(str(mapped_path))}' "
        "TBLPROPERTIES ('delta.columnMapping.mode' = 'name')"
    ).collect()
    try:
        spark.sql(f"INSERT INTO {mapped_name} VALUES (1, 10, named_struct('x', 1, 'y', 100L), 'a')").collect()
        phys_key = _resolve_physical_path(mapped_path, ["key"])
        phys_s_y = _resolve_physical_path(mapped_path, ["s", "y"])
        assert phys_key[0].startswith("col-")
        assert phys_s_y[0].startswith("col-")
        _inject_clustering_commit(mapped_path, [phys_key, phys_s_y])

        with pytest.raises(Exception, match=r"clustering columns") as exc_top:
            spark.sql(f"ALTER TABLE {mapped_name} DROP COLUMNS (key)").collect()
        msg_top = str(exc_top.value)
        assert "key" in msg_top
        assert phys_key[0] not in msg_top
        assert "col-" not in msg_top

        with pytest.raises(Exception, match=r"clustering columns") as exc_nested:
            spark.sql(f"ALTER TABLE {mapped_name} DROP COLUMNS (s)").collect()
        msg_nested = str(exc_nested.value)
        assert "s.y" in msg_nested
        assert phys_s_y[0] not in msg_nested
        assert phys_s_y[1] not in msg_nested
        assert "col-" not in msg_nested
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {mapped_name}").collect()


def test_drop_struct_containing_clustering_column(spark, tmp_path):
    name = _table_name("cluster_parent")
    path = tmp_path / "cluster_parent"
    try:
        spark.sql(
            f"CREATE TABLE {name} (id INT, s STRUCT<x:INT, y:INT>) USING delta CLUSTER BY (s.x) "
            f"LOCATION '{escape_sql_string_literal(str(path))}' TBLPROPERTIES ('delta.columnMapping.mode'='name')"
        ).collect()
        before = _tree(path)
        with pytest.raises(Exception, match=r"DELTA_UNSUPPORTED_DROP_CLUSTERING_COLUMN.*s\.x"):
            spark.sql(f"ALTER TABLE {name} DROP COLUMNS (s)").collect()
        assert _tree(path) == before
        spark.sql(f"ALTER TABLE {name} CLUSTER BY NONE").collect()
        spark.sql(f"ALTER TABLE {name} DROP COLUMNS (s)").collect()
        assert spark.table(name).columns == ["id"]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}").collect()
