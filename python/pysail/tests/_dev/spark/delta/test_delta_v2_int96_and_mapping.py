# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608

"""Default-PR-CI integration tests for Delta v2 checkpoint INT96 stats replay,
nested column-mapping Parquet field IDs and REPLACE continuation, Delta table cache
recreation at the same URL, and direct-path catalogManaged protocol guards.
"""

from __future__ import annotations

import datetime
import json
import shutil
import uuid
from typing import TYPE_CHECKING, Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyspark.sql import Row

from pysail.testing.spark.utils.sql import escape_sql_identifier, escape_sql_string_literal
from pysail.tests._dev.spark.delta.utils import _commits, _effective, _settings

if TYPE_CHECKING:
    from pathlib import Path

    from pyspark.sql import SparkSession


def _write_int96_sidecar(
    path: Path,
    rows: list[tuple[str, datetime.datetime, datetime.datetime, int]],
    *,
    footer_kv: dict[str, str] | None = None,
) -> None:
    """Write a Spark-style v2 checkpoint sidecar with INT96 timestamps and no ARROW:schema."""
    ts_type = pa.timestamp("us")
    add_type = pa.struct(
        [
            pa.field("path", pa.string()),
            pa.field("partitionValues", pa.map_(pa.string(), pa.string())),
            pa.field("size", pa.int64()),
            pa.field("modificationTime", pa.int64()),
            pa.field("dataChange", pa.bool_()),
            pa.field(
                "stats_parsed",
                pa.struct(
                    [
                        pa.field("numRecords", pa.int64()),
                        pa.field("minValues", pa.struct([pa.field("ts", ts_type)])),
                        pa.field("maxValues", pa.struct([pa.field("ts", ts_type)])),
                    ]
                ),
            ),
        ]
    )
    add_values = [
        {
            "path": fname,
            "partitionValues": [],
            "size": size,
            "modificationTime": 1_000,
            "dataChange": True,
            "stats_parsed": {
                "numRecords": 1,
                "minValues": {"ts": min_ts},
                "maxValues": {"ts": max_ts},
            },
        }
        for fname, min_ts, max_ts, size in rows
    ]
    table = pa.table({"add": pa.array(add_values, type=add_type)})
    with pq.ParquetWriter(
        str(path),
        table.schema,
        use_deprecated_int96_timestamps=True,
        store_schema=False,
    ) as writer:
        if footer_kv:
            writer.add_key_value_metadata({k.encode(): v.encode() for k, v in footer_kv.items()})
        writer.write_table(table)


def _create_v2_checkpoint_table_with_int96_sidecar(
    spark: SparkSession,
    table_dir: Path,
    file_specs: list[tuple[str, datetime.datetime, datetime.datetime, datetime.datetime]],
    *,
    footer_kv: dict[str, str] | None = None,
) -> None:
    """Create a Delta table with a v2 checkpoint, then replace its sidecar with an INT96 Parquet file.

    ``file_specs`` entries are ``(file_name, data_ts, sidecar_min_ts, sidecar_max_ts)`` in UTC.
    """
    loc = escape_sql_string_literal(str(table_dir))
    seed_tbl = f"default.int96_seed_{uuid.uuid4().hex[:8]}"
    # First create a normal v2-checkpoint table so Sail generates a valid v2 checkpoint manifest & sidecar.
    try:
        spark.sql(
            f"""
            CREATE TABLE {seed_tbl} (ts TIMESTAMP)
            USING delta
            LOCATION '{loc}'
            TBLPROPERTIES (
                'delta.enableDeletionVectors' = 'true',
                'delta.checkpointPolicy' = 'v2',
                'delta.checkpointInterval' = '1',
                'delta.checkpoint.writeStatsAsStruct' = 'true',
                'delta.checkpoint.writeStatsAsJson' = 'false'
            )
            """
        )
        spark.sql(f"INSERT INTO {seed_tbl} VALUES (TIMESTAMP '2021-06-15 12:00:00')")
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {seed_tbl}")

    # Write real data files with the requested timestamps and update the v2 sidecar to point at them.
    sidecars = sorted((table_dir / "_delta_log" / "_sidecars").glob("*.parquet"))
    assert len(sidecars) == 1, f"expected 1 v2 sidecar, found {sidecars}"
    sidecar_rows: list[tuple[str, datetime.datetime, datetime.datetime, int]] = []
    for fname, data_ts, min_ts, max_ts in file_specs:
        data_file = table_dir / fname
        data_tbl = pa.table({"ts": pa.array([data_ts], type=pa.timestamp("us", tz="UTC"))})
        pq.write_table(data_tbl, str(data_file))
        sidecar_rows.append((fname, min_ts, max_ts, data_file.stat().st_size))

    _write_int96_sidecar(sidecars[0], sidecar_rows, footer_kv=footer_kv)
    # Verify the v2 checkpoint manifest exists so replay reads the rewritten INT96 sidecar.
    ckpt_files = sorted((table_dir / "_delta_log").glob("*.checkpoint.*"))
    assert ckpt_files, "expected v2 checkpoint manifest file"


def test_v2_checkpoint_stats_parsed_only_dv_delete_sort_and_hash(spark: SparkSession, tmp_path: Path) -> None:
    """V2 checkpoints written with writeStatsAsStruct=true & writeStatsAsJson=false reconstruct
    stats_json and execute Merge-on-Read DV DELETE cleanly in both sort and hash replay modes."""
    for strategy in ("sort", "hash"):
        table_dir = tmp_path / f"v2_dv_{strategy}"
        tname = f"default.v2_dv_{strategy}_{uuid.uuid4().hex[:8]}"
        loc = escape_sql_string_literal(str(table_dir))
        try:
            spark.sql(
                f"""
                CREATE TABLE {tname} (id BIGINT)
                USING delta
                LOCATION '{loc}'
                OPTIONS ('deltaLogReplayStrategy' '{strategy}')
                TBLPROPERTIES (
                    'delta.enableDeletionVectors' = 'true',
                    'delta.checkpointPolicy' = 'v2',
                    'delta.checkpointInterval' = '1',
                    'delta.checkpoint.writeStatsAsStruct' = 'true',
                    'delta.checkpoint.writeStatsAsJson' = 'false'
                )
                """
            )
            spark.sql(f"INSERT INTO {tname} VALUES (1), (2), (3)")
            sidecars = sorted((table_dir / "_delta_log" / "_sidecars").glob("*.parquet"))
            assert sidecars, f"expected v2 sidecar for {strategy}"
            sidecar_tbl = pq.read_table(str(sidecars[0]))
            add_struct = sidecar_tbl.column("add").combine_chunks()
            assert "stats_parsed" in [f.name for f in add_struct.type]
            if "stats" in [f.name for f in add_struct.type]:
                assert all(v is None for v in add_struct.field("stats").to_pylist())

            # Metadata-as-data read with filter uses reconstructed stats without error.
            filtered = (
                spark.read.format("delta")
                .option("metadataAsDataRead", "true")
                .option("deltaLogReplayStrategy", strategy)
                .load(str(table_dir))
                .where("id = 2")
                .collect()
            )
            assert filtered == [Row(id=2)]

            # DV DELETE reads reconstructed stats_json and writes a DV Add with tightBounds=false.
            spark.sql(f"DELETE FROM {tname} WHERE id = 2")
            remaining = spark.sql(f"SELECT id FROM {tname} ORDER BY id").collect()
            assert remaining == [Row(id=1), Row(id=3)]

            commits = _commits(table_dir)
            last_ver = max(commits)
            dv_adds = [a["add"] for a in commits[last_ver] if "add" in a]
            assert len(dv_adds) == 1
            assert dv_adds[0]["deletionVector"]["cardinality"] == 1
            stats = json.loads(dv_adds[0]["stats"])
            assert stats["numRecords"] == 3
            assert stats["tightBounds"] is False
        finally:
            spark.sql(f"DROP TABLE IF EXISTS {tname}")


def test_v2_checkpoint_far_dated_int96_sidecar_no_overflow(spark: SparkSession, tmp_path: Path) -> None:
    """Far-dated Spark INT96 timestamps (1500-01-01, 2021-06-15, 9999-12-31) in v2 sidecars
    without ARROW:schema are coerced to microseconds without i64 nanosecond overflow in both
    sort and hash replay modes, for both SELECT data skipping and DV DELETE."""
    ts_1500 = datetime.datetime(1500, 1, 1, 0, 0, 0)  # noqa: DTZ001
    ts_2021 = datetime.datetime(2021, 6, 15, 12, 0, 0)  # noqa: DTZ001
    ts_9999 = datetime.datetime(9999, 12, 31, 23, 59, 59)  # noqa: DTZ001
    specs = [
        ("part-1.parquet", ts_1500, ts_1500, ts_1500),
        ("part-2.parquet", ts_2021, ts_2021, ts_2021),
        ("part-3.parquet", ts_9999, ts_9999, ts_9999),
    ]

    with _settings(spark, **{"spark.sql.session.timeZone": "UTC"}):
        for strategy in ("sort", "hash"):
            table_dir = tmp_path / f"int96_far_{strategy}"
            tname = f"default.int96_far_{strategy}_{uuid.uuid4().hex[:8]}"
            _create_v2_checkpoint_table_with_int96_sidecar(spark, table_dir, specs)
            # Confirm sidecar really uses INT96 physical type and omits ARROW:schema.
            sidecar = next((table_dir / "_delta_log" / "_sidecars").glob("*.parquet"))
            pf = pq.ParquetFile(str(sidecar))
            assert b"ARROW:schema" not in (pf.metadata.metadata or {})
            int96_cols = [
                pf.schema.column(i).path for i in range(len(pf.schema)) if pf.schema.column(i).physical_type == "INT96"
            ]
            assert any("minValues" in c and c.endswith(".ts") for c in int96_cols)
            assert any("maxValues" in c and c.endswith(".ts") for c in int96_cols)

            for literal in ("1500-01-01 00:00:00", "2021-06-15 12:00:00", "9999-12-31 23:59:59"):
                rows = (
                    spark.read.format("delta")
                    .option("metadataAsDataRead", "true")
                    .option("deltaLogReplayStrategy", strategy)
                    .load(str(table_dir))
                    .where(f"ts = TIMESTAMP '{literal}'")
                    .collect()
                )
                assert len(rows) == 1, f"strategy={strategy} literal={literal} got={rows}"

            # Register with explicit replay strategy and run DV DELETE on part-2 to verify
            # stats_json reconstruction preserves the exact timestamp ISO string on commit.
            loc = escape_sql_string_literal(str(table_dir))
            try:
                spark.sql(
                    f"""
                    CREATE TABLE {tname}
                    USING delta
                    LOCATION '{loc}'
                    OPTIONS ('deltaLogReplayStrategy' '{strategy}')
                    """
                )
                spark.sql(f"DELETE FROM {tname} WHERE ts = TIMESTAMP '2021-06-15 12:00:00'")
                remaining = spark.sql(f"SELECT CAST(ts AS STRING) AS s FROM {tname} ORDER BY s").collect()
                assert [r.s for r in remaining] == ["1500-01-01 00:00:00", "9999-12-31 23:59:59"]
            finally:
                spark.sql(f"DROP TABLE IF EXISTS {tname}")


def test_v2_checkpoint_legacy_int96_nulls_pre_1900_bounds(spark: SparkSession, tmp_path: Path) -> None:
    """Spark legacy-calendar INT96 sidecars (`org.apache.spark.legacyINT96`) null pre-1900
    min/max bounds so proleptic-Gregorian filters never falsely prune rows, while keeping
    post-1900 bounds intact."""
    # Spark hybrid calendar writes 1500-01-01 as 1500-01-10 in INT96; data file stores 1500-01-01.
    ts_1500_data = datetime.datetime(1500, 1, 1, 0, 0, 0)  # noqa: DTZ001
    ts_1500_legacy_stat = datetime.datetime(1500, 1, 10, 0, 0, 0)  # noqa: DTZ001
    ts_2000 = datetime.datetime(2000, 1, 1, 0, 0, 0)  # noqa: DTZ001
    specs = [
        ("part-1.parquet", ts_1500_data, ts_1500_legacy_stat, ts_1500_legacy_stat),
        ("part-2.parquet", ts_2000, ts_2000, ts_2000),
    ]
    footer_kv = {
        "org.apache.spark.version": "3.5.0",
        "org.apache.spark.legacyINT96": "",
        "org.apache.spark.timeZone": "UTC",
    }

    with _settings(spark, **{"spark.sql.session.timeZone": "UTC"}):
        for strategy in ("sort", "hash"):
            table_dir = tmp_path / f"int96_legacy_{strategy}"
            tname = f"default.int96_legacy_{strategy}_{uuid.uuid4().hex[:8]}"
            _create_v2_checkpoint_table_with_int96_sidecar(spark, table_dir, specs, footer_kv=footer_kv)

            # Querying ts = 1500-01-01 MUST NOT be pruned even though raw INT96 stat says 1500-01-10!
            rows_1500 = (
                spark.read.format("delta")
                .option("metadataAsDataRead", "true")
                .option("deltaLogReplayStrategy", strategy)
                .load(str(table_dir))
                .where("ts = TIMESTAMP '1500-01-01 00:00:00'")
                .collect()
            )
            assert len(rows_1500) == 1, f"false pruning under strategy={strategy}: {rows_1500}"

            # Post-1900 row is also found cleanly.
            rows_2000 = (
                spark.read.format("delta")
                .option("metadataAsDataRead", "true")
                .option("deltaLogReplayStrategy", strategy)
                .load(str(table_dir))
                .where("ts = TIMESTAMP '2000-01-01 00:00:00'")
                .collect()
            )
            assert len(rows_2000) == 1

            # Also confirm DV DELETE on the pre-1900 file succeeds (null bounds do not crash stats_json).
            loc = escape_sql_string_literal(str(table_dir))
            try:
                spark.sql(
                    f"""
                    CREATE TABLE {tname}
                    USING delta
                    LOCATION '{loc}'
                    OPTIONS ('deltaLogReplayStrategy' '{strategy}')
                    """
                )
                spark.sql(f"DELETE FROM {tname} WHERE ts = TIMESTAMP '1500-01-01 00:00:00'")
                rem = spark.sql(f"SELECT CAST(ts AS STRING) AS s FROM {tname}").collect()
                assert [r.s for r in rem] == ["2000-01-01 00:00:00"]
            finally:
                spark.sql(f"DROP TABLE IF EXISTS {tname}")


def _collect_field_ids(schema_node: dict[str, Any]) -> list[int]:
    ids: list[int] = []
    for f in schema_node.get("fields", []):
        md = f.get("metadata") or {}
        if "delta.columnMapping.id" in md:
            ids.append(int(md["delta.columnMapping.id"]))
        ft = f.get("type")
        if isinstance(ft, dict):
            if ft.get("type") == "struct":
                ids.extend(_collect_field_ids(ft))
            elif ft.get("type") == "array" and isinstance(ft.get("elementType"), dict):
                ids.extend(_collect_field_ids(ft["elementType"]))
            elif ft.get("type") == "map":
                if isinstance(ft.get("keyType"), dict):
                    ids.extend(_collect_field_ids(ft["keyType"]))
                if isinstance(ft.get("valueType"), dict):
                    ids.extend(_collect_field_ids(ft["valueType"]))
    return ids


def test_nested_column_mapping_parquet_field_ids_and_replace_continuation(spark: SparkSession, tmp_path: Path) -> None:
    """Nested STRUCT/ARRAY/MAP Parquet field IDs match delta.columnMapping.id, and REPLACE TABLE
    continues column IDs monotonically above old maxColumnId while replacing properties, comment,
    clustering, and ignoring dynamic partition overwrite mode."""
    table_dir = tmp_path / "nested_cm_replace"
    tname = f"default.nested_cm_replace_{uuid.uuid4().hex[:8]}"
    loc = escape_sql_string_literal(str(table_dir))
    try:
        spark.sql(
            f"""
            CREATE TABLE {tname} (
                id INT,
                info STRUCT<a: INT, arr: ARRAY<STRUCT<c: STRING>>, m: MAP<STRING, STRUCT<d: BIGINT>>>,
                p STRING
            )
            USING delta
            LOCATION '{loc}'
            PARTITIONED BY (p)
            COMMENT 'initial comment'
            TBLPROPERTIES (
                'delta.columnMapping.mode' = 'name',
                'custom.old' = 'v1'
            )
            """
        )
        spark.sql(
            f"""
            INSERT INTO {tname}
            SELECT
                1 AS id,
                named_struct(
                    'a', 10,
                    'arr', array(named_struct('c', 'hello')),
                    'm', map('k', named_struct('d', 99L))
                ) AS info,
                'p1' AS p
            """
        )
        meta0 = _effective(table_dir, "metaData")
        schema0 = json.loads(meta0["schemaString"])
        old_ids = _collect_field_ids(schema0)
        old_max_id = int(meta0["configuration"]["delta.columnMapping.maxColumnId"])
        assert old_ids
        assert max(old_ids) <= old_max_id

        # Inspect written Parquet file schema directly to verify nested PARQUET:field_id matches Delta IDs.
        data_files = [p for p in table_dir.rglob("*.parquet") if "_delta_log" not in p.parts]
        assert data_files
        arrow_schema = pq.ParquetFile(str(data_files[0])).schema_arrow
        pq_field_ids: set[int] = set()

        def _walk_arrow(field: pa.Field) -> None:
            if field.metadata and b"PARQUET:field_id" in field.metadata:
                pq_field_ids.add(int(field.metadata[b"PARQUET:field_id"]))
            t = field.type
            if pa.types.is_struct(t):
                for child in t:
                    _walk_arrow(child)
            elif pa.types.is_list(t) or pa.types.is_large_list(t):
                _walk_arrow(t.value_field)
            elif pa.types.is_map(t):
                _walk_arrow(t.key_field)
                _walk_arrow(t.item_field)

        for top_field in arrow_schema:
            _walk_arrow(top_field)
        expected_pq_ids = set(old_ids)
        assert expected_pq_ids.issubset(pq_field_ids), f"missing field_ids: {expected_pq_ids - pq_field_ids}"

        # REPLACE TABLE under dynamic partition overwrite mode must still do a full table replacement,
        # advance every new nested columnMapping.id > old_max_id, replace config & comment, and enable clustering!
        with _settings(spark, **{"spark.sql.sources.partitionOverwriteMode": "dynamic"}):
            spark.sql(
                f"""
                CREATE OR REPLACE TABLE {tname} (
                    new_id INT,
                    nested_new STRUCT<x: BIGINT, sub: ARRAY<STRUCT<y: STRING>>>
                )
                USING delta
                LOCATION '{loc}'
                COMMENT 'replaced comment'
                TBLPROPERTIES (
                    'delta.columnMapping.mode' = 'name',
                    'delta.feature.clustering' = 'supported',
                    'custom.new' = 'v2'
                )
                """
            )
            spark.sql(
                f"""
                INSERT INTO {tname}
                SELECT
                    2 AS new_id,
                    named_struct('x', 42L, 'sub', array(named_struct('y', 'world'))) AS nested_new
                """
            )

        meta1 = _effective(table_dir, "metaData")
        proto1 = _effective(table_dir, "protocol")
        schema1 = json.loads(meta1["schemaString"])
        new_ids = _collect_field_ids(schema1)
        new_max_id = int(meta1["configuration"]["delta.columnMapping.maxColumnId"])
        assert all(cid > old_max_id for cid in new_ids), f"expected all IDs > {old_max_id}, got {new_ids}"
        assert new_max_id >= max(new_ids)
        assert meta1.get("description") == "replaced comment"
        assert meta1["configuration"].get("custom.new") == "v2"
        assert "custom.old" not in meta1["configuration"]
        assert {"clustering", "domainMetadata"} <= set(proto1.get("writerFeatures") or [])
        assert spark.sql(f"SELECT new_id, nested_new.x, nested_new.sub[0].y FROM {tname}").collect() == [
            Row(new_id=2, x=42, y="world")
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {tname}")


def test_delta_table_cache_reloads_on_v0_drop_and_recreate_at_same_url(spark: SparkSession, tmp_path: Path) -> None:
    """Dropping and recreating a v0 Delta table at the exact same URL invalidates DeltaTableCache."""
    table_dir = tmp_path / "recreated_v0"
    loc_ident = escape_sql_identifier(str(table_dir))

    spark.createDataFrame([Row(id=1, label="first")]).write.format("delta").mode("overwrite").save(str(table_dir))
    assert spark.sql(f"SELECT id, label FROM delta.`{loc_ident}`").collect() == [Row(id=1, label="first")]

    # Wipe the directory and create a brand-new v0 Delta table with a different schema at the same URL.
    shutil.rmtree(table_dir)
    spark.createDataFrame([Row(code=99, tag="second")]).write.format("delta").mode("overwrite").save(str(table_dir))
    assert spark.sql(f"SELECT code, tag FROM delta.`{loc_ident}`").collect() == [Row(code=99, tag="second")]


def test_delta_table_cache_reloads_on_checkpoint_only_drop_and_recreate(spark: SparkSession, tmp_path: Path) -> None:
    """Dropping and recreating a checkpoint-only Delta table (expired JSON commits) at the same URL
    and version invalidates DeltaTableCache via planner-observed table_id."""
    table_dir = tmp_path / "recreated_ckpt_only"
    loc = escape_sql_string_literal(str(table_dir))

    def _create_checkpoint_only_v1(cols_ddl: str, values_sql: str) -> None:
        tname = f"default.ckpt_recreate_{uuid.uuid4().hex[:8]}"
        try:
            spark.sql(
                f"""
                CREATE TABLE {tname} ({cols_ddl})
                USING delta
                LOCATION '{loc}'
                TBLPROPERTIES ('delta.checkpointInterval' = '1')
                """
            )
            spark.sql(f"INSERT INTO {tname} VALUES {values_sql}")
        finally:
            spark.sql(f"DROP TABLE IF EXISTS {tname}")
        log_dir = table_dir / "_delta_log"
        assert (log_dir / "00000000000000000001.checkpoint.parquet").exists()
        for json_file in log_dir.glob("*.json"):
            json_file.unlink()
        assert list(log_dir.glob("*.json")) == []

    _create_checkpoint_only_v1("id INT, label STRING", "(1, 'first')")
    first = (
        spark.read.format("delta")
        .option("metadataAsDataRead", "true")
        .load(str(table_dir))
        .select("id", "label")
        .collect()
    )
    assert first == [Row(id=1, label="first")]

    shutil.rmtree(table_dir)
    _create_checkpoint_only_v1("code BIGINT, tag STRING", "(99, 'second')")
    second = (
        spark.read.format("delta")
        .option("metadataAsDataRead", "true")
        .load(str(table_dir))
        .select("code", "tag")
        .collect()
    )
    assert second == [Row(code=99, tag="second")]


def test_metadata_as_data_skips_stats_parsed_projection_when_stats_json_complete(
    spark: SparkSession, tmp_path: Path
) -> None:
    """Metadata-as-data replay omits `__sail_delta_stats_parsed` when Parquet checkpoint row-group
    null counts prove every `add` row has non-null `add.stats`, and falls back when any `add.stats`
    is null."""
    table_dir = tmp_path / "mad_stats_parsed_elision"
    loc = escape_sql_string_literal(str(table_dir))
    tname = f"default.mad_stats_elide_{uuid.uuid4().hex[:8]}"
    try:
        spark.sql(
            f"""
            CREATE TABLE {tname} (id BIGINT)
            USING delta
            LOCATION '{loc}'
            TBLPROPERTIES (
                'delta.checkpointInterval' = '2',
                'delta.checkpoint.writeStatsAsStruct' = 'true',
                'delta.checkpoint.writeStatsAsJson' = 'true'
            )
            """
        )
        spark.sql(f"INSERT INTO {tname} VALUES (1)")
        spark.sql(f"INSERT INTO {tname} VALUES (2)")
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {tname}")

    ckpt_path = table_dir / "_delta_log" / "00000000000000000002.checkpoint.parquet"
    assert ckpt_path.exists()
    ckpt_tbl = pq.read_table(str(ckpt_path))
    add_col = ckpt_tbl.column("add").combine_chunks()
    add_field_names = [f.name for f in add_col.type]
    assert "stats" in add_field_names
    assert "stats_parsed" in add_field_names

    # 1. All `add` rows have non-null `add.stats` and `add.stats_parsed`: filtered replay passes
    #    sub-column-pruned `stats_parsed` directly without the legacy `__sail_delta_stats_parsed`
    #    JSON re-serialization fallback.
    for strategy in ("hash", "sort"):
        view = f"v_mad_complete_{strategy}_{uuid.uuid4().hex[:6]}"
        (
            spark.read.format("delta")
            .option("metadataAsDataRead", "true")
            .option("deltaLogReplayStrategy", strategy)
            .load(str(table_dir))
            .createOrReplaceTempView(view)
        )
        plan = "\n".join(r[0] for r in spark.sql(f"EXPLAIN SELECT id FROM {view} WHERE id = 2").collect())
        assert "DeltaLogReplayExec" in plan
        assert "__sail_delta_stats_parsed" not in plan, f"unexpected stats_parsed fallback ({strategy}):\n{plan}"
        assert "as stats_parsed" in plan, f"expected direct stats_parsed passthrough ({strategy}):\n{plan}"
        assert spark.sql(f"SELECT id FROM {view} WHERE id = 2").collect() == [Row(id=2)]

    # 2. Null out `add.stats` on one `add` row in a copy while keeping `add.stats_parsed` -> direct
    #    `stats_parsed` passthrough handles both rows without falling back to JSON re-serialization.
    mixed_dir = tmp_path / "mad_stats_parsed_mixed"
    shutil.copytree(table_dir, mixed_dir)
    mixed_ckpt = mixed_dir / "_delta_log" / "00000000000000000002.checkpoint.parquet"
    rows = ckpt_tbl.to_pylist()
    nulled = 0
    for row in rows:
        if row.get("add") is not None and nulled == 0:
            row["add"]["stats"] = None
            nulled += 1
    assert nulled == 1
    mixed_tbl = pa.Table.from_pylist(rows, schema=ckpt_tbl.schema)
    pq.write_table(mixed_tbl, str(mixed_ckpt))

    for strategy in ("hash", "sort"):
        view = f"v_mad_mixed_{strategy}_{uuid.uuid4().hex[:6]}"
        (
            spark.read.format("delta")
            .option("metadataAsDataRead", "true")
            .option("deltaLogReplayStrategy", strategy)
            .load(str(mixed_dir))
            .createOrReplaceTempView(view)
        )
        plan = "\n".join(r[0] for r in spark.sql(f"EXPLAIN SELECT id FROM {view} WHERE id = 2").collect())
        assert "DeltaLogReplayExec" in plan
        assert "__sail_delta_stats_parsed" not in plan, f"unexpected JSON fallback ({strategy}):\n{plan}"
        assert "as stats_parsed" in plan, f"expected direct stats_parsed passthrough ({strategy}):\n{plan}"
        assert spark.sql(f"SELECT id FROM {view} WHERE id = 1").collect() == [Row(id=1)]
        assert spark.sql(f"SELECT id FROM {view} WHERE id = 2").collect() == [Row(id=2)]


def test_direct_path_refuses_catalog_managed_filesystem_commits(spark: SparkSession, tmp_path: Path) -> None:
    """Direct path writes refuse committing to a catalogManaged table and refuse enabling
    catalogManaged via a filesystem ALTER TABLE commit."""
    # 1. Pre-existing v0 table with catalogManaged protocol feature cannot be written via path SQL.
    cm_dir = tmp_path / "cm_direct_path"
    log_dir = cm_dir / "_delta_log"
    log_dir.mkdir(parents=True)
    v0_actions = [
        {
            "commitInfo": {
                "timestamp": 1_000,
                "inCommitTimestamp": 1_000,
                "operation": "CREATE TABLE",
            }
        },
        {
            "protocol": {
                "minReaderVersion": 3,
                "minWriterVersion": 7,
                "readerFeatures": ["catalogManaged", "vacuumProtocolCheck"],
                "writerFeatures": [
                    "appendOnly",
                    "invariants",
                    "catalogManaged",
                    "inCommitTimestamp",
                    "vacuumProtocolCheck",
                ],
            }
        },
        {
            "metaData": {
                "id": str(uuid.uuid4()),
                "format": {"provider": "parquet", "options": {}},
                "schemaString": json.dumps(
                    {"type": "struct", "fields": [{"name": "id", "type": "integer", "nullable": True, "metadata": {}}]}
                ),
                "partitionColumns": [],
                "configuration": {
                    "delta.feature.catalogManaged": "supported",
                    "delta.enableInCommitTimestamps": "true",
                },
                "createdTime": 1_000,
            }
        },
    ]
    (log_dir / "00000000000000000000.json").write_text("".join(json.dumps(a) + "\n" for a in v0_actions))
    with pytest.raises(Exception, match=r"(?i)catalog-managed|catalogManaged|managed catalog"):
        spark.createDataFrame([Row(id=1)]).write.format("delta").mode("append").save(str(cm_dir))
    assert sorted(_commits(cm_dir).keys()) == [0]

    # 2. Normal filesystem Delta table refuses ALTER TABLE enabling catalogManaged.
    fs_dir = tmp_path / "fs_refuse_enable_cm"
    fs_loc = escape_sql_string_literal(str(fs_dir))
    fs_tbl = f"default.fs_refuse_cm_{uuid.uuid4().hex[:8]}"
    try:
        spark.sql(f"CREATE TABLE {fs_tbl} (id INT) USING delta LOCATION '{fs_loc}'")
        with pytest.raises(Exception, match=r"(?i)catalog-managed|catalogManaged|cannot|unsupported"):
            spark.sql(f"ALTER TABLE {fs_tbl} SET TBLPROPERTIES ('delta.feature.catalogManaged' = 'supported')")
        assert sorted(_commits(fs_dir).keys()) == [0]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {fs_tbl}")
