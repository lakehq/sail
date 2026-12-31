# SPDX-License-Identifier: Apache-2.0
# ruff: noqa: S608

import json
import re
import shutil

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from pysail.testing.spark.session import spark_connect_server, spark_session_factory
from pysail.testing.spark.utils.sql import escape_sql_identifier
from pysail.tests._dev.spark.delta.utils import _commits, _settings

_ALL_FILES = "spark.databricks.delta.allFilesInCrc.enabled"


@pytest.fixture
def local_replay_spark(request):
    with spark_connect_server(envs=request.param) as server, spark_session_factory(server.remote) as sessions:
        yield sessions.create()


def _physical_plan(spark, query, *, cost=False):
    prefix = "EXPLAIN COST" if cost else "EXPLAIN"
    text = spark.sql(f"{prefix} {query}").first()[0]
    _, marker, plan = text.partition("== Physical Plan ==")
    assert marker, text
    return plan


def test_replay_without_all_files_estimates_rows_from_crc(spark, tmp_path):
    """Replay without allFiles in .crc estimates rows from tableSizeBytes instead of 1000."""
    big_path = tmp_path / "big_no_allfiles"
    small_path = tmp_path / "small_dim"
    with _settings(spark, **{_ALL_FILES: "false"}):
        spark.range(20000, numPartitions=1).selectExpr("int(id) as k", "repeat('x', 80) as payload").write.format(
            "delta"
        ).save(str(big_path))
        spark.range(5, numPartitions=1).selectExpr("int(id) as k", "id * 10 as v").write.format("delta").save(
            str(small_path)
        )
    spark.read.format("delta").option("metadataAsDataRead", "true").load(str(big_path)).createOrReplaceTempView(
        "big_no_af"
    )
    spark.read.format("delta").option("metadataAsDataRead", "true").load(str(small_path)).createOrReplaceTempView(
        "small_no_af"
    )
    try:
        plan = _physical_plan(spark, "SELECT k, payload FROM big_no_af", cost=True)
        match = re.search(r"DeltaScanByAddsExec\(.*?statistics=\[Rows=Inexact\((\d+)\)", plan)
        assert match is not None, plan
        assert int(match.group(1)) > 1000, plan

        joined = spark.sql("SELECT b.k, s.v FROM big_no_af b JOIN small_no_af s ON b.k = s.k").collect()
        assert sorted(joined) == [(i, i * 10) for i in range(5)]
    finally:
        spark.catalog.dropTempView("big_no_af")
        spark.catalog.dropTempView("small_no_af")


def test_replay_checkpoint_stats_parsed_passthrough_and_parquet_pushdown(spark, tmp_path):
    """Direct stats_parsed passthrough (writeStatsAsJson=false) + checkpoint Parquet pushdown."""
    path = tmp_path / "ckpt_no_json"
    with _settings(spark, **{_ALL_FILES: "false"}):
        # Write 2 commits with checkpointInterval=1 and writeStatsAsJson=false so checkpoint has stats_parsed only,
        # then write a tail commit after the checkpoint.
        (
            spark.range(0, 10, numPartitions=1)
            .selectExpr("int(id) as id", "'p0' as part", "concat('alpha_', cast(id as string)) as name")
            .write.format("delta")
            .partitionBy("part")
            .option("delta.checkpointInterval", "2")
            .option("delta.checkpoint.writeStatsAsJson", "false")
            .option("delta.checkpoint.writeStatsAsStruct", "true")
            .save(str(path))
        )
        (
            spark.range(10, 20, numPartitions=1)
            .selectExpr("int(id) as id", "'p1' as part", "concat('beta_', cast(id as string)) as name")
            .write.format("delta")
            .mode("append")
            .save(str(path))
        )
        # v2 triggers checkpoint; v3 is a JSON commit tail.
        (
            spark.range(20, 30, numPartitions=1)
            .selectExpr("int(id) as id", "'p2' as part", "concat('gamma_', cast(id as string)) as name")
            .write.format("delta")
            .mode("append")
            .save(str(path))
        )
        (
            spark.range(30, 40, numPartitions=1)
            .selectExpr("int(id) as id", "'p3' as part", "concat('delta_', cast(id as string)) as name")
            .write.format("delta")
            .mode("append")
            .save(str(path))
        )

    assert list((path / "_delta_log").glob("*.checkpoint.parquet")), "expected checkpoint parquet file"

    spark.read.format("delta").option("metadataAsDataRead", "true").load(str(path)).createOrReplaceTempView("ckpt_tbl")
    try:
        # Query hitting checkpoint row via stats_parsed
        assert sorted(spark.sql("SELECT id FROM ckpt_tbl WHERE id = 15").collect()) == [(15,)]
        # Query hitting JSON commit tail row
        assert sorted(spark.sql("SELECT id FROM ckpt_tbl WHERE id = 35").collect()) == [(35,)]
        # Query with partition + data filter should push predicate down to checkpoint Parquet scan
        plan = _physical_plan(spark, "SELECT id FROM ckpt_tbl WHERE part = 'p1' AND id >= 15")
        assert "predicate=" in plan, plan
        assert sorted(spark.sql("SELECT id FROM ckpt_tbl WHERE part = 'p1' AND id >= 15").collect()) == [
            (i,) for i in range(15, 20)
        ]
    finally:
        spark.catalog.dropTempView("ckpt_tbl")


def test_non_partition_ndv_derived_from_add_stats(spark, tmp_path):
    """Zero-I/O NDV derivation for boolean, constant string, and integer columns."""
    path = tmp_path / "ndv_tbl"
    (
        spark.range(0, 10, numPartitions=1)
        .selectExpr("int(id) as code", "id % 2 = 0 as flag", "'open' as status")
        .write.format("delta")
        .save(str(path))
    )
    (
        spark.range(5, 15, numPartitions=1)
        .selectExpr("int(id) as code", "id % 2 = 1 as flag", "'closed' as status")
        .write.format("delta")
        .mode("append")
        .save(str(path))
    )
    spark.read.format("delta").option("metadataAsDataRead", "false").load(str(path)).createOrReplaceTempView("ndv_tbl")
    try:
        plan = _physical_plan(spark, "SELECT code, flag, status FROM ndv_tbl", cost=True)
        # code: [0..14] -> domain width 15; flag: boolean -> 2; status: 2 constant files -> 2
        assert "Distinct=Inexact(15)" in plan, plan
        assert "Distinct=Inexact(2)" in plan, plan
    finally:
        spark.catalog.dropTempView("ndv_tbl")


def test_replay_read_option(spark, tmp_path):
    path = str(tmp_path / "replay_read_option")
    with _settings(spark, **{_ALL_FILES: "false"}):
        spark.range(0, 5, numPartitions=1).write.format("delta").save(path)
        spark.range(5, 10, numPartitions=1).write.format("delta").mode("append").save(path)

    # A large size hint must not implicitly switch an ordinary read to Replay.
    checksum = tmp_path / "replay_read_option" / "_delta_log" / f"{1:020}.crc"
    crc = json.loads(checksum.read_text(encoding="utf-8"))
    crc.pop("fileSizeHistogram", None)
    crc["tableSizeBytes"] = 16 * 1024**3
    checksum.write_text(json.dumps(crc), encoding="utf-8")

    for options, replay in [
        ({}, False),
        ({"metadataAsDataRead": "false"}, False),
        ({"metadataAsDataRead": "true"}, True),
    ]:
        spark.read.format("delta").options(**options).load(path).createOrReplaceTempView("replay_read_option")
        try:
            query = "SELECT id FROM replay_read_option"
            plan = _physical_plan(spark, query)
            assert ("DeltaScanByAddsExec" in plan) == replay, plan
            assert sorted(spark.sql(query).collect()) == [(i,) for i in range(10)]
        finally:
            spark.catalog.dropTempView("replay_read_option")


@pytest.mark.parametrize("mode", ["append", "overwrite"])
def test_crc_all_files_keeps_distributed_replay(spark, tmp_path, mode):
    source = tmp_path / "source"
    with _settings(spark, **{_ALL_FILES: "true"}):
        for start in (0, 5, 10):
            (
                spark.range(start, start + 5, numPartitions=1)
                .write.format("delta")
                .mode(mode)
                .option("delta.checkpointInterval", "2")
                .save(str(source))
            )

    # Plan a cold read. The checksum lists active files but omits checkpoint tombstones.
    path = shutil.copytree(source, tmp_path / "cold")
    log = path / "_delta_log"
    crc = json.loads((log / f"{2:020}.crc").read_text(encoding="utf-8"))
    assert len(crc["allFiles"]) == (1 if mode == "overwrite" else 3)
    checkpoint = pq.read_table(log / f"{2:020}.checkpoint.parquet", columns=["remove"])
    assert len(checkpoint) - checkpoint["remove"].null_count == (2 if mode == "overwrite" else 0)

    spark.read.format("delta").option("metadataAsDataRead", "true").load(str(path)).createOrReplaceTempView("af_replay")
    try:
        plan = _physical_plan(spark, "SELECT id FROM af_replay")
        assert "DeltaScanByAddsExec" in plan, plan
        assert "DeltaLogReplayExec" in plan, plan
        expected = range(10, 15) if mode == "overwrite" else range(15)
        assert sorted(spark.sql("SELECT id FROM af_replay").collect()) == [(i,) for i in expected]
    finally:
        spark.catalog.dropTempView("af_replay")


def test_optimize_and_reorg_with_and_without_deletion_vectors(spark, tmp_path):
    """A single file needs no rewrite until PURGE has a deletion vector to materialize."""
    path = tmp_path / "maint_crc"
    table = f"delta.`{escape_sql_identifier(str(path))}`"
    spark.range(0, 100, numPartitions=1).write.format("delta").option("delta.enableDeletionVectors", "true").save(
        str(path)
    )

    # Single file with 0 DVs -> OPTIMIZE rewrites no files.
    opt_row = spark.sql(f"OPTIMIZE {table}").first()
    assert opt_row["metrics"]["numFilesAdded"] == 0
    assert opt_row["metrics"]["numFilesRemoved"] == 0

    # Zero DVs and no column mapping -> REORG APPLY (PURGE) rewrites no files.
    reorg_noop = spark.sql(f"REORG TABLE {table} APPLY (PURGE)").first()
    assert reorg_noop["metrics"]["numFilesAdded"] == 0
    assert reorg_noop["metrics"]["numFilesRemoved"] == 0

    # Create a DV via DELETE, then REORG APPLY (PURGE) must purge the DV.
    spark.sql(f"DELETE FROM {table} WHERE id < 50").collect()
    reorg_purge = spark.sql(f"REORG TABLE {table} APPLY (PURGE)").first()
    assert reorg_purge["metrics"]["numFilesRemoved"] == 1
    assert reorg_purge["metrics"]["numFilesAdded"] == 1
    assert sorted(spark.sql(f"SELECT id FROM {table}").collect()) == [(i,) for i in range(50, 100)]


@pytest.mark.parametrize("stats_as_struct", [False, True], ids=["json", "struct"])
def test_checkpoint_partition_summary_stats_on_replay(spark, tmp_path, stats_as_struct):
    """Narrow checkpoint partition summary supplies pruned row count & partition NDV on Replay."""
    path = tmp_path / "part_summary"
    with _settings(spark, **{_ALL_FILES: "false"}):
        (
            spark.range(0, 100, numPartitions=1)
            .selectExpr("id", "'a' as part")
            .write.format("delta")
            .partitionBy("part")
            .option("delta.checkpointInterval", "2")
            .option("delta.checkpoint.writeStatsAsStruct", stats_as_struct)
            .option("delta.checkpoint.writeStatsAsJson", not stats_as_struct)
            .save(str(path))
        )
        (
            spark.range(100, 600, numPartitions=1)
            .selectExpr("id", "'b' as part")
            .write.format("delta")
            .mode("append")
            .save(str(path))
        )
        # v2 writes checkpoint (100 rows in 'a', 500 in 'b', plus 50 in 'a' -> 150 in 'a')
        (
            spark.range(600, 650, numPartitions=1)
            .selectExpr("id", "'a' as part")
            .write.format("delta")
            .mode("append")
            .save(str(path))
        )
        # v3 is a tail commit adding 25 rows to 'a' -> 175 rows in 'a'
        (
            spark.range(650, 675, numPartitions=1)
            .selectExpr("id", "'a' as part")
            .write.format("delta")
            .mode("append")
            .save(str(path))
        )

    assert list((path / "_delta_log").glob("*.checkpoint.parquet"))
    spark.read.format("delta").option("metadataAsDataRead", "true").load(str(path)).createOrReplaceTempView(
        "part_sum_tbl"
    )
    try:
        plan = _physical_plan(spark, "SELECT id FROM part_sum_tbl WHERE part = 'a'", cost=True)
        match = re.search(r"DeltaScanByAddsExec\(.*?statistics=\[Rows=Inexact\((\d+)\)", plan)
        assert match is not None, plan
        assert int(match.group(1)) == 175, plan
        assert spark.sql("SELECT COUNT(*) FROM part_sum_tbl WHERE part = 'a'").first()[0] == 175
    finally:
        spark.catalog.dropTempView("part_sum_tbl")


@pytest.mark.parametrize("replay", ["false", "true"])
def test_like_startswith_nested_struct_and_shredded_variant_pruning(spark, tmp_path, replay):
    """Unified LIKE/STARTSWITH, nested struct, and shredded Variant pruning on Eager & Replay."""
    path = tmp_path / f"prune_p1_4_{replay}"
    long_prefix = "p" * 35
    with _settings(spark, **{_ALL_FILES: "false"}):
        (
            spark.range(0, 5, numPartitions=1)
            .selectExpr(
                "int(id) as id",
                f"concat('{long_prefix}alpha_', cast(id as string)) as name",
                "named_struct('a', int(id), 'tag', concat('tag_a_', cast(id as string))) as s",
                "parse_json(concat('{\"k\":', cast(id + 1 as string), ',\"tag\":\"foo_', cast(id as string), '\"}')) as v",
            )
            .write.format("delta")
            .option("delta.enableVariantShredding", "true")
            .save(str(path))
        )
        (
            spark.range(50, 55, numPartitions=1)
            .selectExpr(
                "int(id) as id",
                f"concat('{long_prefix}gamma_', cast(id as string)) as name",
                "named_struct('a', int(id), 'tag', concat('tag_g_', cast(id as string))) as s",
                "parse_json(concat('{\"k\":', cast(id + 1 as string), ',\"tag\":\"bar_', cast(id as string), '\"}')) as v",
            )
            .write.format("delta")
            .mode("append")
            .save(str(path))
        )

    view = f"prune_p1_4_view_{replay}"
    spark.read.format("delta").option("metadataAsDataRead", replay).load(str(path)).createOrReplaceTempView(view)
    try:
        # 1. LIKE with >32-char prefix (verifies truncation safety & pruning)
        q_like = f"SELECT id FROM {view} WHERE name LIKE '{long_prefix}alpha%'"
        assert sorted(spark.sql(q_like).collect()) == [(i,) for i in range(5)]

        # 2. STARTSWITH
        q_sw = f"SELECT id FROM {view} WHERE startswith(name, '{long_prefix}gamma')"
        assert sorted(spark.sql(q_sw).collect()) == [(i,) for i in range(50, 55)]

        # 3. Nested struct s.a
        q_struct = f"SELECT id FROM {view} WHERE s.a = 52"
        assert spark.sql(q_struct).collect() == [(52,)]

        # 4. Shredded Variant variant_get equality & LIKE
        q_var_eq = f"SELECT id FROM {view} WHERE variant_get(v, '$.k', 'int') = 3"
        assert spark.sql(q_var_eq).collect() == [(2,)]
        q_var_like = f"SELECT id FROM {view} WHERE try_variant_get(v, '$.tag', 'string') LIKE 'bar%'"
        assert sorted(spark.sql(q_var_like).collect()) == [(i,) for i in range(50, 55)]

        if replay == "false":
            # Verify Eager actually pruned down to 1 file for nested struct and shredded variant!
            for q in (q_struct, q_var_eq, q_var_like):
                plan = _physical_plan(spark, q)
                assert len(re.findall(r"\.parquet", plan)) == 1, f"Expected 1 file in plan for {q}:\n{plan}"
        else:
            # Verify Replay emits delta_variant_stat_bound for shredded variant pruning!
            plan = _physical_plan(spark, q_var_eq)
            assert "delta_variant_stat_bound" in plan, plan
    finally:
        spark.catalog.dropTempView(view)


@pytest.mark.parametrize("operation", ["overwrite", "refresh", "recommit", "partial_remove", "counted_remove"])
def test_replay_summary_reconciles_checkpoint_files(spark, tmp_path, operation):
    path = tmp_path / "summary"
    with _settings(spark, **{_ALL_FILES: "false"}):
        for i, part in enumerate(["a", "b", "a"]):
            (
                spark.range(i, i + 1, numPartitions=1)
                .selectExpr("id", f"'{part}' AS part")
                .write.format("delta")
                .partitionBy("part")
                .mode("append")
                .option("delta.checkpointInterval", "2")
                .save(str(path))
            )
        log = path / "_delta_log"
        assert (log / f"{2:020}.checkpoint.parquet").exists()
        if operation == "overwrite":
            (
                spark.range(10, 14, numPartitions=1)
                .selectExpr("id", "'a' AS part")
                .write.format("delta")
                .mode("overwrite")
                .partitionBy("part")
                .save(str(path))
            )
            expected = [(10,), (11,), (12,), (13,)]
        else:
            [add] = [action["add"] for action in _commits(path)[2] if "add" in action]
            if operation in {"refresh", "recommit"}:
                # A metadata-only Add replaces the previous action for this logical file.
                action = {"add": {**add, "dataChange": operation == "recommit", "tags": {"refreshed": "true"}}}
                expected = [(0,), (2,)]
            else:
                remove = {key: add[key] for key in ("path", "size", "partitionValues", "dataChange")}
                if operation == "counted_remove":
                    # Only numRecords is needed, even if a column's null count is unknown.
                    remove["stats"] = json.dumps({"numRecords": 1, "nullCount": {"id": None}})
                action = {"remove": {**remove, "extendedFileMetadata": True}}
                expected = [(0,)]
            (log / f"{3:020}.json").write_text(json.dumps(action) + "\n", encoding="utf-8")

    frame = spark.read.format("delta").option("metadataAsDataRead", "true").load(str(path))
    frame.createOrReplaceTempView("summary_files")
    try:
        query = "SELECT id FROM summary_files WHERE part = 'a'"
        assert sorted(spark.sql(query).collect()) == expected
        plan = _physical_plan(spark, query, cost=True)
        scan = next(line for line in plan.splitlines() if "DeltaScanByAddsExec" in line)
        if operation in {"partial_remove", "recommit"}:
            assert "Rows=Absent" in scan, plan
        else:
            assert f"Rows=Inexact({len(expected)})" in scan, plan
    finally:
        spark.catalog.dropTempView("summary_files")


@pytest.mark.parametrize("removal", ["with_size", "without_size", "all_without_size"])
def test_checkpoint_summary_removes_live_bytes_with_deletion_vectors(spark, tmp_path, removal):
    path = tmp_path / "dv_summary"
    with _settings(spark, **{_ALL_FILES: "false"}):
        for start in (0, 100):
            # A variable-width projection preserves the scan's file-size estimate.
            (
                spark.range(start, start + 100, numPartitions=1)
                .selectExpr("id", "concat('foo', id) AS txt")
                .write.format("delta")
                .mode("append")
                .option("delta.enableDeletionVectors", "true")
                .option("delta.checkpointInterval", "2")
                .save(str(path))
            )
        spark.sql(f"DELETE FROM delta.`{escape_sql_identifier(str(path))}` WHERE id % 10 <> 0").collect()

    log = path / "_delta_log"
    assert (log / f"{2:020}.checkpoint.parquet").exists()
    adds = [action["add"] for action in _commits(path)[2] if "add" in action]
    adds.sort(key=lambda add: json.loads(add["stats"])["minValues"]["id"])
    assert [add["deletionVector"]["cardinality"] for add in adds] == [90, 90]
    remove_all = removal == "all_without_size"
    actions = []
    for add in adds if remove_all else adds[:1]:
        remove = {key: add[key] for key in ("path", "stats", "deletionVector", "dataChange")}
        if removal == "with_size":
            remove.update(extendedFileMetadata=True, size=add["size"], partitionValues=add["partitionValues"])
        actions.append(json.dumps({"remove": remove}))
    (log / f"{3:020}.json").write_text("\n".join(actions) + "\n", encoding="utf-8")

    frame = spark.read.format("delta").option("metadataAsDataRead", "true").load(str(path))
    assert sorted(row.id for row in frame.collect()) == ([] if remove_all else list(range(100, 200, 10)))
    frame.createOrReplaceTempView("dv_summary")
    try:
        plan = _physical_plan(spark, "SELECT * FROM dv_summary", cost=True)
        scan = next(line for line in plan.splitlines() if "DeltaScanByAddsExec" in line)
        if removal == "without_size":
            assert "Rows=Absent, Bytes=Absent" in scan, plan
        else:
            live_bytes = 0 if remove_all else (adds[1]["size"] + 9) // 10
            assert f"Bytes=Inexact({live_bytes})" in scan, plan
    finally:
        spark.catalog.dropTempView("dv_summary")


def test_replay_summary_across_partition_overwrite(spark, tmp_path):
    path = str(tmp_path / "partition_overwrite")
    with _settings(spark, **{_ALL_FILES: "false"}):
        for i in range(3):
            (
                spark.range(i, i + 1, numPartitions=1)
                .selectExpr("id", "'a' AS part")
                .write.format("delta")
                .mode("append")
                .option("delta.checkpointInterval", "2")
                .save(path)
            )
        (
            spark.range(10, 13, numPartitions=1)
            .selectExpr("id", "'b' AS part")
            .write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .partitionBy("part")
            .save(path)
        )

    for version, expected in [(2, []), (3, [(10,), (11,), (12,)]), (2, [])]:
        df = spark.read.format("delta").option("versionAsOf", version).option("metadataAsDataRead", "true").load(path)
        assert sorted(df.where("part = 'b'").select("id").collect()) == expected


@pytest.mark.parametrize("strategy", ["sort", "hash"])
def test_replay_after_overwrite_changes_checkpoint_column_type(spark, tmp_path, strategy):
    path = str(tmp_path / "type_overwrite")
    with _settings(spark, **{_ALL_FILES: "false"}):
        for i in range(3):
            (
                spark.range(i, i + 1, numPartitions=1)
                .write.format("delta")
                .mode("append")
                .option("delta.checkpointInterval", "2")
                .option("delta.checkpoint.writeStatsAsStruct", "true")
                .save(path)
            )
        (
            spark.range(10, 12, numPartitions=1)
            .selectExpr("cast(id as string) as id")
            .write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .save(path)
        )

    reader = spark.read.format("delta").option("metadataAsDataRead", "true").option("deltaLogReplayStrategy", strategy)
    assert reader.load(path).where("id = '11'").collect() == [("11",)]
    assert reader.option("versionAsOf", 2).load(path).where("id = 1").collect() == [(1,)]


def test_whole_struct_filter_with_partial_leaf_statistics(spark, tmp_path):
    path = tmp_path / "partial_struct"
    (
        spark.range(2, numPartitions=1)
        .selectExpr("id", "named_struct('a', int(id), 'b', true) as v")
        .write.format("delta")
        .option("delta.dataSkippingNumIndexedCols", "2")
        .save(str(path))
    )
    [add] = [action["add"] for action in _commits(path)[0] if "add" in action]
    assert json.loads(add["stats"])["minValues"]["v"] == {"a": 0}
    frame = spark.read.format("delta").load(str(path))
    assert frame.where("v = named_struct('a', 0, 'b', true)").select("id").collect() == [(0,)]


@pytest.mark.parametrize("partition", ["stats_parsed", "stats_json", "__sail_delta_stats_parsed"])
def test_partition_names_that_match_replay_metadata(spark, tmp_path, partition):
    path = tmp_path / "reserved_partition"
    with _settings(spark, **{_ALL_FILES: "false"}):
        for i in range(2):
            (
                spark.range(i * 2, i * 2 + 2, numPartitions=1)
                .selectExpr("id", f"'{i}' AS {partition}")
                .write.format("delta")
                .mode("append")
                .partitionBy(partition)
                .option("delta.checkpointInterval", "1")
                .option("delta.checkpoint.writeStatsAsStruct", "true")
                .save(str(path))
            )
        assert (path / "_delta_log" / f"{1:020}.checkpoint.parquet").exists()
        for options in ({}, {"metadataAsDataRead": "true"}):
            frame = spark.read.format("delta").options(**options).load(str(path))
            assert sorted(frame.where("id % 2 = 0").collect()) == [(0, "0"), (2, "1")]
            assert frame.where(f"{partition} = '1' AND id = 2").collect() == [(2, "1")]
            assert sorted(frame.where(f"id = 0 OR {partition} = '1'").collect()) == [(0, "0"), (2, "1"), (3, "1")]
            assert sorted(frame.groupBy(partition).count().collect()) == [("0", 2), ("1", 2)]


@pytest.mark.parametrize(
    ("local_replay_spark", "reuse"),
    [
        ({"SAIL_MODE": "local"}, True),
        ({"SAIL_MODE": "local", "SAIL_EXECUTION__DELTA_SNAPSHOT_CACHE__TYPE": "none"}, False),
    ],
    indirect=["local_replay_spark"],
    ids=["enabled", "snapshot-cache-disabled"],
)
def test_replay_batch_reuse(local_replay_spark, tmp_path, reuse):
    spark = local_replay_spark
    path = str(tmp_path / "replay_batches")

    def append(start):
        with _settings(spark, **{_ALL_FILES: "false"}):
            spark.range(start, start + 5, numPartitions=1).selectExpr("id", "id + 100 AS v").write.format("delta").mode(
                "append"
            ).save(path)

    def query(predicate):
        return f"SELECT id FROM replay_batches WHERE {predicate}"

    append(0)
    append(5)
    spark.read.format("delta").option("metadataAsDataRead", "true").load(path).createOrReplaceTempView("replay_batches")
    assert "DeltaLogReplayExec" in _physical_plan(spark, query("id = 1"))
    assert spark.sql(query("id = 1")).collect() == [(1,)]
    # The cached set must contain files excluded by the first predicate.
    plan = _physical_plan(spark, query("id = 8"))
    assert ("DeltaLogReplayExec" not in plan) == reuse, plan
    assert spark.sql(query("id = 8")).collect() == [(8,)]
    assert "DeltaLogReplayExec" in _physical_plan(spark, query("v = 108"))
    assert spark.sql(query("v = 108")).collect() == [(8,)]
    append(10)
    assert "DeltaLogReplayExec" in _physical_plan(spark, query("id = 12"))
    assert spark.sql(query("id = 12")).collect() == [(12,)]


@pytest.mark.parametrize("local_replay_spark", [{"SAIL_MODE": "local"}], indirect=True)
def test_pinned_replay_view_does_not_reuse_replaced_log(local_replay_spark, tmp_path):
    spark = local_replay_spark
    path = tmp_path / "original"
    replacement = tmp_path / "replacement"
    with _settings(spark, **{_ALL_FILES: "false"}):
        for location, start in [(path, 1), (replacement, 8)]:
            spark.range(start, start + 1, numPartitions=1).write.format("delta").save(str(location))

    frame = spark.read.format("delta").option("metadataAsDataRead", "true").option("versionAsOf", 0).load(str(path))
    frame.createOrReplaceTempView("pinned_replay")
    try:
        assert spark.sql("SELECT id FROM pinned_replay WHERE id = 1").collect() == [(1,)]
        path.rename(tmp_path / "old")
        replacement.rename(path)
        query = "SELECT id FROM pinned_replay WHERE id = 8"
        assert "DeltaLogReplayExec" in _physical_plan(spark, query)
        assert spark.sql(query).collect() == [(8,)]
    finally:
        spark.catalog.dropTempView("pinned_replay")


@pytest.mark.parametrize("cast", ["cast", "try_cast"])
def test_nested_boolean_cast_keeps_zero_between_nonzero_bounds(spark, tmp_path, cast):
    path = tmp_path / "nested_cast"
    (
        spark.range(-1, 2, numPartitions=1)
        .selectExpr(
            "id",
            "named_struct('f', int(id)) as s",
            """parse_json(concat('{"k":', cast(id as string), '}')) as v""",
        )
        .write.format("delta")
        .option("delta.enableVariantShredding", "true")
        .save(str(path))
    )
    [add] = [action["add"] for action in _commits(path)[0] if "add" in action]
    bounds = json.loads(add["stats"])
    assert bounds["minValues"]["s"]["f"] == -1
    assert bounds["maxValues"]["s"]["f"] == 1
    assert "v" in bounds["minValues"]
    assert "v" in bounds["maxValues"]

    frame = spark.read.format("delta").option("metadataAsDataRead", "false").load(str(path))
    for field in ("s.f", "variant_get(v, '$.k', 'int')"):
        assert frame.where(f"{cast}({field} AS BOOLEAN) < true").select("id").collect() == [(0,)]


@pytest.mark.parametrize("dv", ["true", "false"])
def test_delete_like_preserves_stats_parsed_partition(spark, tmp_path, dv):
    path = str(tmp_path / "delete_partition")
    table = f"delta.`{escape_sql_identifier(path)}`"
    (
        spark.range(4, numPartitions=1)
        .selectExpr("id", "cast(id as string) as name", "id % 2 as stats_parsed")
        .write.format("delta")
        .partitionBy("stats_parsed")
        .option("delta.enableDeletionVectors", dv)
        .save(path)
    )
    spark.sql(f"DELETE FROM {table} WHERE name LIKE '1%'").collect()
    assert sorted(spark.sql(f"SELECT id, stats_parsed FROM {table}").collect()) == [(0, 0), (2, 0), (3, 1)]
    spark.sql(f"DELETE FROM {table} WHERE stats_parsed = 0").collect()
    assert spark.sql(f"SELECT id, stats_parsed FROM {table}").collect() == [(3, 1)]


def test_replay_with_all_files_does_not_cast_deleted_bounds(spark, tmp_path):
    path = tmp_path / "wide_bounds"
    with _settings(spark, **{_ALL_FILES: "true"}):
        (
            spark.range(-1, 2, numPartitions=1)
            .selectExpr("id", "if(id < 0, 257, int(id + 2)) AS v")
            .write.format("delta")
            .option("delta.enableDeletionVectors", "true")
            .save(str(path))
        )
        spark.sql(f"DELETE FROM delta.`{escape_sql_identifier(str(path))}` WHERE id = -1").collect()

    [add] = json.loads((path / "_delta_log" / f"{1:020}.crc").read_text(encoding="utf-8"))["allFiles"]
    stats = json.loads(add["stats"])
    assert stats["tightBounds"] is False
    assert stats["minValues"]["id"] == -1
    assert stats["maxValues"]["v"] == 257
    frame = spark.read.format("delta").option("metadataAsDataRead", "true").load(str(path))
    assert frame.where("cast(v as tinyint) = 2").select("id").collect() == [(0,)]
    assert frame.where("try_cast(id as boolean) < true").select("id").collect() == [(0,)]


def test_replay_checkpoint_missing_parsed_partition(spark, tmp_path):
    path = tmp_path / "partial_partitions"
    with _settings(spark, **{_ALL_FILES: "false"}):
        for i in range(2):
            (
                spark.range(i, i + 1, numPartitions=1)
                .selectExpr("id", "CASE WHEN id > 0 THEN int(id) END AS p")
                .write.format("delta")
                .partitionBy("p")
                .mode("append")
                .option("delta.checkpointInterval", "1")
                .option("delta.checkpoint.writeStatsAsStruct", "true")
                .save(str(path))
            )
    checkpoint = path / "_delta_log" / f"{1:020}.checkpoint.parquet"
    table = pq.read_table(checkpoint)
    actions = table.to_pylist()
    for row in actions:
        if row["add"] and dict(row["add"]["partitionValues"])["p"] == "1":
            assert row["add"]["partitionValues_parsed"] is not None
            row["add"]["partitionValues_parsed"] = None
    pq.write_table(pa.Table.from_pylist(actions, schema=table.schema), checkpoint)
    pointer = path / "_delta_log" / "_last_checkpoint"
    info = json.loads(pointer.read_text())
    info.pop("checksum", None)
    info["sizeInBytes"] = checkpoint.stat().st_size
    pointer.write_text(json.dumps(info))
    df = spark.read.format("delta").option("metadataAsDataRead", "true").load(str(path))
    for condition in ("p = 1", "p BETWEEN 1 AND 2", "p IN (1, 3)", "p IS NOT NULL"):
        assert df.where(condition).select("id").collect() == [(1,)], condition
    assert df.where("p IS NULL").select("id").collect() == [(0,)]


def test_replay_checkpoint_variant_json_bounds(spark, tmp_path):
    path = tmp_path / "variant_checkpoint"
    with _settings(spark, **{_ALL_FILES: "false"}):
        for i in range(2):
            (
                spark.range(i * 10, i * 10 + 5, numPartitions=1)
                .selectExpr("id", "parse_json(concat('{\\\"k\\\":', cast(id as string), '}')) AS v")
                .write.format("delta")
                .mode("append")
                .option("delta.enableVariantShredding", "true")
                .option("delta.checkpointInterval", "1")
                .option("delta.checkpoint.writeStatsAsStruct", "true")
                .option("delta.checkpoint.writeStatsAsJson", "true")
                .save(str(path))
            )
    assert (path / "_delta_log" / f"{1:020}.checkpoint.parquet").exists()
    view = "replay_variant_bounds"
    spark.read.format("delta").option("metadataAsDataRead", "true").load(str(path)).createOrReplaceTempView(view)
    try:
        sql = f"SELECT id FROM {view} WHERE variant_get(v, '$.k', 'int') = 3"
        assert spark.sql(sql).collect() == [(3,)]
        plan = spark.sql("EXPLAIN ANALYZE " + sql).first()[0]
        scan = next(line for line in plan.splitlines() if "DeltaScanByAddsExec" in line)
        assert "files_opened=1," in scan, scan
    finally:
        spark.catalog.dropTempView(view)
