# SPDX-License-Identifier: Apache-2.0

import contextlib
import shutil
import time

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyspark import StorageLevel
from pyspark.sql import functions as sf

from pysail.testing.spark.session import spark_connect_server, spark_session_factory
from pysail.testing.spark.utils.common import is_jvm_spark
from pysail.testing.spark.utils.plan import normalize_plan_text

pytestmark = pytest.mark.spark(version=">=4", reason="Uses Spark Connect DataFrame checkpoint APIs")


@pytest.fixture(scope="module")
def checkpoint_root(tmp_path_factory):
    root = tmp_path_factory.mktemp("object-store-checkpoints") / "__checkpoint_testing__"
    root.mkdir()
    return root


@pytest.fixture(scope="module")
def remote(checkpoint_root):
    with spark_connect_server(envs={"SAIL_EXECUTION__CHECKPOINT__PATH": checkpoint_root.as_uri()}) as server:
        yield server.remote


@pytest.mark.parametrize("local", [False, True], ids=["checkpoint", "local-checkpoint"])
def test_eager_checkpoint_is_an_object_store_snapshot(spark, checkpoint_root, tmp_path, local):
    source_path = tmp_path / "source"
    spark.createDataFrame([(1, "a"), (2, "b"), (3, "c")], "id INT, value STRING").write.parquet(str(source_path))
    source = spark.read.parquet(str(source_path)).where("id <= 2")
    files_before = {path for path in checkpoint_root.rglob("*") if path.is_file()}

    checkpointed = source.localCheckpoint() if local else source.checkpoint()

    checkpoint_files = {path for path in checkpoint_root.rglob("*") if path.is_file()} - files_before
    assert checkpoint_files
    assert all(path.suffix == ".parquet" for path in checkpoint_files)

    shutil.rmtree(source_path)
    assert checkpointed.orderBy("id").collect() == [(1, "a"), (2, "b")]
    assert checkpointed.where("id = 2").select("value").collect() == [("b",)]


def test_checkpoint_preserves_duplicate_column_names(spark):
    checkpointed = (
        spark.range(3, numPartitions=2)
        .selectExpr(
            "id AS value",
            "id + 10 AS value",
        )
        .checkpoint()
    )

    assert [field.name for field in checkpointed.schema.fields] == ["value", "value"]
    assert sorted(tuple(row) for row in checkpointed.collect()) == [
        (0, 10),
        (1, 11),
        (2, 12),
    ]


def test_checkpoint_preserves_rows_with_no_columns(spark):
    checkpointed = spark.range(3, numPartitions=2).select().checkpoint()

    assert checkpointed.schema.simpleString() == "struct<>"
    assert checkpointed.collect() == [(), (), ()]


def test_checkpoint_preserves_field_metadata(spark):
    checkpointed = (
        spark.range(1).select(sf.col("id").alias("value", metadata={"source": "checkpoint-test"})).checkpoint()
    )

    assert checkpointed.schema["value"].metadata == {"source": "checkpoint-test"}


@pytest.mark.parametrize("local", [False, True], ids=["checkpoint", "local-checkpoint"])
@pytest.mark.parametrize(
    ("expressions", "expected"),
    [
        pytest.param(["sum(id) AS value"], [(10,)], id="sum"),
        pytest.param(["max(id) AS value"], [(4,)], id="max"),
        pytest.param(
            ["id", "sum(id) OVER (ORDER BY id) AS value"],
            [(0, 0), (1, 1), (2, 3), (3, 6), (4, 10)],
            id="window-sum",
        ),
        pytest.param(
            ["id", "row_number() OVER (ORDER BY id) AS value"],
            [(0, 1), (1, 2), (2, 3), (3, 4), (4, 5)],
            id="row-number",
        ),
    ],
)
def test_checkpoint_preserves_aggregate_and_window_results(spark, local, expressions, expected):
    source = spark.range(5, numPartitions=2).selectExpr(*expressions)
    checkpointed = source.localCheckpoint() if local else source.checkpoint()

    assert checkpointed.schema == source.schema
    assert sorted(tuple(row) for row in checkpointed.collect()) == expected


def _weakly_connected_components(nodes, pairs):
    forward = pairs.select(sf.col("a").alias("source"), sf.col("b").alias("target"))
    reverse = pairs.select(sf.col("b").alias("source"), sf.col("a").alias("target"))
    edges = forward.unionByName(reverse)
    labels = nodes.select(sf.col("id").alias("node")).withColumn("label", sf.col("node"))

    for _ in range(100):
        neighbor_labels = labels.select(
            sf.col("node").alias("target"),
            sf.col("label").alias("target_label"),
        )
        neighbor_minimum = (
            edges.join(neighbor_labels, on="target")
            .groupBy("source")
            .agg(sf.min("target_label").alias("neighbor_minimum"))
            .select(sf.col("source").alias("node"), "neighbor_minimum")
        )
        next_labels = labels.join(neighbor_minimum, on="node", how="left").select(
            "node",
            sf.least(
                "label",
                sf.coalesce("neighbor_minimum", "label"),
            ).alias("label"),
        )
        previous_labels = labels.select("node", sf.col("label").alias("previous_label"))
        changed = (
            next_labels.join(previous_labels, on="node")
            .where(sf.col("label") != sf.col("previous_label"))
            .limit(1)
            .count()
        )
        labels = next_labels
        if changed == 0:
            break
        labels = labels.checkpoint()
    else:
        pytest.fail("weakly connected components did not converge")

    return labels


def _component_partition(labels):
    components = {}
    for row in labels.collect():
        components.setdefault(row.label, set()).add(row.node)
    return {frozenset(members) for members in components.values()}


@pytest.mark.yamlsnapshot(group="plan")
def test_checkpoint_supports_iterative_weakly_connected_components(spark, snapshot):
    nodes = spark.range(7)
    pairs = spark.createDataFrame(
        [(0, 1), (1, 2), (2, 3), (3, 4), (4, 5)],
        "a LONG, b LONG",
    )

    expected = {frozenset(range(6)), frozenset({6})}
    checkpointed = _weakly_connected_components(nodes, pairs)
    checkpointed_plan = normalize_plan_text(checkpointed._explain_string())  # noqa: SLF001

    assert _component_partition(checkpointed) == expected
    assert checkpointed_plan == snapshot


@pytest.mark.parametrize("local", [False, True], ids=["checkpoint", "local-checkpoint"])
@pytest.mark.yamlsnapshot(group="plan")
def test_checkpoint_preserves_partitioning_and_ordering(spark, local, snapshot):
    source = (
        spark.range(100, numPartitions=4)
        .withColumn("key", sf.col("id") % 4)
        .repartition(4, "key")
        .sortWithinPartitions("key", "id")
    )

    checkpointed = source.localCheckpoint() if local else source.checkpoint()
    aggregate_plan = normalize_plan_text(checkpointed.groupBy("key").count()._explain_string())  # noqa: SLF001
    ordered_plan = normalize_plan_text(checkpointed.sortWithinPartitions("key", "id")._explain_string())  # noqa: SLF001

    assert aggregate_plan == snapshot
    assert ordered_plan == snapshot


@pytest.mark.parametrize("local", [False, True], ids=["checkpoint", "local-checkpoint"])
def test_checkpoint_preserves_saved_row_order(spark, local):
    source = spark.range(10, numPartitions=1).sortWithinPartitions(sf.col("id").desc())

    checkpointed = source.localCheckpoint() if local else source.checkpoint()

    assert checkpointed.collect() == [(i,) for i in range(9, -1, -1)]


@pytest.mark.parametrize("local", [False, True], ids=["checkpoint", "local-checkpoint"])
@pytest.mark.parametrize("ordering", ["global", "local-hash", "local-round-robin"])
def test_sorted_checkpoint_preserves_grouping_results(spark, local, ordering):
    size, keys = 20000, 101
    source = spark.range(size, numPartitions=4).select((sf.col("id") % keys).alias("k"))
    if ordering == "global":
        ordered = source.orderBy("k")
    elif ordering == "local-hash":
        ordered = source.repartition(4, "k").sortWithinPartitions("k")
    else:
        ordered = source.repartition(4).sortWithinPartitions("k")
    checkpointed = ordered.localCheckpoint() if local else ordered.checkpoint()

    expected = [(k, size // keys + (k < size % keys)) for k in range(keys)]
    assert sorted(tuple(row) for row in checkpointed.groupBy("k").count().collect()) == expected
    assert checkpointed.select("k").distinct().count() == keys


def test_checkpoint_rejects_unimplemented_fallback_semantics(spark):
    source = spark.range(3)

    with pytest.raises(Exception, match="lazy DataFrame checkpoint"):
        source.checkpoint(eager=False)
    with pytest.raises(Exception, match="StorageLevel"):
        source.localCheckpoint(storageLevel=StorageLevel.DISK_ONLY)


@pytest.mark.parametrize("local", [False, True], ids=["checkpoint", "local-checkpoint"])
def test_checkpoint_zero_rows_and_zero_columns(spark, checkpoint_root, local):
    files_before = {path for path in checkpoint_root.rglob("*") if path.is_file()}

    empty_rows = spark.range(0, numPartitions=2)
    ckpt_rows = empty_rows.localCheckpoint() if local else empty_rows.checkpoint()
    assert ckpt_rows.schema == empty_rows.schema
    assert ckpt_rows.collect() == []

    empty_cols = spark.range(0, numPartitions=2).select()
    ckpt_cols = empty_cols.localCheckpoint() if local else empty_cols.checkpoint()
    assert ckpt_cols.schema.simpleString() == "struct<>"
    assert ckpt_cols.collect() == []

    files_after = {path for path in checkpoint_root.rglob("*") if path.is_file()}
    assert files_after == files_before


@contextlib.contextmanager
def _active_session(session):
    """Bind `session` as PySpark's active session while calling `.checkpoint()`."""
    prev_active = type(session).getActiveSession()
    type(session)._active_session.session = session  # noqa: SLF001
    try:
        yield session
    finally:
        type(session)._active_session.session = prev_active  # noqa: SLF001


@pytest.mark.skipif(is_jvm_spark(), reason="Tests Sail session and startup Parquet option validation")
def test_checkpoint_invalid_parquet_options_fail_cleanly_even_on_zero_rows(remote, tmp_path):
    bad_session_settings = [
        ("datafusion.execution.parquet.max_row_group_size", "0"),
        ("datafusion.execution.parquet.bloom_filter_fpp", "1.0"),
        ("datafusion.execution.parquet.encoding", "'rle_dictionary'"),
        ("datafusion.execution.parquet.column_index_truncate_length", "0"),
        ("datafusion.execution.parquet.statistics_truncate_length", "0"),
    ]
    with spark_session_factory(remote) as sessions, _active_session(sessions.create()) as session:
        for key, val in bad_session_settings:
            session.sql(f"SET {key} = {val}").collect()
            try:
                with pytest.raises(Exception, match=r"(?i)row group|fpp|dictionary|truncate|encoding"):
                    session.range(0).checkpoint()
                with pytest.raises(Exception, match=r"(?i)row group|fpp|dictionary|truncate|encoding"):
                    session.range(5).checkpoint()
            finally:
                session.sql(f"RESET {key}").collect()

        session.sql("SET datafusion.execution.parquet.max_row_group_size = 0").collect()
        try:
            with pytest.raises(Exception, match=r"(?i)row group"):
                session.range(3).select().checkpoint()
        finally:
            session.sql("RESET datafusion.execution.parquet.max_row_group_size").collect()

        # Verify session and worker remain completely healthy after all rejected checkpoints.
        assert [r.id for r in session.range(3).checkpoint().orderBy("id").collect()] == [0, 1, 2]

    ckpt_dir = tmp_path / "bad_env_ckpt"
    ckpt_dir.mkdir()
    with (
        spark_connect_server(
            envs={
                "SAIL_EXECUTION__CHECKPOINT__PATH": ckpt_dir.as_uri(),
                "SAIL_PARQUET__MAX_ROW_GROUP_SIZE": "0",
            }
        ) as bad_server,
        spark_session_factory(bad_server.remote) as sessions,
        _active_session(sessions.create()) as session,
    ):
        with pytest.raises(Exception, match=r"(?i)row group"):
            session.range(0).checkpoint()
        with pytest.raises(Exception, match=r"(?i)row group"):
            session.range(4).checkpoint()
        session.sql("SET datafusion.execution.parquet.max_row_group_size = 1024").collect()
        assert [r.id for r in session.range(4).checkpoint().orderBy("id").collect()] == [0, 1, 2, 3]


@pytest.mark.skipif(is_jvm_spark(), reason="Uses Sail Arrow IPC format and CDC configuration")
def test_checkpoint_narrow_dictionary_and_listview_cdc_round_trip(remote, checkpoint_root, tmp_path):
    arrow_dir = tmp_path / "arrow_src"
    arrow_dir.mkdir()

    # Build 3 Arrow IPC files whose combined distinct dictionary values (300 > 127)
    # exceed Int8 key capacity when read in one partition, plus reversed-offset ListView<Int64>.
    batches = []
    expected = []
    for batch_idx in range(3):
        rows = 100
        start_id = batch_idx * rows
        ids = list(range(start_id, start_id + rows))
        int_vals = pa.array([start_id + j for j in range(rows)], pa.int64())
        str_vals = pa.array([f"str-{start_id + j:04d}" for j in range(rows)], pa.string())
        bool_vals = pa.array([False, True], pa.bool_())

        int_keys = pa.array([None if j % 11 == 0 else j for j in range(rows)], pa.int8())
        bool_keys = pa.array([None if j % 7 == 0 else j % 2 for j in range(rows)], pa.int8())

        lists = [None if j % 5 == 0 else [start_id + j, -(start_id + j)] for j in range(rows)]
        offsets, sizes, flat_vals = [0] * rows, [0] * rows, []
        for r in reversed(range(rows)):
            if lists[r] is not None:
                offsets[r], sizes[r] = len(flat_vals), len(lists[r])
                flat_vals.extend(lists[r])
        lv = pa.ListViewArray.from_arrays(
            pa.array(offsets, pa.int32()),
            pa.array(sizes, pa.int32()),
            pa.array(flat_vals, pa.int64()),
            mask=pa.array([x is None for x in lists]),
        )

        batch = pa.RecordBatch.from_pydict(
            {
                "id": pa.array(ids, pa.int64()),
                "d_int": pa.DictionaryArray.from_arrays(int_keys, int_vals),
                "d_bool": pa.DictionaryArray.from_arrays(bool_keys, bool_vals),
                "d_str": pa.DictionaryArray.from_arrays(int_keys, str_vals),
                "lv": lv,
            }
        )
        batches.append(batch)
        for j, row_id in enumerate(ids):
            expected.append(
                (
                    row_id,
                    None if j % 11 == 0 else row_id,
                    None if j % 7 == 0 else bool(j % 2),
                    None if j % 11 == 0 else f"str-{row_id:04d}",
                    lists[j],
                )
            )

    for idx, batch in enumerate(batches):
        with (arrow_dir / f"part{idx}.arrow").open("wb") as sink, pa.ipc.new_file(sink, batch.schema) as writer:
            writer.write_batch(batch)

    files_before = {path for path in checkpoint_root.rglob("*.parquet") if path.is_file()}
    with spark_session_factory(remote) as sessions, _active_session(sessions.create()) as session:
        session.sql("SET datafusion.execution.target_partitions = 1").collect()
        session.sql("SET datafusion.execution.parquet.content_defined_chunking.enabled = true").collect()
        checkpointed = session.read.format("arrow").load(str(arrow_dir)).checkpoint()
        # Verify the written checkpoint Parquet schema widened narrow string dictionary keys to Int32
        # and unwrapped non-byte-array dictionaries (Int64, Boolean).
        new_files = sorted({path for path in checkpoint_root.rglob("*.parquet") if path.is_file()} - files_before)
        assert len(new_files) == 1
        pq_schema = pq.read_schema(new_files[0])
        assert pq_schema.field("_c1").type == pa.int64()
        assert pq_schema.field("_c2").type == pa.bool_()
        assert pq_schema.field("_c3").type == pa.dictionary(pa.int32(), pa.string())

        actual = [
            tuple(row)
            for row in checkpointed.selectExpr(
                "id",
                "d_int",
                "d_bool",
                "CAST(d_str AS STRING) AS d_str",
                "lv",
            )
            .orderBy("id")
            .collect()
        ]
        assert actual == expected


@pytest.mark.skipif(is_jvm_spark(), reason="Tests Sail Arrow Dictionary multi-column hash-partitioned checkpoint join")
def test_checkpoint_multi_column_hash_join_with_normalized_dictionary(remote, tmp_path):
    arrow_dir = tmp_path / "hash_dict_src"
    arrow_dir.mkdir()
    rows = 64
    a_vals = list(range(rows))
    b_vals = [i % 16 for i in range(rows)]
    batch = pa.RecordBatch.from_pydict(
        {
            "a": pa.array(a_vals, pa.int64()),
            "b": pa.DictionaryArray.from_arrays(
                pa.array(b_vals, pa.int8()),
                pa.array(list(range(16)), pa.int64()),
            ),
            "tag": pa.array([f"row-{i}" for i in range(rows)], pa.string()),
        }
    )
    with (arrow_dir / "part0.arrow").open("wb") as sink, pa.ipc.new_file(sink, batch.schema) as writer:
        writer.write_batch(batch)

    with spark_session_factory(remote) as sessions, _active_session(sessions.create()) as session:
        # Repartitioning by ("a", "b") hashes column `b` using Dictionary `combine_hashes`, whereas
        # checkpoint normalization unwraps `b` to plain `Int64`. Joining with a plain table on ("a", "b")
        # must degrade the multi-column hash partitioning and return all 64 matching rows.
        ckpt_multi = session.read.format("arrow").load(str(arrow_dir)).repartition(4, "a", "b").checkpoint()
        plain = session.createDataFrame(
            [(a, b, f"plain-{a}") for a, b in zip(a_vals, b_vals, strict=True)],
            "a LONG, b LONG, ptag STRING",
        ).repartition(4, "a", "b")
        joined = ckpt_multi.join(plain, on=["a", "b"], how="inner").orderBy("a").collect()
        assert [(r.a, r.b, r.tag, r.ptag) for r in joined] == [
            (a, b, f"row-{a}", f"plain-{a}") for a, b in zip(a_vals, b_vals, strict=True)
        ]

        # When only an unchanged column (`a`) is in the hash key, hash partitioning is safely preserved.
        ckpt_unchanged = session.read.format("arrow").load(str(arrow_dir)).repartition(4, "a").checkpoint()
        joined_a = (
            ckpt_unchanged.join(plain.select("a", "ptag").repartition(4, "a"), on=["a"], how="inner")
            .orderBy("a")
            .collect()
        )
        assert [(r.a, r.b, r.tag, r.ptag) for r in joined_a] == [
            (a, b, f"row-{a}", f"plain-{a}") for a, b in zip(a_vals, b_vals, strict=True)
        ]


@pytest.mark.skipif(is_jvm_spark(), reason="Inspects Sail checkpoint Parquet SortingColumn metadata")
def test_checkpoint_records_parquet_sorting_columns(spark, checkpoint_root):
    files_before = {path for path in checkpoint_root.rglob("*.parquet") if path.is_file()}
    checkpointed = spark.range(25, numPartitions=1).sortWithinPartitions(sf.col("id").desc()).checkpoint()
    files_after = {path for path in checkpoint_root.rglob("*.parquet") if path.is_file()}
    new_files = sorted(files_after - files_before)

    assert len(new_files) == 1
    meta = pq.ParquetFile(new_files[0]).metadata
    sorting = meta.row_group(0).sorting_columns
    assert sorting is not None
    assert len(sorting) == 1
    assert sorting[0].column_index == 0
    assert sorting[0].descending is True
    assert [r.id for r in checkpointed.collect()] == list(range(24, -1, -1))


@pytest.mark.skipif(is_jvm_spark(), reason="Tests Sail local, flight, and storage cluster execution modes")
@pytest.mark.parametrize("mode", ["local", "flight", "storage"])
def test_checkpoint_failed_stage_leaves_zero_orphan_files_across_modes(tmp_path, mode):
    ckpt_dir = tmp_path / f"ckpt_{mode}"
    ckpt_dir.mkdir()
    envs = {
        "SAIL_EXECUTION__CHECKPOINT__PATH": ckpt_dir.as_uri(),
        "SAIL_EXECUTION__DEFAULT_PARALLELISM": "2",
    }
    if mode == "local":
        envs["SAIL_MODE"] = "local"
    else:
        envs["SAIL_MODE"] = "local-cluster"
        envs["SAIL_CLUSTER__WORKER_MAX_COUNT"] = "2"
        envs["SAIL_CLUSTER__TASK_MAX_ATTEMPTS"] = "1"
        envs["SAIL_CLUSTER__SHUFFLE_BACKEND__TYPE"] = mode
        if mode == "storage":
            shuffle_dir = tmp_path / "shuffle_storage"
            shuffle_dir.mkdir()
            envs["SAIL_CLUSTER__SHUFFLE_BACKEND__STORAGE__PATH"] = shuffle_dir.as_uri()

    def fail_second_partition(batches):
        for batch in batches:
            ids = batch.column("id").to_pylist()
            if any(v >= 500 for v in ids):
                # Allow partition 0 time to finish staging its Parquet file before failing.
                time.sleep(0.15)
                msg = "simulated checkpoint upstream failure"
                raise RuntimeError(msg)
            yield batch

    with (
        spark_connect_server(envs=envs) as server,
        spark_session_factory(server.remote) as sessions,
        _active_session(sessions.create()) as session,
    ):
        failing_df = session.range(0, 1000, 1, 2).mapInArrow(fail_second_partition, "id LONG")
        with pytest.raises(Exception, match="simulated checkpoint upstream failure"):
            failing_df.checkpoint()

        # Give background abort / AbortedWriteCleanup tasks a brief moment to settle,
        # then verify zero orphan `_staged-*` or `.parquet` files remain.
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            leftover = [p for p in ckpt_dir.rglob("*") if p.is_file()]
            if not leftover:
                break
            time.sleep(0.05)
        assert [p for p in ckpt_dir.rglob("*") if p.is_file()] == []

        # Verify a subsequent valid checkpoint in the same session succeeds cleanly.
        healthy = session.range(0, 20, 1, 2).checkpoint()
        assert [r.id for r in healthy.orderBy("id").collect()] == list(range(20))
