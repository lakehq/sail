# SPDX-License-Identifier: Apache-2.0

import datetime
import decimal
import json
import time

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyspark.sql import functions as F  # noqa: N812

from pysail.testing.spark.session import spark_session_factory
from pysail.testing.spark.utils.common import write_arrow_file

pytestmark = pytest.mark.spark(skip_if_jvm=True, reason="Sail sends DataFusion session options to cluster workers")


# Workers parse the options that the driver session sets, including values of enum and list types.
@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("datafusion.explain.format", "tree"),
        ("datafusion.explain.analyze_categories", "rows,bytes"),
        ("datafusion.format.duration_format", "iso8601"),
        ("datafusion.spark.map_key_dedup_policy", "LAST_WIN"),
    ],
)
def test_cluster_job_runs_with_session_option(remote, key, value):
    with spark_session_factory(remote) as sessions:
        spark = sessions.create()
        spark.sql(f"SET {key} = '{value}'").collect()
        rows = spark.range(0, 100, 1, 2).selectExpr("id % 3 AS k").groupBy("k").count().collect()
    assert sorted((row.k, row["count"]) for row in rows) == [(0, 34), (1, 33), (2, 33)]


def test_worker_observes_session_expressions_and_parquet_sink_options(remote, tmp_path):
    out_dir = tmp_path / "written"
    with spark_session_factory(remote) as sessions:
        spark = sessions.create()

        # Worker-evaluated `elt` reads `enable_ansi_mode` directly from the job's ConfigOptions.
        spark.sql("SET datafusion.execution.enable_ansi_mode = false").collect()
        rows = spark.range(0, 4, 1, 2).repartition(2, "id").selectExpr("id", "elt(0, 'a', 'b') AS v").collect()
        assert [(row.id, row.v) for row in sorted(rows, key=lambda r: r.id)] == [
            (0, None),
            (1, None),
            (2, None),
            (3, None),
        ]
        spark.sql("SET datafusion.execution.enable_ansi_mode = true").collect()
        with pytest.raises(Exception, match=r"(?i)index.*out of bounds"):
            spark.range(0, 4, 1, 2).repartition(2, "id").selectExpr("elt(0, 'a', 'b')").collect()
        spark.sql("RESET datafusion.execution.enable_ansi_mode").collect()

        # Worker-evaluated `map_from_arrays` honors `LAST_WIN` and reverts to `EXCEPTION` on RESET.
        spark.sql("SET spark.sql.mapKeyDedupPolicy = LAST_WIN").collect()
        dedup = (
            spark.range(0, 4, 1, 2)
            .repartition(2, "id")
            .selectExpr(
                "id", "map_from_arrays(array(1, 1), array('first', concat('last_', CAST(id AS STRING))))[1] AS v"
            )
            .collect()
        )
        assert sorted((row.id, row.v) for row in dedup) == [(i, f"last_{i}") for i in range(4)]
        spark.sql("RESET").collect()
        with pytest.raises(Exception, match=r"DUPLICATED_MAP_KEY|Duplicate map key"):
            spark.range(0, 4, 1, 2).repartition(2, "id").selectExpr(
                "map_from_arrays(array(1, 1), array('a', 'b'))"
            ).collect()

        # Worker Parquet writes honor session `max_row_group_size` and `compression`.
        spark.sql("SET datafusion.execution.parquet.max_row_group_size = 25").collect()
        spark.sql("SET datafusion.execution.parquet.compression = 'uncompressed'").collect()
        spark.range(0, 100, 1, 2).repartition(2, "id").write.parquet(str(out_dir))
        written = list(out_dir.glob("*.parquet"))
        assert written
        total_row_groups = 0
        for file in written:
            meta = pq.ParquetFile(file).metadata
            total_row_groups += meta.num_row_groups
            for rg in range(meta.num_row_groups):
                assert meta.row_group(rg).num_rows <= 25
                assert meta.row_group(rg).column(0).compression == "UNCOMPRESSED"
        assert total_row_groups >= 4


def test_cluster_dynamic_filter_and_nlj_constraints_prevent_join_deadlock(remote, tmp_path):
    probe_dir = tmp_path / "probe"
    with spark_session_factory(remote) as sessions:
        spark = sessions.create()
        spark.range(0, 200, 1, 2).selectExpr("id", "id * 10 AS payload").write.parquet(str(probe_dir))

        # Enabling dynamic filter pushdown and NLJ coordinated fallback in the session must not
        # deadlock multi-partition HashJoinExec, NestedLoopJoinExec, or driver-placed range split
        # stages (`ORDER BY`) in cluster mode.
        spark.sql("SET datafusion.optimizer.enable_dynamic_filter_pushdown = true").collect()
        spark.sql("SET datafusion.execution.enable_nlj_coordinated_fallback = true").collect()
        spark.sql("SET datafusion.optimizer.hash_join_single_partition_threshold = 0").collect()
        spark.sql("SET datafusion.optimizer.hash_join_single_partition_threshold_rows = 0").collect()

        build = spark.range(0, 50, 1, 2).selectExpr("id * 2 AS k")
        probe = spark.read.parquet(str(probe_dir))
        joined = build.join(probe, build.k == probe.id).orderBy("id")
        plan = joined._explain_string()  # noqa: SLF001
        assert "HashJoinExec: mode=Partitioned" in plan
        assert "DynamicFilter" in plan
        rows = joined.collect()
        assert [(row.id, row.payload) for row in rows] == [(i * 2, i * 20) for i in range(50)]

        # Non-equi LEFT join exercises multi-partition NestedLoopJoinExec on workers.
        left = spark.range(0, 8, 1, 2).selectExpr("id AS lk")
        right = spark.range(0, 8, 1, 2).selectExpr("id AS rk")
        non_equi = left.join(right, left.lk + right.rk == 7, "left").orderBy("lk")
        assert [(row.lk, row.rk) for row in non_equi.collect()] == [(i, 7 - i) for i in range(8)]

        spark.sql("RESET").collect()


def test_concurrent_cluster_queries_isolate_per_job_settings(remote, tmp_path):
    # Within a single SparkSession, all jobs share the same DriverActor and WorkerActors.
    # Pausing Job 1 mid-stream via `toLocalIterator()`, mutating session options on the same
    # session, running Job 2 to completion, and then draining the rest of Job 1 verifies that
    # concurrent JobIds keep isolated per-job contexts on workers.
    int96_path = tmp_path / "int96.parquet"
    ts = datetime.datetime(2024, 1, 2, 3, 4, 5, 678901, tzinfo=datetime.UTC)
    row_count = 400
    pq.write_table(
        pa.table(
            {"id": list(range(row_count)), "ts": [ts] * row_count},
            schema=pa.schema([("id", pa.int64()), ("ts", pa.timestamp("us"))]),
        ),
        int96_path,
        use_deprecated_int96_timestamps=True,
        store_schema=False,
    )

    with spark_session_factory(remote) as sessions:
        spark = sessions.create()
        spark.sql("SET datafusion.execution.batch_size = 2").collect()
        spark.sql("SET datafusion.execution.enable_ansi_mode = false").collect()
        spark.sql("SET datafusion.execution.parquet.coerce_int96 = 'ms'").collect()

        job1 = (
            spark.read.parquet(str(int96_path))
            .repartition(2, "id")
            .selectExpr("id", "unix_micros(ts) % 1000000 AS sub", "elt(0, 'x', 'y') AS e")
        )
        it = job1.toLocalIterator()
        first = next(it)
        assert first.sub == 678000
        assert first.e is None

        # Mutate the same session while Job 1 is still active and backpressured on workers.
        spark.sql("SET datafusion.execution.batch_size = 64").collect()
        spark.sql("SET datafusion.execution.enable_ansi_mode = true").collect()
        spark.sql("SET datafusion.execution.parquet.coerce_int96 = 'us'").collect()

        job2_rows = (
            spark.read.parquet(str(int96_path))
            .repartition(2, "id")
            .selectExpr("unix_micros(ts) % 1000000 AS sub", "elt(1, 'x', 'y') AS e")
            .collect()
        )
        assert len(job2_rows) == row_count
        assert all(row.sub == 678901 and row.e == "x" for row in job2_rows)
        with pytest.raises(Exception, match=r"(?i)index.*out of bounds"):
            spark.range(0, 4, 1, 2).repartition(2, "id").selectExpr("elt(0, 'x', 'y')").collect()

        # Resume and drain Job 1; remaining batches must still use Job 1's snapshot.
        remaining = list(it)
        job1_rows = [first, *remaining]
        assert len(job1_rows) == row_count
        assert all(row.sub == 678000 and row.e is None for row in job1_rows)


def test_worker_session_options_preserve_non_spark_arrow_types(remote, tmp_path):
    # Sail supports all Arrow types, including unsigned integers, Float16, Decimal256, Date64,
    # Time64, Duration, LargeUtf8/LargeBinary, FixedSizeBinary, and FixedSizeList. Verify they
    # scan, slice by `batch_size`, and shuffle cleanly on cluster workers under custom options.
    for part in range(2):
        base = part * 3
        table = pa.table(
            {
                "k": pa.array([base, base + 1, base + 2], type=pa.int64()),
                "u8": pa.array([1 + part, 200, None], type=pa.uint8()),
                "u16": pa.array([10 + part, 60000, None], type=pa.uint16()),
                "u32": pa.array([100 + part, 4000000000, None], type=pa.uint32()),
                "u64": pa.array([1000 + part, 2**63 + 5, None], type=pa.uint64()),
                "f16": pa.array([1.5, -2.0, None], type=pa.float16()),
                "dec256": pa.array(
                    [decimal.Decimal("12.345"), decimal.Decimal("-67.890"), None],
                    type=pa.decimal256(40, 3),
                ),
                "large_str": pa.array([f"s{part}", "omega", None], type=pa.large_string()),
                "large_bin": pa.array([b"ab", b"cd", None], type=pa.large_binary()),
                "fixed_bin": pa.array([b"0123", b"4567", None], type=pa.binary(4)),
                "date64": pa.array(
                    [datetime.date(2024, 1, 2), datetime.date(2024, 1, 3), None],
                    type=pa.date64(),
                ),
                "time64_ns": pa.array(
                    [datetime.time(1, 2, 3), datetime.time(4, 5, 6), None],
                    type=pa.time64("ns"),
                ),
                "dur_us": pa.array(
                    [datetime.timedelta(seconds=5), datetime.timedelta(seconds=1), None],
                    type=pa.duration("us"),
                ),
                "large_list": pa.array([[1, 2], [3], None], type=pa.large_list(pa.int32())),
                "fixed_list": pa.array([[1, 2], [3, 4], None], type=pa.list_(pa.int32(), 2)),
                "dict_str": pa.array(["x", "y", None], type=pa.dictionary(pa.int32(), pa.string())),
            }
        )
        pq.write_table(table, tmp_path / f"part-{part}.parquet", store_schema=True)

    with spark_session_factory(remote) as sessions:
        spark = sessions.create()
        spark.sql("SET datafusion.execution.batch_size = 2").collect()
        spark.sql("SET datafusion.execution.parquet.skip_metadata = false").collect()
        spark.sql("SET datafusion.execution.parquet.metadata_size_hint = 128").collect()
        shuffled = spark.read.parquet(str(tmp_path)).repartition(2, "k")
        summary = shuffled.selectExpr(
            "count(*) AS total",
            "count(u8) AS n_u8",
            "count(u16) AS n_u16",
            "count(u32) AS n_u32",
            "count(u64) AS n_u64",
            "count(f16) AS n_f16",
            "count(dec256) AS n_dec256",
            "count(large_str) AS n_lstr",
            "count(large_bin) AS n_lbin",
            "count(fixed_bin) AS n_fbin",
            "count(date64) AS n_d64",
            "count(time64_ns) AS n_t64",
            "count(dur_us) AS n_dur",
            "count(large_list) AS n_llist",
            "count(fixed_list) AS n_flist",
            "count(dict_str) AS n_dict",
            "max(u64) > min(u64) AS u64_ord",
            "max(dur_us) > min(dur_us) AS dur_ord",
        ).collect()[0]
        assert tuple(summary) == (6, *(4,) * 15, True, True)


@pytest.mark.parametrize(
    ("tz", "expected_epoch_wall"),
    [
        ("America/Los_Angeles", "1969-12-31 16:00:00"),
        ("PST", "1969-12-31 16:00:00"),
        ("Z", "1970-01-01 00:00:00"),
        ("GMT+8", "1970-01-01 08:00:00"),
        ("+05:30", "1970-01-01 05:30:00"),
        ("+05:30:15", "1970-01-01 05:30:15"),
    ],
)
def test_cluster_worker_propagates_all_timezone_families(remote, tz, expected_epoch_wall):
    # Replaces deleted Rust worker/session.rs test #14 across IANA, short-ID, Z, GMT+N, and sub-minute offsets.
    with spark_session_factory(remote) as sessions:
        spark = sessions.create()
        spark.sql(f"SET TIME ZONE '{tz}'").collect()
        rows = spark.sql(
            "SELECT /*+ REPARTITION(2, id) */ current_timezone() AS tz, "
            "CAST(timestamp_micros(0) AS STRING) AS s FROM range(0, 4, 1, 2)"
        ).collect()
    assert len(rows) == 4
    assert all(r.tz == tz and r.s == expected_epoch_wall for r in rows)


def test_cluster_arrow_nanosecond_cast_and_query_start_clock_unity(remote, tmp_path):
    # 1. Arrow IPC Timestamp(Nanosecond) cast-after-repartition (migrated from deleted Rust codec.rs test #5).
    ns_src = write_arrow_file(
        tmp_path / "cluster_ts_ns",
        pa.table(
            {
                "id": pa.array([0, 1, 2, 3], type=pa.int32()),
                "ts_ns": pa.array(
                    [0, 1_500, 1_705_276_800_123_456_789, -1],
                    type=pa.timestamp("ns", tz="UTC"),
                ),
            }
        ),
    )

    @F.udf("string")
    def slow_time(_x):
        time.sleep(0.1)
        return "12:34:56"

    with spark_session_factory(remote) as sessions:
        spark = sessions.create()
        spark.sql("SET TIME ZONE 'Asia/Tokyo'").collect()
        ns_rows = (
            spark.read.format("arrow")
            .load(str(ns_src))
            .repartition(2, "id")
            .selectExpr(
                "id",
                "unix_micros(CAST(ts_ns AS TIMESTAMP)) AS ltz_us",
                "CAST(CAST(ts_ns AS TIMESTAMP_NTZ) AS STRING) AS ntz_s",
            )
            .orderBy("id")
            .collect()
        )
        assert [(r.id, r.ltz_us, r.ntz_s) for r in ns_rows] == [
            (0, 0, "1970-01-01 09:00:00"),
            (1, 1, "1970-01-01 09:00:00.000001"),
            (2, 1_705_276_800_123_456, "2024-01-15 09:00:00.123456"),
            (3, -1, "1970-01-01 08:59:59.999999"),
        ]

        # 2. Query-start clock unity across a 100ms Python UDF sleep on cluster workers (Bug B7):
        # constant-folded current_timestamp()/current_time(9) and worker-evaluated time-only cast
        # (and CAST('now' AS TIMESTAMP)) must share the exact same query-start timestamp (0 drift
        # within query, distinct across queries).
        q_df = (
            spark.range(0, 2, 1, 2)
            .repartition(2, "id")
            .select(
                F.expr("current_timestamp()").alias("folded_ts"),
                F.expr("CAST('now' AS TIMESTAMP)").alias("now_ts"),
                slow_time("id").alias("tag_time"),
                F.expr("CAST(current_time(9) AS STRING)").alias("t9_a"),
                F.expr("CAST(localtime(9) AS STRING)").alias("t9_b"),
            )
            .selectExpr(
                "folded_ts = now_ts AND CAST(CAST(tag_time AS TIMESTAMP) AS DATE) = CAST(folded_ts AS DATE) AS same_instant",
                "t9_a = t9_b AS same_ns_time",
                "unix_micros(folded_ts) AS q_us",
            )
        )
        first_run = q_df.collect()
        assert len(first_run) == 2
        assert all(r.same_instant and r.same_ns_time for r in first_run)
        assert first_run[0].q_us == first_run[1].q_us

        time.sleep(0.05)
        second_run = q_df.collect()
        assert all(r.same_instant and r.same_ns_time for r in second_run)
        assert second_run[0].q_us > first_run[0].q_us


@pytest.mark.parametrize(
    ("tz", "expected_ts_text"),
    [
        ("America/Los_Angeles", "1969-12-31T16:00:00-08:00"),
        ("+05:30:45", "1970-01-01T05:30:45+05:30:45"),
    ],
)
def test_cluster_csv_and_json_write_honor_session_timezone(remote, tmp_path, tz, expected_ts_text):
    """Distributed CSV and JSON writers round-trip SparkCsvSink/SparkJsonSink through
    SparkCsvSinkExecNode/SparkJsonSinkExecNode protos and format timestamps in the active
    session timezone."""
    csv_dir = tmp_path / "cluster_csv"
    json_dir = tmp_path / "cluster_json"
    with spark_session_factory(remote) as sessions:
        spark = sessions.create()
        spark.sql(f"SET TIME ZONE '{tz}'").collect()
        df = spark.sql(
            "SELECT /*+ REPARTITION(2) */ id, timestamp_seconds(0) AS ts, "
            "DATE '2024-01-15' AS d, TIMESTAMP_NTZ '2024-01-15 10:20:30' AS ntz FROM range(2)"
        )
        df.write.option("header", "true").csv(str(csv_dir))
        df.write.json(str(json_dir))

        csv_text = "\n".join(p.read_text(encoding="utf-8") for p in sorted(csv_dir.glob("*.csv")))
        json_text = "\n".join(p.read_text(encoding="utf-8") for p in sorted(json_dir.glob("*.json")))
        assert expected_ts_text in csv_text, csv_text
        assert "1970-01-01T00:00:00Z" not in csv_text, csv_text
        assert f'"ts":"{expected_ts_text}"' in json_text, json_text
        assert "1970-01-01T00:00:00Z" not in json_text, json_text

        schema = "id BIGINT, ts TIMESTAMP, d DATE, ntz TIMESTAMP_NTZ"
        for fmt, out_dir, opts in [("csv", csv_dir, {"header": "true"}), ("json", json_dir, {})]:
            reader = spark.read.format(fmt).schema(schema)
            for k, v in opts.items():
                reader = reader.option(k, v)
            rows = (
                reader.load(str(out_dir))
                .selectExpr("id", "unix_seconds(ts) AS ep", "CAST(d AS STRING) AS ds", "CAST(ntz AS STRING) AS ntzs")
                .orderBy("id")
                .collect()
            )
            assert [(r.id, r.ep, r.ds, r.ntzs) for r in rows] == [
                (0, 0, "2024-01-15", "2024-01-15 10:20:30"),
                (1, 0, "2024-01-15", "2024-01-15 10:20:30"),
            ]


def test_cluster_delta_legacy_zoneless_timestamp_partitions(remote, tmp_path):
    """Delta legacy zoneless TIMESTAMP partition values resolve in session TZ in local-cluster."""
    delta_path = tmp_path / "cluster_delta_legacy_zoneless"
    table_name = "cluster_delta_legacy_zoneless"
    with spark_session_factory(remote) as sessions:
        spark = sessions.create()
        spark.sql("SET TIME ZONE 'America/Los_Angeles'").collect()
        spark.sql(
            f"CREATE TABLE {table_name} (id INT, p_ts TIMESTAMP) USING delta "
            f"PARTITIONED BY (p_ts) LOCATION '{delta_path}'"
        )
        try:
            spark.sql(
                f"INSERT INTO {table_name} VALUES (1, TIMESTAMP '2024-03-10 01:30:00')"  # noqa: S608
            )
            commit_file = sorted((delta_path / "_delta_log").glob("*.json"))[-1]
            updated = []
            for line in commit_file.read_text(encoding="utf-8").splitlines():
                obj = json.loads(line)
                if "add" in obj:
                    obj["add"]["partitionValues"]["p_ts"] = "2024-03-10 01:30:00"
                updated.append(json.dumps(obj))
            commit_file.write_text("\n".join(updated) + "\n", encoding="utf-8")

            r_la = spark.sql(
                f"SELECT id, unix_seconds(p_ts) AS ep, CAST(p_ts AS STRING) AS s FROM {table_name} "  # noqa: S608
                "WHERE p_ts = TIMESTAMP '2024-03-10 01:30:00'"
            ).collect()
            assert [(r.id, r.ep, r.s) for r in r_la] == [(1, 1_710_063_000, "2024-03-10 01:30:00")]

            spark.sql("SET TIME ZONE 'Asia/Tokyo'").collect()
            r_tokyo = spark.sql(
                f"SELECT id, unix_seconds(p_ts) AS ep, CAST(p_ts AS STRING) AS s FROM {table_name} "  # noqa: S608
                "WHERE p_ts = TIMESTAMP '2024-03-10 01:30:00'"
            ).collect()
            assert [(r.id, r.ep, r.s) for r in r_tokyo] == [(1, 1_710_001_800, "2024-03-10 01:30:00")]
        finally:
            spark.sql(f"DROP TABLE IF EXISTS {table_name}")
