# SPDX-License-Identifier: Apache-2.0

import re

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from pysail.testing.spark.session import spark_connect_server, spark_session_factory

pytestmark = pytest.mark.spark(skip_if_jvm=True, reason="Sail hash join partition modes")

KEY = "spark.sql.autoBroadcastJoinThreshold"
QUERY = "SELECT count(*) FROM range(0, 1000, 1, 4) a JOIN range(0, 10, 1, 4) b ON a.id = b.id"


def join_modes(spark, query):
    plan = spark.sql(f"EXPLAIN {query}").first()[0]
    return re.findall(r"HashJoinExec: mode=(\w+)", plan)


def stage_input_modes(spark, query=QUERY):
    plan = spark.sql(f"EXPLAIN CODEGEN {query}").first()[0]
    distributed = plan.split("== Distributed Plan ==")[1]
    return re.findall(r"StageInput\(stage=\d+, mode=(\w+)", distributed)


def test_threshold_session_override_and_reset():
    with (
        spark_connect_server(
            envs={
                "SAIL_MODE": "local-cluster",
                "SAIL_EXECUTION__DEFAULT_PARALLELISM": "4",
            }
        ) as server,
        spark_session_factory(server.remote) as sessions,
    ):
        first, second = sessions.create(), sessions.create()
        default = first.conf.get(KEY)
        assert set(stage_input_modes(first)) == {"Broadcast", "Shuffle"}
        first.conf.set(KEY, "-1")
        assert set(stage_input_modes(first)) == {"Shuffle"}
        assert second.conf.get(KEY) == default
        assert join_modes(second, QUERY) == ["CollectLeft"]
        first.conf.unset(KEY)
        assert first.conf.get(KEY) == default
        assert join_modes(first, QUERY) == ["CollectLeft"]
        first.sql(f"SET {KEY}=79")
        assert join_modes(first, QUERY) == ["Partitioned"]
        first.sql(f"RESET {KEY}")
        assert first.conf.get(KEY) == default
        assert join_modes(first, QUERY) == ["CollectLeft"]
        first.sql(f"SET {KEY}=-1")
        first.sql("RESET")
        assert first.conf.get(KEY) == default
        assert join_modes(first, QUERY) == ["CollectLeft"]


@pytest.mark.parametrize(("parallelism", "repartition"), [(1, True), (4, False)])
def test_collect_left_with_multi_partition_probe(parallelism, repartition):
    # DataFusion picks CollectLeft directly in both configurations. An
    # explicit four-partition range can still introduce a broadcast.
    with (
        spark_connect_server(
            envs={"SAIL_MODE": "local-cluster", "SAIL_EXECUTION__DEFAULT_PARALLELISM": str(parallelism)}
        ) as server,
        spark_session_factory(server.remote) as sessions,
    ):
        spark = sessions.create()
        if not repartition:
            spark.sql("SET datafusion.optimizer.repartition_joins=false")
        for value, mode in [("80", "Broadcast"), ("79", "Rescale"), ("-1", "Rescale")]:
            spark.conf.set(KEY, value)
            assert set(stage_input_modes(spark)) == {"Shuffle", mode}
            assert spark.sql(QUERY).first()[0] == 10

        # A broadcast hint overrides the threshold even when the planner would
        # otherwise coalesce all four probe partitions into a single task.
        hinted = QUERY.replace("SELECT", "SELECT /*+ BROADCAST(b) */")
        assert set(stage_input_modes(spark, hinted)) == {"Broadcast", "Shuffle"}
        assert spark.sql(hinted).first()[0] == 10
        spark.conf.set("spark.sql.optimizer.disableHints", "true")
        assert set(stage_input_modes(spark, hinted)) == {"Rescale", "Shuffle"}
        assert spark.sql(hinted).first()[0] == 10


def test_default_broadcast_threshold(remote):
    # The supported Spark versions default to 10 MiB. Each build row retains one BIGINT.
    rows = 10 * 1024 * 1024 // 8
    with spark_session_factory(remote) as sessions:
        spark = sessions.create()
        spark.range(2 * rows, numPartitions=4).createOrReplaceTempView("probe_side")
        query = "SELECT sum(b.id) FROM probe_side a JOIN build_side b ON a.id = b.id"
        for size, expected in [(rows, "CollectLeft"), (rows + 1, "Partitioned")]:
            spark.range(size, numPartitions=4).createOrReplaceTempView("build_side")
            assert join_modes(spark, query) == [expected]


def test_threshold_bytes_and_validation(remote):
    with spark_session_factory(remote) as sessions:
        spark = sessions.create()
        cases = [("80", "CollectLeft"), ("79", "Partitioned"), ("0", "Partitioned"), ("-1", "Partitioned")]
        for value, expected in cases:
            spark.conf.set(KEY, value)
            assert join_modes(spark, QUERY) == [expected]
            assert spark.sql(QUERY).first()[0] == 10
        for invalid in ["1.5m", "3xb", "9223372036854775808", "8192pb"]:
            with pytest.raises(Exception, match=r"INVALID_CONF_VALUE\.TYPE_MISMATCH"):
                spark.conf.set(KEY, invalid)
            assert spark.conf.get(KEY) == "-1"
        assert join_modes(spark, QUERY) == ["Partitioned"]
        spark.conf.unset(KEY)
        assert join_modes(spark, QUERY) == ["CollectLeft"]


@pytest.mark.parametrize("reorder", ["true", "false"])
def test_filtered_build_size(tmp_path, reorder):
    # All rows survive a predicate whose selectivity is estimated. Projecting
    # only the key fits in 8 KiB but the string payload is much larger.
    path = tmp_path / "data.parquet"
    pq.write_table(pa.table({"k": range(1024), "v": ["x" * 128] * 1024}), path)
    with (
        spark_connect_server(
            envs={"SAIL_OPTIMIZER__ENABLE_JOIN_REORDER": reorder, "SAIL_EXECUTION__DEFAULT_PARALLELISM": "4"}
        ) as server,
        spark_session_factory(server.remote) as sessions,
    ):
        spark = sessions.create()
        spark.read.parquet(str(path)).createOrReplaceTempView("items")
        query = """
            WITH filtered AS (SELECT k, v FROM items WHERE length(v) > 1)
            SELECT {aggregate} FROM range(10000) a JOIN filtered f ON a.id = f.k
        """
        keys = query.format(aggregate="count(*)")
        wide = query.format(aggregate="sum(length(v))")
        spark.conf.set(KEY, "8k")
        assert join_modes(spark, keys) == ["CollectLeft"]
        assert join_modes(spark, wide) == ["Partitioned"]
        assert spark.sql(wide).first()[0] == 1024 * 128
        # A shared filtered input contributes its full size on each UNION ALL branch.
        union = """
            WITH filtered AS (SELECT k FROM items WHERE length(v) > 1)
            SELECT count(*) FROM range(10000) a
            JOIN (SELECT * FROM filtered UNION ALL SELECT * FROM filtered) f ON a.id = f.k
        """
        assert join_modes(spark, union) == ["Partitioned"]
        assert spark.sql(union).first()[0] == 2048
        spark.conf.set(KEY, "16k")
        assert join_modes(spark, union) == ["CollectLeft"]
        # The estimated key bytes fit in 2 KiB only after applying selectivity.
        spark.conf.set(KEY, "2k")
        assert join_modes(spark, keys) == ["Partitioned"]
        assert spark.sql(keys).first()[0] == 1024
        # A global TopK bounds the filtered build even if the estimate is smaller.
        top_k = """
            WITH filtered AS (SELECT k FROM items WHERE length(v) > 1 ORDER BY k LIMIT {limit})
            SELECT count(*) FROM range(10000) a JOIN filtered f ON a.id = f.k
        """
        for limit, mode in [(256, "CollectLeft"), (257, "Partitioned")]:
            limited = top_k.format(limit=limit)
            assert join_modes(spark, limited) == [mode]
            assert spark.sql(limited).first()[0] == limit
        spark.conf.set(KEY, "-1")
        triple = keys + " JOIN range(12) c ON c.id = a.id"
        assert join_modes(spark, triple) == ["Partitioned", "Partitioned"]
        assert spark.sql(triple).first()[0] == 12


def test_computed_build_payload(tmp_path, remote):
    path = tmp_path / "keys.parquet"
    pq.write_table(pa.table({"k": range(1024)}), path)
    with spark_session_factory(remote) as sessions:
        spark = sessions.create()
        spark.read.parquet(str(path)).createOrReplaceTempView("keys")
        # DataFusion carries the 8 KiB of input keys through this projection.
        # The output string column has no byte estimate.
        query = """
            WITH expanded AS (SELECT k, repeat(cast(k AS STRING), 512) AS v FROM keys)
            SELECT {aggregate} FROM range(10000) a JOIN expanded f ON a.id = f.k
        """
        spark.conf.set(KEY, "8k")
        assert join_modes(spark, query.format(aggregate="count(*)")) == ["CollectLeft"]
        wide = query.format(aggregate="sum(length(v))")
        assert join_modes(spark, wide) == ["Partitioned"]
        assert spark.sql(wide).first()[0] == sum(len(str(k)) for k in range(1024)) * 512


@pytest.mark.parametrize("fmt", ["delta", "iceberg"])
def test_shared_cte_scan_projection(tmp_path, remote, fmt):
    # The shared producer is optimized before its consumers. The repeat
    # expression moves into the Parquet scan, which retains input byte stats.
    with spark_session_factory(remote) as sessions:
        spark = sessions.create()
        path = str(tmp_path / "keys")
        spark.range(1024, numPartitions=1).selectExpr("id AS k", "cast(id AS STRING) AS s").write.format(fmt).save(path)
        spark.read.format(fmt).load(path).createOrReplaceTempView("keys")
        query = """
            WITH expanded AS (
                SELECT k, {columns} FROM keys ORDER BY k LIMIT 512
            )
            SELECT {aggregate} FROM range(0, 100000, 1, 4) a
            JOIN (SELECT * FROM expanded UNION ALL SELECT * FROM expanded) f ON a.id = f.k
        """
        spark.conf.set(KEY, "64k")
        expanded = "repeat(cast(k AS STRING), 512) AS v"
        narrow = query.format(columns=expanded, aggregate="count(*)")
        assert join_modes(spark, narrow) == ["CollectLeft"]
        assert spark.sql(narrow).first()[0] == 1024
        wide = query.format(columns=expanded, aggregate="sum(length(v))")
        assert join_modes(spark, wide) == ["Partitioned"]
        length = 2 * sum(len(str(k)) for k in range(512))
        assert spark.sql(wide).first()[0] == length * 512

        # A mixed scan can also add fixed-width fields to a retained string.
        # The nine BIGINTs alone exceed 64 KiB across the two CTE references.
        fields = ", ".join(f"k + {i} AS c{i}" for i in range(1, 9))
        sums = ", ".join(f"sum(c{i})" for i in range(1, 9))
        mixed = query.format(columns=f"s, {fields}", aggregate=f"sum(length(s)), {sums}")
        assert join_modes(spark, mixed) == ["Partitioned"]
        spark.conf.set(KEY, "512k")
        assert join_modes(spark, mixed) == ["CollectLeft"]
        assert tuple(spark.sql(mixed).first()) == (length, *(2 * sum(range(i, i + 512)) for i in range(1, 9)))


def test_unprojected_iceberg_build_size(tmp_path, remote):
    # Reading all columns leaves the manifest's exact file size on the scan config.
    with spark_session_factory(remote) as sessions:
        spark = sessions.create()
        path = str(tmp_path / "items")
        data = spark.range(32, numPartitions=1).selectExpr("id AS k", "repeat('x', 4096) AS v")
        data.write.format("iceberg").save(path)
        spark.read.format("iceberg").load(path).createOrReplaceTempView("items")
        query = """
            SELECT sum(length(b.v)) FROM range(0, 1000000, 1, 4) a
            JOIN items b ON a.id = b.k
        """
        for threshold, mode in [("64k", "Partitioned"), ("192k", "CollectLeft")]:
            spark.conf.set(KEY, threshold)
            assert join_modes(spark, query) == [mode]
            assert spark.sql(query).first()[0] == 32 * 4096


@pytest.mark.parametrize("fmt", ["parquet", "delta", "iceberg"])
def test_union_parquet_build_size(tmp_path, remote, fmt):
    # Each dictionary-encoded string column occupies 128 KiB when decoded.
    with spark_session_factory(remote) as sessions:
        spark = sessions.create()
        path = str(tmp_path / "items")
        data = spark.range(32, numPartitions=1).selectExpr("id AS k", "'x' AS label", "repeat('y', 4096) AS v")
        data.write.format(fmt).save(path)
        spark.read.format(fmt).load(path).createOrReplaceTempView("items")
        query = """
            {cte}
            SELECT sum(length(b.v)) FROM range(0, 1000000, 1, 4) a
            JOIN ({build}) b ON a.id = b.k
        """
        shared = "WITH t AS (SELECT k, label, v FROM items ORDER BY k LIMIT 32)"
        repartitioned = "WITH t AS (SELECT /*+ REPARTITION(2, k) */ v, k FROM items LIMIT 32)"
        for cte, build, length in [
            ("", "SELECT k, v FROM items", 32 * 4096),
            ("", "SELECT k, v FROM items UNION ALL SELECT k, v FROM items", 64 * 4096),
            (shared, "SELECT k, v FROM t UNION ALL SELECT k, v FROM t", 64 * 4096),
            (repartitioned, "SELECT k, v FROM t UNION ALL SELECT k, v FROM t", 64 * 4096),
            # The two readers of the same producer retain different columns.
            (shared, "SELECT k, label AS v FROM t UNION ALL SELECT k, v FROM t", 32 * (1 + 4096)),
        ]:
            sql = query.format(cte=cte, build=build)
            for threshold, fits in [("64k", False), ("192k", length < 192 * 1024), ("320k", True)]:
                spark.conf.set(KEY, threshold)
                assert join_modes(spark, sql) == ["CollectLeft" if fits else "Partitioned"]
                assert spark.sql(sql).first()[0] == length


@pytest.mark.parametrize("fmt", ["delta", "iceberg"])
def test_union_with_missing_file_column(tmp_path, remote, fmt):
    # Older files have no payload metadata for a newly added column.
    # Reading it must not discard the known size of the existing strings.
    with spark_session_factory(remote) as sessions:
        spark = sessions.create()
        spark.sql(f"CREATE TABLE evolved_items (k BIGINT, v STRING) USING {fmt} LOCATION '{tmp_path / 'items'}'")
        try:
            spark.sql("INSERT INTO evolved_items SELECT id, repeat('x', 4096) FROM range(0, 32, 1, 1)")
            spark.sql("ALTER TABLE evolved_items ADD COLUMN tag STRING")
            query = """
                WITH t AS (SELECT k, v, tag FROM evolved_items ORDER BY k LIMIT 32)
                SELECT sum(length(v) + coalesce(length(tag), 0)) FROM range(0, 1000000, 1, 4) a
                JOIN (SELECT * FROM t UNION ALL SELECT * FROM t) b ON a.id = b.k
            """
            spark.conf.set(KEY, "64k")
            assert join_modes(spark, query) == ["Partitioned"]
            assert spark.sql(query).first()[0] == 64 * 4096
        finally:
            spark.sql("DROP TABLE IF EXISTS evolved_items")


def test_shared_cte_parquet_ranges(tmp_path):
    path = tmp_path / "items.parquet"
    pq.write_table(
        pa.table({"k": range(128), "v": ["x" * 256] * 128}),
        path,
        row_group_size=16,
        write_statistics=False,
    )
    with (
        spark_connect_server(envs={"SAIL_EXECUTION__DEFAULT_PARALLELISM": "4"}) as server,
        spark_session_factory(server.remote) as sessions,
    ):
        spark = sessions.create()
        spark.sql("SET datafusion.optimizer.repartition_file_min_size=1")
        spark.read.parquet(str(path)).createOrReplaceTempView("items")
        query = """
            WITH t AS (SELECT k, v FROM items WHERE length(v) > 0 ORDER BY k LIMIT 128)
            SELECT sum(length(b.v)) FROM range(0, 100000, 1, 4) a
            JOIN (SELECT * FROM t UNION ALL SELECT * FROM t) b ON a.id = b.k
        """
        # Each reader contributes 32 KiB of strings, independent of the split count.
        for threshold, mode in [("48k", "Partitioned"), ("96k", "CollectLeft")]:
            spark.conf.set(KEY, threshold)
            assert join_modes(spark, query) == [mode]
            assert spark.sql(query).first()[0] == 2 * 128 * 256


def test_union_with_string_partition_key(tmp_path, remote):
    with spark_session_factory(remote) as sessions:
        spark = sessions.create()
        path = str(tmp_path / "items")
        data = spark.range(1024, numPartitions=1).selectExpr("id AS k", "repeat('z', 128) AS tag")
        data.write.format("delta").partitionBy("tag").save(path)
        spark.read.format("delta").load(path).createOrReplaceTempView("items")
        query = """
            WITH t AS (SELECT k, tag FROM items ORDER BY k LIMIT 1024)
            SELECT sum(length(b.tag)) FROM range(0, 1000000, 1, 4) a
            JOIN (SELECT * FROM t UNION ALL SELECT * FROM t) b ON a.id = b.k
        """
        for threshold, mode in [("64k", "Partitioned"), ("320k", "CollectLeft")]:
            spark.conf.set(KEY, threshold)
            assert join_modes(spark, query) == [mode]
            assert spark.sql(query).first()[0] == 2048 * 128


def test_mixed_projection_build_size(remote):
    with spark_session_factory(remote) as sessions:
        spark = sessions.create()
        spark.createDataFrame([(i, "x") for i in range(1024)], "k long, v string").createOrReplaceTempView("items")
        spark.conf.set(KEY, "64k")
        # The input byte estimate survives a projection containing a string.
        # The nine BIGINT columns alone require 72 KiB before selectivity.
        query = """
            WITH expanded AS (
                SELECT k, v AS label, {expressions} FROM items {predicate}
            )
            SELECT sum(length(label)), {sums} FROM range(0, 200000, 1, 4) a JOIN expanded e ON a.id = e.k
        """
        expressions = ", ".join(f"k + {i} AS c{i}" for i in range(1, 9))
        sums = ", ".join(f"sum(c{i})" for i in range(1, 9))
        for predicate in ["", "WHERE length(v) > 0"]:
            narrow = query.format(expressions=expressions, sums="sum(k)", predicate=predicate)
            assert join_modes(spark, narrow) == ["CollectLeft"]
            wide = query.format(expressions=expressions, sums=sums, predicate=predicate)
            assert join_modes(spark, wide) == ["Partitioned"]
            assert tuple(spark.sql(wide).first()) == (1024, *(sum(range(i, 1024 + i)) for i in range(1, 9)))

        # One alias reuses the input estimate. Five retained copies of the
        # 256 KiB string payload exceed 1 MiB.
        items = spark.createDataFrame([(i, "x" * 256) for i in range(1024)], "k long, v string")
        items.createOrReplaceTempView("items")
        spark.conf.set(KEY, "1m")
        aliases = ", ".join(f"v AS copy{i}" for i in range(4))
        assert join_modes(spark, query.format(expressions=aliases, sums="sum(k)", predicate="")) == ["CollectLeft"]
        repeated = query.format(
            expressions=aliases, sums=", ".join(f"sum(length(copy{i}))" for i in range(4)), predicate=""
        )
        assert join_modes(spark, repeated) == ["Partitioned"]
        assert tuple(spark.sql(repeated).first()) == (1024 * 256,) * 5


def test_limited_build_with_skewed_strings(tmp_path, remote):
    # LIMIT scales the scan bytes by the fraction of rows retained. The first
    # 16 rows alone contain 64 KiB, even though the estimate is under 2 KiB.
    path = tmp_path / "items.parquet"
    data = pa.table({"k": range(1024), "v": ["x" * 4096] * 16 + ["y"] * 1008})
    pq.write_table(data, path, compression=None, use_dictionary=False)
    with spark_session_factory(remote) as sessions:
        spark = sessions.create()
        spark.read.parquet(str(path)).createOrReplaceTempView("items")
        spark.conf.set(KEY, "8k")
        query = """
            WITH limited AS (SELECT k, v FROM items {ordering} LIMIT 16)
            SELECT sum(length(v)) FROM range(100000) a
            JOIN (SELECT * FROM limited UNION ALL SELECT * FROM limited) d ON a.id = d.k
        """
        assert join_modes(spark, query.format(ordering="")) == ["Partitioned"]
        top_k = query.format(ordering="ORDER BY k")
        assert join_modes(spark, top_k) == ["Partitioned"]
        assert spark.sql(top_k).first()[0] == 2 * 16 * 4096


def test_join_filter_build_size(tmp_path):
    # Both inputs fit easily, but all 128 x 128 matches survive the filters,
    # whether applied to an input or to the join. The IDs occupy 128 KiB.
    path = tmp_path / "duplicates.parquet"
    pq.write_table(pa.table({"k": [1] * 128, "id": range(128), "v": ["xyz"] * 128}), path)
    with (
        spark_connect_server(
            envs={"SAIL_OPTIMIZER__ENABLE_JOIN_REORDER": "false", "SAIL_EXECUTION__DEFAULT_PARALLELISM": "4"}
        ) as server,
        spark_session_factory(server.remote) as sessions,
    ):
        spark = sessions.create()
        spark.read.parquet(str(path)).createOrReplaceTempView("duplicates")
        query = """
            WITH matches AS (
                SELECT a.id FROM duplicates a JOIN {other} b
                ON a.{key} = b.{key} AND {predicate}
            )
            SELECT count(*) FROM range(100000) r JOIN matches m ON r.id = m.id
        """
        # The semi join retains at most 128 rows from duplicates, even with
        # 100,000 lookup keys. The next inner join can still produce 128 x 128.
        semi = """
            WITH kept AS (
                SELECT a.id, a.k FROM duplicates a LEFT SEMI JOIN range(100000) m ON a.id = m.id
                WHERE length(a.v) > 1
            ), matches AS (
                SELECT a.id FROM kept a JOIN duplicates b ON a.k = b.k
            )
            SELECT count(*) FROM range(100000) r JOIN matches m ON r.id = m.id
        """
        for threshold, mode in [("64k", "Partitioned"), ("128k", "CollectLeft")]:
            spark.conf.set(KEY, threshold)
            for predicate in ["a.id + b.id >= 0", "length(a.v) > 1", "length(a.v) > 1 AND length(b.v) > 1"]:
                duplicates = query.format(other="duplicates", key="k", predicate=predicate)
                assert join_modes(spark, duplicates) == [mode, "CollectLeft"]
                assert spark.sql(duplicates).first()[0] == 128 * 128

            assert join_modes(spark, semi) == [mode, "CollectLeft", "CollectLeft"]
            assert spark.sql(semi).first()[0] == 128 * 128

        # Parquet min/max alone cannot prove that the IDs are unique.
        spark.conf.set(KEY, "64k")
        ids = query.format(other="duplicates", key="id", predicate="length(a.v) > 1")
        assert join_modes(spark, ids) == ["Partitioned", "CollectLeft"]
        assert spark.sql(ids).first()[0] == 128
        # Joining directly on the range ID proves uniqueness.
        unique = query.format(other="range(128)", key="id", predicate="length(a.v) > 1")
        assert join_modes(spark, unique) == ["CollectLeft", "CollectLeft"]
        assert spark.sql(unique).first()[0] == 128


def test_fixed_width_join_fanout(tmp_path):
    data = pa.table({"k": [1] * 128, "k2": [2] * 128, "id": range(128), "v": ["xyz"] * 128})
    with (
        spark_connect_server(
            envs={"SAIL_OPTIMIZER__ENABLE_JOIN_REORDER": "false", "SAIL_EXECUTION__DEFAULT_PARALLELISM": "4"}
        ) as server,
        spark_session_factory(server.remote) as sessions,
    ):
        spark = sessions.create()
        for name, statistics in [("known_keys", True), ("unknown_keys", False)]:
            path = tmp_path / f"{name}.parquet"
            pq.write_table(data, path, write_statistics=statistics)
            spark.read.parquet(str(path)).createOrReplaceTempView(name)
        # All filtered rows survive. Each retained id matches 128 copies of k,
        # even when a fetch caps the input or the input has no key statistics.
        query = """
            WITH kept AS (SELECT id, k, k2 FROM {source}),
                 pairs AS (SELECT a.id FROM kept a JOIN {other} b ON a.k = b.k {extra})
            SELECT count(*) FROM range(100000) r JOIN pairs p ON r.id = p.id
        """
        for source, other, rows in [
            ("known_keys WHERE length(v) > 1 LIMIT 120", "known_keys", 120),
            ("known_keys WHERE length(v) > 1 ORDER BY id LIMIT 120", "known_keys", 120),
            ("known_keys WHERE length(v) > 1 LIMIT 120", "unknown_keys", 120),
            ("unknown_keys WHERE length(v) > 1", "known_keys", 128),
            ("unknown_keys", "known_keys", 128),
            ("unknown_keys", "unknown_keys", 128),
        ]:
            sql = query.format(source=source, other=other, extra="")
            for threshold, mode in [("64k", "Partitioned"), (f"{rows}k", "CollectLeft")]:
                spark.conf.set(KEY, threshold)
                assert join_modes(spark, sql) == [mode, "CollectLeft"], source
                assert spark.sql(sql).first()[0] == rows * 128

        # Every component of the composite key can match every other row.
        sql = query.format(source="unknown_keys", other="unknown_keys", extra="AND a.k2 = b.k2")
        for threshold, mode in [("64k", "Partitioned"), ("128k", "CollectLeft")]:
            spark.conf.set(KEY, threshold)
            assert join_modes(spark, sql) == [mode, "CollectLeft"]
            assert spark.sql(sql).first()[0] == 128 * 128


def test_filtered_cross_join_build_size(tmp_path):
    with (
        spark_connect_server(
            envs={"SAIL_OPTIMIZER__ENABLE_JOIN_REORDER": "false", "SAIL_EXECUTION__DEFAULT_PARALLELISM": "4"}
        ) as server,
        spark_session_factory(server.remote) as sessions,
    ):
        spark = sessions.create()
        for name in ["lhs", "rhs"]:
            path = tmp_path / f"{name}.parquet"
            pq.write_table(pa.table({"id": range(128), "v": ["x" * 32] * 128}), path)
            spark.read.parquet(str(path)).createOrReplaceTempView(name)
        # Both filters retain all rows. Each projected value appears 128 times.
        query = """
            WITH pairs AS (
                SELECT {columns} FROM lhs a CROSS JOIN rhs b
                WHERE length(a.v) > 1 AND length(b.v) > 1
            )
            SELECT {result} FROM range(0, 1000000, 1, 4) r JOIN pairs p ON r.id = p.id
        """
        for columns, result, width, expected in [
            ("a.id", "count(*)", 8, 128 * 128),
            # Include the string view, decoded bytes and two nullable columns.
            ("a.id, a.v", "sum(length(p.v))", 8 + 16 + 32 + 2, 128 * 128 * 32),
        ]:
            sql = query.format(columns=columns, result=result)
            bound = 128 * 128 * width
            for threshold, mode in [(65536, "Partitioned"), (bound - 1, "Partitioned"), (bound, "CollectLeft")]:
                spark.conf.set(KEY, str(threshold))
                assert join_modes(spark, sql) == [mode]
                assert spark.sql(sql).first()[0] == expected


def test_skewed_join_build_size(tmp_path):
    with (
        spark_connect_server(
            envs={"SAIL_OPTIMIZER__ENABLE_JOIN_REORDER": "false", "SAIL_EXECUTION__DEFAULT_PARALLELISM": "4"}
        ) as server,
        spark_session_factory(server.remote) as sessions,
    ):
        spark = sessions.create()
        # Even a range as wide as the row count can hide 127 copies of a key.
        for name, keys, stats in [
            ("skewed", [1] * 127 + [2], True),
            ("wide", [1] * 127 + [128], True),
            ("unknown_keys", [1] * 128, False),
            ("null_left", [None] * 127 + [1], True),
            ("null_right", [None] * 127 + [2], True),
        ]:
            path = tmp_path / f"{name}.parquet"
            data = pa.table({"id": range(128), "k": keys, "k2": [1] * 128})
            pq.write_table(data, path, write_statistics=stats)
            spark.read.parquet(str(path)).createOrReplaceTempView(name)
        query = """
            WITH pairs AS (SELECT a.id FROM {left} a JOIN {right} b ON {predicate})
            SELECT count(*) FROM range(0, 100000, 1, 4) r JOIN pairs p ON r.id = p.id
        """
        for left, right, predicate, rows, max_matches in [
            ("skewed", "unknown_keys", "a.k = b.k", 127 * 128, 127),
            ("unknown_keys", "wide", "a.k = b.k AND a.k2 = b.k2", 127 * 128, 127),
            ("wide", "wide", "a.k = b.k", 127 * 127 + 1, 127),
            # Disjoint non-null ranges still match on both null-safe keys.
            ("null_left", "null_right", "a.k <=> b.k AND a.k2 <=> b.k2", 127 * 127, 128),
        ]:
            sql = query.format(left=left, right=right, predicate=predicate)
            bound = max_matches * 128 * 8
            for threshold, mode in [(65536, "Partitioned"), (bound - 1, "Partitioned"), (bound, "CollectLeft")]:
                spark.conf.set(KEY, str(threshold))
                assert join_modes(spark, sql) == [mode, "CollectLeft"]
                assert spark.sql(sql).first()[0] == rows

        # Only grouping on the full join key proves one match per input row.
        grouped = """
            WITH totals AS (SELECT k, max(id) AS m FROM unknown_keys GROUP BY {keys}),
                 pairs AS (SELECT a.id + b.m AS id FROM unknown_keys a JOIN totals b ON a.k = b.k)
            SELECT count(*) FROM range(0, 100000, 1, 4) r JOIN pairs p ON r.id = p.id
        """
        spark.conf.set(KEY, "64k")
        for keys, mode, rows in [("k", "CollectLeft", 128), ("k, id", "Partitioned", 128 * 128)]:
            sql = grouped.format(keys=keys)
            assert join_modes(spark, sql) == [mode, "CollectLeft"]
            assert spark.sql(sql).first()[0] == rows


@pytest.mark.parametrize("limit", [True, False], ids=["topk", "repeated-alias"])
def test_repeated_payload_after_join(tmp_path, limit):
    # All 32 matches per key retain the same string payload. The input
    # itself fits the threshold, but the joined CTE does not.
    path = tmp_path / "duplicates.parquet"
    pq.write_table(pa.table({"k": [1] * 32, "id": range(32)}), path)
    with (
        spark_connect_server(
            envs={"SAIL_OPTIMIZER__ENABLE_JOIN_REORDER": "false", "SAIL_EXECUTION__DEFAULT_PARALLELISM": "4"}
        ) as server,
        spark_session_factory(server.remote) as sessions,
    ):
        spark = sessions.create()
        spark.read.parquet(str(path)).createOrReplaceTempView("duplicates")
        if limit:
            rows = [(1, i, "x" * 2048 if i < 8 else "y") for i in range(256)]
            source = "SELECT k, v FROM items ORDER BY i LIMIT 8"
            sums = "sum(length(v))"
            expected = (8 * 2048 * 32,)
        else:
            rows = [(1, i, "x" * 256) for i in range(32)]
            source = "SELECT k, v, v AS v2, v AS v3, v AS v4 FROM items WHERE length(v) > 0"
            sums = "sum(length(v)), sum(length(v2)), sum(length(v3)), sum(length(v4))"
            expected = (32 * 256 * 32,) * 4
        spark.createDataFrame(rows, "k long, i long, v string").createOrReplaceTempView("items")
        template = """
            WITH d AS ({source}),
                 expanded AS (SELECT d.*, b.id FROM d JOIN duplicates b ON d.k = b.k)
            SELECT {sums} FROM range(2000000) a JOIN expanded b ON a.id = b.id
        """
        query = template.format(source=source, sums=sums)
        for threshold, mode in [("256k", "Partitioned"), ("8m", "CollectLeft")]:
            spark.conf.set(KEY, threshold)
            assert join_modes(spark, query) == [mode, "CollectLeft"]
            assert tuple(spark.sql(query).first()) == expected


def test_filtered_window_join_payload(tmp_path):
    path = tmp_path / "duplicates.parquet"
    pq.write_table(pa.table({"k": [1] * 32, "id": range(32)}), path)
    with (
        spark_connect_server(
            envs={"SAIL_OPTIMIZER__ENABLE_JOIN_REORDER": "false", "SAIL_EXECUTION__DEFAULT_PARALLELISM": "4"}
        ) as server,
        spark_session_factory(server.remote) as sessions,
    ):
        spark = sessions.create()
        spark.read.parquet(str(path)).createOrReplaceTempView("duplicates")
        rows = [(1, i, "x" * 2048) for i in range(32)]
        spark.createDataFrame(rows, "k long, i long, v string").createOrReplaceTempView("items")
        # All strings survive the filter and each is repeated by 32 matching keys.
        query = """
            WITH totals AS (
                SELECT k, v, sum(i) OVER (
                    PARTITION BY k ORDER BY i ROWS BETWEEN UNBOUNDED PRECEDING AND {end}
                ) AS total
                FROM items WHERE length(v) > 0
            ), expanded AS (
                SELECT d.v, d.total, b.id FROM totals d JOIN duplicates b ON d.k = b.k
            )
            SELECT sum(length(b.v)), sum(b.total)
            FROM range(0, 2000000, 1, 4) a JOIN expanded b ON a.id = b.id
        """
        # Both bounded and unbounded windows must carry the pre-filter size.
        for end, total in [
            ("CURRENT ROW", sum(sum(range(i + 1)) for i in range(32))),
            ("UNBOUNDED FOLLOWING", 32 * sum(range(32))),
        ]:
            sql = query.format(end=end)
            for threshold, mode in [("1m", "Partitioned"), ("12m", "CollectLeft")]:
                spark.conf.set(KEY, threshold)
                assert join_modes(spark, sql) == [mode, "CollectLeft"]
                assert tuple(spark.sql(sql).first()) == (32 * 32 * 2048, 32 * total)


def test_parquet_join_payload(tmp_path):
    # The 32 x 32 matches repeat both sides' decoded strings. A single
    # 512-byte column fits in 768 KiB. Another 256 bytes plus views do not.
    tables = {
        "labels": pa.table({"id": range(32), "k": [1] * 32, "v": ["x" * 512] * 32}),
        "keys": pa.table({"k": [1] * 32}),
        "wide": pa.table({"k": [1] * 32, "w": ["y" * 256] * 32}),
    }
    with (
        spark_connect_server(
            envs={"SAIL_OPTIMIZER__ENABLE_JOIN_REORDER": "false", "SAIL_EXECUTION__DEFAULT_PARALLELISM": "4"}
        ) as server,
        spark_session_factory(server.remote) as sessions,
    ):
        spark = sessions.create()
        for name, table in tables.items():
            path = tmp_path / f"{name}.parquet"
            pq.write_table(table, path)
            spark.read.parquet(str(path)).createOrReplaceTempView(name)
        query = """
            WITH pairs AS (SELECT a.id, {columns} FROM labels a JOIN {other} b ON a.k = b.k)
            SELECT {sums} FROM range(0, 1000000, 1, 4) r JOIN pairs p ON r.id = p.id
        """
        for other, columns, sizes in [
            ("keys", "a.v", [512]),
            ("keys", "a.v, a.v AS w", [512, 512]),
            ("wide", "a.v, b.w", [512, 256]),
        ]:
            sums = "sum(length(v))" if len(sizes) == 1 else "sum(length(v)), sum(length(w))"
            sql = query.format(columns=columns, other=other, sums=sums)
            for threshold, fits in [("96k", False), ("768k", len(sizes) == 1), ("2m", True)]:
                spark.conf.set(KEY, threshold)
                assert join_modes(spark, sql)[0] == ("CollectLeft" if fits else "Partitioned")
                assert tuple(spark.sql(sql).first()) == tuple(size * 1024 for size in sizes)


@pytest.mark.parametrize("write_statistics", [True, False])
def test_parquet_dimension_payload(tmp_path, remote, write_statistics):
    # A dictionary can encode many copies of a long value in a tiny file.
    # The label fits even before filtering, but the entire payload does not.
    for i in range(2):
        data = pa.table({"padding": ["x" * 4096] * 16, "k": range(i * 16, i * 16 + 16), "label": ["small"] * 16})
        pq.write_table(data, tmp_path / f"{i}.parquet", row_group_size=8, write_statistics=write_statistics)
    with spark_session_factory(remote) as sessions:
        spark = sessions.create()
        spark.read.parquet(str(tmp_path)).createOrReplaceTempView("dimension")
        query = """
            SELECT sum(length(d.{column}))
            FROM range(0, 1000000, 1, 4) a
            JOIN (SELECT k, label, padding FROM dimension WHERE length(padding) > 0) d
            ON a.id = d.k
        """
        narrow = query.format(column="label")
        wide = query.format(column="padding")
        spark.conf.set(KEY, "96k")
        assert join_modes(spark, narrow) == ["CollectLeft"]
        assert join_modes(spark, wide) == ["Partitioned"]
        assert spark.sql(narrow).first()[0] == 32 * 5
        assert spark.sql(wide).first()[0] == 32 * 4096
        # A semi/anti join estimates output bytes even when the retained
        # scan has only Parquet payload sizes. All 32 strings could pass.
        subset = """
            SELECT sum(length(d.{column})) FROM range(0, 1000000, 1, 4) a
            JOIN (
                SELECT k, label, padding FROM dimension
                LEFT {kind} JOIN range(0, 200000, 2, 4) m ON k = m.id
            ) d ON a.id = d.k
        """
        for kind in ["SEMI", "ANTI"]:
            for column, mode, length in [("label", "CollectLeft", 5), ("padding", "Partitioned", 4096)]:
                sql = subset.format(column=column, kind=kind)
                assert join_modes(spark, sql)[0] == mode
                assert spark.sql(sql).first()[0] == 16 * length

        # A single copy fits now, but two retained aliases must be charged twice.
        spark.conf.set(KEY, "192k")
        assert join_modes(spark, wide) == ["CollectLeft"]
        repeated = """
            SELECT sum(length(d.x)), sum(length(d.y)) FROM range(0, 1000000, 1, 4) a
            JOIN (SELECT k, padding AS x, padding AS y FROM dimension WHERE length(label) > 0) d
            ON a.id = d.k
        """
        assert join_modes(spark, repeated) == ["Partitioned"]
        assert tuple(spark.sql(repeated).first()) == (32 * 4096, 32 * 4096)
        for value in ["-1", "0", "64"]:
            spark.conf.set(KEY, value)
            assert join_modes(spark, narrow) == ["Partitioned"]
