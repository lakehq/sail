# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608

import re

import pyarrow as pa
import pytest
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import IdentityTransform
from pyiceberg.types import DoubleType, IntegerType, LongType, NestedField, StringType

from pysail.testing.spark.utils.sql import escape_sql_string_literal
from pysail.tests._dev.spark.iceberg.test_iceberg_data_skipping import unavailable_iceberg_files
from pysail.tests._dev.spark.iceberg.utils import create_sql_catalog

_PARQUET_FILE_RE = re.compile(r"[^\s\[\],]+\.parquet")


def _scanned_parquet_count(frame) -> int:
    plan = frame._explain_string()  # noqa: SLF001
    return len(_PARQUET_FILE_RE.findall(plan))


def _has_filter_exec(frame) -> bool:
    return "FilterExec:" in frame._explain_string()  # noqa: SLF001


def _has_aggregate_exec(frame) -> bool:
    return "AggregateExec:" in frame._explain_string()  # noqa: SLF001


def _has_join_exec(frame) -> bool:
    plan = frame._explain_string()  # noqa: SLF001
    return "HashJoinExec:" in plan or "NestedLoopJoinExec:" in plan or "SortMergeJoinExec:" in plan


@pytest.mark.parametrize("lazy", [False, True])
def test_pruning_neq_is_null_is_not_null(spark, tmp_path, lazy):
    catalog = create_sql_catalog(tmp_path)
    identifier = "default.pruning_neq_null"
    table = catalog.create_table(
        identifier,
        schema=Schema(
            NestedField(1, "id", LongType()),
            NestedField(2, "k", IntegerType()),
            NestedField(3, "f", DoubleType()),
        ),
    )
    try:
        # File 0: constant k=10, f=1.0
        table.append(
            pa.table(
                {
                    "id": pa.array([1, 2], pa.int64()),
                    "k": pa.array([10, 10], pa.int32()),
                    "f": pa.array([1.0, 1.0], pa.float64()),
                }
            )
        )
        # File 1: mixed k=10,20, f=1.0,2.0
        table.append(
            pa.table(
                {
                    "id": pa.array([3, 4], pa.int64()),
                    "k": pa.array([10, 20], pa.int32()),
                    "f": pa.array([1.0, 2.0], pa.float64()),
                }
            )
        )
        # File 2: all-NULL k and f (double column without nan_value_counts)
        table.append(
            pa.table(
                {
                    "id": pa.array([5, 6], pa.int64()),
                    "k": pa.array([None, None], pa.int32()),
                    "f": pa.array([None, None], pa.float64()),
                }
            )
        )
        # File 3: constant k=30, f=3.0
        table.append(
            pa.table(
                {
                    "id": pa.array([7, 8], pa.int64()),
                    "k": pa.array([30, 30], pa.int32()),
                    "f": pa.array([3.0, 3.0], pa.float64()),
                }
            )
        )

        files = [task.file for task in table.scan().plan_files()]
        by_min_id = {int.from_bytes(f.lower_bounds[1], "little", signed=True): f.file_path for f in files}
        file_const10 = by_min_id[1]
        file_mixed = by_min_id[3]
        file_null = by_min_id[5]
        file_const30 = by_min_id[7]

        def read():
            return spark.read.format("iceberg").option("metadataAsDataRead", lazy).load(table.location())

        # k != 10: skips all-10 file and all-NULL file; keeps residual FilterExec for mixed file.
        with unavailable_iceberg_files([file_const10, file_null]):
            q = read().filter("k != 10").select("id").orderBy("id")
            if not lazy:
                assert _scanned_parquet_count(q) == 2
                assert _has_filter_exec(q)
            assert [r.id for r in q.collect()] == [4, 7, 8]

        # k != 20: skips all-NULL file; keeps const10, mixed, const30 with residual FilterExec.
        with unavailable_iceberg_files([file_null]):
            q = read().filter("k != 20").select("id").orderBy("id")
            if not lazy:
                assert _scanned_parquet_count(q) == 3
                assert _has_filter_exec(q)
            assert [r.id for r in q.collect()] == [1, 2, 3, 7, 8]

        # k IS NULL: skips all 3 non-null files; all rows in file_null match so no FilterExec in eager mode.
        with unavailable_iceberg_files([file_const10, file_mixed, file_const30]):
            q = read().filter("k IS NULL").select("id").orderBy("id")
            if not lazy:
                assert _scanned_parquet_count(q) == 1
                assert not _has_filter_exec(q)
            assert [r.id for r in q.collect()] == [5, 6]

        # k IS NOT NULL: skips all-NULL file; all rows in remaining files match.
        with unavailable_iceberg_files([file_null]):
            q = read().filter("k IS NOT NULL").select("id").orderBy("id")
            if not lazy:
                assert _scanned_parquet_count(q) == 3
                assert not _has_filter_exec(q)
            assert [r.id for r in q.collect()] == [1, 2, 3, 4, 7, 8]

        # Double column without nan_value_counts: all-NULL file still prunes for IS NOT NULL, IS NULL, and !=.
        with unavailable_iceberg_files([file_null]):
            q = read().filter("f IS NOT NULL").select("id").orderBy("id")
            if not lazy:
                assert _scanned_parquet_count(q) == 3
            assert [r.id for r in q.collect()] == [1, 2, 3, 4, 7, 8]

        with unavailable_iceberg_files([file_const10, file_mixed, file_const30]):
            q = read().filter("f IS NULL").select("id").orderBy("id")
            if not lazy:
                assert _scanned_parquet_count(q) == 1
            assert [r.id for r in q.collect()] == [5, 6]

        with unavailable_iceberg_files([file_null]):
            q = read().filter("f != CAST(1.0 AS DOUBLE)").select("id").orderBy("id")
            if not lazy:
                assert _scanned_parquet_count(q) == 3
                assert _has_filter_exec(q)
            assert [r.id for r in q.collect()] == [4, 7, 8]
    finally:
        catalog.drop_table(identifier)


@pytest.mark.parametrize("lazy", [False, True])
def test_pruning_like_simple_prefix_and_complex_patterns(spark, tmp_path, lazy):
    catalog = create_sql_catalog(tmp_path)
    identifier = "default.pruning_like"
    table = catalog.create_table(
        identifier,
        schema=Schema(
            NestedField(1, "id", LongType()),
            NestedField(2, "s", StringType()),
        ),
    )
    try:
        table.append(pa.table({"id": pa.array([1, 2], pa.int64()), "s": pa.array(["aaa", "aab"], pa.string())}))
        table.append(
            pa.table(
                {
                    "id": pa.array([3, 4, 5, 6], pa.int64()),
                    "s": pa.array(["bba", "bbz", "bb_z", "bb%z"], pa.string()),
                }
            )
        )
        table.append(pa.table({"id": pa.array([7, 8], pa.int64()), "s": pa.array(["cca", "ccb"], pa.string())}))
        table.append(pa.table({"id": pa.array([9, 10], pa.int64()), "s": pa.array([None, None], pa.string())}))

        files = [task.file for task in table.scan().plan_files()]
        by_min_id = {int.from_bytes(f.lower_bounds[1], "little", signed=True): f.file_path for f in files}
        file_a = by_min_id[1]
        file_b = by_min_id[3]
        file_c = by_min_id[7]
        file_null = by_min_id[9]

        def read():
            return spark.read.format("iceberg").option("metadataAsDataRead", lazy).load(table.location())

        cases = [
            # Simple prefix LIKE: prunes A, C, NULL; all rows in B match so eager mode drops FilterExec.
            ("s LIKE 'bb%'", [file_a, file_c, file_null], 1, False, ["bb%z", "bb_z", "bba", "bbz"]),
            # Complex LIKE with prefix + suffix wildcard: prunes A, C, NULL; MUST preserve residual FilterExec.
            ("s LIKE 'bb%z'", [file_a, file_c, file_null], 1, True, ["bb%z", "bb_z", "bbz"]),
            # Complex LIKE with single-char wildcard: prunes A, C, NULL; preserves residual FilterExec.
            ("s LIKE 'bb_z'", [file_a, file_c, file_null], 1, True, ["bb%z", "bb_z"]),
            # Prefix + trailing underscore: prunes A, C, NULL; preserves residual FilterExec.
            ("s LIKE 'bb_'", [file_a, file_c, file_null], 1, True, ["bba", "bbz"]),
            # Escaped wildcard in prefix: prunes A, C, NULL; preserves residual FilterExec.
            (r"s LIKE 'bb\%z'", [file_a, file_c, file_null], 1, True, ["bb%z"]),
            (r"s LIKE 'bb\_z'", [file_a, file_c, file_null], 1, True, ["bb_z"]),
            # Leading wildcard LIKE: prunes all-NULL file; preserves residual FilterExec.
            ("s LIKE '%z'", [file_null], 3, True, ["bb%z", "bb_z", "bbz"]),
            ("s LIKE '_ba'", [file_null], 3, True, ["bba"]),
            # Match-all LIKE '%': prunes all-NULL file.
            ("s LIKE '%'", [file_null], 3, False, ["aaa", "aab", "bb%z", "bb_z", "bba", "bbz", "cca", "ccb"]),
            # Negated simple prefix NOT LIKE 'bb%': prunes B (all start with 'bb') and NULL.
            ("s NOT LIKE 'bb%'", [file_b, file_null], 2, False, ["aaa", "aab", "cca", "ccb"]),
            # Negated complex LIKE: prunes NULL only; MUST keep B (contains 'bba') and preserve FilterExec.
            ("s NOT LIKE 'bb%z'", [file_null], 3, True, ["aaa", "aab", "bba", "cca", "ccb"]),
            # Case-insensitive ILIKE: prunes all-NULL file; preserves residual FilterExec.
            ("s ILIKE 'BB%'", [file_null], 3, True, ["bb%z", "bb_z", "bba", "bbz"]),
        ]

        for predicate, excluded, expected_files, expect_filter, expected_values in cases:
            with unavailable_iceberg_files(excluded):
                q = read().filter(predicate).select("s").orderBy("s")
                if not lazy:
                    assert _scanned_parquet_count(q) == expected_files, predicate
                    assert _has_filter_exec(q) == expect_filter, predicate
                assert [r.s for r in q.collect()] == expected_values, predicate

        # Negated match-all NOT LIKE '%': prunes every file (including all-NULL).
        with unavailable_iceberg_files([file_a, file_b, file_c, file_null]):
            q = read().filter("s NOT LIKE '%'").select("s")
            if not lazy:
                assert _scanned_parquet_count(q) == 0
            assert q.collect() == []
    finally:
        catalog.drop_table(identifier)


@pytest.mark.parametrize("lazy", [False, True])
def test_pruning_compound_partition_and_metrics_predicate(spark, tmp_path, lazy):
    catalog = create_sql_catalog(tmp_path)
    identifier = "default.pruning_compound"
    table = catalog.create_table(
        identifier,
        schema=Schema(
            NestedField(1, "p", IntegerType()),
            NestedField(2, "v", IntegerType()),
        ),
        partition_spec=PartitionSpec(PartitionField(1, 1000, IdentityTransform(), "p")),
    )
    try:
        for p_val, v_vals in [(1, [10, 11]), (2, [20, 21]), (3, [30, 31])]:
            table.append(
                pa.table(
                    {
                        "p": pa.array([p_val, p_val], pa.int32()),
                        "v": pa.array(v_vals, pa.int32()),
                    }
                )
            )
        files = [task.file for task in table.scan().plan_files()]
        by_p = {f.partition[0]: f.file_path for f in files}

        def read():
            return spark.read.format("iceberg").option("metadataAsDataRead", lazy).load(table.location())

        with unavailable_iceberg_files([by_p[3]]):
            q = read().filter("p = 1 OR v = 20").orderBy("p", "v")
            if not lazy:
                assert _scanned_parquet_count(q) == 2
            assert [(r.p, r.v) for r in q.collect()] == [(1, 10), (1, 11), (2, 20)]

        with unavailable_iceberg_files([by_p[1]]):
            q = read().filter("NOT (p = 1 AND v <= 11)").orderBy("p", "v")
            if not lazy:
                assert _scanned_parquet_count(q) == 2
            assert [(r.p, r.v) for r in q.collect()] == [(2, 20), (2, 21), (3, 30), (3, 31)]
    finally:
        catalog.drop_table(identifier)


def test_pruning_manifest_level_complex_like_and_widened_cast(spark, tmp_path):
    catalog = create_sql_catalog(tmp_path)
    identifier = "default.pruning_manifest_like_cast"
    table = catalog.create_table(
        identifier,
        schema=Schema(
            NestedField(1, "i", IntegerType()),
            NestedField(2, "p", StringType()),
        ),
        partition_spec=PartitionSpec(PartitionField(2, 1000, IdentityTransform(), "p")),
        properties={"commit.manifest-merge.enabled": "false"},
    )
    try:
        table.append(pa.table({"i": pa.array([1, 2], pa.int32()), "p": pa.array(["aaa", "aaa"], pa.string())}))
        table.append(pa.table({"i": pa.array([10, 11], pa.int32()), "p": pa.array(["bbz", "bbz"], pa.string())}))
        table.append(pa.table({"i": pa.array([20, 21], pa.int32()), "p": pa.array(["bba", "bba"], pa.string())}))
        table.append(pa.table({"i": pa.array([None], pa.int32()), "p": pa.array([None], pa.string())}))

        manifests = table.current_snapshot().manifests(table.io)
        manifest_by_p = {}
        for m in manifests:
            entry = m.fetch_manifest_entry(table.io)[0]
            manifest_by_p[entry.data_file.partition[0]] = m.manifest_path

        def read():
            return spark.read.format("iceberg").load(table.location())

        # Complex prefix LIKE on identity partition prunes non-matching manifests ('aaa', NULL)
        # while keeping 'bba' and 'bbz' manifests and preserving residual FilterExec!
        with unavailable_iceberg_files([manifest_by_p["aaa"], manifest_by_p[None]]):
            q = read().filter("p LIKE 'bb%z'").select("i", "p").orderBy("i")
            assert _scanned_parquet_count(q) == 2
            assert _has_filter_exec(q)
            assert [(r.i, r.p) for r in q.collect()] == [(10, "bbz"), (11, "bbz")]

        # Widened CAST(i AS BIGINT) prunes out-of-range files and matches exact in-range file.
        files = [task.file for task in table.scan().plan_files()]
        file_by_p = {f.partition[0]: f.file_path for f in files}
        with unavailable_iceberg_files([file_by_p["aaa"], file_by_p["bba"], file_by_p[None]]):
            q = read().filter("CAST(i AS BIGINT) = 10").select("i").orderBy("i")
            assert _scanned_parquet_count(q) == 1
            assert [r.i for r in q.collect()] == [10]

        with unavailable_iceberg_files(list(file_by_p.values())):
            q = read().filter("CAST(i AS BIGINT) > 3000000000").select("i")
            assert _scanned_parquet_count(q) == 0
            assert q.collect() == []
    finally:
        catalog.drop_table(identifier)


def test_identifier_fields_rely_gates_distinct_and_join_inference(spark, tmp_path):
    table = "rely_inference_tbl"
    try:
        spark.sql(f"CREATE TABLE {table} (id INT NOT NULL, val STRING) USING iceberg LOCATION '{tmp_path.as_uri()}'")
        spark.sql(f"ALTER TABLE {table} SET IDENTIFIER FIELDS id")
        # Iceberg does not enforce identifier uniqueness on write; duplicate rows make
        # the difference between inference off (deduplicated) and on (relied upon) clear.
        spark.sql(f"INSERT INTO {table} VALUES (1, 'a'), (1, 'a'), (2, 'b')")

        # 1. Default (identifier-fields.rely unset -> false): inference MUST be disabled.
        q_distinct_id = spark.sql(f"SELECT DISTINCT id FROM {table} ORDER BY id")
        q_distinct_all = spark.sql(f"SELECT DISTINCT id, val FROM {table} ORDER BY id")
        q_left_join = spark.sql(f"SELECT a.id FROM {table} a LEFT JOIN {table} b ON a.id = b.id")
        assert _has_aggregate_exec(q_distinct_id)
        assert _has_aggregate_exec(q_distinct_all)
        assert _has_join_exec(q_left_join)
        assert [r.id for r in q_distinct_id.collect()] == [1, 2]
        assert [(r.id, r.val) for r in q_distinct_all.collect()] == [(1, "a"), (2, "b")]

        # 2. Enable via table property 'identifier-fields.rely' = 'true'.
        spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('identifier-fields.rely' = 'true')")
        q_distinct_id = spark.sql(f"SELECT DISTINCT id FROM {table}")
        q_distinct_all = spark.sql(f"SELECT DISTINCT id, val FROM {table}")
        q_distinct_rev = spark.sql(f"SELECT DISTINCT val, id FROM {table}")
        q_distinct_val = spark.sql(f"SELECT DISTINCT val FROM {table}")
        q_left_join = spark.sql(f"SELECT a.id FROM {table} a LEFT JOIN {table} b ON a.id = b.id")
        q_inner_join = spark.sql(f"SELECT a.id FROM {table} a INNER JOIN {table} b ON a.id = b.id")

        assert not _has_aggregate_exec(q_distinct_id)
        assert not _has_aggregate_exec(q_distinct_all)
        assert not _has_aggregate_exec(q_distinct_rev)
        assert _has_aggregate_exec(q_distinct_val)
        assert not _has_join_exec(q_left_join)
        assert "join_type=LeftSemi" in q_inner_join._explain_string()  # noqa: SLF001

        # Path-based read also honors table property 'identifier-fields.rely'.
        path_distinct = spark.read.format("iceberg").load(tmp_path.as_uri()).select("id", "val").distinct()
        assert not _has_aggregate_exec(path_distinct)

        # 3. Session config overrides table property (false and invalid lenient bool disable inference).
        for session_val in ["false", "notabool"]:
            spark.conf.set("spark.sql.iceberg.identifier-fields-rely", session_val)
            assert _has_aggregate_exec(spark.sql(f"SELECT DISTINCT id FROM {table}"))
            assert _has_aggregate_exec(spark.sql(f"SELECT DISTINCT id, val FROM {table}"))
            assert _has_join_exec(spark.sql(f"SELECT a.id FROM {table} a LEFT JOIN {table} b ON a.id = b.id"))

        # 4. Unset table property; session config (kebab-case and camelCase) enables inference.
        spark.conf.unset("spark.sql.iceberg.identifier-fields-rely")
        spark.sql(f"ALTER TABLE {table} UNSET TBLPROPERTIES ('identifier-fields.rely')")
        assert _has_aggregate_exec(spark.sql(f"SELECT DISTINCT id FROM {table}"))

        spark.conf.set("spark.sql.iceberg.identifier-fields-rely", "true")
        assert not _has_aggregate_exec(spark.sql(f"SELECT DISTINCT id, val FROM {table}"))
        assert not _has_join_exec(spark.sql(f"SELECT a.id FROM {table} a LEFT JOIN {table} b ON a.id = b.id"))
        spark.conf.unset("spark.sql.iceberg.identifier-fields-rely")

        spark.conf.set("spark.sql.iceberg.identifierFieldsRely", "true")
        assert not _has_aggregate_exec(spark.sql(f"SELECT DISTINCT id, val FROM {table}"))
    finally:
        for key in ["spark.sql.iceberg.identifier-fields-rely", "spark.sql.iceberg.identifierFieldsRely"]:
            try:  # noqa: SIM105
                spark.conf.unset(key)
            except Exception:  # noqa: BLE001, S110
                pass
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_identifier_fields_rely_grouping_after_join(spark, tmp_path):
    table = "rely_grouping_tbl"
    location = escape_sql_string_literal(str(tmp_path))
    try:
        spark.sql(
            f"CREATE TABLE {table} (id INT NOT NULL) USING iceberg LOCATION '{location}' "
            "TBLPROPERTIES ('identifier-fields.rely' = 'true')"
        )
        spark.sql(f"ALTER TABLE {table} SET IDENTIFIER FIELDS id")
        spark.sql(f"INSERT INTO {table} VALUES (1), (2)")
        # Each identifier occurs once in the scan and twice in the grouped result.
        grouped = f"SELECT t.id, b.c, count(*) AS n FROM {table} t CROSS JOIN VALUES (1), (2) b(c) GROUP BY t.id, b.c"
        assert spark.sql(f"SELECT DISTINCT id FROM ({grouped}) ORDER BY id").collect() == [(1,), (2,)]
        assert spark.sql(f"SELECT DISTINCT id, n FROM ({grouped}) ORDER BY id").collect() == [(1, 1), (2, 1)]
        # The outer grouping must retain c even when only id is projected by the join.
        regrouped = f"SELECT id, c FROM ({grouped}) GROUP BY id, c"
        for right in [grouped, regrouped]:
            joined = spark.sql(f"SELECT a.id FROM {table} a LEFT JOIN ({right}) g ON a.id = g.id ORDER BY a.id")
            assert joined.collect() == [(1,), (1,), (2,), (2,)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_identifier_fields_rely_composite_renamed_nested_and_time_travel(spark, tmp_path):
    table = "rely_edge_cases_tbl"
    try:
        spark.sql(
            f"CREATE TABLE {table} ("
            "id INT NOT NULL, "
            "sub_id INT NOT NULL, "
            "val STRING, "
            "nested STRUCT<key: INT NOT NULL> NOT NULL"
            f") USING iceberg LOCATION '{tmp_path.as_uri()}' "
            "TBLPROPERTIES ('identifier-fields.rely' = 'true')"
        )
        spark.sql(f"INSERT INTO {table} VALUES (1, 10, 'a', named_struct('key', 100))")
        first_snapshot = spark.sql(f"SELECT snapshot_id FROM {table}.snapshots").collect()[0].snapshot_id

        # No identifier fields yet -> inference stays disabled even when rely=true.
        assert _has_aggregate_exec(spark.sql(f"SELECT DISTINCT id, sub_id FROM {table}"))

        # Composite top-level identifier fields (id, sub_id).
        spark.sql(f"ALTER TABLE {table} SET IDENTIFIER FIELDS id, sub_id")
        spark.sql(f"INSERT INTO {table} VALUES (2, 20, 'b', named_struct('key', 200))")
        assert not _has_aggregate_exec(spark.sql(f"SELECT DISTINCT id, sub_id FROM {table}"))
        assert not _has_aggregate_exec(spark.sql(f"SELECT DISTINCT id, sub_id, val FROM {table}"))
        # Partial key must NOT eliminate DISTINCT.
        assert _has_aggregate_exec(spark.sql(f"SELECT DISTINCT id FROM {table}"))

        # Renamed identifier column continues to resolve by field ID.
        spark.sql(f"ALTER TABLE {table} RENAME COLUMN id TO user_id")
        assert not _has_aggregate_exec(spark.sql(f"SELECT DISTINCT user_id, sub_id, val FROM {table}"))

        # Time travel to snapshot before identifier fields were set keeps inference disabled.
        hist = (
            spark.read.format("iceberg")
            .option("snapshot-id", str(first_snapshot))
            .load(tmp_path.as_uri())
            .select("id", "sub_id")
            .distinct()
        )
        assert _has_aggregate_exec(hist)

        # Nested or mixed composite (user_id, nested.key) must NOT expose partial top-level PK.
        spark.sql(f"ALTER TABLE {table} SET IDENTIFIER FIELDS user_id, nested.key")
        assert _has_aggregate_exec(spark.sql(f"SELECT DISTINCT user_id FROM {table}"))
        assert _has_aggregate_exec(spark.sql(f"SELECT DISTINCT user_id, nested FROM {table}"))

        spark.sql(f"ALTER TABLE {table} SET IDENTIFIER FIELDS nested.key")
        assert _has_aggregate_exec(spark.sql(f"SELECT DISTINCT nested FROM {table}"))
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_identifier_fields_rely_does_not_persist_in_snapshot_views(spark, tmp_path):
    table = "rely_snapshot_tbl"
    setting = "spark.sql.iceberg.identifier-fields-rely"
    location = escape_sql_string_literal(str(tmp_path))
    try:
        spark.sql(f"CREATE TABLE {table} (id INT NOT NULL) USING iceberg LOCATION '{location}'")
        spark.sql(f"ALTER TABLE {table} SET IDENTIFIER FIELDS id")
        spark.sql(f"INSERT INTO {table} VALUES (1), (1)")
        first = spark.sql(f"SELECT snapshot_id FROM {table}.snapshots").first().snapshot_id

        spark.conf.set(setting, "true")
        historical = spark.read.format("iceberg").option("versionAsOf", first).load(str(tmp_path))
        historical.createOrReplaceTempView("rely_historical")
        spark.read.format("iceberg").load(str(tmp_path)).createOrReplaceTempView("rely_live")
        assert not _has_aggregate_exec(spark.sql("SELECT DISTINCT id FROM rely_live"))

        spark.sql(f"INSERT INTO {table} VALUES (2)")
        spark.sql(f"INSERT INTO {table} VALUES (2)")
        appends = spark.read.format("iceberg").option("start-snapshot-id", first).load(str(tmp_path))
        assert appends.collect() == [(2,), (2,)]
        assert appends.distinct().collect() == [(2,)]

        spark.conf.set(setting, "false")
        assert spark.sql("SELECT DISTINCT id FROM rely_historical").collect() == [(1,)]
        assert spark.sql("SELECT DISTINCT id FROM rely_live ORDER BY id").collect() == [(1,), (2,)]
    finally:
        spark.conf.unset(setting)
        spark.catalog.dropTempView("rely_historical")
        spark.catalog.dropTempView("rely_live")
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_identifier_fields_rely_preserves_float_distinct_normalization(spark, tmp_path):
    table = "rely_float_distinct_tbl"
    location = escape_sql_string_literal(str(tmp_path))
    try:
        spark.sql(
            f"CREATE TABLE {table} ("
            "id INT NOT NULL, "
            "val STRING, "
            "f DOUBLE, "
            "nested STRUCT<f: DOUBLE>"
            f") USING iceberg LOCATION '{location}' "
            "TBLPROPERTIES ('identifier-fields.rely' = 'true')"
        )
        spark.sql(f"ALTER TABLE {table} SET IDENTIFIER FIELDS id")
        spark.sql(
            f"INSERT INTO {table} VALUES (1, 'a', CAST('-0.0' AS DOUBLE), named_struct('f', CAST('-0.0' AS DOUBLE)))"
        )

        # Non-float projection still eliminates DISTINCT.
        assert not _has_aggregate_exec(spark.sql(f"SELECT DISTINCT id, val FROM {table}"))

        # Top-level and nested float outputs retain DISTINCT so -0.0 normalizes to 0.0.
        q_float = spark.sql(f"SELECT id, CAST(f AS STRING) AS fs FROM (SELECT DISTINCT id, f FROM {table})")
        assert _has_aggregate_exec(q_float)
        assert [(r.id, r.fs) for r in q_float.collect()] == [(1, "0.0")]

        q_nested = spark.sql(
            f"SELECT id, CAST(nested.f AS STRING) AS fs FROM (SELECT DISTINCT id, nested FROM {table})"
        )
        assert _has_aggregate_exec(q_nested)
        assert [(r.id, r.fs) for r in q_nested.collect()] == [(1, "0.0")]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")
