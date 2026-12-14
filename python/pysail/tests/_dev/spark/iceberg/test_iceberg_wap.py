# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608
from contextlib import contextmanager

import pytest
from pyspark.sql import functions as F  # noqa: N812

from pysail.testing._dev.spark.steps.iceberg import _find_latest_metadata


@contextmanager
def _wap_conf(spark, *, branch: str | None = None, wap_id: str | None = None):
    try:
        if branch is not None:
            spark.conf.set("spark.wap.branch", branch)
        else:
            spark.conf.unset("spark.wap.branch")
        if wap_id is not None:
            spark.conf.set("spark.wap.id", wap_id)
        else:
            spark.conf.unset("spark.wap.id")
        yield
    finally:
        spark.conf.unset("spark.wap.branch")
        spark.conf.unset("spark.wap.id")


def _rows(spark, query: str):
    return sorted(tuple(r) for r in spark.sql(query).collect())


# =============================================================================
# 1. Branch & Tag Identifier Reads / Writes (Issue #3180, TestSelect,
#    TestUnpartitionedWritesToBranch, TestPartitionedWritesToBranch)
# =============================================================================


def test_unpartitioned_writes_to_branch(spark, tmp_path):
    table = "wap_unpart_branch"
    try:
        spark.sql(f"CREATE TABLE {table} (id BIGINT, v INT) USING iceberg LOCATION '{tmp_path.as_uri()}'")
        spark.sql(f"INSERT INTO {table} VALUES (1, 10), (2, 20), (3, 30)")
        spark.sql(f"ALTER TABLE {table} CREATE BRANCH audit")

        # SQL INSERT INTO branch
        spark.sql(f"INSERT INTO {table}.branch_audit VALUES (4, 40)")
        assert _rows(spark, f"SELECT id, v FROM {table}") == [(1, 10), (2, 20), (3, 30)]
        assert _rows(spark, f"SELECT id, v FROM {table} VERSION AS OF 'audit'") == [
            (1, 10),
            (2, 20),
            (3, 30),
            (4, 40),
        ]
        assert _rows(spark, f"SELECT id, v FROM {table}.branch_audit") == [
            (1, 10),
            (2, 20),
            (3, 30),
            (4, 40),
        ]

        # DataFrame V2 append to branch
        df = spark.createDataFrame([(5, 50)], ["id", "v"])
        df.writeTo(f"{table}.branch_audit").append()
        assert _rows(spark, f"SELECT id, v FROM {table}") == [(1, 10), (2, 20), (3, 30)]
        assert _rows(spark, f"SELECT id, v FROM {table}.branch_audit") == [
            (1, 10),
            (2, 20),
            (3, 30),
            (4, 40),
            (5, 50),
        ]

        # SQL INSERT OVERWRITE on branch leaves main untouched
        spark.sql(f"INSERT OVERWRITE {table}.branch_audit VALUES (10, 100)")
        assert _rows(spark, f"SELECT id, v FROM {table}") == [(1, 10), (2, 20), (3, 30)]
        assert _rows(spark, f"SELECT id, v FROM {table}.branch_audit") == [(10, 100)]

        # Fast-forward publishes branch to main
        spark.sql(f"CALL system.fast_forward('{table}', 'main', 'audit')").collect()
        assert _rows(spark, f"SELECT id, v FROM {table}") == [(10, 100)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_partitioned_writes_to_branch(spark, tmp_path):
    table = "wap_part_branch"
    try:
        spark.sql(
            f"CREATE TABLE {table} (id BIGINT, data STRING) USING iceberg "
            f"PARTITIONED BY (data) LOCATION '{tmp_path.as_uri()}'"
        )
        spark.sql(f"INSERT INTO {table} VALUES (1, 'a'), (2, 'b')")
        spark.sql(f"ALTER TABLE {table} CREATE BRANCH test")

        # Append to branch
        spark.sql(f"INSERT INTO {table}.branch_test VALUES (3, 'c')")
        assert _rows(spark, f"SELECT id, data FROM {table}") == [(1, "a"), (2, "b")]
        assert _rows(spark, f"SELECT id, data FROM {table}.branch_test") == [(1, "a"), (2, "b"), (3, "c")]

        # Dynamic partition overwrite via DataFrame V2 overwritePartitions
        df = spark.createDataFrame([(20, "b"), (40, "d")], ["id", "data"])
        df.writeTo(f"{table}.branch_test").overwritePartitions()
        assert _rows(spark, f"SELECT id, data FROM {table}") == [(1, "a"), (2, "b")]
        assert _rows(spark, f"SELECT id, data FROM {table}.branch_test") == [
            (1, "a"),
            (3, "c"),
            (20, "b"),
            (40, "d"),
        ]

        # Conditional overwrite via DataFrame V2 overwrite(cond)
        df2 = spark.createDataFrame([(30, "c")], ["id", "data"])
        df2.writeTo(f"{table}.branch_test").overwrite(F.col("data") == "c")
        assert _rows(spark, f"SELECT id, data FROM {table}") == [(1, "a"), (2, "b")]
        assert _rows(spark, f"SELECT id, data FROM {table}.branch_test") == [
            (1, "a"),
            (20, "b"),
            (30, "c"),
            (40, "d"),
        ]

        # SQL dynamic INSERT OVERWRITE on branch
        spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
        try:
            spark.sql(f"INSERT OVERWRITE {table}.branch_test VALUES (100, 'a')")
        finally:
            spark.conf.unset("spark.sql.sources.partitionOverwriteMode")
        assert _rows(spark, f"SELECT id, data FROM {table}") == [(1, "a"), (2, "b")]
        assert _rows(spark, f"SELECT id, data FROM {table}.branch_test") == [
            (20, "b"),
            (30, "c"),
            (40, "d"),
            (100, "a"),
        ]

        # SQL INSERT INTO ... REPLACE WHERE on branch
        spark.sql(f"INSERT INTO {table}.branch_test REPLACE WHERE data = 'd' VALUES (400, 'd')")
        assert _rows(spark, f"SELECT id, data FROM {table}") == [(1, "a"), (2, "b")]
        assert _rows(spark, f"SELECT id, data FROM {table}.branch_test") == [
            (20, "b"),
            (30, "c"),
            (100, "a"),
            (400, "d"),
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_branch_write_preserves_branch_retention(spark, tmp_path):
    table = "wap_branch_retention"
    try:
        spark.sql(f"CREATE TABLE {table} (id BIGINT) USING iceberg LOCATION '{tmp_path.as_uri()}'")
        spark.sql(f"INSERT INTO {table} VALUES (1)")
        spark.sql(f"ALTER TABLE {table} CREATE BRANCH audit RETAIN 7 DAYS WITH SNAPSHOT RETENTION 3 SNAPSHOTS 2 HOURS")
        before_ref = _find_latest_metadata(tmp_path)["refs"]["audit"]
        spark.sql(f"INSERT INTO {table}.branch_audit VALUES (2)")
        after_ref = _find_latest_metadata(tmp_path)["refs"]["audit"]
        assert after_ref["snapshot-id"] != before_ref["snapshot-id"]
        assert after_ref["max-ref-age-ms"] == before_ref["max-ref-age-ms"]
        assert after_ref["min-snapshots-to-keep"] == before_ref["min-snapshots-to-keep"]
        assert after_ref["max-snapshot-age-ms"] == before_ref["max-snapshot-age-ms"]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_views_over_branch_return_recent_results(spark, tmp_path):
    table = "wap_branch_view"
    view = "wap_branch_temp_view"
    try:
        spark.sql(f"CREATE TABLE {table} (id BIGINT) USING iceberg LOCATION '{tmp_path.as_uri()}'")
        spark.sql(f"INSERT INTO {table} VALUES (1)")
        spark.sql(f"ALTER TABLE {table} CREATE BRANCH test")
        spark.sql(f"CREATE OR REPLACE TEMP VIEW {view} AS SELECT * FROM {table}.branch_test")
        assert _rows(spark, f"SELECT * FROM {view}") == [(1,)]

        spark.sql(f"INSERT INTO {table}.branch_test VALUES (2)")
        assert _rows(spark, f"SELECT * FROM {view}") == [(1,), (2,)]
        assert _rows(spark, f"SELECT * FROM {table}") == [(1,)]
    finally:
        spark.sql(f"DROP VIEW IF EXISTS {view}")
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_branch_and_tag_selector_reads_and_errors(spark, tmp_path):
    table = "wap_selectors"
    try:
        spark.sql(f"CREATE TABLE {table} (id BIGINT, v STRING) USING iceberg LOCATION '{tmp_path.as_uri()}'")
        spark.sql(f"INSERT INTO {table} VALUES (1, 'one')")
        snap1 = _find_latest_metadata(tmp_path)["current-snapshot-id"]
        ts1 = _find_latest_metadata(tmp_path)["snapshot-log"][-1]["timestamp-ms"]
        spark.sql(f"ALTER TABLE {table} CREATE TAG t1")
        spark.sql(f"ALTER TABLE {table} CREATE BRANCH b1")

        spark.sql(f"INSERT INTO {table} VALUES (2, 'two')")
        spark.sql(f"INSERT INTO {table}.branch_b1 VALUES (3, 'three')")

        # Read selectors
        assert _rows(spark, f"SELECT id, v FROM {table}.tag_t1") == [(1, "one")]
        assert _rows(spark, f"SELECT id, v FROM {table}.branch_b1") == [(1, "one"), (3, "three")]
        assert _rows(spark, f"SELECT id, v FROM {table}.snapshot_id_{snap1}") == [(1, "one")]
        assert _rows(spark, f"SELECT id, v FROM {table}.at_timestamp_{ts1}") == [(1, "one")]

        # Combining selector with SQL time travel fails
        with pytest.raises(Exception, match="Can't time travel in branch"):
            spark.sql(f"SELECT * FROM {table}.branch_b1 VERSION AS OF {snap1}").collect()
        with pytest.raises(Exception, match="Can't time travel in branch"):
            spark.sql(f"SELECT * FROM {table}.branch_b1 TIMESTAMP AS OF CURRENT_TIMESTAMP()").collect()
        with pytest.raises(Exception, match="Can't time travel using selector"):
            spark.sql(f"SELECT * FROM {table}.tag_t1 VERSION AS OF {snap1}").collect()

        # Writes to non-existing branch fail
        with pytest.raises(Exception, match="Cannot use branch \\(does not exist\\): missing"):
            spark.sql(f"INSERT INTO {table}.branch_missing VALUES (9, 'nine')")

        # Writes to tag via branch_<tag> fail
        with pytest.raises(Exception, match="t1 is a tag, not a branch"):
            spark.sql(f"INSERT INTO {table}.branch_t1 VALUES (9, 'nine')")

        # Writes to time-travel selectors fail
        with pytest.raises(Exception, match="Cannot write to table with time travel"):
            spark.sql(f"INSERT INTO {table}.tag_t1 VALUES (9, 'nine')")
        with pytest.raises(Exception, match="Cannot write to table with time travel"):
            spark.sql(f"INSERT INTO {table}.snapshot_id_{snap1} VALUES (9, 'nine')")
        with pytest.raises(Exception, match="Cannot write to table with time travel"):
            spark.sql(f"INSERT INTO {table}.at_timestamp_{ts1} VALUES (9, 'nine')")

        # Conflicting branch identifier and write option fail
        df = spark.createDataFrame([(9, "nine")], ["id", "v"])
        with pytest.raises(Exception, match="in conflict"):
            df.writeTo(f"{table}.branch_b1").option("branch", "main").append()
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_read_and_write_with_branch_after_schema_change(spark, tmp_path):
    table = "wap_schema_change"
    try:
        spark.sql(f"CREATE TABLE {table} (id BIGINT, data STRING) USING iceberg LOCATION '{tmp_path.as_uri()}'")
        spark.sql(f"INSERT INTO {table} VALUES (1, 'a')")
        snap1 = _find_latest_metadata(tmp_path)["current-snapshot-id"]
        spark.sql(f"ALTER TABLE {table} CREATE BRANCH b1")
        spark.sql(f"ALTER TABLE {table} CREATE TAG t1")

        # Evolve schema on table
        spark.sql(f"ALTER TABLE {table} ADD COLUMN extra STRING")

        # Historical snapshot / tag reads use historical schema (2 columns)
        assert spark.sql(f"SELECT * FROM {table} VERSION AS OF {snap1}").columns == ["id", "data"]
        assert spark.sql(f"SELECT * FROM {table}.tag_t1").columns == ["id", "data"]

        # Branch reads use current table schema (3 columns, extra=None)
        assert _rows(spark, f"SELECT * FROM {table}.branch_b1") == [(1, "a", None)]
        assert _rows(spark, f"SELECT * FROM {table} VERSION AS OF 'b1'") == [(1, "a", None)]

        # Branch writes use current table schema
        spark.sql(f"INSERT INTO {table}.branch_b1 VALUES (2, 'b', 'x')")
        assert _rows(spark, f"SELECT * FROM {table}.branch_b1") == [(1, "a", None), (2, "b", "x")]
        assert _rows(spark, f"SELECT * FROM {table}") == [(1, "a", None)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


# =============================================================================
# 2. WAP Branch Session Config (TestPartitionedWritesToWapBranch)
# =============================================================================


def test_wap_branch_auto_create_on_empty_table_and_publish(spark, tmp_path):
    table = "wap_empty_auto_create"
    try:
        spark.sql(
            f"CREATE TABLE {table} (id BIGINT, data STRING) USING iceberg "
            f"PARTITIONED BY (data) LOCATION '{tmp_path.as_uri()}' "
            "TBLPROPERTIES ('write.wap.enabled'='true')"
        )
        with _wap_conf(spark, branch="wap"):
            # Reading before WAP branch exists falls back to empty main
            assert _rows(spark, f"SELECT id, data FROM {table}") == []

            # First INSERT auto-creates WAP branch without updating main
            spark.sql(f"INSERT INTO {table} VALUES (1, 'a'), (2, 'b')")
            assert _rows(spark, f"SELECT id, data FROM {table}") == [(1, "a"), (2, "b")]

            # Dynamic overwrite on WAP branch
            df = spark.createDataFrame([(20, "b"), (3, "c")], ["id", "data"])
            df.writeTo(table).overwritePartitions()
            assert _rows(spark, f"SELECT id, data FROM {table}") == [(1, "a"), (3, "c"), (20, "b")]

        # Outside WAP session, main is still empty!
        assert _rows(spark, f"SELECT id, data FROM {table}") == []
        meta = _find_latest_metadata(tmp_path)
        assert meta.get("current-snapshot-id") in (None, -1)
        assert "wap" in meta["refs"]

        # Publish via fast_forward
        spark.sql(f"CALL system.fast_forward('{table}', 'main', 'wap')").collect()
        assert _rows(spark, f"SELECT id, data FROM {table}") == [(1, "a"), (3, "c"), (20, "b")]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_wap_branch_validation_and_explicit_branch_priority(spark, tmp_path):
    table = "wap_branch_priority"
    try:
        spark.sql(
            f"CREATE TABLE {table} (id BIGINT, data STRING) USING iceberg "
            f"LOCATION '{tmp_path.as_uri()}' TBLPROPERTIES ('write.wap.enabled'='true')"
        )
        spark.sql(f"INSERT INTO {table} VALUES (1, 'main')")
        spark.sql(f"ALTER TABLE {table} CREATE BRANCH test2")

        # Explicit branch identifier takes priority over spark.wap.branch (Iceberg 1.12 / Spark 4.1+)
        with _wap_conf(spark, branch="wap"):
            spark.sql(f"INSERT INTO {table} VALUES (2, 'wap')")
            spark.sql(f"INSERT INTO {table}.branch_test2 VALUES (3, 'test2')")
            assert _rows(spark, f"SELECT id, data FROM {table}") == [(1, "main"), (2, "wap")]
            assert _rows(spark, f"SELECT id, data FROM {table}.branch_test2") == [(1, "main"), (3, "test2")]

        assert _rows(spark, f"SELECT id, data FROM {table}") == [(1, "main")]

        # Setting both spark.wap.id and spark.wap.branch fails
        with _wap_conf(spark, branch="wap", wap_id="id1"):
            with pytest.raises(Exception, match="Cannot set both WAP ID and branch"):
                spark.sql(f"INSERT INTO {table} VALUES (4, 'bad')")
            with pytest.raises(Exception, match="Cannot set both WAP ID and branch"):
                spark.sql(f"SELECT * FROM {table}").collect()
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_position_deletes_respect_wap_read_branch(spark, tmp_path):
    table = "wap_position_deletes"
    try:
        spark.sql(
            f"CREATE TABLE {table} (id INT, v STRING) USING iceberg LOCATION '{tmp_path.as_uri()}' "
            "TBLPROPERTIES ('format-version'='2', 'write.wap.enabled'='true', 'write.delete.mode'='merge-on-read')"
        )
        spark.sql(f"INSERT INTO {table} VALUES (1, 'a'), (2, 'b')")
        spark.sql(f"ALTER TABLE {table} CREATE BRANCH audit")
        spark.sql(f"DELETE FROM {table} WHERE id=1")

        deletes = f"{table}.position_deletes"
        main = _rows(spark, f"SELECT pos FROM {deletes}")
        assert len(main) == 1
        with _wap_conf(spark, branch="audit"):
            assert _rows(spark, f"SELECT id FROM {table}") == [(1,), (2,)]
            assert _rows(spark, f"SELECT pos FROM {deletes}") == []
            assert _rows(spark, f"SELECT data_file.content FROM {table}.entries") == [(0,), (1,)]
            reader = spark.read.format("iceberg").option("branch", "main")
            assert reader.load(deletes).select("pos").collect() == main
        assert _rows(spark, f"SELECT pos FROM {deletes}") == main
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_wap_configs_ignored_when_table_property_disabled(spark, tmp_path):
    table = "wap_disabled"
    try:
        spark.sql(f"CREATE TABLE {table} (id BIGINT) USING iceberg LOCATION '{tmp_path.as_uri()}'")
        with _wap_conf(spark, branch="wap", wap_id="id1"):
            spark.sql(f"INSERT INTO {table} VALUES (1)")
            assert _rows(spark, f"SELECT id FROM {table}") == [(1,)]
        meta = _find_latest_metadata(tmp_path)
        assert "wap" not in meta["refs"]
        assert meta.get("current-snapshot-id") is not None
        assert _rows(spark, f"SELECT id FROM {table}") == [(1,)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


# =============================================================================
# 3. Row-Level DML (DELETE / UPDATE / MERGE / TRUNCATE) on Branches & WAP Branch
#    (TestDelete, TestUpdate, TestMerge — CoW & MoR)
# =============================================================================


@pytest.mark.parametrize("mode", ["copy-on-write", "merge-on-read"])
def test_delete_on_branch_and_wap_branch(spark, tmp_path, mode):
    table = f"wap_delete_{mode.replace('-', '_')}"
    try:
        spark.sql(
            f"CREATE TABLE {table} (id BIGINT, dep STRING) USING iceberg "
            f"PARTITIONED BY (dep) LOCATION '{tmp_path.as_uri()}' "
            f"TBLPROPERTIES ('write.wap.enabled'='true', 'write.delete.mode'='{mode}')"
        )
        spark.sql(f"INSERT INTO {table} VALUES (1, 'hr'), (2, 'hr'), (3, 'eng'), (4, 'eng')")
        spark.sql(f"ALTER TABLE {table} CREATE BRANCH audit")
        spark.sql(f"ALTER TABLE {table} CREATE TAG snap_tag")

        # 1. Explicit branch DELETE (row-level)
        spark.sql(f"DELETE FROM {table}.branch_audit WHERE id = 1")
        assert _rows(spark, f"SELECT id, dep FROM {table}") == [(1, "hr"), (2, "hr"), (3, "eng"), (4, "eng")]
        assert _rows(spark, f"SELECT id, dep FROM {table}.branch_audit") == [(2, "hr"), (3, "eng"), (4, "eng")]

        # 2. Explicit branch metadata-only partition DELETE
        spark.sql(f"DELETE FROM {table}.branch_audit WHERE dep = 'eng'")
        assert _rows(spark, f"SELECT id, dep FROM {table}") == [(1, "hr"), (2, "hr"), (3, "eng"), (4, "eng")]
        assert _rows(spark, f"SELECT id, dep FROM {table}.branch_audit") == [(2, "hr")]

        # 3. WAP branch DELETE (auto-created branch, multiple deletes, metadata delete, explicit override)
        with _wap_conf(spark, branch="wap"):
            spark.sql(f"DELETE FROM {table} WHERE id = 2")
            assert _rows(spark, f"SELECT id, dep FROM {table}") == [(1, "hr"), (3, "eng"), (4, "eng")]

            # Metadata-only partition delete commits to WAP branch
            spark.sql(f"DELETE FROM {table} WHERE dep = 'hr'")
            assert _rows(spark, f"SELECT id, dep FROM {table}") == [(3, "eng"), (4, "eng")]

            # Explicit branch identifier overrides spark.wap.branch
            spark.sql(f"DELETE FROM {table}.branch_audit WHERE id = 2")
            assert _rows(spark, f"SELECT id, dep FROM {table}.branch_audit") == []
            assert _rows(spark, f"SELECT id, dep FROM {table}") == [(3, "eng"), (4, "eng")]

            # Unconditional DELETE on WAP branch clears only WAP branch
            spark.sql(f"DELETE FROM {table}")
            assert _rows(spark, f"SELECT id, dep FROM {table}") == []

        # Main is completely untouched!
        assert _rows(spark, f"SELECT id, dep FROM {table}") == [(1, "hr"), (2, "hr"), (3, "eng"), (4, "eng")]

        # 4. Non-existing branch and tag errors
        with pytest.raises(Exception, match=r"Unknown Iceberg ref: nope|Cannot use branch \(does not exist\): nope"):
            spark.sql(f"DELETE FROM {table}.branch_nope WHERE id = 1")
        with pytest.raises(Exception, match="Cannot write to table with time travel"):
            spark.sql(f"DELETE FROM {table}.tag_snap_tag WHERE id = 1")
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize("mode", ["copy-on-write", "merge-on-read"])
def test_update_on_branch_and_wap_branch(spark, tmp_path, mode):
    table = f"wap_update_{mode.replace('-', '_')}"
    try:
        spark.sql(
            f"CREATE TABLE {table} (id BIGINT, v STRING) USING iceberg "
            f"LOCATION '{tmp_path.as_uri()}' "
            f"TBLPROPERTIES ('write.wap.enabled'='true', 'write.update.mode'='{mode}')"
        )
        spark.sql(f"INSERT INTO {table} VALUES (1, 'a'), (2, 'b'), (3, 'c')")
        spark.sql(f"ALTER TABLE {table} CREATE BRANCH audit")
        spark.sql(f"ALTER TABLE {table} CREATE TAG snap_tag")

        # 1. Explicit branch UPDATE
        spark.sql(f"UPDATE {table}.branch_audit SET v = 'a_audit' WHERE id = 1")
        assert _rows(spark, f"SELECT id, v FROM {table}") == [(1, "a"), (2, "b"), (3, "c")]
        assert _rows(spark, f"SELECT id, v FROM {table}.branch_audit") == [(1, "a_audit"), (2, "b"), (3, "c")]

        # 2. WAP branch UPDATE (multiple updates + explicit override)
        with _wap_conf(spark, branch="wap"):
            spark.sql(f"UPDATE {table} SET v = 'b_wap' WHERE id = 2")
            assert _rows(spark, f"SELECT id, v FROM {table}") == [(1, "a"), (2, "b_wap"), (3, "c")]

            spark.sql(f"UPDATE {table} SET v = 'c_wap' WHERE id = 3")
            assert _rows(spark, f"SELECT id, v FROM {table}") == [(1, "a"), (2, "b_wap"), (3, "c_wap")]

            # Explicit branch identifier overrides spark.wap.branch
            spark.sql(f"UPDATE {table}.branch_audit SET v = 'b_audit' WHERE id = 2")
            assert _rows(spark, f"SELECT id, v FROM {table}.branch_audit") == [
                (1, "a_audit"),
                (2, "b_audit"),
                (3, "c"),
            ]
            assert _rows(spark, f"SELECT id, v FROM {table}") == [(1, "a"), (2, "b_wap"), (3, "c_wap")]

        # Main untouched
        assert _rows(spark, f"SELECT id, v FROM {table}") == [(1, "a"), (2, "b"), (3, "c")]

        # 3. Non-existing branch and tag errors
        with pytest.raises(Exception, match=r"Unknown Iceberg ref: nope|Cannot use branch \(does not exist\): nope"):
            spark.sql(f"UPDATE {table}.branch_nope SET v = 'x' WHERE id = 1")
        with pytest.raises(Exception, match="Cannot write to table with time travel"):
            spark.sql(f"UPDATE {table}.tag_snap_tag SET v = 'x' WHERE id = 1")
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize("mode", ["copy-on-write", "merge-on-read"])
def test_merge_on_branch_and_wap_branch(spark, tmp_path, mode):
    table = f"wap_merge_{mode.replace('-', '_')}"
    try:
        spark.sql(
            f"CREATE TABLE {table} (id BIGINT, v STRING) USING iceberg "
            f"LOCATION '{tmp_path.as_uri()}' "
            f"TBLPROPERTIES ('write.wap.enabled'='true', 'write.merge.mode'='{mode}')"
        )
        spark.sql(f"INSERT INTO {table} VALUES (1, 'a'), (2, 'b')")
        spark.sql(f"ALTER TABLE {table} CREATE BRANCH audit")
        spark.sql(f"ALTER TABLE {table} CREATE TAG snap_tag")

        # 1. Explicit branch MERGE
        spark.sql(
            f"""
            MERGE INTO {table}.branch_audit AS t
            USING (SELECT 1L AS id, 'a_merged' AS v UNION ALL SELECT 3L AS id, 'c_new' AS v) AS s
            ON t.id = s.id
            WHEN MATCHED THEN UPDATE SET v = s.v
            WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.id, s.v)
            """
        )
        assert _rows(spark, f"SELECT id, v FROM {table}") == [(1, "a"), (2, "b")]
        assert _rows(spark, f"SELECT id, v FROM {table}.branch_audit") == [
            (1, "a_merged"),
            (2, "b"),
            (3, "c_new"),
        ]

        # 2. WAP branch MERGE (multiple merges + explicit override)
        with _wap_conf(spark, branch="wap"):
            spark.sql(
                f"""
                MERGE INTO {table} AS t
                USING (SELECT 1L AS id, 'a_wap' AS v UNION ALL SELECT 4L AS id, 'd_wap' AS v) AS s
                ON t.id = s.id
                WHEN MATCHED THEN UPDATE SET v = s.v
                WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.id, s.v)
                """
            )
            assert _rows(spark, f"SELECT id, v FROM {table}") == [(1, "a_wap"), (2, "b"), (4, "d_wap")]

            spark.sql(
                f"""
                MERGE INTO {table} AS t
                USING (SELECT 2L AS id, 'del' AS v UNION ALL SELECT 5L AS id, 'e_wap' AS v) AS s
                ON t.id = s.id
                WHEN MATCHED THEN DELETE
                WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.id, s.v)
                """
            )
            assert _rows(spark, f"SELECT id, v FROM {table}") == [(1, "a_wap"), (4, "d_wap"), (5, "e_wap")]

            # Explicit branch identifier overrides spark.wap.branch
            spark.sql(
                f"""
                MERGE INTO {table}.branch_audit AS t
                USING (SELECT 2L AS id) AS s
                ON t.id = s.id
                WHEN MATCHED THEN DELETE
                """
            )
            assert _rows(spark, f"SELECT id, v FROM {table}.branch_audit") == [(1, "a_merged"), (3, "c_new")]
            assert _rows(spark, f"SELECT id, v FROM {table}") == [(1, "a_wap"), (4, "d_wap"), (5, "e_wap")]

        # Main untouched
        assert _rows(spark, f"SELECT id, v FROM {table}") == [(1, "a"), (2, "b")]

        # 3. Non-existing branch and tag errors
        with pytest.raises(Exception, match=r"Unknown Iceberg ref: nope|Cannot use branch \(does not exist\): nope"):
            spark.sql(
                f"MERGE INTO {table}.branch_nope AS t USING (SELECT 1L AS id) AS s ON t.id = s.id "
                "WHEN MATCHED THEN DELETE"
            )
        with pytest.raises(Exception, match="Cannot write to table with time travel"):
            spark.sql(
                f"MERGE INTO {table}.tag_snap_tag AS t USING (SELECT 1L AS id) AS s ON t.id = s.id "
                "WHEN MATCHED THEN DELETE"
            )
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_truncate_on_branch_and_wap_branch(spark, tmp_path):
    table = "wap_truncate"
    try:
        spark.sql(
            f"CREATE TABLE {table} (id BIGINT) USING iceberg "
            f"LOCATION '{tmp_path.as_uri()}' TBLPROPERTIES ('write.wap.enabled'='true')"
        )
        spark.sql(f"INSERT INTO {table} VALUES (1), (2)")
        spark.sql(f"ALTER TABLE {table} CREATE BRANCH audit")
        spark.sql(f"ALTER TABLE {table} CREATE TAG t1")

        # Truncate explicit branch
        spark.sql(f"TRUNCATE TABLE {table}.branch_audit")
        assert _rows(spark, f"SELECT id FROM {table}") == [(1,), (2,)]
        assert _rows(spark, f"SELECT id FROM {table}.branch_audit") == []

        # Truncate WAP branch
        with _wap_conf(spark, branch="wap"):
            spark.sql(f"TRUNCATE TABLE {table}")
            assert _rows(spark, f"SELECT id FROM {table}") == []
        assert _rows(spark, f"SELECT id FROM {table}") == [(1,), (2,)]

        # Truncate tag fails
        with pytest.raises(Exception, match="Cannot write to table with time travel"):
            spark.sql(f"TRUNCATE TABLE {table}.tag_t1")
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


# =============================================================================
# 4. Staged WAP Snapshots (spark.wap.id) + Publish Procedures
#    (TestPublishChangesProcedure, TestCherrypickSnapshotProcedure,
#     TestSetCurrentSnapshotProcedure)
# =============================================================================


def test_wap_id_stage_and_publish_changes(spark, tmp_path):
    table = "wap_id_publish"
    try:
        spark.sql(
            f"CREATE TABLE {table} (id BIGINT, v STRING) USING iceberg "
            f"LOCATION '{tmp_path.as_uri()}' TBLPROPERTIES ('write.wap.enabled'='true')"
        )
        spark.sql(f"INSERT INTO {table} VALUES (1, 'base')")
        base_snap = _find_latest_metadata(tmp_path)["current-snapshot-id"]

        # Stage INSERT with spark.wap.id
        with _wap_conf(spark, wap_id="wap-1"):
            spark.sql(f"INSERT INTO {table} VALUES (2, 'staged')")

        # Main is unchanged!
        assert _rows(spark, f"SELECT id, v FROM {table}") == [(1, "base")]
        meta = _find_latest_metadata(tmp_path)
        assert meta["current-snapshot-id"] == base_snap
        staged = [s for s in meta["snapshots"] if s["summary"].get("wap.id") == "wap-1"]
        assert len(staged) == 1
        staged_id = staged[0]["snapshot-id"]

        # Audit staged snapshot via VERSION AS OF
        assert _rows(spark, f"SELECT id, v FROM {table} VERSION AS OF {staged_id}") == [
            (1, "base"),
            (2, "staged"),
        ]

        # Publish via CALL system.publish_changes
        result = spark.sql(f"CALL system.publish_changes('{table}', 'wap-1')").collect()
        assert len(result) == 1
        assert result[0][0] == staged_id
        assert _rows(spark, f"SELECT id, v FROM {table}") == [(1, "base"), (2, "staged")]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_wap_id_stage_and_cherrypick_and_set_current_snapshot(spark, tmp_path):
    table = "wap_id_cherrypick"
    try:
        spark.sql(
            f"CREATE TABLE {table} (id BIGINT) USING iceberg "
            f"LOCATION '{tmp_path.as_uri()}' TBLPROPERTIES ('write.wap.enabled'='true')"
        )
        spark.sql(f"INSERT INTO {table} VALUES (1)")

        # Stage 1 -> publish via cherrypick_snapshot
        with _wap_conf(spark, wap_id="cp-1"):
            spark.sql(f"INSERT INTO {table} VALUES (2)")
        assert _rows(spark, f"SELECT id FROM {table}") == [(1,)]
        meta = _find_latest_metadata(tmp_path)
        staged_cp = next(s["snapshot-id"] for s in meta["snapshots"] if s["summary"].get("wap.id") == "cp-1")
        spark.sql(f"CALL system.cherrypick_snapshot('{table}', {staged_cp})").collect()
        assert _rows(spark, f"SELECT id FROM {table}") == [(1,), (2,)]

        # Stage 2 -> publish via set_current_snapshot
        with _wap_conf(spark, wap_id="scs-1"):
            spark.sql(f"INSERT INTO {table} VALUES (3)")
        assert _rows(spark, f"SELECT id FROM {table}") == [(1,), (2,)]
        meta = _find_latest_metadata(tmp_path)
        staged_scs = next(s["snapshot-id"] for s in meta["snapshots"] if s["summary"].get("wap.id") == "scs-1")
        spark.sql(f"CALL system.set_current_snapshot('{table}', {staged_scs})").collect()
        assert _rows(spark, f"SELECT id FROM {table}") == [(1,), (2,), (3,)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_wap_id_row_level_dml_stages_without_advancing_main(spark, tmp_path):
    table = "wap_id_dml"
    try:
        spark.sql(
            f"CREATE TABLE {table} (id BIGINT, v STRING) USING iceberg "
            f"LOCATION '{tmp_path.as_uri()}' TBLPROPERTIES ('write.wap.enabled'='true')"
        )
        spark.sql(f"INSERT INTO {table} VALUES (1, 'a'), (2, 'b'), (3, 'c')")
        base_snap = _find_latest_metadata(tmp_path)["current-snapshot-id"]

        with _wap_conf(spark, wap_id="dml-del"):
            spark.sql(f"DELETE FROM {table} WHERE id = 1")
        with _wap_conf(spark, wap_id="dml-upd"):
            spark.sql(f"UPDATE {table} SET v = 'b2' WHERE id = 2")
        with _wap_conf(spark, wap_id="dml-mrg"):
            spark.sql(
                f"MERGE INTO {table} AS t USING (SELECT 4L AS id, 'd' AS v) AS s ON t.id = s.id "
                "WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.id, s.v)"
            )

        # Main is still at base_snap!
        meta = _find_latest_metadata(tmp_path)
        assert meta["current-snapshot-id"] == base_snap
        assert _rows(spark, f"SELECT id, v FROM {table}") == [(1, "a"), (2, "b"), (3, "c")]

        # Each staged snapshot has its expected audited state
        by_wap = {s["summary"].get("wap.id"): s["snapshot-id"] for s in meta["snapshots"]}
        assert _rows(spark, f"SELECT id, v FROM {table} VERSION AS OF {by_wap['dml-del']}") == [(2, "b"), (3, "c")]
        assert _rows(spark, f"SELECT id, v FROM {table} VERSION AS OF {by_wap['dml-upd']}") == [
            (1, "a"),
            (2, "b2"),
            (3, "c"),
        ]
        assert _rows(spark, f"SELECT id, v FROM {table} VERSION AS OF {by_wap['dml-mrg']}") == [
            (1, "a"),
            (2, "b"),
            (3, "c"),
            (4, "d"),
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_wap_id_duplicate_rejected_on_publish(spark, tmp_path):
    table = "wap_id_dup"
    try:
        spark.sql(
            f"CREATE TABLE {table} (id BIGINT) USING iceberg "
            f"LOCATION '{tmp_path.as_uri()}' TBLPROPERTIES ('write.wap.enabled'='true')"
        )
        spark.sql(f"INSERT INTO {table} VALUES (1)")
        with _wap_conf(spark, wap_id="dup-1"):
            spark.sql(f"INSERT INTO {table} VALUES (2)")
            spark.sql(f"INSERT INTO {table} VALUES (3)")

        with pytest.raises(Exception, match=r"non-unique WAP ID|multiple snapshots"):
            spark.sql(f"CALL system.publish_changes('{table}', 'dup-1')").collect()
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_timestamp_lookup_does_not_expose_unpublished_snapshots(spark, tmp_path):
    table = "wap_ts_unpublished"
    try:
        spark.sql(
            f"CREATE TABLE {table} (id BIGINT) USING iceberg "
            f"LOCATION '{tmp_path.as_uri()}' TBLPROPERTIES ('write.wap.enabled'='true')"
        )
        with _wap_conf(spark, wap_id="staged-only"):
            spark.sql(f"INSERT INTO {table} VALUES (1)")
        meta = _find_latest_metadata(tmp_path)
        staged_ts = meta["snapshots"][0]["timestamp-ms"]

        with pytest.raises(Exception, match="No Iceberg snapshot exists at or before timestamp"):
            spark.sql(f"SELECT * FROM {table}.at_timestamp_{staged_ts + 1000}").collect()
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_replacement_rejects_explicit_branch_and_wap_id_option_rejected(spark, tmp_path):
    table = "wap_replace_branch"
    try:
        spark.sql(
            f"CREATE TABLE {table} (id BIGINT) USING iceberg "
            f"LOCATION '{tmp_path.as_uri()}' TBLPROPERTIES ('write.wap.enabled'='true')"
        )
        spark.sql(f"INSERT INTO {table} VALUES (1)")
        spark.sql(f"ALTER TABLE {table} CREATE BRANCH audit")

        df = spark.createDataFrame([(2,)], ["id"])
        with pytest.raises(Exception, match="Cannot replace a table with an explicit branch target"):
            df.writeTo(table).option("branch", "audit").replace()
        assert _rows(spark, f"SELECT id FROM {table}") == [(1,)]

        with pytest.raises(Exception, match="wap-id"):
            df.writeTo(table).option("wap-id", "audit").append()
        assert _rows(spark, f"SELECT id FROM {table}") == [(1,)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_v3_mor_update_and_delete_on_diverged_branch_with_qualified_assignment(spark, tmp_path):
    table = "wap_v3_mor_branch"
    try:
        spark.sql(
            f"CREATE TABLE {table} (id BIGINT, v STRING) USING iceberg "
            f"LOCATION '{tmp_path.as_uri()}' "
            "TBLPROPERTIES ('format-version'='3', 'write.update.mode'='merge-on-read', 'write.delete.mode'='merge-on-read')"
        )
        spark.sql(f"INSERT INTO {table} VALUES (1, 'a'), (2, 'b')")
        spark.sql(f"ALTER TABLE {table} CREATE BRANCH audit")
        # Diverge branch from main
        spark.sql(f"INSERT INTO {table} VALUES (3, 'c')")
        spark.sql(f"INSERT INTO {table}.branch_audit VALUES (4, 'd')")

        # Qualified column assignment using the branch selector name
        spark.sql(f"UPDATE {table}.branch_audit SET branch_audit.v = 'a_v3' WHERE id = 1")
        spark.sql(f"DELETE FROM {table}.branch_audit WHERE id = 2")

        assert _rows(spark, f"SELECT id, v FROM {table}") == [(1, "a"), (2, "b"), (3, "c")]
        assert _rows(spark, f"SELECT id, v FROM {table}.branch_audit") == [(1, "a_v3"), (4, "d")]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")
