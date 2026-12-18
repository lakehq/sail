# SPDX-License-Identifier: Apache-2.0

import pytest

from pysail.testing._dev.spark.steps.iceberg import _find_latest_metadata, _write_metadata
from pysail.testing.spark.session import spark_connect_server, spark_session_factory
from pysail.testing.spark.utils.sql import escape_sql_string_literal


def _snapshots(spark, table_name):
    return spark.sql(
        f"SELECT snapshot_id, committed_at, operation FROM {table_name}.snapshots ORDER BY committed_at ASC"  # noqa: S608
    ).collect()


@pytest.fixture
def local_cluster_spark():
    with (
        spark_connect_server(envs={"SAIL_MODE": "local-cluster"}) as server,
        spark_session_factory(server.remote) as sessions,
    ):
        yield sessions.create()


def test_create_changelog_view_basic_inserts_and_snapshot_range(spark, tmp_path):
    table_name = "changelog_basic_inserts"
    location = (tmp_path / table_name).as_uri()
    spark.sql(
        f"""
        CREATE TABLE {table_name} (id BIGINT, name STRING)
        USING ICEBERG
        LOCATION '{escape_sql_string_literal(location)}'
        """
    )
    try:
        # Empty table produces an empty changelog view with the expected schema.
        res = spark.sql(f"CALL system.create_changelog_view('{table_name}')").collect()
        assert [row.changelog_view for row in res] == [f"{table_name}_changes"]
        empty_df = spark.table(f"{table_name}_changes")
        assert empty_df.columns == ["id", "name", "_change_type", "_change_ordinal", "_commit_snapshot_id"]
        assert empty_df.collect() == []
        spark.sql(
            f"CALL system.create_changelog_view(table => '{table_name}', "
            "options => map('start-timestamp', '0', 'end-timestamp', '1'))"
        ).collect()
        assert spark.table(f"{table_name}_changes").collect() == []

        spark.sql(f"INSERT INTO {table_name} VALUES (1, 'a'), (2, 'b')")  # noqa: S608
        spark.sql(f"INSERT INTO {table_name} VALUES (3, 'c')")  # noqa: S608
        spark.sql(f"INSERT INTO {table_name} VALUES (4, 'd')")  # noqa: S608

        snaps = _snapshots(spark, table_name)
        assert len(snaps) == 3
        s1, s2, s3 = [s.snapshot_id for s in snaps]

        # Full history (default view name replaces previous temp view).
        res = spark.sql(f"CALL system.create_changelog_view(table => '{table_name}')").collect()
        assert [row.changelog_view for row in res] == [f"{table_name}_changes"]
        rows = spark.sql(
            f"SELECT id, name, _change_type, _change_ordinal, _commit_snapshot_id "  # noqa: S608
            f"FROM {table_name}_changes ORDER BY _change_ordinal, id"
        ).collect()
        assert [tuple(r) for r in rows] == [
            (1, "a", "INSERT", 0, s1),
            (2, "b", "INSERT", 0, s1),
            (3, "c", "INSERT", 1, s2),
            (4, "d", "INSERT", 2, s3),
        ]

        # Explicit snapshot range: start-snapshot-id is exclusive, end-snapshot-id is inclusive.
        res = spark.sql(
            f"""
            CALL system.create_changelog_view(
              table => '{table_name}',
              changelog_view => 'range_changes',
              options => map('start-snapshot-id', '{s1}', 'end-snapshot-id', '{s2}')
            )
            """
        ).collect()
        assert [row.changelog_view for row in res] == ["range_changes"]
        rows = spark.sql(
            "SELECT id, name, _change_type, _change_ordinal, _commit_snapshot_id FROM range_changes ORDER BY id"
        ).collect()
        assert [tuple(r) for r in rows] == [
            (3, "c", "INSERT", 0, s2),
        ]

        # start-snapshot-id == end-snapshot-id produces an empty range.
        spark.sql(
            f"""
            CALL system.create_changelog_view(
              table => '{table_name}',
              changelog_view => 'same_snap_changes',
              options => map('start-snapshot-id', '{s2}', 'end-snapshot-id', '{s2}')
            )
            """
        ).collect()
        assert spark.table("same_snap_changes").collect() == []
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_create_changelog_view_cow_carryovers_and_compute_updates(spark, tmp_path):
    table_name = "changelog_cow_updates"
    location = (tmp_path / table_name).as_uri()
    spark.sql(
        f"""
        CREATE TABLE {table_name} (id BIGINT, val STRING)
        USING ICEBERG
        LOCATION '{escape_sql_string_literal(location)}'
        TBLPROPERTIES (
          'write.delete.mode' = 'copy-on-write',
          'write.update.mode' = 'copy-on-write'
        )
        """
    )
    try:
        spark.sql(f"INSERT INTO {table_name} VALUES (1, 'a'), (2, 'b'), (3, 'c')")  # noqa: S608
        s1 = _snapshots(spark, table_name)[-1].snapshot_id

        # COW update rewrites the data file: rows 1 and 3 are carryovers, row 2 changes 'b' -> 'b2'.
        spark.sql(f"UPDATE {table_name} SET val = 'b2' WHERE id = 2")  # noqa: S608
        s2 = _snapshots(spark, table_name)[-1].snapshot_id

        # COW delete removes row 1; rows 2 and 3 are carryovers.
        spark.sql(f"DELETE FROM {table_name} WHERE id = 1")  # noqa: S608
        s3 = _snapshots(spark, table_name)[-1].snapshot_id

        # Default (remove_carryovers=true, compute_updates=false):
        spark.sql(
            f"""
            CALL system.create_changelog_view(
              table => '{table_name}',
              changelog_view => 'cow_no_carryovers',
              options => map('start-snapshot-id', '{s1}', 'end-snapshot-id', '{s3}')
            )
            """
        ).collect()
        rows = spark.sql(
            "SELECT id, val, _change_type, _change_ordinal, _commit_snapshot_id "
            "FROM cow_no_carryovers ORDER BY _change_ordinal, _change_type, id"
        ).collect()
        assert [tuple(r) for r in rows] == [
            (2, "b", "DELETE", 0, s2),
            (2, "b2", "INSERT", 0, s2),
            (1, "a", "DELETE", 1, s3),
        ]

        # remove_carryovers=false exposes carry-over rows in the COW update snapshot.
        spark.sql(
            f"""
            CALL system.create_changelog_view(
              table => '{table_name}',
              changelog_view => 'cow_with_carryovers',
              options => map('start-snapshot-id', '{s1}', 'end-snapshot-id', '{s2}'),
              remove_carryovers => false
            )
            """
        ).collect()
        rows = spark.sql("SELECT id, val, _change_type FROM cow_with_carryovers ORDER BY id, _change_type").collect()
        assert [tuple(r) for r in rows] == [
            (1, "a", "DELETE"),
            (1, "a", "INSERT"),
            (2, "b", "DELETE"),
            (2, "b2", "INSERT"),
            (3, "c", "DELETE"),
            (3, "c", "INSERT"),
        ]

        # compute_updates=true with explicit identifier_columns:
        spark.sql(
            f"""
            CALL system.create_changelog_view(
              table => '{table_name}',
              changelog_view => 'cow_updates',
              options => map('start-snapshot-id', '{s1}', 'end-snapshot-id', '{s3}'),
              compute_updates => true,
              identifier_columns => array('id')
            )
            """
        ).collect()
        rows = spark.sql(
            "SELECT id, val, _change_type, _change_ordinal, _commit_snapshot_id "
            "FROM cow_updates ORDER BY _change_ordinal, _change_type, id"
        ).collect()
        assert [tuple(r) for r in rows] == [
            (2, "b2", "UPDATE_AFTER", 0, s2),
            (2, "b", "UPDATE_BEFORE", 0, s2),
            (1, "a", "DELETE", 1, s3),
        ]

        # Passing identifier_columns without compute_updates defaults compute_updates to true.
        spark.sql(
            f"""
            CALL system.create_changelog_view(
              table => '{table_name}',
              changelog_view => 'cow_implicit_updates',
              options => map('start-snapshot-id', '{s1}', 'end-snapshot-id', '{s2}'),
              identifier_columns => array('id')
            )
            """
        ).collect()
        rows = spark.sql("SELECT id, val, _change_type FROM cow_implicit_updates ORDER BY _change_type").collect()
        assert [tuple(r) for r in rows] == [
            (2, "b2", "UPDATE_AFTER"),
            (2, "b", "UPDATE_BEFORE"),
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_create_changelog_view_net_changes(spark, tmp_path):
    table_name = "changelog_net_changes"
    location = (tmp_path / table_name).as_uri()
    spark.sql(
        f"""
        CREATE TABLE {table_name} (id BIGINT, val STRING)
        USING ICEBERG
        LOCATION '{escape_sql_string_literal(location)}'
        """
    )
    try:
        spark.sql(f"INSERT INTO {table_name} VALUES (1, 'a'), (2, 'b')")  # noqa: S608
        s1 = _snapshots(spark, table_name)[-1].snapshot_id

        # S2: insert 3, update 1 ('a' -> 'a2')
        spark.sql(f"INSERT INTO {table_name} VALUES (3, 'c')")  # noqa: S608
        spark.sql(f"UPDATE {table_name} SET val = 'a2' WHERE id = 1")  # noqa: S608
        s_del_1 = _snapshots(spark, table_name)[-1].snapshot_id
        # S4: update 1 ('a2' -> 'a3'), delete 3 (inserted in S2 -> cancels out!)
        spark.sql(f"UPDATE {table_name} SET val = 'a3' WHERE id = 1")  # noqa: S608
        s_ins_1 = _snapshots(spark, table_name)[-1].snapshot_id
        spark.sql(f"DELETE FROM {table_name} WHERE id = 3")  # noqa: S608
        # S6: update 2 ('b' -> 'b2') then revert back to 'b' (cancels out!)
        spark.sql(f"UPDATE {table_name} SET val = 'b2' WHERE id = 2")  # noqa: S608
        spark.sql(f"UPDATE {table_name} SET val = 'b' WHERE id = 2")  # noqa: S608

        spark.sql(
            f"""
            CALL system.create_changelog_view(
              table => '{table_name}',
              changelog_view => 'net_view',
              options => map('start-snapshot-id', '{s1}'),
              net_changes => true
            )
            """
        ).collect()
        df = spark.table("net_view")
        assert df.columns == ["id", "val", "_change_type", "_change_ordinal", "_commit_snapshot_id"]
        rows = df.orderBy("id", "_change_type").collect()
        assert [tuple(r) for r in rows] == [
            (1, "a", "DELETE", 1, s_del_1),
            (1, "a3", "INSERT", 2, s_ins_1),
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_create_changelog_view_mor_deletes_and_updates(spark, tmp_path):
    table_name = "changelog_mor"
    location = (tmp_path / table_name).as_uri()
    spark.sql(
        f"""
        CREATE TABLE {table_name} (id BIGINT, val STRING)
        USING ICEBERG
        LOCATION '{escape_sql_string_literal(location)}'
        TBLPROPERTIES (
          'write.delete.mode' = 'merge-on-read',
          'write.update.mode' = 'merge-on-read'
        )
        """
    )
    try:
        spark.sql(f"INSERT INTO {table_name} VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd')")  # noqa: S608
        s1 = _snapshots(spark, table_name)[-1].snapshot_id

        # First MOR delete: delete row 1
        spark.sql(f"DELETE FROM {table_name} WHERE id = 1")  # noqa: S608
        s2 = _snapshots(spark, table_name)[-1].snapshot_id

        # Second MOR delete on the SAME data file: delete row 2 (must NOT re-emit row 1!)
        spark.sql(f"DELETE FROM {table_name} WHERE id = 2")  # noqa: S608
        s3 = _snapshots(spark, table_name)[-1].snapshot_id

        # MOR update: update row 3 ('c' -> 'c2')
        spark.sql(f"UPDATE {table_name} SET val = 'c2' WHERE id = 3")  # noqa: S608
        s4 = _snapshots(spark, table_name)[-1].snapshot_id

        spark.sql(
            f"""
            CALL system.create_changelog_view(
              table => '{table_name}',
              changelog_view => 'mor_changes',
              options => map('start-snapshot-id', '{s1}', 'end-snapshot-id', '{s4}'),
              compute_updates => true,
              identifier_columns => array('id')
            )
            """
        ).collect()
        rows = spark.sql(
            "SELECT id, val, _change_type, _change_ordinal, _commit_snapshot_id "
            "FROM mor_changes ORDER BY _change_ordinal, _change_type, id"
        ).collect()
        assert [tuple(r) for r in rows] == [
            (1, "a", "DELETE", 0, s2),
            (2, "b", "DELETE", 1, s3),
            (3, "c2", "UPDATE_AFTER", 2, s4),
            (3, "c", "UPDATE_BEFORE", 2, s4),
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_create_changelog_view_skips_replace_snapshots(spark, tmp_path):
    table_name = "changelog_skip_replace"
    location = (tmp_path / table_name).as_uri()
    spark.sql(
        f"""
        CREATE TABLE {table_name} (id BIGINT, val STRING)
        USING ICEBERG
        LOCATION '{escape_sql_string_literal(location)}'
        """
    )
    try:
        spark.sql(f"INSERT INTO {table_name} VALUES (1, 'a')")  # noqa: S608
        s1 = _snapshots(spark, table_name)[-1].snapshot_id
        spark.sql(f"INSERT INTO {table_name} VALUES (2, 'b')")  # noqa: S608
        s2 = _snapshots(spark, table_name)[-1].snapshot_id

        # Compact files (produces a 'replace' snapshot)
        spark.sql(
            f"CALL system.rewrite_data_files(table => '{table_name}', options => map('rewrite-all', 'true'))"
        ).collect()
        assert _snapshots(spark, table_name)[-1].operation == "replace"

        spark.sql(f"INSERT INTO {table_name} VALUES (3, 'c')")  # noqa: S608
        s4 = _snapshots(spark, table_name)[-1].snapshot_id

        spark.sql(
            f"""
            CALL system.create_changelog_view(
              table => '{table_name}',
              changelog_view => 'skip_replace_view'
            )
            """
        ).collect()
        rows = spark.sql(
            "SELECT id, val, _change_type, _change_ordinal, _commit_snapshot_id "
            "FROM skip_replace_view ORDER BY _change_ordinal, id"
        ).collect()
        assert [tuple(r) for r in rows] == [
            (1, "a", "INSERT", 0, s1),
            (2, "b", "INSERT", 1, s2),
            (3, "c", "INSERT", 2, s4),
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_create_changelog_view_timestamp_options(spark, iceberg_snapshot_history):
    table, _, snapshots = iceberg_snapshot_history
    t1, t2, t3 = (snapshot["timestamp-ms"] for snapshot in snapshots)
    s1, s2, s3 = (snapshot["snapshot-id"] for snapshot in snapshots)

    def changes(options):
        entries = ", ".join(f"'{key}', '{value}'" for key, value in options.items())
        spark.sql(
            f"CALL system.create_changelog_view(table => '{table}', changelog_view => 'ts_view', "
            f"options => map({entries}))"
        ).collect()
        return spark.sql(
            "SELECT id, _change_type, _change_ordinal, _commit_snapshot_id FROM ts_view ORDER BY id"
        ).collect()

    # Spark 3.5 and 4.1 + Iceberg 1.12.0 use (start, end] for changelogs.
    second = [(2, "INSERT", 0, s2)]
    assert changes({"start-timestamp": t1, "end-timestamp": t2}) == second
    assert changes({"start-timestamp": t2 - 1, "end-snapshot-id": s2}) == second
    assert changes({"start-snapshot-id": s1, "end-timestamp": t2}) == second
    assert changes({"start-timestamp": t2}) == [(3, "INSERT", 0, s3)]
    assert changes({"start-timestamp": t1, "end-timestamp": t2 - 1}) == []
    assert changes({"end-timestamp": t1 - 1}) == []
    # Preserve an explicit upper bound even when no snapshot precedes it.
    assert changes({"start-snapshot-id": s1, "end-timestamp": t1 - 1}) == []
    assert changes({"start-snapshot-id": s1, "end-timestamp": t1}) == []
    assert changes({"start-timestamp": t3 + 1}) == []

    for options, error in [
        ({"start-timestamp": t2, "end-timestamp": t2}, "Invalid timestamp range"),
        ({"start-timestamp": t3, "end-timestamp": t2}, "Invalid timestamp range"),
        ({"start-timestamp": t3}, "parent ancestor"),
        ({"end-timestamp": t2, "end-snapshot-id": s2}, "Cannot specify both"),
        ({"start-timestamp": t1, "end-snapshot-id": -10}, "Cannot find snapshot with ID -10"),
        ({"start-timestamp": t1, "as-of-timestamp": t2}, "Cannot use snapshot selector"),
        ({"timestampAsOf": "2000-01-01 00:00:00"}, "Cannot use snapshot selector"),
    ]:
        with pytest.raises(Exception, match=error):
            changes(options)

    # Sail also accepts dates as midnight UTC.
    assert changes({"start-timestamp": "2000-01-01"}) == [
        (1, "INSERT", 0, s1),
        (2, "INSERT", 1, s2),
        (3, "INSERT", 2, s3),
    ]


def test_create_changelog_view_timestamp_missing_current_snapshot(spark, iceberg_snapshot_history):
    table, path, snapshots = iceberg_snapshot_history
    metadata = _find_latest_metadata(path)
    current_id = metadata["current-snapshot-id"]
    metadata["snapshots"] = [s for s in metadata["snapshots"] if s["snapshot-id"] != current_id]
    _write_metadata(path, metadata)

    timestamp = snapshots[-1]["timestamp-ms"]
    for bound in ["start-timestamp", "end-timestamp"]:
        with pytest.raises(Exception, match=f"Cannot find snapshot with ID {current_id}"):
            spark.sql(
                f"CALL system.create_changelog_view(table => '{table}', options => map('{bound}', '{timestamp}'))"
            ).collect()


def test_create_changelog_view_validation_errors(spark, tmp_path):
    table_name = "changelog_validation"
    location = (tmp_path / table_name).as_uri()
    spark.sql(
        f"""
        CREATE TABLE {table_name} (id BIGINT, val STRING)
        USING ICEBERG
        LOCATION '{escape_sql_string_literal(location)}'
        """
    )
    try:
        spark.sql(f"INSERT INTO {table_name} VALUES (1, 'a')")  # noqa: S608
        s1 = _snapshots(spark, table_name)[-1].snapshot_id
        spark.sql(f"INSERT INTO {table_name} VALUES (2, 'b')")  # noqa: S608
        s2 = _snapshots(spark, table_name)[-1].snapshot_id

        with pytest.raises(Exception, match="Not support net changes with update images"):
            spark.sql(
                f"CALL system.create_changelog_view(table => '{table_name}', compute_updates => true, net_changes => true)"
            ).collect()

        with pytest.raises(Exception, match="no identifier columns"):
            spark.sql(f"CALL system.create_changelog_view(table => '{table_name}', compute_updates => true)").collect()

        with pytest.raises(Exception, match="does not exist in table schema"):
            spark.sql(
                f"CALL system.create_changelog_view(table => '{table_name}', identifier_columns => array('missing_col'))"
            ).collect()

        with pytest.raises(Exception, match="not an ancestor"):
            spark.sql(
                f"CALL system.create_changelog_view(table => '{table_name}', options => map('start-snapshot-id', '{s2}', 'end-snapshot-id', '{s1}'))"
            ).collect()

        with pytest.raises(Exception, match="Cannot find snapshot"):
            spark.sql(
                f"CALL system.create_changelog_view(table => '{table_name}', options => map('start-snapshot-id', '999999999'))"
            ).collect()

        with pytest.raises(Exception, match="Cannot specify both 'start-snapshot-id' and 'start-timestamp'"):
            spark.sql(
                f"CALL system.create_changelog_view(table => '{table_name}', options => map('start-snapshot-id', '{s1}', 'start-timestamp', '1000'))"
            ).collect()

        with pytest.raises(Exception, match="Not support net changes with update images"):
            spark.sql(
                f"CALL system.create_changelog_view(table => '{table_name}', identifier_columns => array('id'), net_changes => true)"
            ).collect()

        with pytest.raises(Exception, match="single-part temporary view name"):
            spark.sql(
                f"CALL system.create_changelog_view(table => '{table_name}', changelog_view => 'db.multi_part')"
            ).collect()

        res = spark.sql(
            f"CALL system.create_changelog_view(table => '{table_name}', changelog_view => '`quoted_changes`')"
        ).collect()
        assert [row.changelog_view for row in res] == ["quoted_changes"]
        assert spark.table("quoted_changes").count() == 2
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_create_changelog_view_local_cluster(local_cluster_spark, tmp_path):
    spark = local_cluster_spark
    table_name = "changelog_distributed"
    location = (tmp_path / table_name).as_uri()
    spark.sql(
        f"""
        CREATE TABLE {table_name} (id BIGINT, val STRING)
        USING ICEBERG
        LOCATION '{escape_sql_string_literal(location)}'
        TBLPROPERTIES (
          'write.delete.mode' = 'merge-on-read',
          'write.update.mode' = 'merge-on-read'
        )
        """
    )
    try:
        spark.sql(f"INSERT INTO {table_name} VALUES (1, 'a'), (2, 'b')")  # noqa: S608
        s1 = _snapshots(spark, table_name)[-1].snapshot_id
        spark.sql(f"UPDATE {table_name} SET val = 'b2' WHERE id = 2")  # noqa: S608
        s2 = _snapshots(spark, table_name)[-1].snapshot_id

        res = spark.sql(
            f"""
            CALL system.create_changelog_view(
              table => '{table_name}',
              changelog_view => 'dist_changes',
              options => map('start-snapshot-id', '{s1}', 'end-snapshot-id', '{s2}'),
              compute_updates => true,
              identifier_columns => array('id')
            )
            """
        ).collect()
        assert [row.changelog_view for row in res] == ["dist_changes"]
        rows = spark.sql(
            "SELECT id, val, _change_type, _change_ordinal, _commit_snapshot_id FROM dist_changes ORDER BY _change_type"
        ).collect()
        assert [tuple(r) for r in rows] == [
            (2, "b2", "UPDATE_AFTER", 0, s2),
            (2, "b", "UPDATE_BEFORE", 0, s2),
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_create_changelog_view_table_identifier_fields_and_nulls(spark, tmp_path):
    table_name = "changelog_table_ident_nulls"
    location = (tmp_path / table_name).as_uri()
    spark.sql(
        f"""
        CREATE TABLE {table_name} (id BIGINT NOT NULL, val STRING)
        USING ICEBERG
        LOCATION '{escape_sql_string_literal(location)}'
        """
    )
    try:
        spark.sql(f"ALTER TABLE {table_name} SET IDENTIFIER FIELDS id")
        spark.sql(f"INSERT INTO {table_name} VALUES (1, NULL), (2, NULL)")  # noqa: S608
        s1 = _snapshots(spark, table_name)[-1].snapshot_id

        # Update row 1 from NULL -> 'x'; row 2 (2, NULL) is a carry-over with NULL value.
        spark.sql(f"UPDATE {table_name} SET val = 'x' WHERE id = 1")  # noqa: S608
        s2 = _snapshots(spark, table_name)[-1].snapshot_id

        # compute_updates=true without identifier_columns falls back to table identifier fields.
        spark.sql(
            f"""
            CALL system.create_changelog_view(
              table => '{table_name}',
              changelog_view => 'ident_fallback_view',
              options => map('start-snapshot-id', '{s1}', 'end-snapshot-id', '{s2}'),
              compute_updates => true
            )
            """
        ).collect()
        rows = spark.sql(
            "SELECT id, val, _change_type, _change_ordinal, _commit_snapshot_id "
            "FROM ident_fallback_view ORDER BY _change_type"
        ).collect()
        assert [tuple(r) for r in rows] == [
            (1, "x", "UPDATE_AFTER", 0, s2),
            (1, None, "UPDATE_BEFORE", 0, s2),
        ]

        # Explicitly empty identifier_columns must NOT fall back to table identifier fields.
        with pytest.raises(Exception, match="no identifier columns"):
            spark.sql(
                f"""
                CALL system.create_changelog_view(
                  table => '{table_name}',
                  changelog_view => 'empty_ident_view',
                  options => map('start-snapshot-id', '{s1}', 'end-snapshot-id', '{s2}'),
                  compute_updates => true,
                  identifier_columns => array()
                )
                """
            ).collect()
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_create_changelog_view_mor_then_cow_and_schema_evolution(spark, tmp_path):
    table_name = "changelog_mor_cow_schema_evo"
    location = (tmp_path / table_name).as_uri()
    spark.sql(
        f"""
        CREATE TABLE {table_name} (id BIGINT, val STRING)
        USING ICEBERG
        LOCATION '{escape_sql_string_literal(location)}'
        TBLPROPERTIES ('write.delete.mode' = 'merge-on-read')
        """
    )
    try:
        spark.sql(f"INSERT INTO {table_name} VALUES (1, 'a'), (2, 'b'), (3, 'c')")  # noqa: S608
        s1 = _snapshots(spark, table_name)[-1].snapshot_id

        # S2: MOR delete row 1
        spark.sql(f"DELETE FROM {table_name} WHERE id = 1")  # noqa: S608
        s2 = _snapshots(spark, table_name)[-1].snapshot_id

        # Switch to COW delete and delete row 2; row 1 was already deleted in S2 so S3 must only emit row 2.
        spark.sql(f"ALTER TABLE {table_name} SET TBLPROPERTIES ('write.delete.mode' = 'copy-on-write')")
        spark.sql(f"DELETE FROM {table_name} WHERE id = 2")  # noqa: S608
        s3 = _snapshots(spark, table_name)[-1].snapshot_id

        # Evolve schema and insert row 4.
        spark.sql(f"ALTER TABLE {table_name} ADD COLUMN extra INT")
        spark.sql(f"INSERT INTO {table_name} VALUES (4, 'd', 42)")  # noqa: S608
        s4 = _snapshots(spark, table_name)[-1].snapshot_id

        spark.sql(
            f"""
            CALL system.create_changelog_view(
              table => '{table_name}',
              changelog_view => 'evo_view'
            )
            """
        ).collect()
        rows = spark.sql(
            "SELECT id, val, extra, _change_type, _change_ordinal, _commit_snapshot_id "
            "FROM evo_view ORDER BY _change_ordinal, id"
        ).collect()
        assert [tuple(r) for r in rows] == [
            (1, "a", None, "INSERT", 0, s1),
            (2, "b", None, "INSERT", 0, s1),
            (3, "c", None, "INSERT", 0, s1),
            (1, "a", None, "DELETE", 1, s2),
            (2, "b", None, "DELETE", 2, s3),
            (4, "d", 42, "INSERT", 3, s4),
        ]

        # Projection and filter queries over the changelog view.
        agg = spark.sql(
            "SELECT _change_type, count(*) AS cnt FROM evo_view GROUP BY _change_type ORDER BY _change_type"
        ).collect()
        assert [tuple(r) for r in agg] == [("DELETE", 2), ("INSERT", 4)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_create_changelog_view_positional_arguments(spark, tmp_path):
    table_name = "changelog_positional_args"
    location = (tmp_path / table_name).as_uri()
    spark.sql(
        f"""
        CREATE TABLE {table_name} (id BIGINT, val STRING)
        USING ICEBERG
        LOCATION '{escape_sql_string_literal(location)}'
        """
    )
    try:
        spark.sql(f"INSERT INTO {table_name} VALUES (1, 'a'), (2, 'b')")  # noqa: S608
        s1 = _snapshots(spark, table_name)[-1].snapshot_id
        spark.sql(f"UPDATE {table_name} SET val = 'b2' WHERE id = 2")  # noqa: S608
        s2 = _snapshots(spark, table_name)[-1].snapshot_id

        # Upstream Iceberg positional order:
        # (table, changelog_view, options, compute_updates, identifier_columns, net_changes)
        res = spark.sql(
            f"""
            CALL system.create_changelog_view(
              '{table_name}',
              'pos_changes',
              map('start-snapshot-id', '{s1}', 'end-snapshot-id', '{s2}'),
              true,
              array('id'),
              false
            )
            """
        ).collect()
        assert [row.changelog_view for row in res] == ["pos_changes"]
        rows = spark.sql("SELECT id, val, _change_type FROM pos_changes ORDER BY _change_type").collect()
        assert [tuple(r) for r in rows] == [
            (2, "b2", "UPDATE_AFTER"),
            (2, "b", "UPDATE_BEFORE"),
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_create_changelog_view_nested_identifier_columns(spark, tmp_path):
    table_name = "changelog_nested_ident"
    location = (tmp_path / table_name).as_uri()
    spark.sql(
        f"""
        CREATE TABLE {table_name} (user STRUCT<id: BIGINT NOT NULL, region: STRING> NOT NULL, val STRING)
        USING ICEBERG
        LOCATION '{escape_sql_string_literal(location)}'
        """
    )
    try:
        spark.sql(f"ALTER TABLE {table_name} SET IDENTIFIER FIELDS user.id")
        spark.sql(f"INSERT INTO {table_name} VALUES (named_struct('id', 1L, 'region', 'us'), 'a')")  # noqa: S608
        s1 = _snapshots(spark, table_name)[-1].snapshot_id
        spark.sql(f"UPDATE {table_name} SET val = 'a2' WHERE user.id = 1")  # noqa: S608
        s2 = _snapshots(spark, table_name)[-1].snapshot_id

        # Implicit table identifier field fallback with nested struct field
        spark.sql(
            f"""
            CALL system.create_changelog_view(
              table => '{table_name}',
              changelog_view => 'nested_fallback_view',
              options => map('start-snapshot-id', '{s1}', 'end-snapshot-id', '{s2}'),
              compute_updates => true
            )
            """
        ).collect()
        rows = spark.sql("SELECT user.id, val, _change_type FROM nested_fallback_view ORDER BY _change_type").collect()
        assert [tuple(r) for r in rows] == [
            (1, "a2", "UPDATE_AFTER"),
            (1, "a", "UPDATE_BEFORE"),
        ]

        # Explicit dotted identifier_columns path
        spark.sql(
            f"""
            CALL system.create_changelog_view(
              table => '{table_name}',
              changelog_view => 'nested_explicit_view',
              options => map('start-snapshot-id', '{s1}', 'end-snapshot-id', '{s2}'),
              identifier_columns => array('user.id')
            )
            """
        ).collect()
        rows = spark.sql("SELECT user.id, val, _change_type FROM nested_explicit_view ORDER BY _change_type").collect()
        assert [tuple(r) for r in rows] == [
            (1, "a2", "UPDATE_AFTER"),
            (1, "a", "UPDATE_BEFORE"),
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_create_changelog_view_rejects_duplicate_identifiers_for_updates(spark, tmp_path):
    table_name = "changelog_dup_ident"
    location = (tmp_path / table_name).as_uri()
    spark.sql(
        f"""
        CREATE TABLE {table_name} (id BIGINT, val STRING)
        USING ICEBERG
        LOCATION '{escape_sql_string_literal(location)}'
        """
    )
    try:
        spark.sql(f"INSERT INTO {table_name} VALUES (1, 'a'), (1, 'b')")  # noqa: S608
        s1 = _snapshots(spark, table_name)[-1].snapshot_id
        # Updating both rows with id=1 produces 2 DELETEs and 2 INSERTs for identifier id=1 in the same snapshot.
        spark.sql(f"UPDATE {table_name} SET val = 'c' WHERE id = 1")  # noqa: S608
        s2 = _snapshots(spark, table_name)[-1].snapshot_id

        spark.sql(
            f"""
            CALL system.create_changelog_view(
              table => '{table_name}',
              changelog_view => 'dup_ident_view',
              options => map('start-snapshot-id', '{s1}', 'end-snapshot-id', '{s2}'),
              compute_updates => true,
              identifier_columns => array('id')
            )
            """
        ).collect()
        with pytest.raises(Exception, match="multiple rows with the same identifier"):
            spark.table("dup_ident_view").collect()
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_create_changelog_view_rejects_expired_parent_snapshot(spark, tmp_path):
    table_name = "changelog_expired_parent"
    location = (tmp_path / table_name).as_uri()
    spark.sql(
        f"""
        CREATE TABLE {table_name} (id BIGINT, val STRING)
        USING ICEBERG
        LOCATION '{escape_sql_string_literal(location)}'
        TBLPROPERTIES ('write.delete.mode' = 'merge-on-read')
        """
    )
    try:
        spark.sql(f"INSERT INTO {table_name} VALUES (1, 'a'), (2, 'b')")  # noqa: S608
        s1 = _snapshots(spark, table_name)[-1].snapshot_id
        spark.sql(f"DELETE FROM {table_name} WHERE id = 1")  # noqa: S608
        s2 = _snapshots(spark, table_name)[-1].snapshot_id

        # Expire s1 while retaining s2 (s2 is an MOR delete whose parent s1 is now expired).
        spark.sql(f"CALL system.expire_snapshots(table => '{table_name}', snapshot_ids => array({s1}))").collect()
        assert [s.snapshot_id for s in _snapshots(spark, table_name)] == [s2]

        spark.sql(
            f"""
            CALL system.create_changelog_view(
              table => '{table_name}',
              changelog_view => 'expired_parent_view'
            )
            """
        ).collect()
        with pytest.raises(Exception, match=r"parent snapshot .* is unavailable or expired"):
            spark.table("expired_parent_view").collect()
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_create_changelog_view_full_insert_overwrite(spark, tmp_path):
    table_name = "changelog_full_overwrite"
    location = (tmp_path / table_name).as_uri()
    spark.sql(
        f"""
        CREATE TABLE {table_name} (id BIGINT, val STRING)
        USING ICEBERG
        LOCATION '{escape_sql_string_literal(location)}'
        """
    )
    try:
        spark.sql(f"INSERT INTO {table_name} VALUES (1, 'a'), (2, 'b')")  # noqa: S608
        s1 = _snapshots(spark, table_name)[-1].snapshot_id

        # Full INSERT OVERWRITE replaces the entire table (drops parent manifests).
        spark.sql(f"INSERT OVERWRITE {table_name} VALUES (2, 'b2'), (3, 'c')")  # noqa: S608
        s2 = _snapshots(spark, table_name)[-1].snapshot_id

        spark.sql(
            f"""
            CALL system.create_changelog_view(
              table => '{table_name}',
              changelog_view => 'overwrite_changes',
              options => map('start-snapshot-id', '{s1}', 'end-snapshot-id', '{s2}'),
              compute_updates => true,
              identifier_columns => array('id')
            )
            """
        ).collect()
        rows = spark.sql(
            "SELECT id, val, _change_type, _change_ordinal, _commit_snapshot_id "
            "FROM overwrite_changes ORDER BY id, _change_type"
        ).collect()
        assert [tuple(r) for r in rows] == [
            (1, "a", "DELETE", 0, s2),
            (2, "b2", "UPDATE_AFTER", 0, s2),
            (2, "b", "UPDATE_BEFORE", 0, s2),
            (3, "c", "INSERT", 0, s2),
        ]

        # Net changes across full history (s1 -> s2) cancels row 1 and emits final state only.
        spark.sql(
            f"""
            CALL system.create_changelog_view(
              table => '{table_name}',
              changelog_view => 'overwrite_net_changes',
              net_changes => true
            )
            """
        ).collect()
        net_rows = spark.sql(
            "SELECT id, val, _change_type, _change_ordinal, _commit_snapshot_id FROM overwrite_net_changes ORDER BY id"
        ).collect()
        assert [tuple(r) for r in net_rows] == [
            (2, "b2", "INSERT", 1, s2),
            (3, "c", "INSERT", 1, s2),
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_create_changelog_view_net_changes_partial_duplicate_cancellation(spark, tmp_path):
    table_name = "changelog_net_partial_dup"
    location = (tmp_path / table_name).as_uri()
    spark.sql(
        f"""
        CREATE TABLE {table_name} (id BIGINT, val STRING)
        USING ICEBERG
        LOCATION '{escape_sql_string_literal(location)}'
        """
    )
    try:
        # Insert duplicate (1, 'a') across two separate snapshots, then delete only one copy.
        spark.sql(f"INSERT INTO {table_name} VALUES (1, 'a')")  # noqa: S608
        s1 = _snapshots(spark, table_name)[-1].snapshot_id
        spark.sql(f"INSERT INTO {table_name} VALUES (1, 'a')")  # noqa: S608
        # Overwrite with a single copy so 1 of the 2 identical rows is net-deleted.
        spark.sql(f"INSERT OVERWRITE {table_name} VALUES (1, 'a')")  # noqa: S608

        spark.sql(
            f"""
            CALL system.create_changelog_view(
              table => '{table_name}',
              changelog_view => 'partial_dup_net_view',
              net_changes => true
            )
            """
        ).collect()
        rows = spark.sql(
            "SELECT id, val, _change_type, _change_ordinal, _commit_snapshot_id FROM partial_dup_net_view"
        ).collect()
        # Net count is 1 INSERT, retaining the earliest surviving change metadata (ordinal 0, s1).
        assert [tuple(r) for r in rows] == [(1, "a", "INSERT", 0, s1)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_create_changelog_view_net_changes_insert_delete_reinsert(spark, tmp_path):
    table_name = "changelog_net_reinsert"
    location = (tmp_path / table_name).as_uri()
    spark.sql(
        f"""
        CREATE TABLE {table_name} (id BIGINT, val STRING)
        USING ICEBERG
        LOCATION '{escape_sql_string_literal(location)}'
        """
    )
    try:
        # S0: insert (1, 'a'), S1: delete (1, 'a'), S2: reinsert (1, 'a').
        spark.sql(f"INSERT INTO {table_name} VALUES (1, 'a')")  # noqa: S608
        spark.sql(f"DELETE FROM {table_name} WHERE id = 1")  # noqa: S608
        spark.sql(f"INSERT INTO {table_name} VALUES (1, 'a')")  # noqa: S608
        s3 = _snapshots(spark, table_name)[-1].snapshot_id

        spark.sql(
            f"""
            CALL system.create_changelog_view(
              table => '{table_name}',
              changelog_view => 'reinsert_net_view',
              net_changes => true
            )
            """
        ).collect()
        rows = spark.sql(
            "SELECT id, val, _change_type, _change_ordinal, _commit_snapshot_id FROM reinsert_net_view"
        ).collect()
        # S0 INSERT and S1 DELETE cancel chronologically, leaving S2's reinsert (ordinal 2, s3).
        assert [tuple(r) for r in rows] == [(1, "a", "INSERT", 2, s3)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_create_changelog_view_net_changes_ignores_carryovers_even_when_disabled(spark, tmp_path):
    table_name = "changelog_net_carryover_flag"
    location = (tmp_path / table_name).as_uri()
    spark.sql(
        f"""
        CREATE TABLE {table_name} (id BIGINT, val STRING)
        USING ICEBERG
        LOCATION '{escape_sql_string_literal(location)}'
        TBLPROPERTIES ('write.update.mode' = 'copy-on-write')
        """
    )
    try:
        spark.sql(f"INSERT INTO {table_name} VALUES (1, 'a'), (2, 'b')")  # noqa: S608
        s1 = _snapshots(spark, table_name)[-1].snapshot_id
        # COW update of row 2 rewrites row 1 as a carryover in snapshot 2.
        spark.sql(f"UPDATE {table_name} SET val = 'b2' WHERE id = 2")  # noqa: S608
        s2 = _snapshots(spark, table_name)[-1].snapshot_id

        spark.sql(
            f"""
            CALL system.create_changelog_view(
              table => '{table_name}',
              changelog_view => 'net_carryover_view',
              net_changes => true,
              remove_carryovers => false
            )
            """
        ).collect()
        rows = spark.sql(
            "SELECT id, val, _change_type, _change_ordinal, _commit_snapshot_id FROM net_carryover_view ORDER BY id"
        ).collect()
        assert [tuple(r) for r in rows] == [
            (1, "a", "INSERT", 0, s1),
            (2, "b2", "INSERT", 1, s2),
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_create_changelog_view_reordered_map_carryover(spark, tmp_path):
    table_name = "changelog_reordered_map"
    location = (tmp_path / table_name).as_uri()
    spark.sql(
        f"""
        CREATE TABLE {table_name} (id BIGINT, attrs MAP<STRING, INT>)
        USING ICEBERG
        LOCATION '{escape_sql_string_literal(location)}'
        """
    )
    try:
        spark.sql(f"INSERT INTO {table_name} VALUES (1, map('a', 1, 'b', 2))")  # noqa: S608
        s1 = _snapshots(spark, table_name)[-1].snapshot_id
        # Overwrite with the exact same logical map in reversed entry order.
        spark.sql(f"INSERT OVERWRITE {table_name} VALUES (1, map('b', 2, 'a', 1))")  # noqa: S608
        s2 = _snapshots(spark, table_name)[-1].snapshot_id

        spark.sql(
            f"""
            CALL system.create_changelog_view(
              table => '{table_name}',
              changelog_view => 'map_carryover_view',
              options => map('start-snapshot-id', '{s1}', 'end-snapshot-id', '{s2}')
            )
            """
        ).collect()
        assert spark.table("map_carryover_view").collect() == []
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_create_changelog_view_compute_updates_pure_delete_duplicate_identifiers(spark, tmp_path):
    table_name = "changelog_pure_delete_dup_id"
    location = (tmp_path / table_name).as_uri()
    spark.sql(
        f"""
        CREATE TABLE {table_name} (id BIGINT, val STRING)
        USING ICEBERG
        LOCATION '{escape_sql_string_literal(location)}'
        TBLPROPERTIES (
          'write.delete.mode' = 'merge-on-read',
          'write.update.mode' = 'merge-on-read'
        )
        """
    )
    try:
        spark.sql(f"INSERT INTO {table_name} VALUES (1, 'a'), (1, 'b'), (2, 'c')")  # noqa: S608
        s1 = _snapshots(spark, table_name)[-1].snapshot_id
        # Pure DELETE of duplicate identifier rows (del_count=2, ins_count=0) must succeed and emit DELETE rows.
        spark.sql(f"DELETE FROM {table_name} WHERE id = 1")  # noqa: S608
        s2 = _snapshots(spark, table_name)[-1].snapshot_id

        spark.sql(
            f"""
            CALL system.create_changelog_view(
              table => '{table_name}',
              changelog_view => 'pure_del_dup_view',
              options => map('start-snapshot-id', '{s1}', 'end-snapshot-id', '{s2}'),
              compute_updates => true,
              identifier_columns => array('id')
            )
            """
        ).collect()
        rows = spark.sql(
            "SELECT id, val, _change_type, _change_ordinal, _commit_snapshot_id FROM pure_del_dup_view ORDER BY val"
        ).collect()
        assert [tuple(r) for r in rows] == [
            (1, "a", "DELETE", 0, s2),
            (1, "b", "DELETE", 0, s2),
        ]

        # Updating duplicate identifier rows (del_count > 0 and ins_count > 0 with count > 1) must still fail.
        spark.sql(f"INSERT INTO {table_name} VALUES (3, 'x'), (3, 'y')")  # noqa: S608
        s3 = _snapshots(spark, table_name)[-1].snapshot_id
        spark.sql(f"UPDATE {table_name} SET val = 'z' WHERE id = 3")  # noqa: S608
        s4 = _snapshots(spark, table_name)[-1].snapshot_id
        spark.sql(
            f"""
            CALL system.create_changelog_view(
              table => '{table_name}',
              changelog_view => 'ambiguous_upd_dup_view',
              options => map('start-snapshot-id', '{s3}', 'end-snapshot-id', '{s4}'),
              compute_updates => true,
              identifier_columns => array('id')
            )
            """
        ).collect()
        with pytest.raises(Exception, match="Cannot compute updates because there are multiple rows"):
            spark.table("ambiguous_upd_dup_view").collect()
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")
