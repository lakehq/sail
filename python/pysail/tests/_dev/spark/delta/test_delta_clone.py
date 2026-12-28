# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608
from __future__ import annotations

import datetime
import json
import os
import time
import uuid

import pytest
from pyspark.errors import PySparkException

from pysail.testing.spark.utils.sql import escape_sql_identifier, escape_sql_string_literal
from pysail.tests._dev.spark.delta.utils import _assert_unchanged, _commits, _effective, _settings, _tree


def _identifier(path):
    return f"delta.`{escape_sql_identifier(str(path))}`"


def _actions(path):
    return [
        json.loads(line)
        for log in sorted((path / "_delta_log").glob("*.json"))
        for line in log.read_text().splitlines()
    ]


def _dv_files(path):
    return {p for p in path.rglob("deletion_vector_*.bin") if "_delta_log" not in p.parts}


@pytest.mark.parametrize("mode", ["FULL", "LITE"])
def test_clone_with_deletion_vectors(spark, tmp_path, mode):
    src_name = f"dv_src_{uuid.uuid4().hex}"
    dst_name = f"dv_dst_{uuid.uuid4().hex}"
    src_path = tmp_path / "dv_src"
    dst_path = tmp_path / "dv_dst"
    src_loc = escape_sql_string_literal(str(src_path))
    dst_loc = escape_sql_string_literal(str(dst_path))
    try:
        spark.sql(
            f"CREATE TABLE {src_name} (id BIGINT, val STRING) USING DELTA "
            f"LOCATION '{src_loc}' TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')"
        )
        spark.sql(f"INSERT INTO {src_name} VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd')")
        spark.sql(f"DELETE FROM {src_name} WHERE id = 2")
        assert len(_dv_files(src_path)) >= 1

        spark.sql(f"CREATE TABLE {dst_name} SHALLOW CLONE {src_name} LOCATION '{dst_loc}'")
        assert [tuple(r) for r in spark.sql(f"SELECT id, val FROM {dst_name} ORDER BY id").collect()] == [
            (1, "a"),
            (3, "c"),
            (4, "d"),
        ]

        # Mutate the clone with another DV delete; source must stay untouched.
        spark.sql(f"DELETE FROM {dst_name} WHERE id = 3")
        assert [tuple(r) for r in spark.sql(f"SELECT id, val FROM {dst_name} ORDER BY id").collect()] == [
            (1, "a"),
            (4, "d"),
        ]
        assert [tuple(r) for r in spark.sql(f"SELECT id, val FROM {src_name} ORDER BY id").collect()] == [
            (1, "a"),
            (3, "c"),
            (4, "d"),
        ]

        # Refresh destination via REPLACE TABLE after another source DV delete.
        spark.sql(f"DELETE FROM {src_name} WHERE id = 4")
        spark.sql(f"REPLACE TABLE {dst_name} SHALLOW CLONE {src_name} LOCATION '{dst_loc}'")
        assert [tuple(r) for r in spark.sql(f"SELECT id, val FROM {dst_name} ORDER BY id").collect()] == [
            (1, "a"),
            (3, "c"),
        ]

        # Shallow clone references source DV via absolute path; VACUUM on clone must not corrupt source.
        spark.sql("SET spark.databricks.delta.retentionDurationCheck.enabled = false")
        before = _tree(src_path)
        spark.sql(f"VACUUM {dst_name} {mode} RETAIN 0 HOURS")
        assert _tree(src_path) == before
        assert [tuple(r) for r in spark.sql(f"SELECT id, val FROM {src_name} ORDER BY id").collect()] == [
            (1, "a"),
            (3, "c"),
        ]
        assert [tuple(r) for r in spark.sql(f"SELECT id, val FROM {dst_name} ORDER BY id").collect()] == [
            (1, "a"),
            (3, "c"),
        ]
    finally:
        spark.sql("SET spark.databricks.delta.retentionDurationCheck.enabled = true")
        spark.sql(f"DROP TABLE IF EXISTS {dst_name}")
        spark.sql(f"DROP TABLE IF EXISTS {src_name}")


@pytest.mark.parametrize("mapping_mode", ["name", "id"])
def test_clone_with_column_mapping(spark, tmp_path, mapping_mode):
    src_name = f"cm_src_{uuid.uuid4().hex}"
    dst_name = f"cm_dst_{uuid.uuid4().hex}"
    src_path = tmp_path / f"src_{mapping_mode}"
    dst_path = tmp_path / f"dst_{mapping_mode}"
    try:
        spark.sql(
            f"CREATE TABLE {src_name} (id BIGINT, old_name STRING, dropped INT) USING DELTA "
            f"LOCATION '{escape_sql_string_literal(str(src_path))}' "
            f"TBLPROPERTIES ('delta.columnMapping.mode' = '{mapping_mode}')"
        )
        spark.sql(f"INSERT INTO {src_name} VALUES (1, 'one', 10), (2, 'two', 20)")
        spark.sql(f"ALTER TABLE {src_name} RENAME COLUMN old_name TO new_name")
        spark.sql(f"ALTER TABLE {src_name} DROP COLUMN dropped")
        spark.sql(f"INSERT INTO {src_name} VALUES (3, 'three')")

        spark.sql(
            f"CREATE TABLE {dst_name} SHALLOW CLONE {src_name} LOCATION '{escape_sql_string_literal(str(dst_path))}'"
        )
        assert [tuple(r) for r in spark.sql(f"SELECT id, new_name FROM {dst_name} ORDER BY id").collect()] == [
            (1, "one"),
            (2, "two"),
            (3, "three"),
        ]
        props = {r.key: r.value for r in spark.sql(f"SHOW TBLPROPERTIES {dst_name}").collect()}
        assert props["delta.columnMapping.mode"] == mapping_mode
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {dst_name}")
        spark.sql(f"DROP TABLE IF EXISTS {src_name}")


def test_clone_with_row_tracking_and_cdf(spark, tmp_path):
    src_name = f"rt_src_{uuid.uuid4().hex}"
    dst_name = f"rt_dst_{uuid.uuid4().hex}"
    src_path = tmp_path / "rt_src"
    dst_path = tmp_path / "rt_dst"
    try:
        spark.sql(
            f"CREATE TABLE {src_name} (id BIGINT, val STRING) USING DELTA "
            f"LOCATION '{escape_sql_string_literal(str(src_path))}' "
            f"TBLPROPERTIES ('delta.enableRowTracking' = 'true', 'delta.enableChangeDataFeed' = 'true')"
        )
        spark.sql(f"INSERT INTO {src_name} VALUES (1, 'a'), (2, 'b')")
        spark.sql(f"INSERT INTO {src_name} VALUES (3, 'c')")
        spark.sql(
            f"CREATE TABLE {dst_name} SHALLOW CLONE {src_name} LOCATION '{escape_sql_string_literal(str(dst_path))}'"
        )
        assert [tuple(r) for r in spark.sql(f"SELECT id, val FROM {dst_name} ORDER BY id").collect()] == [
            (1, "a"),
            (2, "b"),
            (3, "c"),
        ]
        dst_adds = [a["add"] for a in _actions(dst_path) if "add" in a]
        dst_row_meta = sorted((a["baseRowId"], a["defaultRowCommitVersion"]) for a in dst_adds)
        assert dst_row_meta
        assert all(version == 0 for _, version in dst_row_meta)
        dst_hwm = max(
            json.loads(a["domainMetadata"]["configuration"])["rowIdHighWaterMark"]
            for a in _actions(dst_path)
            if "domainMetadata" in a and a["domainMetadata"]["domain"] == "delta.rowTracking"
        )
        assert dst_hwm == 2

        props = {r.key: r.value for r in spark.sql(f"SHOW TBLPROPERTIES {dst_name}").collect()}
        assert props["delta.enableRowTracking"] == "true"
        assert props["delta.enableChangeDataFeed"] == "true"

        # Subsequent inserts into the clone must get fresh, non-colliding row IDs above the cloned HWM.
        spark.sql(f"INSERT INTO {dst_name} VALUES (4, 'd')")
        all_dst_adds = [a["add"] for a in _actions(dst_path) if "add" in a]
        new_add = all_dst_adds[-1]
        assert new_add["baseRowId"] > dst_hwm
        assert [tuple(r) for r in spark.sql(f"SELECT id, val FROM {dst_name} ORDER BY id").collect()] == [
            (1, "a"),
            (2, "b"),
            (3, "c"),
            (4, "d"),
        ]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {dst_name}")
        spark.sql(f"DROP TABLE IF EXISTS {src_name}")


@pytest.fixture
def tracked_clone(spark, tmp_path):
    source = _identifier(tmp_path / "src")
    dest = _identifier(tmp_path / "dest")
    spark.sql(
        f"CREATE TABLE {source} (id BIGINT) USING DELTA TBLPROPERTIES ("
        "'delta.enableDeletionVectors'='true', 'delta.enableRowTracking'='true', 'delta.enableChangeDataFeed'='true')"
    )
    spark.range(10, 50, 10, 1).write.format("delta").mode("append").save(str(tmp_path / "src"))
    spark.sql(f"CREATE TABLE {dest} SHALLOW CLONE {source}")
    spark.sql(f"DELETE FROM {source} WHERE id = 20")
    return source, dest


@pytest.mark.parametrize("empty", [False, True], ids=["deletion-vector", "tombstone"])
def test_clone_refresh_preserves_row_tracking(spark, tmp_path, tracked_clone, empty):
    source, dest = tracked_clone
    version = " VERSION AS OF 0" if empty else ""
    spark.sql(f"REPLACE TABLE {dest} SHALLOW CLONE {source}{version}")
    assert [r.id for r in spark.table(dest).orderBy("id").collect()] == ([] if empty else [10, 30, 40])
    spark.sql(f"REPLACE TABLE {dest} SHALLOW CLONE {source} VERSION AS OF 1")
    assert [r.id for r in spark.table(dest).orderBy("id").collect()] == [10, 20, 30, 40]

    commits = _commits(tmp_path / "dest")
    files = [
        (version, key, action[key])
        for version, actions in sorted(commits.items())
        for action in actions
        for key in ("add", "remove")
        if key in action
    ]
    expected = [(0, "add", False), (1, "remove", False), (2, "add", False)]
    if not empty:
        expected.extend([(1, "add", True), (2, "remove", True)])
    assert sorted((v, key, "deletionVector" in file) for v, key, file in files) == sorted(expected)
    assert len({file["path"] for _, _, file in files}) == 1
    assert {(file["baseRowId"], file["defaultRowCommitVersion"]) for _, _, file in files} == {(0, 0)}
    assert all(file["extendedFileMetadata"] for _, key, file in files if key == "remove")
    assert json.loads(_effective(tmp_path / "dest", "domainMetadata")["configuration"])["rowIdHighWaterMark"] == 3


@pytest.mark.integration
def test_clone_refresh_delta_spark_row_ids_and_changes(spark, delta_jvm_spark, tracked_clone):
    source, dest = tracked_clone
    query = f"SELECT id, _metadata.row_id, _metadata.row_commit_version FROM {dest} ORDER BY id"
    spark.sql(f"REPLACE TABLE {dest} SHALLOW CLONE {source}")
    assert [tuple(r) for r in delta_jvm_spark.sql(query).collect()] == [(10, 0, 0), (30, 2, 0), (40, 3, 0)]
    for session in (spark, delta_jvm_spark):
        changes = session.sql(f"SELECT id, _change_type FROM table_changes('{escape_sql_string_literal(dest)}', 1, 1)")
        assert [tuple(r) for r in changes.collect()] == [(20, "delete")]
    delta_jvm_spark.sql(f"INSERT INTO {dest} VALUES (50)")
    assert tuple(delta_jvm_spark.sql(query).collect()[-1]) == (50, 4, 2)
    assert [r.id for r in spark.table(dest).orderBy("id").collect()] == [10, 30, 40, 50]


@pytest.mark.parametrize(
    ("mapping", "old_partition", "new_partition"),
    [
        ("name", "", ""),
        ("id", "", ""),
        ("name", "PARTITIONED BY (id)", "PARTITIONED BY (id)"),
        ("id", "PARTITIONED BY (id)", "PARTITIONED BY (id)"),
        ("none", "PARTITIONED BY (id)", "PARTITIONED BY (price)"),
        ("none", "PARTITIONED BY (id)", ""),
        ("none", "", "PARTITIONED BY (price)"),
    ],
    ids=[
        "physical-names",
        "reordered-ids",
        "mapped-partition-name",
        "mapped-partition-id",
        "switch-partition",
        "remove-partition",
        "add-partition",
    ],
)
def test_clone_refresh_rejects_unreadable_cdf_deletes(spark, tmp_path, mapping, old_partition, new_partition):
    first, second, dest = [_identifier(tmp_path / name) for name in ("first", "second", "dest")]
    schema = "id BIGINT, price BIGINT"
    reordered = mapping == "id"
    for table, columns, layout, values in [
        (first, schema, old_partition, "11, 900"),
        (
            second,
            "price BIGINT, id BIGINT" if reordered else schema,
            new_partition,
            "800, 12" if reordered else "12, 800",
        ),
    ]:
        spark.sql(
            f"CREATE TABLE {table} ({columns}) USING DELTA {layout} TBLPROPERTIES ("
            f"'delta.enableChangeDataFeed'='true', 'delta.columnMapping.mode'='{mapping}')"
        )
        spark.sql(f"INSERT INTO {table} VALUES ({values})")

    # No deletes are required when the original clone has no rows.
    spark.sql(f"CREATE TABLE {dest} SHALLOW CLONE {second} VERSION AS OF 0")
    spark.sql(f"REPLACE TABLE {dest} SHALLOW CLONE {first}")
    before = _tree(tmp_path / "dest")
    with pytest.raises(PySparkException, match="Change data feed cannot read"):
        spark.sql(f"REPLACE TABLE {dest} SHALLOW CLONE {second}").collect()
    assert _tree(tmp_path / "dest") == before
    assert [tuple(r) for r in spark.sql(f"SELECT id, price FROM {dest}").collect()] == [(11, 900)]

    disabled = f"REPLACE TABLE {dest} SHALLOW CLONE {second} TBLPROPERTIES ('delta.enableChangeDataFeed'='false')"
    if old_partition != new_partition or (mapping != "none" and old_partition):
        # Even a disabled feed can be queried up to the previous commit. The
        # same logical partition name can have different physical names.
        with pytest.raises(PySparkException, match="Change data feed cannot read"):
            spark.sql(disabled).collect()
        assert _tree(tmp_path / "dest") == before
    else:
        spark.sql(disabled)
        assert [tuple(r) for r in spark.sql(f"SELECT id, price FROM {dest}").collect()] == [(12, 800)]


@pytest.mark.parametrize("prior_feed", ["empty", "disabled", "recorded", "later-disabled"])
def test_clone_refresh_partition_change_after_deletion_vectors(spark, tmp_path, prior_feed):
    first, second, dest = [_identifier(tmp_path / name) for name in ("first", "second", "dest")]
    for table, column in [(first, "id"), (second, "price")]:
        cdf = "false" if prior_feed == "disabled" and table == first else "true"
        spark.sql(
            f"CREATE TABLE {table} (id INT, price INT) USING DELTA PARTITIONED BY ({column}) "
            f"TBLPROPERTIES ('delta.enableChangeDataFeed'='{cdf}', 'delta.enableDeletionVectors'='true')"
        )
    if prior_feed != "empty":
        spark.sql(f"INSERT INTO {first} VALUES (1, 111), (1, 112), (1, 113)")
        spark.sql(f"DELETE FROM {first} WHERE price = 112")
        assert any(action.get("add", {}).get("deletionVector") for action in _actions(tmp_path / "first"))
    spark.sql(f"INSERT INTO {second} VALUES (2, 222)")
    spark.sql(f"CREATE TABLE {dest} SHALLOW CLONE {first}")
    spark.sql(f"REPLACE TABLE {dest} SHALLOW CLONE {first} VERSION AS OF 0")
    refresh = f"REPLACE TABLE {dest} SHALLOW CLONE {second}"
    if prior_feed == "later-disabled":
        spark.sql(
            f"REPLACE TABLE {dest} SHALLOW CLONE {first} VERSION AS OF 0 "
            "TBLPROPERTIES ('delta.enableChangeDataFeed'='false')"
        )
    if prior_feed in ("recorded", "later-disabled"):
        before = _tree(tmp_path / "dest")
        for suffix in ["", " VERSION AS OF 0", " TBLPROPERTIES ('delta.enableChangeDataFeed'='false')"]:
            with pytest.raises(PySparkException, match="Change data feed cannot read"):
                spark.sql(refresh + suffix).collect()
            assert _tree(tmp_path / "dest") == before
        changes = spark.sql(
            f"SELECT _commit_version, _change_type, id, price FROM table_changes('{escape_sql_string_literal(dest)}', 0, 1) "
            "ORDER BY _commit_version, price"
        )
        assert [tuple(row) for row in changes.collect()] == [
            (0, "insert", 1, 111),
            (0, "insert", 1, 113),
            (1, "delete", 1, 111),
            (1, "delete", 1, 113),
        ]
    else:
        spark.sql(refresh)
        assert [tuple(row) for row in spark.sql(f"SELECT * FROM {dest}").collect()] == [(2, 222)]


@pytest.mark.parametrize("forward", ["metadata", "insert"])
def test_clone_refresh_restores_mapped_column_without_recorded_changes(spark, tmp_path, forward):
    source = f"clone_{uuid.uuid4().hex}"
    dest = _identifier(tmp_path / "dest")
    location = escape_sql_string_literal(str(tmp_path / "source"))
    try:
        spark.sql(
            f"CREATE TABLE {source} (id INT) USING DELTA LOCATION '{location}' "
            "TBLPROPERTIES ('delta.columnMapping.mode'='id', 'delta.enableChangeDataFeed'='true')"
        )
        spark.sql(f"ALTER TABLE {source} ADD COLUMN label STRING")
        spark.sql(f"CREATE TABLE {dest} SHALLOW CLONE {source}")
        spark.sql(f"REPLACE TABLE {dest} SHALLOW CLONE {source} VERSION AS OF 0")
        assert spark.table(dest).columns == ["id"]
        if forward == "metadata":
            spark.sql(f"REPLACE TABLE {dest} SHALLOW CLONE {source}")
            assert spark.table(dest).columns == ["id", "label"]
        spark.sql(f"INSERT INTO {source} VALUES (1, 'present')")
        spark.sql(f"REPLACE TABLE {dest} SHALLOW CLONE {source}")
        assert [tuple(row) for row in spark.table(dest).collect()] == [(1, "present")]
        changes = spark.sql(
            f"SELECT _change_type, id, label FROM table_changes('{escape_sql_string_literal(dest)}', 0)"
        )
        assert [tuple(row) for row in changes.collect()] == [("insert", 1, "present")]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {source}")


@pytest.mark.parametrize(("mode", "allocation"), [("id", "reuse"), ("id", "fresh"), ("name", "reuse")])
@pytest.mark.parametrize("nested", [False, True], ids=["column", "nested"])
@pytest.mark.parametrize("history", ["direct", "prior-delete"])
def test_clone_refresh_cdf_after_dropping_a_mapped_column(spark, tmp_path, mode, allocation, nested, history):
    source, dest = [f"clone_{uuid.uuid4().hex}" for _ in range(2)]
    source_loc, dest_loc = [escape_sql_string_literal(str(tmp_path / name)) for name in ("src", "dest")]
    columns = "x STRUCT<id:INT>" if nested else "id INT"
    prefix = "x." if nested else ""
    old = "named_struct('id', 1, 'secret', 'private')" if nested else "1, 'private'"
    new = "named_struct('id', 2, 'public', 'hello')" if nested else "2, 'hello'"
    try:
        spark.sql(
            f"CREATE TABLE {source} ({columns}) USING DELTA LOCATION '{source_loc}' "
            f"TBLPROPERTIES ('delta.enableChangeDataFeed'='true', 'delta.columnMapping.mode'='{mode}')"
        )
        spark.sql(f"CREATE TABLE {dest} SHALLOW CLONE {source} LOCATION '{dest_loc}'")
        spark.sql(f"ALTER TABLE {dest} ADD COLUMN {prefix}secret STRING")
        spark.sql(f"INSERT INTO {dest} VALUES ({old})")
        spark.sql(f"ALTER TABLE {dest} DROP COLUMN {prefix}secret")
        if history == "prior-delete":
            # The old file is removed in version 4. A later refresh changes
            # how that version is read even if it removes no files of its own.
            spark.sql(f"REPLACE TABLE {dest} SHALLOW CLONE {source}")
        if allocation == "fresh":
            spark.sql(f"ALTER TABLE {source} ADD COLUMN {prefix}unused STRING")
            spark.sql(f"ALTER TABLE {source} DROP COLUMN {prefix}unused")
        spark.sql(f"ALTER TABLE {source} ADD COLUMN {prefix}public STRING")
        spark.sql(f"INSERT INTO {source} VALUES ({new})")

        refresh = f"REPLACE TABLE {dest} SHALLOW CLONE {source}"
        if mode == "id" and allocation == "reuse":
            before = _tree(tmp_path / "dest")
            variants = [refresh]
            if history == "prior-delete":
                variants.extend(
                    [
                        f"{refresh} VERSION AS OF 1",
                        f"{refresh} TBLPROPERTIES ('delta.enableChangeDataFeed'='false')",
                    ]
                )
            for statement in variants:
                with pytest.raises(PySparkException, match="Change data feed cannot read"):
                    spark.sql(statement).collect()
                assert _tree(tmp_path / "dest") == before
            expected = [(1,)] if history == "direct" else []
            assert [tuple(row) for row in spark.sql(f"SELECT {prefix}id FROM {dest}").collect()] == expected
        else:
            spark.sql(refresh)
            end = 4 if history == "direct" else 5
            changes = spark.sql(
                f"SELECT _change_type, {prefix}id, {prefix}public FROM table_changes('{dest}', 4, {end}) ORDER BY {prefix}id"
            )
            assert [tuple(row) for row in changes.collect()] == [("delete", 1, None), ("insert", 2, "hello")]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {dest}")
        spark.sql(f"DROP TABLE IF EXISTS {source}")


@pytest.mark.parametrize("prior_delete", [False, True], ids=["direct", "prior-delete"])
@pytest.mark.parametrize(
    ("layout", "old_name", "new_name"),
    [
        ("same-id", "salary", "salary"),
        ("higher-id", "salary", "salary"),
        ("nested", "salary", "salary"),
        ("same-id", "salary", "SALARY"),
        ("nested", "résumé", "RÉSUMÉ"),
        ("higher-id", "\u0130ncome", "i\u0307ncome"),
        ("same-id", "A\u03a3_B", "a\u03c3_b"),
    ],
)
def test_clone_refresh_cdf_after_upgrading_column_mapping(spark, tmp_path, prior_delete, layout, old_name, new_name):
    first, second, dest = [f"clone_{uuid.uuid4().hex}" for _ in range(3)]
    nested = layout == "nested"
    prefix = "x." if nested else ""
    try:
        # Upgrading existing data to name mapping keeps the original Parquet names.
        for name, table, row, value in [("first", first, 1, "private"), ("second", second, 2, "visible")]:
            extra = table == second and layout == "higher-id"
            column = old_name if table == first else new_name
            columns = f"id INT, {'price INT, ' if extra else ''}`{column}` STRING"
            values = f"{row}, {'42, ' if extra else ''}'{value}'"
            if nested:
                columns = f"x STRUCT<id:INT, `{column}`:STRING>"
                values = f"named_struct('id', {row}, '{column}', '{value}')"
            location = escape_sql_string_literal(str(tmp_path / name))
            spark.sql(
                f"CREATE TABLE {table} ({columns}) USING DELTA LOCATION '{location}' "
                "TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
            )
            spark.sql(f"INSERT INTO {table} VALUES ({values})")
            spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('delta.columnMapping.mode'='name')")
        spark.sql(f"ALTER TABLE {first} DROP COLUMN {prefix}`{old_name}`")
        spark.sql(f"ALTER TABLE {second} RENAME COLUMN {prefix}`{new_name}` TO public")
        location = escape_sql_string_literal(str(tmp_path / "dest"))
        spark.sql(f"CREATE TABLE {dest} SHALLOW CLONE {first} LOCATION '{location}'")
        if prior_delete:
            spark.sql(f"DELETE FROM {dest}")

        before = _tree(tmp_path / "dest")
        refresh = f"REPLACE TABLE {dest} SHALLOW CLONE {second}"
        for suffix in ["", " TBLPROPERTIES ('delta.enableChangeDataFeed'='false')"]:
            with pytest.raises(PySparkException, match=r"Change data feed cannot read.*physical column"):
                spark.sql(refresh + suffix).collect()
            assert _tree(tmp_path / "dest") == before
        assert [r[0] for r in spark.sql(f"SELECT {prefix}id FROM {dest}").collect()] == ([] if prior_delete else [1])
        history = f"SELECT _change_type, {prefix}id FROM table_changes('{dest}', 0) ORDER BY _commit_version"
        expected = [("insert", 1)] + ([("delete", 1)] if prior_delete else [])
        assert [tuple(r) for r in spark.sql(history).collect()] == expected

        # The same logical addition with a fresh physical name is safe.
        spark.sql(f"ALTER TABLE {second} DROP COLUMN {prefix}public")
        spark.sql(f"ALTER TABLE {second} ADD COLUMN {prefix}public STRING")
        spark.sql(f"UPDATE {second} SET {prefix}public = 'visible'")
        spark.sql(refresh)
        rows = spark.sql(
            f"SELECT _change_type, {prefix}id, {prefix}public FROM table_changes('{dest}', 0) ORDER BY _commit_version, {prefix}id"
        )
        assert [tuple(r) for r in rows.collect()] == [
            ("insert", 1, None),
            ("delete", 1, None),
            ("insert", 2, "visible"),
        ]
    finally:
        for table in [dest, second, first]:
            spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize(
    ("columns", "values"),
    [
        ("x STRUCT<old:INT>, val STRING NOT NULL", "named_struct('old', 17), 'two'"),
        ("x STRUCT<new:INT NOT NULL, old:INT>", "named_struct('new', 5, 'old', 17)"),
        ("x STRUCT<old:INT NOT NULL>", "named_struct('old', 17)"),
        ("x STRUCT<old:STRING>", "named_struct('old', 'two')"),
    ],
    ids=["required-column", "required-child", "tighten-nullability", "change-type"],
)
def test_clone_refresh_rejects_incompatible_cdf_fields(spark, tmp_path, columns, values):
    source, dest = [_identifier(tmp_path / name) for name in ("source", "dest")]
    properties = "USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
    spark.sql(f"CREATE TABLE {dest} (id BIGINT, x STRUCT<old:INT>) {properties}")
    spark.sql(f"INSERT INTO {dest} VALUES (1, named_struct('old', 21))")
    spark.sql(f"CREATE TABLE {source} (id BIGINT, {columns}) {properties}")
    spark.sql(f"INSERT INTO {source} VALUES (2, {values})")
    before = _tree(tmp_path / "dest")
    with pytest.raises(PySparkException, match="Change data feed cannot read incompatible schema"):
        spark.sql(f"REPLACE TABLE {dest} SHALLOW CLONE {source}").collect()
    assert _tree(tmp_path / "dest") == before
    assert [tuple(row) for row in spark.sql(f"SELECT id, x.old FROM {dest}").collect()] == [(1, 21)]


def test_clone_refresh_cdf_fills_new_nullable_fields(spark, tmp_path):
    first, second, dest = [_identifier(tmp_path / name) for name in ("first", "second", "dest")]
    properties = "USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
    spark.sql(f"CREATE TABLE {first} (id BIGINT, x STRUCT<old:INT>) {properties}")
    spark.sql(f"INSERT INTO {first} VALUES (1, named_struct('old', 21))")
    spark.sql(f"CREATE TABLE {second} (id BIGINT, x STRUCT<new:INT, old:INT>, val STRING) {properties}")
    spark.sql(f"INSERT INTO {second} VALUES (2, named_struct('new', 5, 'old', 17), 'two')")
    spark.sql(f"CREATE TABLE {dest} SHALLOW CLONE {first}")
    spark.sql(f"REPLACE TABLE {dest} SHALLOW CLONE {second}")
    changes = spark.sql(
        f"SELECT _change_type, id, x.old, x.new, val FROM table_changes('{escape_sql_string_literal(dest)}', 1, 1) "
        "ORDER BY id"
    )
    assert [tuple(row) for row in changes.collect()] == [("delete", 1, 21, None, None), ("insert", 2, 17, 5, "two")]


def test_clone_refresh_with_new_required_field_and_no_deletes(spark, tmp_path):
    first, second, dest = [_identifier(tmp_path / name) for name in ("first", "second", "dest")]
    properties = "USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
    spark.sql(f"CREATE TABLE {first} (id BIGINT) {properties}")
    spark.sql(f"CREATE TABLE {second} (id BIGINT, val STRING NOT NULL) {properties}")
    spark.sql(f"INSERT INTO {second} VALUES (2, 'two')")
    spark.sql(f"CREATE TABLE {dest} SHALLOW CLONE {first}")
    spark.sql(f"REPLACE TABLE {dest} SHALLOW CLONE {second}")
    changes = spark.sql(f"SELECT _change_type, id, val FROM table_changes('{escape_sql_string_literal(dest)}', 0, 1)")
    assert [tuple(row) for row in changes.collect()] == [("insert", 2, "two")]


def test_clone_refresh_cdf_deletes_with_compatible_files(spark, tmp_path):
    first, second, dest = [_identifier(tmp_path / name) for name in ("first", "second", "dest")]
    for table, values in [(first, "11, 900"), (second, "12, 800")]:
        spark.sql(
            f"CREATE TABLE {table} (id BIGINT, price BIGINT) USING DELTA PARTITIONED BY (id) "
            "TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
        )
        spark.sql(f"INSERT INTO {table} VALUES ({values})")
    spark.sql(f"CREATE TABLE {dest} SHALLOW CLONE {first}")
    spark.sql(f"REPLACE TABLE {dest} SHALLOW CLONE {second}")
    changes = spark.sql(
        f"SELECT _change_type, id, price FROM table_changes('{escape_sql_string_literal(dest)}', 1, 1) "
        "ORDER BY _change_type"
    )
    assert [tuple(row) for row in changes.collect()] == [("delete", 11, 900), ("insert", 12, 800)]


def test_clone_with_liquid_clustering_and_modern_features(spark, tmp_path):
    src_name = f"lc_src_{uuid.uuid4().hex}"
    dst_name = f"lc_dst_{uuid.uuid4().hex}"
    src_path = tmp_path / "lc_src"
    dst_path = tmp_path / "lc_dst"
    try:
        spark.sql(
            f"CREATE TABLE {src_name} ("
            f"id BIGINT, "
            f"ts TIMESTAMP_NTZ, "
            f"val STRING DEFAULT 'def'"
            f") USING DELTA "
            f"CLUSTER BY (id) "
            f"LOCATION '{escape_sql_string_literal(str(src_path))}' "
            f"TBLPROPERTIES ('delta.feature.allowColumnDefaults' = 'supported')"
        )
        spark.sql(f"ALTER TABLE {src_name} ADD CONSTRAINT positive_id CHECK (id > 0)")
        spark.sql(f"INSERT INTO {src_name} (id, ts) VALUES (1, TIMESTAMP_NTZ '2024-06-01 12:00:00')")

        spark.sql(
            f"CREATE TABLE {dst_name} SHALLOW CLONE {src_name} LOCATION '{escape_sql_string_literal(str(dst_path))}'"
        )
        rows = [tuple(r) for r in spark.sql(f"SELECT id, ts, val FROM {dst_name}").collect()]
        assert rows == [(1, datetime.datetime(2024, 6, 1, 12, 0, 0), "def")]  # noqa: DTZ001

        # Clustering domain metadata and check constraint must be preserved on the clone.
        assert any(
            "domainMetadata" in a and a["domainMetadata"]["domain"] == "delta.clustering" for a in _actions(dst_path)
        )
        with pytest.raises(PySparkException):
            spark.sql(f"INSERT INTO {dst_name} (id, ts) VALUES (-5, TIMESTAMP_NTZ '2024-06-01 12:00:00')").collect()
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {dst_name}")
        spark.sql(f"DROP TABLE IF EXISTS {src_name}")


def test_clone_version_as_of_and_timestamp_as_of(spark, tmp_path):
    src_name = f"tt_src_{uuid.uuid4().hex}"
    src_path = tmp_path / "tt_src"
    dst_v0 = tmp_path / "dst_v0"
    dst_v1 = tmp_path / "dst_v1"
    dst_ts = tmp_path / "dst_ts"
    dst_path_src = tmp_path / "dst_path_src"
    try:
        spark.sql(
            f"CREATE TABLE {src_name} (id BIGINT) USING DELTA LOCATION '{escape_sql_string_literal(str(src_path))}'"
        )
        spark.sql(f"INSERT INTO {src_name} VALUES (1), (2)")
        time.sleep(1.1)
        ts_after_v1 = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        time.sleep(1.1)
        spark.sql(f"INSERT INTO {src_name} VALUES (3), (4)")

        # VERSION AS OF 0 (empty table)
        spark.sql(f"CREATE TABLE {_identifier(dst_v0)} SHALLOW CLONE {src_name} VERSION AS OF 0")
        assert [r.id for r in spark.sql(f"SELECT id FROM {_identifier(dst_v0)}").collect()] == []

        # VERSION AS OF 1 (catalog table source)
        spark.sql(f"CREATE TABLE {_identifier(dst_v1)} SHALLOW CLONE {src_name} VERSION AS OF 1")
        assert [r.id for r in spark.sql(f"SELECT id FROM {_identifier(dst_v1)} ORDER BY id").collect()] == [1, 2]

        # VERSION AS OF 1 (path-based delta.`...` source)
        spark.sql(f"CREATE TABLE {_identifier(dst_path_src)} SHALLOW CLONE {_identifier(src_path)} VERSION AS OF 1")
        assert [r.id for r in spark.sql(f"SELECT id FROM {_identifier(dst_path_src)} ORDER BY id").collect()] == [1, 2]

        # TIMESTAMP AS OF
        spark.sql(f"CREATE TABLE {_identifier(dst_ts)} SHALLOW CLONE {src_name} TIMESTAMP AS OF '{ts_after_v1}'")
        assert [r.id for r in spark.sql(f"SELECT id FROM {_identifier(dst_ts)} ORDER BY id").collect()] == [1, 2]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {src_name}")


def _set_commit_mtimes(path, *timestamps):
    for version, millis in enumerate(timestamps):
        ns = millis * 1_000_000
        os.utime(path / "_delta_log" / f"{version:020d}.json", ns=(ns, ns))


@pytest.mark.parametrize("timestamp_type", ["TIMESTAMP_LTZ", "TIMESTAMP_NTZ"])
def test_clone_timestamp_uses_session_zone_and_honors_explicit_offsets(spark, tmp_path, timestamp_type):
    source = _identifier(tmp_path / "src")
    spark.sql(f"CREATE TABLE {source} (id INT) USING DELTA TBLPROPERTIES ('delta.enableInCommitTimestamps'='false')")
    for i in range(1, 4):
        spark.sql(f"INSERT INTO {source} VALUES ({i})")
    yesterday = datetime.datetime.now(datetime.timezone.utc).date() - datetime.timedelta(days=1)
    midnight = datetime.datetime.combine(yesterday, datetime.time(), tzinfo=datetime.timezone.utc)
    commits = [midnight + datetime.timedelta(hours=h) for h in (9, 13, 17, 21)]
    _set_commit_mtimes(tmp_path / "src", *(int(commit.timestamp()) * 1000 for commit in commits))

    settings = {"spark.sql.session.timeZone": "Asia/Tokyo", "spark.sql.timestampType": timestamp_type}
    with _settings(spark, **settings):
        for i, (when, version) in enumerate(
            [("19:00:00", 0), ("23:00:00", 1), ("19:00:00+00:00", 2), ("10:00:00-04:00", 1), ("19:00:00+09:00", 0)]
        ):
            path = tmp_path / f"dest_{i}"
            dest = _identifier(path)
            spark.sql(f"CREATE TABLE {dest} SHALLOW CLONE {source} TIMESTAMP AS OF '{yesterday} {when}'")
            assert _effective(path, "commitInfo")["operationParameters"]["sourceVersion"] == str(version)
            assert [row.id for row in spark.table(dest).orderBy("id").collect()] == list(range(1, version + 1))


@pytest.mark.parametrize("timestamp_type", ["TIMESTAMP_LTZ", "TIMESTAMP_NTZ"])
@pytest.mark.parametrize(
    ("first_hour", "local_time", "version"),
    [
        (datetime.datetime(2026, 11, 1, 4, tzinfo=datetime.timezone.utc), "01:30:00", 1),
        (datetime.datetime(2026, 3, 8, 5, tzinfo=datetime.timezone.utc), "02:30:00", 2),
    ],
    ids=["overlap", "gap"],
)
def test_clone_timestamp_daylight_saving_transitions(spark, tmp_path, timestamp_type, first_hour, local_time, version):
    source = _identifier(tmp_path / "src")
    spark.sql(f"CREATE TABLE {source} (id INT) USING DELTA TBLPROPERTIES ('delta.enableInCommitTimestamps'='false')")
    for i in range(1, 4):
        spark.sql(f"INSERT INTO {source} VALUES ({i})")
    _set_commit_mtimes(tmp_path / "src", *((int(first_hour.timestamp()) + i * 3600) * 1000 for i in range(4)))
    settings = {
        "spark.sql.session.timeZone": "America/New_York",
        "spark.sql.timestampType": timestamp_type,
        "spark.databricks.delta.vacuum.enforceTimeTravelWithinDeletedFileRetentionDuration": "false",
    }
    with _settings(spark, **settings):
        cases = [("", version), (" America/New_York", version), ("-04:00", 1), ("-05:00", 2)]
        for i, (suffix, expected) in enumerate(cases):
            path = tmp_path / f"dest_{i}"
            dest = _identifier(path)
            value = f"{first_hour.date()} {local_time}{suffix}"
            spark.sql(f"CREATE TABLE {dest} SHALLOW CLONE {source} TIMESTAMP AS OF '{value}'")
            assert _effective(path, "commitInfo")["operationParameters"]["sourceVersion"] == str(expected)
            assert [r.id for r in spark.table(dest).orderBy("id").collect()] == list(range(1, expected + 1))


@pytest.mark.parametrize("ansi", ["true", "false"])
def test_clone_invalid_timestamp_leaves_destination_unchanged(spark, tmp_path, ansi):
    source, dest = [_identifier(tmp_path / name) for name in ("src", "dest")]
    spark.sql(f"CREATE TABLE {source} (id INT) USING DELTA")
    spark.sql(f"CREATE TABLE {dest} SHALLOW CLONE {source}")
    spark.sql(f"INSERT INTO {dest} VALUES (1)")
    before = _tree(tmp_path / "dest")
    with (
        _settings(spark, **{"spark.sql.ansi.enabled": ansi}),
        pytest.raises(PySparkException, match="DELTA_TIMESTAMP_INVALID"),
    ):
        spark.sql(f"REPLACE TABLE {dest} SHALLOW CLONE {source} TIMESTAMP AS OF '2026-02-31 10:30'").collect()
    assert _tree(tmp_path / "dest") == before
    assert [r.id for r in spark.table(dest).collect()] == [1]


@pytest.mark.parametrize("in_commit_timestamps", [False, True], ids=["mtime", "ict"])
def test_clone_timestamp_upper_bound(spark, tmp_path, in_commit_timestamps):
    source = _identifier(tmp_path / "src")
    dest_path = tmp_path / "dest"
    dest = _identifier(dest_path)
    spark.sql(
        f"CREATE TABLE {source} (id INT) USING DELTA "
        f"TBLPROPERTIES ('delta.enableInCommitTimestamps' = '{str(in_commit_timestamps).lower()}')"
    )
    spark.sql(f"INSERT INTO {source} VALUES (1)")
    if in_commit_timestamps:
        latest = [a["commitInfo"] for a in _actions(tmp_path / "src") if "commitInfo" in a][-1]["inCommitTimestamp"]
    else:
        latest = int(time.time()) * 1000
        _set_commit_mtimes(tmp_path / "src", latest - 1000, latest)

    def timestamp(millis):
        return datetime.datetime.fromtimestamp(millis / 1000, tz=datetime.timezone.utc).isoformat()

    spark.sql(f"CREATE TABLE {dest} SHALLOW CLONE {source} TIMESTAMP AS OF '{timestamp(latest)}'")
    assert [r.id for r in spark.sql(f"SELECT id FROM {dest}").collect()] == [1]
    spark.sql(f"INSERT INTO {dest} VALUES (2)")
    before = _actions(dest_path)
    with pytest.raises(PySparkException, match="DELTA_TIMESTAMP_GREATER_THAN_COMMIT"):
        spark.sql(f"REPLACE TABLE {dest} SHALLOW CLONE {source} TIMESTAMP AS OF '{timestamp(latest + 1)}'").collect()
    assert _actions(dest_path) == before
    assert [r.id for r in spark.sql(f"SELECT id FROM {dest} ORDER BY id").collect()] == [1, 2]


@pytest.mark.parametrize("last_offset", [0, -1], ids=["tied", "reversed"])
def test_clone_adjusts_commit_mtimes(spark, tmp_path, last_offset):
    source_path = tmp_path / "src"
    source = _identifier(source_path)
    spark.sql(f"CREATE TABLE {source} (id INT) USING DELTA TBLPROPERTIES ('delta.enableInCommitTimestamps'='false')")
    spark.sql(f"INSERT INTO {source} VALUES (1)")
    spark.sql(f"INSERT INTO {source} VALUES (2)")
    millis = int(time.time()) * 1000
    _set_commit_mtimes(source_path, millis - 1000, millis, millis + last_offset)
    for offset, expected in [(-1, []), (0, [1]), (1, [1, 2])]:
        dest = _identifier(tmp_path / f"dest_{offset}")
        ts = datetime.datetime.fromtimestamp((millis + offset) / 1000, tz=datetime.timezone.utc).isoformat()
        spark.sql(f"CREATE TABLE {dest} SHALLOW CLONE {source} TIMESTAMP AS OF '{ts}'")
        assert [r.id for r in spark.table(dest).orderBy("id").collect()] == expected


def test_clone_timestamp_ignores_commits_before_recreatable_history(spark, tmp_path):
    path = tmp_path / "src"
    source = _identifier(path)
    spark.sql(
        f"CREATE TABLE {source} (id INT) USING DELTA TBLPROPERTIES ("
        "'delta.enableInCommitTimestamps'='false', 'delta.checkpointInterval'='3')"
    )
    for i in range(1, 6):
        spark.sql(f"INSERT INTO {source} VALUES ({i})")
    millis = (int(time.time()) - 3600) * 1000
    _set_commit_mtimes(path, millis, millis, millis, millis, millis + 1, millis + 2)
    log = path / "_delta_log"
    assert (log / f"{3:020d}.checkpoint.parquet").exists()
    (log / f"{0:020d}.json").unlink()
    (log / f"{0:020d}.crc").unlink(missing_ok=True)

    # Versions 1 and 2 can no longer be replayed. Their tied mtimes must not shift the checkpoint's timestamp.
    for offset in (2, 1, 0):
        dest = _identifier(tmp_path / f"dest_{offset}")
        ts = datetime.datetime.fromtimestamp((millis + offset) / 1000, tz=datetime.timezone.utc).isoformat()
        spark.sql(f"CREATE TABLE {dest} SHALLOW CLONE {source} TIMESTAMP AS OF '{ts}'")
        assert [r.id for r in spark.table(dest).orderBy("id").collect()] == list(range(1, 4 + offset))


def test_clone_historical_source_checks_latest_retention(spark, tmp_path):
    source_path = tmp_path / "src"
    source = _identifier(source_path)
    dest = _identifier(tmp_path / "dest")
    spark.sql(f"CREATE TABLE {source} (id INT) USING DELTA TBLPROPERTIES ('delta.enableInCommitTimestamps'='false')")
    spark.sql(f"INSERT INTO {source} VALUES (1)")
    spark.sql(f"ALTER TABLE {source} SET TBLPROPERTIES ('delta.deletedFileRetentionDuration'='interval 1 day')")
    millis = (int(time.time()) - 2 * 86400) * 1000
    _set_commit_mtimes(source_path, millis - 1000, millis, millis + 1000)

    ts = datetime.datetime.fromtimestamp(millis / 1000, tz=datetime.timezone.utc).isoformat()
    for spec in ("VERSION AS OF 1", f"TIMESTAMP AS OF '{ts}'"):
        with pytest.raises(
            PySparkException, match="DELTA_UNSUPPORTED_TIME_TRAVEL_BEYOND_DELETED_FILE_RETENTION_DURATION"
        ):
            spark.sql(f"CREATE TABLE {dest} SHALLOW CLONE {source} {spec}").collect()
        assert not (tmp_path / "dest").exists()

    spark.sql(f"CREATE TABLE {dest} SHALLOW CLONE {source} VERSION AS OF 2")
    before = _tree(tmp_path / "dest")
    with pytest.raises(PySparkException, match="DELTA_UNSUPPORTED_TIME_TRAVEL_BEYOND_DELETED_FILE_RETENTION_DURATION"):
        spark.sql(f"REPLACE TABLE {dest} SHALLOW CLONE {source} VERSION AS OF 1").collect()
    assert _tree(tmp_path / "dest") == before
    assert [r.id for r in spark.table(dest).collect()] == [1]
    with _settings(
        spark, **{"spark.databricks.delta.vacuum.enforceTimeTravelWithinDeletedFileRetentionDuration": "false"}
    ):
        spark.sql(f"REPLACE TABLE {dest} SHALLOW CLONE {source} VERSION AS OF 1")
    assert "delta.deletedFileRetentionDuration" not in _effective(tmp_path / "dest", "metaData")["configuration"]
    assert [r.id for r in spark.table(dest).collect()] == [1]


@pytest.mark.parametrize("checkpoint_interval", [3, 10], ids=["checkpoint", "json"])
def test_clone_retention_uses_historical_in_commit_timestamp(spark, tmp_path, checkpoint_interval):
    source_path = tmp_path / "src"
    source = _identifier(source_path)
    dest = _identifier(tmp_path / "dest")
    spark.sql(
        f"CREATE TABLE {source} (id INT) USING DELTA TBLPROPERTIES ("
        f"'delta.enableInCommitTimestamps'='true', 'delta.checkpointInterval'='{checkpoint_interval}')"
    )
    spark.sql(f"INSERT INTO {source} VALUES (1)")
    spark.sql(f"ALTER TABLE {source} SET TBLPROPERTIES ('delta.enableInCommitTimestamps'='false')")
    spark.sql(f"INSERT INTO {source} VALUES (2)")
    assert (source_path / "_delta_log" / f"{3:020d}.checkpoint.parquet").exists() == (checkpoint_interval == 3)
    millis = (int(time.time()) - 9 * 86400) * 1000
    _set_commit_mtimes(source_path, millis - 1000, millis)

    spark.sql(f"CREATE TABLE {dest} SHALLOW CLONE {source} VERSION AS OF 1")
    assert [r.id for r in spark.table(dest).collect()] == [1]


# SPDX-SnippetBegin
# SPDX-License-Identifier: Apache-2.0
# SPDX-SnippetComment: Credit: https://github.com/delta-io/delta/blob/v4.4.0/spark/src/test/scala/org/apache/spark/sql/delta/CloneTableSuiteBase.scala#L529-L567
@pytest.mark.parametrize(
    ("versions", "feature", "reader", "writer", "enabled"),
    [
        ((3, None), "delta.enableDeletionVectors", 3, 7, "deletionVectors"),
        ((None, 4), "delta.enableDeletionVectors", 3, 7, "deletionVectors"),
        ((3, 2), "delta.enableDeletionVectors", 3, 7, "deletionVectors"),
        ((3, None), "delta.enableTypeWidening", 3, 7, "typeWidening"),
        ((3, None), "delta.enableChangeDataFeed", 1, 7, "changeDataFeed"),
        ((3, None), None, 1, 2, None),
        ((None, 4), None, 1, 2, None),
        ((3, 2), None, 1, 2, None),
        ((2, 5), None, 2, 5, None),
    ],
)
def test_clone_protocol_from_version_and_feature_overrides(spark, tmp_path, versions, feature, reader, writer, enabled):
    source, dest = [_identifier(tmp_path / name) for name in ("source", "dest")]
    spark.sql(f"CREATE TABLE {source} (id INT) USING DELTA")
    spark.sql(f"INSERT INTO {source} VALUES (1), (2)")
    keys = ("delta.minReaderVersion", "delta.minWriterVersion")
    properties = [f"'{k}'='{v}'" for k, v in zip(keys, versions, strict=True) if v is not None]
    if feature:
        properties.append(f"'{feature}'='true'")
    spark.sql(f"CREATE TABLE {dest} SHALLOW CLONE {source} TBLPROPERTIES ({', '.join(properties)})")
    protocol = _effective(tmp_path / "dest", "protocol")
    assert (protocol["minReaderVersion"], protocol["minWriterVersion"]) == (reader, writer)
    assert set(protocol.get("readerFeatures", [])) == ({enabled} if reader == 3 else set())
    assert set(protocol.get("writerFeatures", [])) == ({"appendOnly", "invariants", enabled} if writer == 7 else set())
    config = _effective(tmp_path / "dest", "metaData")["configuration"]
    assert not set(keys).intersection(config)
    if feature:
        assert config[feature] == "true"
    assert [r.id for r in spark.table(dest).orderBy("id").collect()] == [1, 2]
    assert _effective(tmp_path / "source", "protocol") == {"minReaderVersion": 1, "minWriterVersion": 2}


# SPDX-SnippetEnd


def test_clone_refresh_protocol_retains_features_and_validates_versions(spark, tmp_path):
    source, dest = [_identifier(tmp_path / name) for name in ("source", "dest")]
    spark.sql(f"CREATE TABLE {source} (id INT) USING DELTA")
    spark.sql(f"INSERT INTO {source} VALUES (1)")
    spark.sql(f"CREATE TABLE {dest} SHALLOW CLONE {source}")
    refresh = f"REPLACE TABLE {dest} SHALLOW CLONE {source}"
    spark.sql(f"{refresh} TBLPROPERTIES ('delta.minReaderVersion'='3', 'delta.enableDeletionVectors'='true')")
    upgraded = _effective(tmp_path / "dest", "protocol")
    assert upgraded["readerFeatures"] == ["deletionVectors"]
    assert "deletionVectors" in upgraded["writerFeatures"]
    spark.sql(f"{refresh} TBLPROPERTIES ('delta.minReaderVersion'='3', 'delta.minWriterVersion'='2')")
    assert _effective(tmp_path / "dest", "protocol") == upgraded
    chained = _identifier(tmp_path / "chained")
    spark.sql(f"CREATE TABLE {chained} SHALLOW CLONE {dest} TBLPROPERTIES ('delta.minWriterVersion'='2')")
    assert _effective(tmp_path / "chained", "protocol") == upgraded
    before = _tree(tmp_path / "dest")
    for key, value in [("delta.minReaderVersion", 4), ("delta.minWriterVersion", 8)]:
        with pytest.raises(PySparkException, match=key):
            spark.sql(f"{refresh} TBLPROPERTIES ('{key}'='{value}')").collect()
        assert _tree(tmp_path / "dest") == before
    assert spark.table(dest).first().id == 1


def test_clone_tblproperties_overrides(spark, tmp_path):
    src_name = f"prop_src_{uuid.uuid4().hex}"
    dst_name = f"prop_dst_{uuid.uuid4().hex}"
    src_path = tmp_path / "prop_src"
    dst_path = tmp_path / "prop_dst"
    try:
        spark.sql(
            f"CREATE TABLE {src_name} (id BIGINT) USING DELTA "
            f"LOCATION '{escape_sql_string_literal(str(src_path))}' "
            f"TBLPROPERTIES ('custom.a' = '1', 'custom.b' = '2')"
        )
        spark.sql(f"INSERT INTO {src_name} VALUES (10)")

        spark.sql(
            f"CREATE TABLE {dst_name} SHALLOW CLONE {src_name} "
            "TBLPROPERTIES ('custom.b' = 'override', 'custom.c' = '3', 'delta.enableChangeDataFeed' = 'true', "
            "'option.metadata_as_data_read'='true', 'option.writeBatchSize'='64') "
            f"LOCATION '{escape_sql_string_literal(str(dst_path))}'"
        )
        props = {r.key: r.value for r in spark.sql(f"SHOW TBLPROPERTIES {dst_name}").collect()}
        assert props["custom.a"] == "1"
        assert props["custom.b"] == "override"
        assert props["custom.c"] == "3"
        assert props["delta.enableChangeDataFeed"] == "true"
        spark.sql(f"INSERT INTO {dst_name} VALUES (11)")
        assert [r.id for r in spark.sql(f"SELECT id FROM {dst_name} ORDER BY id").collect()] == [10, 11]

        # Switching column mapping mode via TBLPROPERTIES override during CLONE must be rejected.
        bad_dst = _identifier(tmp_path / "bad_cm")
        with pytest.raises(PySparkException, match="column mapping mode"):
            spark.sql(
                f"CREATE TABLE {bad_dst} SHALLOW CLONE {src_name} TBLPROPERTIES ('delta.columnMapping.mode' = 'name')"
            ).collect()
        assert not (tmp_path / "bad_cm").exists()
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {dst_name}")
        spark.sql(f"DROP TABLE IF EXISTS {src_name}")


@pytest.mark.integration
def test_clone_modern_features_delta_spark_interoperability(spark, delta_jvm_spark, tmp_path):
    # Spark+Delta-Spark creates a modern v3/v7 table with DV, column mapping, CDF, and row tracking.
    spark_src_path = tmp_path / "spark_src"
    sail_clone_path = tmp_path / "sail_clone"
    sail_clone_v1_path = tmp_path / "sail_clone_v1"
    spark_src = _identifier(spark_src_path)
    sail_clone = _identifier(sail_clone_path)
    sail_clone_v1 = _identifier(sail_clone_v1_path)

    delta_jvm_spark.sql(
        f"CREATE TABLE {spark_src} (id BIGINT, label STRING) USING DELTA "
        f"TBLPROPERTIES ("
        f"'delta.enableDeletionVectors' = 'true', "
        f"'delta.columnMapping.mode' = 'name', "
        f"'delta.enableChangeDataFeed' = 'true', "
        f"'delta.enableRowTracking' = 'true'"
        f")"
    )
    delta_jvm_spark.sql(f"INSERT INTO {spark_src} VALUES (1, 'a'), (2, 'b'), (3, 'c')")
    delta_jvm_spark.sql(f"ALTER TABLE {spark_src} RENAME COLUMN label TO name")
    delta_jvm_spark.sql(f"DELETE FROM {spark_src} WHERE id = 2")

    # Sail clones the Spark-created modern table (latest and historical VERSION AS OF 1).
    spark.sql(f"CREATE TABLE {sail_clone} SHALLOW CLONE {spark_src}")
    spark.sql(f"CREATE TABLE {sail_clone_v1} SHALLOW CLONE {spark_src} VERSION AS OF 1")

    # Both Sail and Spark+Delta-Spark read the Sail-cloned tables identically.
    expected_latest = [(1, "a"), (3, "c")]
    expected_v1 = [(1, "a"), (2, "b"), (3, "c")]
    assert [tuple(r) for r in spark.sql(f"SELECT id, name FROM {sail_clone} ORDER BY id").collect()] == expected_latest
    assert [
        tuple(r) for r in delta_jvm_spark.sql(f"SELECT id, name FROM {sail_clone} ORDER BY id").collect()
    ] == expected_latest
    assert [tuple(r) for r in spark.sql(f"SELECT id, label FROM {sail_clone_v1} ORDER BY id").collect()] == expected_v1
    assert [
        tuple(r) for r in delta_jvm_spark.sql(f"SELECT id, label FROM {sail_clone_v1} ORDER BY id").collect()
    ] == expected_v1

    # Spark+Delta-Spark mutates the Sail-cloned table; Sail reads the mutations back and source is untouched.
    delta_jvm_spark.sql(f"INSERT INTO {sail_clone} VALUES (4, 'd')")
    delta_jvm_spark.sql(f"DELETE FROM {sail_clone} WHERE id = 1")
    expected_after_mutation = [(3, "c"), (4, "d")]
    assert [
        tuple(r) for r in spark.sql(f"SELECT id, name FROM {sail_clone} ORDER BY id").collect()
    ] == expected_after_mutation
    assert [
        tuple(r) for r in delta_jvm_spark.sql(f"SELECT id, name FROM {spark_src} ORDER BY id").collect()
    ] == expected_latest


@pytest.mark.parametrize("step", [1, -1])
def test_clone_refresh_keeps_destination_identity_watermark(spark, tmp_path, step):
    source = _identifier(tmp_path / "src")
    dest = _identifier(tmp_path / "dest")
    spark.sql(
        f"CREATE TABLE {source} (id BIGINT GENERATED ALWAYS AS IDENTITY "
        f"(START WITH 1 INCREMENT BY {step}), value STRING) USING DELTA"
    )
    spark.sql(f"INSERT INTO {source} (value) VALUES ('source')")
    spark.sql(f"CREATE TABLE {dest} SHALLOW CLONE {source}")
    spark.sql(f"INSERT INTO {dest} (value) VALUES ('removed')")
    spark.sql(f"REPLACE TABLE {dest} SHALLOW CLONE {source}")
    spark.sql(f"INSERT INTO {dest} (value) VALUES ('new')")
    assert spark.sql(f"SELECT id FROM {dest} WHERE value = 'new'").first().id == 1 + 2 * step


@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("delta.columnMapping.maxColumnId", "42"),
        ("delta.inCommitTimestampEnablementVersion", "99"),
        ("delta.unknownCloneProperty", "true"),
    ],
)
def test_clone_rejects_invalid_overrides_before_publication(spark, tmp_path, key, value):
    source = _identifier(tmp_path / "src")
    dest = _identifier(tmp_path / "dest")
    spark.sql(f"CREATE TABLE {source} (id INT) USING DELTA")
    with pytest.raises(PySparkException, match=r"(?i)(property|configuration)"):
        spark.sql(f"CREATE TABLE {dest} SHALLOW CLONE {source} TBLPROPERTIES ('{key}' = '{value}')").collect()
    assert not (tmp_path / "dest").exists()


@pytest.mark.parametrize(
    ("key", "value", "error"),
    [
        ("__sail.catalog.table", "fake", "reserved"),
        ("is_managed_location", "true", "reserved"),
        ("option.is_managed_location", "true", "reserved"),
        ("option.metadataAsDataRead", "bogus", "invalid option"),
        ("option.writeBatchSize", "0", "invalid option"),
        ("option.targetFileSize", "bad", "invalid option"),
        ("delta.checkpointInterval", "2147483648", "invalid value for delta.checkpointInterval"),
        ("delta.dataSkippingNumIndexedCols", "2147483648", "invalid value for delta.dataSkippingNumIndexedCols"),
        ("delta.universalFormat.enabledFormats", "bogus", "Must be a comma-separated list of formats"),
        ("DELTA.UNIVERSALFORMAT.ENABLEDFORMATS", "iceberg,iceberg", "Must be a comma-separated list of formats"),
        ("delta.isolationLevel", "unknown", "Invalid string for IsolationLevel"),
        ("delta.constraints.positive", "id > 0", "DELTA_ADD_CONSTRAINTS"),
        ("delta.dataSkippingStatsColumns", "absent", "DELTA_COLUMN_NOT_FOUND_IN_SCHEMA"),
    ],
)
def test_clone_rejects_unsafe_catalog_properties(spark, tmp_path, key, value, error):
    source = _identifier(tmp_path / "src")
    dest = f"clone_{uuid.uuid4().hex}"
    dest_path = tmp_path / "dest"
    location = escape_sql_string_literal(str(dest_path))
    spark.sql(f"CREATE TABLE {source} (id INT) USING DELTA")
    spark.sql(f"INSERT INTO {source} VALUES (-1)")
    properties = f"TBLPROPERTIES ('{key}' = '{value}')"
    try:
        with _settings(spark, **{"spark.databricks.delta.allowArbitraryProperties.enabled": "true"}):
            with pytest.raises(PySparkException, match=error):
                spark.sql(f"CREATE TABLE {dest} SHALLOW CLONE {source} {properties} LOCATION '{location}'").collect()
            assert not spark.catalog.tableExists(dest)
            assert not dest_path.exists()

            spark.sql(f"CREATE TABLE {dest} (id INT) USING DELTA LOCATION '{location}'")
            spark.sql(f"INSERT INTO {dest} VALUES (2)")
            rows, schema, before = spark.table(dest).collect(), spark.table(dest).schema, _tree(dest_path)
            before_properties = dict(spark.sql(f"SHOW TBLPROPERTIES {dest}").collect())
            with pytest.raises(PySparkException, match=error):
                spark.sql(f"REPLACE TABLE {dest} SHALLOW CLONE {source} {properties}").collect()
            _assert_unchanged(spark, dest, dest_path, before, rows, schema)
            assert dict(spark.sql(f"SHOW TBLPROPERTIES {dest}").collect()) == before_properties
        spark.sql(f"INSERT INTO {dest} VALUES (3)")
        assert [r.id for r in spark.table(dest).orderBy("id").collect()] == [2, 3]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {dest}")


@pytest.mark.parametrize(
    ("properties", "duplicate"),
    [
        ("'tag'='a', 'tag'='b'", "`tag`"),
        ("tag='a', 'tag'='a'", "`tag`"),
        ("'delta.appendOnly'='true', 'delta.appendOnly'='false'", "`delta`.`appendOnly`"),
    ],
)
def test_clone_rejects_duplicate_property_keys(spark, tmp_path, properties, duplicate):
    source, dest = [_identifier(tmp_path / name) for name in ("source", "dest")]
    spark.sql(f"CREATE TABLE {source} (id INT) USING DELTA")
    spark.sql(f"INSERT INTO {source} VALUES (1)")
    statement = f"{dest} SHALLOW CLONE {source} TBLPROPERTIES ({properties})"
    with pytest.raises(PySparkException, match="DUPLICATE_KEY") as exc:
        spark.sql(f"CREATE TABLE {statement}").collect()
    assert duplicate in str(exc.value)
    assert not (tmp_path / "dest").exists()

    spark.sql(f"CREATE TABLE {dest} SHALLOW CLONE {source} TBLPROPERTIES ('tag'='a', 'TAG'='b')")
    configuration = _effective(tmp_path / "dest", "metaData")["configuration"]
    assert (configuration["tag"], configuration["TAG"]) == ("a", "b")
    spark.sql(f"INSERT INTO {dest} VALUES (2)")
    before = _tree(tmp_path / "dest")
    for verb in ("REPLACE TABLE", "CREATE OR REPLACE TABLE", "CREATE TABLE IF NOT EXISTS"):
        with pytest.raises(PySparkException, match="DUPLICATE_KEY"):
            spark.sql(f"{verb} {statement}").collect()
        assert _tree(tmp_path / "dest") == before
    assert [row.id for row in spark.table(dest).orderBy("id").collect()] == [1, 2]


@pytest.mark.parametrize(("checkpoint", "indexed"), [(1, -1), (10, 0), (2147483647, 2147483647)])
def test_clone_integer_overrides_allow_valid_bounds(spark, tmp_path, checkpoint, indexed):
    source, dest = [_identifier(tmp_path / name) for name in ("source", "dest")]
    spark.sql(f"CREATE TABLE {source} (id INT) USING DELTA")
    spark.sql(
        f"CREATE TABLE {dest} SHALLOW CLONE {source} TBLPROPERTIES ("
        f"'delta.checkpointInterval'='{checkpoint}', 'delta.dataSkippingNumIndexedCols'='{indexed}')"
    )
    properties = _effective(tmp_path / "dest", "metaData")["configuration"]
    assert properties["delta.checkpointInterval"] == str(checkpoint)
    assert properties["delta.dataSkippingNumIndexedCols"] == str(indexed)
    spark.sql(f"INSERT INTO {dest} VALUES (42)")
    assert [row.id for row in spark.table(dest).collect()] == [42]


@pytest.mark.integration
def test_clone_isolation_overrides_allow_delta_spark_writes(spark, delta_jvm_spark, tmp_path):
    source, dest = [_identifier(tmp_path / name) for name in ("source", "dest")]
    spark.sql(f"CREATE TABLE {source} (id INT) USING DELTA")
    spark.sql(f"INSERT INTO {source} VALUES (1)")
    for verb, value, expected in [
        ("CREATE", "write_serializable", "WriteSerializable"),
        ("REPLACE", "SnApShOt_IsOlAtIoN", "SnapshotIsolation"),
    ]:
        spark.sql(f"{verb} TABLE {dest} SHALLOW CLONE {source} TBLPROPERTIES ('DELTA.ISOLATIONLEVEL'='{value}')")
        properties = _effective(tmp_path / "dest", "metaData")["configuration"]
        assert properties["delta.isolationLevel"] == expected
        delta_jvm_spark.sql(f"INSERT INTO {dest} VALUES (2)")
        assert [row.id for row in spark.table(dest).orderBy("id").collect()] == [1, 2]


def test_clone_canonicalizes_inherited_isolation_without_changing_source(spark, tmp_path):
    source, dest = [_identifier(tmp_path / name) for name in ("source", "dest")]
    spark.sql(f"CREATE TABLE {source} (id INT) USING DELTA")
    # Older Sail versions persisted the accepted alias verbatim.
    log = tmp_path / "source" / "_delta_log" / f"{0:020d}.json"
    actions = _commits(tmp_path / "source")[0]
    metadata = next(action["metaData"] for action in actions if "metaData" in action)
    metadata["configuration"]["delta.isolationLevel"] = "write_serializable"
    log.write_text("".join(f"{json.dumps(action)}\n" for action in actions))
    log.with_suffix(".crc").unlink(missing_ok=True)
    before = _tree(tmp_path / "source")
    spark.sql(f"CREATE TABLE {dest} SHALLOW CLONE {source}")
    assert _effective(tmp_path / "dest", "metaData")["configuration"]["delta.isolationLevel"] == "WriteSerializable"
    assert _tree(tmp_path / "source") == before


# SPDX-SnippetBegin
# SPDX-License-Identifier: Apache-2.0
# SPDX-SnippetComment: Credit: https://github.com/delta-io/delta/blob/v4.4.0/spark/src/test/scala/org/apache/spark/sql/delta/stats/StatsCollectionSuite.scala#L505-L635
def test_clone_stats_columns_use_logical_schema(spark, tmp_path):
    source = _identifier(tmp_path / "src")
    dest = _identifier(tmp_path / "dest")
    name = f"stats_src_{uuid.uuid4().hex}"
    location = escape_sql_string_literal(str(tmp_path / "src"))
    try:
        spark.sql(
            f"CREATE TABLE {name} (id INT, s STRUCT<x:INT, b:BOOLEAN>, b BOOLEAN, p INT) "
            f"USING DELTA PARTITIONED BY (p) LOCATION '{location}' TBLPROPERTIES ('delta.columnMapping.mode'='name')"
        )
        spark.sql(f"ALTER TABLE {name} ADD COLUMNS (new_field INT)")
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")
    statement = f"CREATE TABLE {dest} SHALLOW CLONE {source} VERSION AS OF 0 TBLPROPERTIES"
    for columns, error in [
        ("new_field", "DELTA_COLUMN_NOT_FOUND_IN_SCHEMA"),
        ("s.missing", "DELTA_COLUMN_NOT_FOUND_IN_SCHEMA"),
        ("id.x", "DELTA_COLUMN_PATH_NOT_NESTED"),
        ("p", "DELTA_COLUMN_DATA_SKIPPING_NOT_SUPPORTED_PARTITIONED_COLUMN"),
        ("b", "DELTA_COLUMN_DATA_SKIPPING_NOT_SUPPORTED_TYPE"),
        ("s,s.x", "DELTA_DUPLICATE_DATA_SKIPPING_COLUMNS"),
    ]:
        with pytest.raises(PySparkException, match=error):
            spark.sql(f"{statement} ('delta.dataSkippingStatsColumns'='{columns}')").collect()
        assert not (tmp_path / "dest").exists()

    spark.sql(f"{statement} ('delta.dataSkippingStatsColumns'='ID,S.X,s.b')")
    assert _effective(tmp_path / "dest", "metaData")["configuration"]["delta.dataSkippingStatsColumns"] == "ID,S.X,s.b"
    spark.sql(f"INSERT INTO {dest} VALUES (1, named_struct('x', 2, 'b', true), false, 4)")
    assert [tuple(r) for r in spark.sql(f"SELECT id, s.x, s.b, b, p FROM {dest}").collect()] == [(1, 2, True, False, 4)]


# SPDX-SnippetEnd


def test_clone_stats_columns_with_mixed_case(spark, tmp_path):
    source, dest = [_identifier(tmp_path / name) for name in ("source", "dest")]
    key = "delta.dataSkippingStatsColumns"
    inherited = "id,FLAG,ARR,M,PAYLOAD,s.PAYLOAD"
    spark.sql(
        f"CREATE TABLE {source} (id INT, flag BOOLEAN, arr ARRAY<INT>, m MAP<STRING,INT>, "
        f"payload BINARY, s STRUCT<payload:BINARY>) USING DELTA TBLPROPERTIES ('{key}'='{inherited}')"
    )
    spark.sql(f"INSERT INTO {source} VALUES (1, true, array(2), map('a', 3), X'04', named_struct('payload', X'05'))")
    spark.sql(f"CREATE TABLE {dest} SHALLOW CLONE {source}")
    assert _effective(tmp_path / "dest", "metaData")["configuration"][key] == inherited
    copied = json.loads(_effective(tmp_path / "dest", "add")["stats"])
    assert copied["nullCount"] == {"id": 0, "flag": 0, "arr": 0, "m": 0, "payload": 0, "s": {"payload": 0}}

    before = _tree(tmp_path / "dest")
    for column in ("flag", "arr", "m", "payload"):
        with pytest.raises(PySparkException, match="DELTA_COLUMN_DATA_SKIPPING_NOT_SUPPORTED_TYPE"):
            spark.sql(f"REPLACE TABLE {dest} SHALLOW CLONE {source} TBLPROPERTIES ('{key}'='id,{column}')").collect()
        assert _tree(tmp_path / "dest") == before

    override = "id,FlAg,ArR,M,PaYlOaD,S.payload"
    spark.sql(f"REPLACE TABLE {dest} SHALLOW CLONE {source} TBLPROPERTIES ('{key}'='{override}')")
    assert _effective(tmp_path / "dest", "metaData")["configuration"][key] == override
    spark.sql(f"INSERT INTO {dest} VALUES (2, NULL, NULL, NULL, NULL, named_struct('payload', CAST(NULL AS BINARY)))")
    stats = json.loads(_effective(tmp_path / "dest", "add")["stats"])
    assert stats["minValues"] == stats["maxValues"] == {"id": 2}
    assert stats["nullCount"] == {"id": 0, "flag": 1, "arr": 1, "m": 1, "payload": 1, "s": {"payload": 1}}
    assert [r.id for r in spark.table(dest).orderBy("id").collect()] == [1, 2]


# SPDX-SnippetBegin
# SPDX-License-Identifier: Apache-2.0
# SPDX-SnippetComment: Credit: https://github.com/delta-io/delta/blob/v4.4.0/spark/src/main/scala/org/apache/spark/sql/delta/schema/SchemaUtils.scala#L840-L910
@pytest.mark.parametrize(
    ("override", "select_id"),
    [
        ("ID,ARR.element.X,M.value.X,M.key", True),
        ("id,arr.element,arr.element.x,m.key,m.key", True),
        ("arr.element,m.value,m.key", False),
        ("s.a.element.value.y,s.a.element.key", False),
        ("s,s.a.element.value.y", False),
    ],
)
def test_clone_stats_columns_in_collections(spark, tmp_path, override, select_id):
    source, dest = [_identifier(tmp_path / name) for name in ("source", "dest")]
    key = "delta.dataSkippingStatsColumns"
    inherited = "id,arr.element.x,m.value.x,m.key"
    spark.sql(
        f"CREATE TABLE {source} (id INT, arr ARRAY<STRUCT<x:INT>>, m MAP<STRING,STRUCT<x:INT>>, "
        "s STRUCT<a:ARRAY<MAP<STRING,STRUCT<y:INT>>>>) USING DELTA "
        f"TBLPROPERTIES ('{key}'='{inherited}')"
    )
    spark.sql(
        f"INSERT INTO {source} VALUES (1, array(named_struct('x', 2)), map('a', named_struct('x', 3)), "
        "named_struct('a', array(map('b', named_struct('y', 4)))))"
    )
    spark.sql(f"CREATE TABLE {dest} SHALLOW CLONE {source}")
    assert _effective(tmp_path / "dest", "metaData")["configuration"][key] == inherited
    spark.sql(f"REPLACE TABLE {dest} SHALLOW CLONE {source} TBLPROPERTIES ('{key}'='{override}')")
    assert _effective(tmp_path / "dest", "metaData")["configuration"][key] == override
    spark.sql(f"INSERT INTO {dest} VALUES (5, NULL, NULL, NULL)")
    stats = json.loads(_effective(tmp_path / "dest", "add")["stats"])
    assert stats["numRecords"] == 1
    # Spark validates element/key/value paths without collecting statistics for their values.
    for metric, value in [("minValues", 5), ("maxValues", 5), ("nullCount", 0)]:
        assert stats.get(metric, {}) == ({"id": value} if select_id else {})
    assert [r.id for r in spark.table(dest).orderBy("id").collect()] == [1, 5]


# SPDX-SnippetEnd


def test_clone_rejects_invalid_stats_columns_in_collections(spark, tmp_path):
    source, dest = [_identifier(tmp_path / name) for name in ("source", "dest")]
    spark.sql(f"CREATE TABLE {source} (id INT, a ARRAY<STRUCT<x:INT>>, m MAP<STRING,STRUCT<x:INT>>) USING DELTA")
    spark.sql(f"CREATE TABLE {dest} SHALLOW CLONE {source}")
    before = _tree(tmp_path / "dest")
    for path, error in [
        ("a.ELEMENT.x", "DELTA_INCORRECT_ARRAY_ACCESS_BY_NAME"),
        ("a.x", "DELTA_INCORRECT_ARRAY_ACCESS_BY_NAME"),
        ("m.Key", "DELTA_FOUND_MAP_TYPE_COLUMN"),
        ("m.VALUE.x", "DELTA_FOUND_MAP_TYPE_COLUMN"),
        ("m.x", "DELTA_FOUND_MAP_TYPE_COLUMN"),
        ("a.element.missing", "DELTA_COLUMN_NOT_FOUND_IN_SCHEMA"),
        ("m.key.x", "DELTA_COLUMN_PATH_NOT_NESTED"),
        ("m.value.x.bad", "DELTA_COLUMN_PATH_NOT_NESTED"),
        ("a", "DELTA_COLUMN_DATA_SKIPPING_NOT_SUPPORTED_TYPE"),
        ("m", "DELTA_COLUMN_DATA_SKIPPING_NOT_SUPPORTED_TYPE"),
        ("a.element.x,a.element.x", "DELTA_DUPLICATE_DATA_SKIPPING_COLUMNS"),
    ]:
        with pytest.raises(PySparkException, match=error):
            spark.sql(
                f"REPLACE TABLE {dest} SHALLOW CLONE {source} TBLPROPERTIES ('delta.dataSkippingStatsColumns'='{path}')"
            ).collect()
        assert _tree(tmp_path / "dest") == before


@pytest.mark.integration
@pytest.mark.parametrize(
    ("inherited", "override"),
    [
        ("2026_sales,id", "2026_sales"),
        ("id, /* financial */ 2026_sales", "2026_sales -- selected"),
        ("id, -- financial\n 2026_sales", "2026_sales /* outer /* nested */ */"),
    ],
    ids=["leading-digits", "block-comment", "line-comment"],
)
def test_clone_spark_stats_column_lists(spark, delta_jvm_spark, tmp_path, inherited, override):
    source, dest = [_identifier(tmp_path / name) for name in ("source", "dest")]
    key = "delta.dataSkippingStatsColumns"
    delta_jvm_spark.sql(
        f"CREATE TABLE {source} (id INT, `2026_sales` BIGINT) USING DELTA TBLPROPERTIES ('{key}'='{inherited}')"
    )
    delta_jvm_spark.sql(f"INSERT INTO {source} VALUES (1, 100), (2, NULL)")
    before = _tree(tmp_path / "source")

    spark.sql(f"CREATE TABLE {dest} SHALLOW CLONE {source}")
    assert _effective(tmp_path / "dest", "metaData")["configuration"][key] == inherited
    assert [tuple(row) for row in spark.sql(f"SELECT * FROM {dest} ORDER BY id").collect()] == [(1, 100), (2, None)]

    spark.sql(f"REPLACE TABLE {dest} SHALLOW CLONE {source} VERSION AS OF 1 TBLPROPERTIES ('{key}'='{override}')")
    assert _effective(tmp_path / "dest", "metaData")["configuration"][key] == override
    spark.sql(f"INSERT INTO {dest} VALUES (3, 250)")
    stats = json.loads(_effective(tmp_path / "dest", "add")["stats"])
    assert stats["minValues"] == stats["maxValues"] == {"2026_sales": 250}
    assert [tuple(row) for row in delta_jvm_spark.sql(f"SELECT * FROM {dest} ORDER BY id").collect()] == [
        (1, 100),
        (2, None),
        (3, 250),
    ]
    assert _tree(tmp_path / "source") == before


def test_clone_refresh_keeps_assigned_column_ids(spark, tmp_path):
    source = _identifier(tmp_path / "src")
    dest = f"clone_{uuid.uuid4().hex}"
    location = escape_sql_string_literal(str(tmp_path / "dest"))
    spark.sql(f"CREATE TABLE {source} (id INT) USING DELTA TBLPROPERTIES ('delta.columnMapping.mode' = 'name')")
    try:
        spark.sql(f"CREATE TABLE {dest} SHALLOW CLONE {source} LOCATION '{location}'")
        spark.sql(f"ALTER TABLE {dest} ADD COLUMNS (old_field INT)")
        spark.sql(f"REPLACE TABLE {dest} SHALLOW CLONE {source}")
        spark.sql(f"ALTER TABLE {dest} ADD COLUMNS (new_field INT)")
        metadata = [a["metaData"] for a in _actions(tmp_path / "dest") if "metaData" in a]
        assert [int(m["configuration"]["delta.columnMapping.maxColumnId"]) for m in metadata] == [1, 2, 2, 3]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {dest}")


def test_clone_refresh_skips_vacuumed_historical_files_in_cdf_footer_check(spark, tmp_path):
    source = f"clone_src_{uuid.uuid4().hex}"
    dest = f"clone_dst_{uuid.uuid4().hex}"
    source_loc = escape_sql_string_literal(str(tmp_path / "src"))
    dest_loc = escape_sql_string_literal(str(tmp_path / "dest"))
    try:
        spark.sql(
            f"CREATE TABLE {source} (id INT) USING DELTA LOCATION '{source_loc}' "
            "TBLPROPERTIES ('delta.columnMapping.mode' = 'name', 'delta.enableChangeDataFeed' = 'true')"
        )
        spark.sql(f"INSERT INTO {source} VALUES (1)")
        spark.sql(f"CREATE TABLE {dest} SHALLOW CLONE {source} LOCATION '{dest_loc}'")
        spark.sql(f"ALTER TABLE {dest} ADD COLUMNS (extra INT)")
        spark.sql(f"INSERT INTO {dest} VALUES (2, 20)")
        spark.sql(f"ALTER TABLE {dest} DROP COLUMN extra")
        spark.sql(f"REPLACE TABLE {dest} SHALLOW CLONE {source}")

        # Remove locally written historical data files as VACUUM would.
        local_parquet = [p for p in (tmp_path / "dest").rglob("*.parquet") if "_delta_log" not in p.parts]
        assert local_parquet
        for file in local_parquet:
            file.unlink()

        spark.sql(f"ALTER TABLE {source} ADD COLUMNS (fresh INT)")
        spark.sql(f"INSERT INTO {source} VALUES (3, 300)")
        spark.sql(f"REPLACE TABLE {dest} SHALLOW CLONE {source}")
        assert [tuple(r) for r in spark.table(dest).orderBy("id").collect()] == [(1, None), (3, 300)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {dest}")
        spark.sql(f"DROP TABLE IF EXISTS {source}")


def test_clone_refresh_enables_row_tracking_on_untracked_clone(spark, tmp_path):
    source = _identifier(tmp_path / "src")
    dest = _identifier(tmp_path / "dest")
    dest_path = tmp_path / "dest"
    spark.sql(f"CREATE TABLE {source} (id INT) USING DELTA")
    spark.sql(f"INSERT INTO {source} VALUES (1), (2)")
    spark.sql(f"CREATE TABLE {dest} SHALLOW CLONE {source}")

    spark.sql(f"REPLACE TABLE {dest} SHALLOW CLONE {source} TBLPROPERTIES ('delta.enableRowTracking' = 'true')")
    assert _effective(dest_path, "metaData")["configuration"]["delta.enableRowTracking"] == "true"

    commit1 = [
        json.loads(line)
        for line in (dest_path / "_delta_log" / "00000000000000000001.json").read_text().splitlines()
        if line
    ]
    commit1_adds = [a["add"] for a in commit1 if "add" in a]
    commit1_removes = [a["remove"] for a in commit1 if "remove" in a]
    assert len(commit1_removes) == 1
    assert len(commit1_adds) == 1
    assert commit1_adds[0]["path"] == commit1_removes[0]["path"]
    assert commit1_adds[0]["baseRowId"] == 0
    assert commit1_adds[0]["defaultRowCommitVersion"] == 1
    hwm = max(
        json.loads(a["domainMetadata"]["configuration"])["rowIdHighWaterMark"]
        for a in commit1
        if "domainMetadata" in a and a["domainMetadata"]["domain"] == "delta.rowTracking"
    )
    assert hwm == 1
    assert [r.id for r in spark.table(dest).orderBy("id").collect()] == [1, 2]

    spark.sql(f"INSERT INTO {dest} VALUES (3)")
    new_add = [a["add"] for a in _actions(dest_path) if "add" in a][-1]
    assert new_add["baseRowId"] > hwm
    assert new_add["defaultRowCommitVersion"] == 2
    assert [r.id for r in spark.table(dest).orderBy("id").collect()] == [1, 2, 3]


@pytest.mark.parametrize("mapping", ["none", "name"])
def test_clone_refresh_rejects_incompatible_cdf_after_empty_refresh(spark, tmp_path, mapping):
    first, second, dest = [_identifier(tmp_path / name) for name in ("first", "second", "dest")]
    properties = (
        f"USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true', 'delta.columnMapping.mode'='{mapping}')"
    )
    spark.sql(f"CREATE TABLE {first} (id BIGINT) {properties}")
    spark.sql(f"INSERT INTO {first} VALUES (1)")
    spark.sql(f"CREATE TABLE {second} (id BIGINT, val STRING NOT NULL) {properties}")
    spark.sql(f"INSERT INTO {second} VALUES (2, 'two')")

    spark.sql(f"CREATE TABLE {dest} SHALLOW CLONE {first}")
    spark.sql(f"REPLACE TABLE {dest} SHALLOW CLONE {first} VERSION AS OF 0")
    before = _tree(tmp_path / "dest")

    with pytest.raises(PySparkException, match="Change data feed cannot read incompatible schema"):
        spark.sql(f"REPLACE TABLE {dest} SHALLOW CLONE {second}").collect()
    if mapping == "none":
        with pytest.raises(PySparkException, match="Change data feed cannot read incompatible schema"):
            spark.sql(
                f"REPLACE TABLE {dest} SHALLOW CLONE {second} TBLPROPERTIES ('delta.enableChangeDataFeed'='false')"
            ).collect()
    assert _tree(tmp_path / "dest") == before


def test_clone_timestamp_as_of_preserves_historical_ict_after_disable(spark, tmp_path):
    source = f"clone_ict_src_{uuid.uuid4().hex}"
    dest = _identifier(tmp_path / "dest")
    source_path = tmp_path / "src"
    source_loc = escape_sql_string_literal(str(source_path))
    try:
        spark.sql(
            f"CREATE TABLE {source} (id INT) USING DELTA LOCATION '{source_loc}' "
            "TBLPROPERTIES ('delta.enableInCommitTimestamps' = 'true')"
        )
        spark.sql(f"INSERT INTO {source} VALUES (1)")
        commit1 = [
            json.loads(line)
            for line in (source_path / "_delta_log" / "00000000000000000001.json").read_text().splitlines()
            if line
        ]
        t1_ms = next(a["commitInfo"]["inCommitTimestamp"] for a in commit1 if "commitInfo" in a)
        spark.sql(f"INSERT INTO {source} VALUES (2)")
        spark.sql(f"ALTER TABLE {source} SET TBLPROPERTIES ('delta.enableInCommitTimestamps' = 'false')")

        # Retouch all commit JSON files to a future mtime so file mtimes cannot be used for v1.
        future = time.time() + 3600
        for log in (source_path / "_delta_log").glob("*.json"):
            os.utime(log, (future, future))

        ts1 = datetime.datetime.fromtimestamp(t1_ms / 1000, tz=datetime.timezone.utc).isoformat()
        spark.sql(f"CREATE TABLE {dest} SHALLOW CLONE {source} TIMESTAMP AS OF '{ts1}'")
        assert [r.id for r in spark.table(dest).orderBy("id").collect()] == [1]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {source}")


def test_clone_preserves_existing_deletion_vectors_when_dv_disabled(spark, tmp_path):
    source = f"clone_dv_src_{uuid.uuid4().hex}"
    dest = _identifier(tmp_path / "dest")
    source_path = tmp_path / "src"
    source_loc = escape_sql_string_literal(str(source_path))
    try:
        spark.sql(
            f"CREATE TABLE {source} (id INT) USING DELTA LOCATION '{source_loc}' "
            "TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')"
        )
        spark.sql(f"INSERT INTO {source} VALUES (1), (2), (3)")
        spark.sql(f"DELETE FROM {source} WHERE id = 2")
        # Confirm an active deletion vector exists before disabling the property.
        assert any("deletionVector" in a["add"] for a in _actions(source_path) if "add" in a)
        spark.sql(f"ALTER TABLE {source} SET TBLPROPERTIES ('delta.enableDeletionVectors' = 'false')")

        spark.sql(f"CREATE TABLE {dest} SHALLOW CLONE {source}")
        assert _effective(tmp_path / "dest", "metaData")["configuration"]["delta.enableDeletionVectors"] == "false"
        assert [r.id for r in spark.table(dest).orderBy("id").collect()] == [1, 3]

        # Refreshing when a new DV-bearing file appears in source (after re-enabling and disabling) also works.
        spark.sql(f"ALTER TABLE {source} SET TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')")
        spark.sql(f"INSERT INTO {source} VALUES (4), (5)")
        spark.sql(f"DELETE FROM {source} WHERE id = 4")
        spark.sql(f"ALTER TABLE {source} SET TBLPROPERTIES ('delta.enableDeletionVectors' = 'false')")
        spark.sql(f"REPLACE TABLE {dest} SHALLOW CLONE {source}")
        assert _effective(tmp_path / "dest", "metaData")["configuration"]["delta.enableDeletionVectors"] == "false"
        assert [r.id for r in spark.table(dest).orderBy("id").collect()] == [1, 3, 5]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {source}")


def test_clone_protocol_overrides_do_not_downgrade_existing_protocol(spark, tmp_path):
    source, dest = [_identifier(tmp_path / name) for name in ("source", "dest")]
    spark.sql(f"CREATE TABLE {source} (id INT) USING DELTA")
    spark.sql(f"INSERT INTO {source} VALUES (1)")
    # Rewrite source commit 0 protocol to a valid 3/7 table-features protocol with only legacy-equivalent features.
    commit0 = tmp_path / "source" / "_delta_log" / "00000000000000000000.json"
    lines = []
    for line in commit0.read_text().splitlines():
        action = json.loads(line)
        if "protocol" in action:
            action["protocol"] = {
                "minReaderVersion": 3,
                "minWriterVersion": 7,
                "readerFeatures": [],
                "writerFeatures": ["appendOnly", "invariants"],
            }
        lines.append(json.dumps(action))
    commit0.write_text("\n".join(lines) + "\n")
    assert _effective(tmp_path / "source", "protocol")["minReaderVersion"] == 3
    assert _effective(tmp_path / "source", "protocol")["minWriterVersion"] == 7

    spark.sql(
        f"CREATE TABLE {dest} SHALLOW CLONE {source} "
        "TBLPROPERTIES ('delta.minReaderVersion' = '1', 'delta.minWriterVersion' = '2')"
    )
    protocol = _effective(tmp_path / "dest", "protocol")
    assert protocol["minReaderVersion"] == 3
    assert protocol["minWriterVersion"] == 7
    assert [r.id for r in spark.table(dest).collect()] == [1]


def test_clone_checkpoint_protection_is_local_to_destination(spark, tmp_path):
    src = tmp_path / "source"
    dst = tmp_path / "destination"
    source = _identifier(src)
    destination = _identifier(dst)
    marker = "delta.requireCheckpointProtectionBeforeVersion"
    props = "TBLPROPERTIES ('delta.enableDeletionVectors'='true')"
    spark.sql(f"CREATE TABLE {source} (id INT) USING delta {props}")
    spark.sql(f"INSERT INTO {source} VALUES (1)")
    spark.sql(f"ALTER TABLE {source} DROP FEATURE deletionVectors")
    source_boundary = _effective(src, "metaData")["configuration"][marker]
    before = _tree(src)

    spark.sql(f"CREATE TABLE {destination} SHALLOW CLONE {source}")
    assert set(_commits(dst)) == {0}
    assert "checkpointProtection" in _effective(dst, "protocol")["writerFeatures"]
    assert marker not in _effective(dst, "metaData")["configuration"]
    spark.sql(f"ALTER TABLE {destination} DROP FEATURE checkpointProtection TRUNCATE HISTORY")
    assert "checkpointProtection" not in _effective(dst, "protocol").get("writerFeatures", [])
    assert spark.sql(f"SELECT * FROM {destination}").collect() == [(1,)]

    spark.sql(f"ALTER TABLE {destination} SET TBLPROPERTIES ('delta.enableDeletionVectors'='true')")
    spark.sql(f"ALTER TABLE {destination} DROP FEATURE deletionVectors")
    destination_boundary = _effective(dst, "metaData")["configuration"][marker]
    assert destination_boundary != source_boundary
    spark.sql(f"CREATE OR REPLACE TABLE {destination} SHALLOW CLONE {source}")
    assert _effective(dst, "metaData")["configuration"][marker] == destination_boundary
    assert spark.sql(f"SELECT * FROM {destination}").collect() == [(1,)]
    assert _tree(src) == before
