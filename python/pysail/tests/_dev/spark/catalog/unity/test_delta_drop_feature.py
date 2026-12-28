# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608
from __future__ import annotations

import os

import pytest

from pysail.testing.spark.session import spark_session_factory
from pysail.tests._dev.spark.catalog.unity.conftest import (
    _delta_api_table,
    _location_to_path,
    _rows,
    _table_location,
)
from pysail.tests._dev.spark.delta.utils import _active_files, _commits, _effective, _tree


@pytest.mark.parametrize("kind", ["managed", "external"])
def test_unity_drop_feature(spark, database, unity_storage_root, unity_rest_url, unity_uses_delta_api, kind):
    table = f"{database}.drop_feature"
    managed = kind == "managed"
    location = "" if managed else f"LOCATION '{(unity_storage_root / database / 'drop_feature').as_uri()}'"
    spark.sql(
        f"CREATE TABLE {table} (id INT) USING delta {location} TBLPROPERTIES ('delta.enableDeletionVectors'='true')"
    )
    spark.sql(f"INSERT INTO {table} VALUES (1),(2),(3)")
    spark.sql(f"DELETE FROM {table} WHERE id=2")
    path = _location_to_path(_table_location(spark, table))
    before = _tree(path)
    drop = f"ALTER TABLE {table} DROP FEATURE deletionVectors"
    if managed:
        # UC requires the deletionVectors protocol feature. Refuse before the first cleanup commit.
        with pytest.raises(Exception, match="catalog-managed"):
            spark.sql(drop).collect()
        assert _tree(path) == before
        assert spark.sql(f"DESCRIBE HISTORY {table}").first().version == 2
        if unity_uses_delta_api:
            assert _delta_api_table(unity_rest_url, table)["latest-table-version"] == 2
    else:
        spark.sql(drop).collect()
        protocol = _effective(path, "protocol")
        assert "deletionVectors" not in protocol["writerFeatures"]
        assert "checkpointProtection" in protocol["writerFeatures"]
        assert spark.sql(f"DESCRIBE HISTORY {table}").first().operation == "DROP FEATURE"
    assert _rows(spark, f"SELECT * FROM {table} ORDER BY id") == [(1,), (3,)]
    assert _rows(spark, f"SELECT * FROM {table} VERSION AS OF 1 ORDER BY id") == [(1,), (2,), (3,)]

    if not managed:
        truncate = f"ALTER TABLE {table} DROP FEATURE checkpointProtection TRUNCATE HISTORY"
        protected = max(_commits(path))
        with pytest.raises(Exception, match="DELTA_FEATURE_DROP_CHECKPOINT_PROTECTION_WAIT_FOR_RETENTION_PERIOD"):
            spark.sql(truncate).collect()
        assert _effective(path, "metaData")["configuration"]["delta.requireCheckpointProtectionBeforeVersion"] == str(
            protected
        )
        assert _rows(spark, f"SELECT * FROM {table} VERSION AS OF 1 ORDER BY id") == [(1,), (2,), (3,)]
        for entry in (path / "_delta_log").iterdir():
            if entry.is_file():
                os.utime(entry, (1, 1))
        spark.sql(truncate).collect()
        assert min(_commits(path)) >= protected
        assert "checkpointProtection" not in _effective(path, "protocol").get("writerFeatures", [])
        assert "delta.requireCheckpointProtectionBeforeVersion" not in _effective(path, "metaData")["configuration"]
        spark.sql(f"INSERT INTO {table} VALUES (4)")
        assert _rows(spark, f"SELECT * FROM {table} ORDER BY id") == [(1,), (3,), (4,)]


# SPDX-SnippetBegin
# SPDX-License-Identifier: Apache-2.0
# SPDX-SnippetComment: Credit: https://github.com/delta-io/delta/blob/v4.5.0/spark/src/test/scala/org/apache/spark/sql/delta/DeltaFastDropFeatureSuite.scala#L685-L731
def test_unity_external_drop_after_purge(spark, remote, database, unity_storage_root):
    table = f"{database}.purged"
    path = unity_storage_root / database / "purged"
    spark.sql(
        f"CREATE TABLE {table} (id INT) USING delta LOCATION '{path.as_uri()}' "
        "TBLPROPERTIES ('delta.enableDeletionVectors'='true', 'delta.enableChangeDataFeed'='true')"
    )
    spark.sql(f"INSERT INTO {table} VALUES (1),(2),(3)")
    spark.sql(f"DELETE FROM {table} WHERE id=2")
    [vector] = path.rglob("deletion_vector_*.bin")
    spark.sql(f"ALTER TABLE {table} UNSET TBLPROPERTIES ('delta.enableDeletionVectors')")
    spark.sql(f"REORG TABLE {table} APPLY (PURGE)")
    active = _active_files(path)
    assert active
    assert all(add.deletionVector is None for add in active)
    version = max(_commits(path))

    spark.sql(f"ALTER TABLE {table} DROP FEATURE deletionVectors")
    assert _active_files(path) == active
    [tombstone] = [
        action["remove"]
        for v, actions in _commits(path).items()
        if v > version
        for action in actions
        if "remove" in action
    ]
    assert tombstone["path"] == vector.relative_to(path).as_posix()
    assert tombstone["dataChange"] is False
    with spark_session_factory(remote) as sessions:
        reader = sessions.create()
        assert _rows(reader, f"SELECT * FROM table_changes('{table}', {version + 1})") == []
        assert _rows(reader, f"SELECT * FROM {table} VERSION AS OF 2 ORDER BY id") == [(1,), (3,)]
        assert _rows(reader, f"SELECT * FROM {table} ORDER BY id") == [(1,), (3,)]

        reader.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('delta.enableDeletionVectors'='true')")
        reader.sql(f"DELETE FROM {table} WHERE id=1")
        reader.sql(f"ALTER TABLE {table} DROP FEATURE deletionVectors")
        assert _rows(reader, f"SELECT id, _change_type FROM table_changes('{table}', {version + 1})") == [(1, "delete")]
        assert _rows(reader, f"SELECT * FROM {table}") == [(3,)]

    # Each drop must tombstone only newly retired vectors.
    vectors = sorted(file.relative_to(path).as_posix() for file in path.rglob("deletion_vector_*.bin"))
    assert len(vectors) == 2
    tombstones = sorted(
        action["remove"]["path"]
        for actions in _commits(path).values()
        for action in actions
        if "remove" in action and action["remove"]["path"] in vectors
    )
    assert tombstones == vectors


# SPDX-SnippetEnd
