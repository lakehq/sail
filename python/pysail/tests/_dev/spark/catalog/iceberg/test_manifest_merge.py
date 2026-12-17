# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: F811, S608
"""Commit-time manifest merging through an Iceberg REST catalog."""

from concurrent.futures import ThreadPoolExecutor
from urllib.parse import urlsplit

import pytest
from pyiceberg.manifest import ManifestContent, ManifestEntryStatus

from pysail.testing.spark.session import spark_session_factory
from pysail.tests._dev.spark.catalog.iceberg.test_commit import (
    HTTP_CONFLICT,
    _s3_object_keys,
    commit_gate_proxy,  # noqa: F401
    gated_remote,  # noqa: F401
)
from pysail.tests._dev.spark.catalog.iceberg.test_lakehouse_ddl import reference_catalog  # noqa: F401


@pytest.fixture
def table(spark):
    spark.sql("CREATE NAMESPACE manifest_merge")
    try:
        yield "manifest_merge.events"
    finally:
        spark.sql("DROP NAMESPACE manifest_merge CASCADE")


@pytest.mark.parametrize(
    ("enabled", "target", "expected"),
    [
        pytest.param("true", "8388608", [(1, 2)], id="at-min-count"),
        pytest.param("false", "8388608", [(1, 0)] * 3, id="disabled"),
        pytest.param("true", "1", [(1, 0)] * 3, id="over-size-limit"),
        pytest.param("true", None, [(1, 0), (0, 2)], id="oldest-bin-exact-fit"),
    ],
)
def test_rest_manifest_merge_thresholds(spark, reference_catalog, table, enabled, target, expected):
    spark.sql(f"""CREATE TABLE {table} (id BIGINT) USING iceberg
        TBLPROPERTIES ('format-version'='2', 'commit.manifest.min-count-to-merge'='3')""")
    for value in (1, 2):
        spark.sql(f"INSERT INTO {table} VALUES ({value})")
    before = reference_catalog.load_table(table)
    original = before.current_snapshot().manifests(before.io)
    assert len(original) == 2
    files = {e.sequence_number: e.data_file.file_path for m in original for e in m.fetch_manifest_entry(before.io)}

    # A different client can change the packing policy between Sail commits.
    with before.transaction() as transaction:
        transaction.set_properties(
            {
                "commit.manifest-merge.enabled": enabled,
                "commit.manifest.target-size-bytes": target or str(sum(m.manifest_length for m in original)),
            }
        )
    previous_location = before.metadata_location
    spark.sql(f"INSERT INTO {table} VALUES (3)")

    after = reference_catalog.load_table(table)
    assert after.metadata_location != previous_location
    assert after.metadata.metadata_log[-1].metadata_file == previous_location
    snapshot = after.current_snapshot()
    assert snapshot.parent_snapshot_id == before.current_snapshot().snapshot_id
    assert after.refs()["main"].snapshot_id == snapshot.snapshot_id
    manifests = snapshot.manifests(after.io)
    assert [(m.added_files_count, m.existing_files_count) for m in manifests] == expected
    entries = [e for m in manifests for e in m.fetch_manifest_entry(after.io, discard_deleted=False)]
    assert sorted((e.sequence_number, e.file_sequence_number, e.snapshot_id) for e in entries) == [
        (i, i, s.snapshot_id) for i, s in enumerate(after.snapshots(), 1)
    ]
    assert sum(e.status == ManifestEntryStatus.EXISTING for e in entries) == sum(count for _, count in expected)
    assert files.items() <= {e.sequence_number: e.data_file.file_path for e in entries}.items()
    assert sorted(after.scan().to_arrow()["id"].to_pylist()) == [1, 2, 3]
    for i, s in enumerate(after.snapshots(), 1):
        rows = spark.sql(f"SELECT id FROM {table} VERSION AS OF {s.snapshot_id} ORDER BY id")
        assert [row.id for row in rows.collect()] == list(range(1, i + 1))


def test_rest_manifest_merge_across_partition_specs(spark, reference_catalog, table):
    spark.sql(f"""CREATE TABLE {table} (id BIGINT, p STRING) USING iceberg
        TBLPROPERTIES ('format-version'='2', 'commit.manifest.min-count-to-merge'='2')""")
    spark.sql(f"INSERT INTO {table} VALUES (1, 'a')")
    before = reference_catalog.load_table(table)
    (original,) = before.current_snapshot().manifests(before.io)
    spark.sql(f"ALTER TABLE {table} ADD PARTITION FIELD p")
    spark.sql(f"INSERT INTO {table} VALUES (2, 'b')")
    spark.sql(f"INSERT INTO {table} VALUES (3, 'c')")
    after = reference_catalog.load_table(table)
    merged, retained = after.current_snapshot().manifests(after.io)
    assert retained.manifest_path == original.manifest_path
    assert retained.partition_spec_id == 0
    assert (merged.partition_spec_id, merged.added_files_count, merged.existing_files_count) == (1, 1, 1)
    assert sorted(after.scan().to_arrow()["id"].to_pylist()) == [1, 2, 3]
    assert [row.id for row in spark.table(table).where("p IN ('a', 'c')").orderBy("id").collect()] == [1, 3]


def test_rest_manifest_merge_reloads_policy_on_retry(
    spark, reference_catalog, table, gated_remote, commit_gate_proxy, seaweedfs_host_endpoint
):
    spark.sql(f"""CREATE TABLE {table} (id BIGINT) USING iceberg
        TBLPROPERTIES ('format-version'='2', 'commit.manifest.min-count-to-merge'='2')""")
    spark.sql(f"INSERT INTO {table} VALUES (1)")
    _, gate = commit_gate_proxy
    gate.arm(*table.split("."))
    with spark_session_factory(gated_remote) as sessions, ThreadPoolExecutor(max_workers=1) as pool:
        slow = sessions.create()
        pending = pool.submit(lambda: slow.sql(f"INSERT INTO {table} VALUES (3)").collect())
        try:
            assert gate.arrived.wait(timeout=60)
            spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('commit.manifest-merge.enabled'='false')")
            spark.sql(f"INSERT INTO {table} VALUES (2)")
            concurrent = reference_catalog.load_table(table)
        finally:
            gate.release.set()
        pending.result(timeout=60)

    assert gate.response_status == HTTP_CONFLICT
    after = reference_catalog.load_table(table)
    snapshot = after.current_snapshot()
    assert snapshot.parent_snapshot_id == concurrent.current_snapshot().snapshot_id
    assert len(snapshot.manifests(after.io)) == 3
    assert sorted(after.scan().to_arrow()["id"].to_pylist()) == [1, 2, 3]

    # The rejected merge must leave no manifest or manifest list outside the committed history.
    avro = {s.manifest_list for s in after.snapshots()}
    avro.update(m.manifest_path for s in after.snapshots() for m in s.manifests(after.io))
    objects = _s3_object_keys(seaweedfs_host_endpoint, after.location())
    assert {key for key in objects if key.endswith(".avro")} == {urlsplit(path).path.lstrip("/") for path in avro}


def test_rest_manifest_merge_separates_delete_files(spark, reference_catalog, table):
    spark.sql(f"""CREATE TABLE {table} (id BIGINT) USING iceberg TBLPROPERTIES (
        'format-version'='2', 'write.delete.mode'='merge-on-read', 'commit.manifest.min-count-to-merge'='2')""")
    spark.sql(f"INSERT INTO {table} VALUES (1), (2)")
    spark.sql(f"INSERT INTO {table} VALUES (3), (4)")
    spark.sql(f"DELETE FROM {table} WHERE id=1")
    before = reference_catalog.load_table(table)
    spark.sql(f"DELETE FROM {table} WHERE id=3")
    after = reference_catalog.load_table(table)
    manifests = after.current_snapshot().manifests(after.io)
    assert [(m.content, m.added_files_count, m.existing_files_count) for m in manifests] == [
        (ManifestContent.DATA, 1, 1),
        (ManifestContent.DELETES, 1, 1),
    ]
    assert sorted(after.scan().to_arrow()["id"].to_pylist()) == [2, 4]
    previous = before.current_snapshot().snapshot_id
    history = spark.sql(f"SELECT id FROM {table} VERSION AS OF {previous} ORDER BY id")
    assert [row.id for row in history.collect()] == [2, 3, 4]
