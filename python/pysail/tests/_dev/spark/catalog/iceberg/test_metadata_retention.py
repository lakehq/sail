# SPDX-License-Identifier: Apache-2.0
# SPDX-FileComment: Credit: https://github.com/apache/iceberg/blob/3fabf2a2421062cf45b7822adfd3b6d874d1a5db/core/src/test/java/org/apache/iceberg/catalog/CatalogTests.java#L3314-L3364

# ruff: noqa: S608
"""The REST server owns its metadata log and post-commit cleanup."""

import json
from concurrent.futures import ThreadPoolExecutor

import pyarrow as pa
import pytest
from pyspark.errors import PySparkException

from pysail.testing.spark.session import spark_session_factory
from pysail.tests._dev.spark.catalog.iceberg import test_commit, test_lakehouse_ddl
from pysail.tests._dev.spark.catalog.iceberg.test_commit import HTTP_CONFLICT, NAMESPACE, _load_table, _s3_object_keys

namespace = test_commit.namespace
commit_gate_proxy = test_commit.commit_gate_proxy
gated_remote = test_commit.gated_remote
reference_catalog = test_lakehouse_ddl.reference_catalog

MAX = "write.metadata.previous-versions-max"
DELETE = "write.metadata.delete-after-commit.enabled"


def _metadata_files(endpoint, table):
    files = {}
    for key in _s3_object_keys(endpoint, table.location()):
        if key.endswith(".metadata.json"):
            uri = f"s3://icebergdata/{key}"
            with table.io.new_input(uri).open() as source:
                files[uri] = source.read()
    return files


@pytest.mark.parametrize("cleanup", [False, True])
def test_rest_metadata_retention(spark, reference_catalog, iceberg_rest_endpoint, seaweedfs_host_endpoint, cleanup):
    name = f"retention_{str(cleanup).lower()}"
    table = f"{NAMESPACE}.{name}"
    previous = []
    versions = []

    def check(retained):
        nonlocal previous
        response = _load_table(iceberg_rest_endpoint, name)
        current = response["metadata-location"]
        metadata = response["metadata"]
        reference = reference_catalog.load_table(table)
        assert reference.metadata_location == current
        assert metadata.get("metadata-log", []) == previous
        log = spark.table(f"{table}.metadata_log_entries").collect()
        assert {row.file for row in log} == {current} | {entry["metadata-file"] for entry in previous}
        actual = _metadata_files(seaweedfs_host_endpoint, reference)
        assert current not in dict(versions)
        versions.append((current, actual[current]))
        assert json.loads(actual[current]) == metadata
        previous = [{"metadata-file": current, "timestamp-ms": metadata["last-updated-ms"]}]
        assert actual == dict(versions[i] for i in retained)

    spark.sql(f"CREATE TABLE {table} (id BIGINT) USING iceberg TBLPROPERTIES ('{MAX}'='1', '{DELETE}'='false')")
    check([0])
    spark.sql(f"INSERT INTO {table} VALUES (1)")
    check([0, 1])
    spark.sql(f"INSERT INTO {table} VALUES (2)")
    check([0, 1, 2])

    # The first file was evicted before cleanup was enabled and must never be swept.
    with reference_catalog.load_table(table).transaction() as txn:
        txn.set_properties({DELETE: str(cleanup).lower(), "marker": "external"})
    check([0, 2, 3] if cleanup else [0, 1, 2, 3])
    spark.sql(f"INSERT INTO {table} SELECT id FROM range(3, 4, 1, 4)")
    check([0, 3, 4] if cleanup else [0, 1, 2, 3, 4])
    assert sorted(spark.table(table).collect()) == [(1,), (2,), (3,)]
    assert sorted(reference_catalog.load_table(table).scan().to_arrow()["id"].to_pylist()) == [1, 2, 3]


@pytest.mark.parametrize("applied", [False, True])
def test_rest_cleanup_after_lost_response(
    spark, reference_catalog, seaweedfs_host_endpoint, gated_remote, commit_gate_proxy, applied
):
    name = f"retention_unknown_{str(applied).lower()}"
    table = f"{NAMESPACE}.{name}"
    spark.sql(f"CREATE TABLE {table} (id BIGINT) USING iceberg TBLPROPERTIES ('{MAX}'='1')")
    spark.sql(f"INSERT INTO {table} VALUES (1)")
    before = reference_catalog.load_table(table)
    files = _metadata_files(seaweedfs_host_endpoint, before)
    assert len(files) == 2
    _, gate = commit_gate_proxy
    gate.arm(NAMESPACE, name, snapshot_only=False)
    gate.apply_commit = applied
    gate.response_fault = "disconnect"
    gate.release.set()
    with spark_session_factory(gated_remote) as sessions, pytest.raises(PySparkException, match="commit state unknown"):
        sessions.create().sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('{DELETE}'='true')").collect()

    assert gate.request_count == 1
    after = reference_catalog.load_table(table)
    actual = _metadata_files(seaweedfs_host_endpoint, after)
    if applied:
        assert after.properties[DELETE] == "true"
        assert after.metadata_location == gate.response["metadata-location"]
        assert json.loads(actual[after.metadata_location]) == gate.response["metadata"]
        assert after.metadata_location not in files
        assert set(actual) == {before.metadata_location, after.metadata_location}
        assert actual[before.metadata_location] == files[before.metadata_location]
    else:
        assert after.metadata_location == before.metadata_location
        assert actual == files
    assert spark.table(table).collect() == [(1,)]
    assert after.scan().to_arrow()["id"].to_pylist() == [1]


def test_path_cleanup_preserves_rest_metadata(spark, reference_catalog, seaweedfs_host_endpoint):
    table = f"{NAMESPACE}.path_retention"
    spark.sql(f"CREATE TABLE {table} (id BIGINT) USING iceberg TBLPROPERTIES ('{MAX}'='1', '{DELETE}'='true')")
    spark.sql(f"INSERT INTO {table} VALUES (1)")
    before = reference_catalog.load_table(table)
    files = _metadata_files(seaweedfs_host_endpoint, before)
    location = before.location()
    for value in (2, 3, 4):
        spark.createDataFrame([(value,)], "id long").write.format("iceberg").mode("append").save(location)
    after = reference_catalog.load_table(table)
    assert after.metadata_location == before.metadata_location
    actual = _metadata_files(seaweedfs_host_endpoint, after)
    assert {key: actual[key] for key in files} == files
    assert actual.keys() - files.keys() == {f"{location}/metadata/v{i}.metadata.json" for i in (3, 4)}
    assert after.scan().to_arrow()["id"].to_pylist() == [1]
    assert spark.table(table).collect() == [(1,)]
    assert sorted(spark.read.format("iceberg").load(location).collect()) == [(1,), (2,), (3,), (4,)]


def test_rejected_rewrite_preserves_winning_metadata(
    spark, reference_catalog, seaweedfs_host_endpoint, gated_remote, commit_gate_proxy
):
    name = "retention_conflict"
    table = f"{NAMESPACE}.{name}"
    spark.sql(f"CREATE TABLE {table} (id BIGINT) USING iceberg TBLPROPERTIES ('{MAX}'='1', '{DELETE}'='true')")
    spark.sql(f"INSERT INTO {table} VALUES (1)")
    base = reference_catalog.load_table(table)
    previous = base.metadata_location
    original = _metadata_files(seaweedfs_host_endpoint, base)[previous]
    _, gate = commit_gate_proxy
    gate.arm(NAMESPACE, name)
    with spark_session_factory(gated_remote) as sessions, ThreadPoolExecutor(max_workers=1) as executor:
        writer = sessions.create()
        statement = f"CALL system.rewrite_data_files('{table}', options => map('rewrite-all', 'true'))"
        pending = executor.submit(lambda: writer.sql(statement).collect())
        try:
            assert gate.arrived.wait(timeout=60)
            base.append(pa.table({"id": [2]}))
            winner = reference_catalog.load_table(table)
            files = _metadata_files(seaweedfs_host_endpoint, winner)
            assert set(files) == {previous, winner.metadata_location}
            assert files[previous] == original
        finally:
            gate.release.set()
        with pytest.raises(PySparkException, match="expected snapshot"):
            pending.result(timeout=60)

    assert gate.response_status == HTTP_CONFLICT
    assert gate.response["error"]["type"] == "CommitFailedException"
    after = reference_catalog.load_table(table)
    assert after.metadata_location == winner.metadata_location
    assert _metadata_files(seaweedfs_host_endpoint, after) == files
    assert sorted(spark.table(table).collect()) == [(1,), (2,)]
