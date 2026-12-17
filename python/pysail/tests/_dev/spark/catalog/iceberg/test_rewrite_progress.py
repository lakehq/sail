# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608, F811
"""Iceberg REST publication of partial rewrite batches on a diverged branch."""

import pytest
from pyiceberg.table.snapshots import Operation

from pysail.tests._dev.spark.catalog.iceberg.test_commit import _s3_object_keys
from pysail.tests._dev.spark.catalog.iceberg.test_lakehouse_ddl import reference_catalog  # noqa: F401


def _rows(table, snapshot_id):
    return sorted((row["id"], row["p"]) for row in table.scan(snapshot_id=snapshot_id).to_arrow().to_pylist())


@pytest.mark.parametrize("max_failed", [None, 0, 1], ids=["complete", "strict", "tolerated"])
def test_rewrite_partial_progress_on_branch(spark, reference_catalog, seaweedfs_host_endpoint, max_failed):
    namespace = "rewrite_progress"
    name = f"{namespace}.t"
    spark.sql(f"CREATE NAMESPACE {namespace}")
    try:
        spark.sql(f"""CREATE TABLE {name} (id INT, p INT) USING iceberg PARTITIONED BY (p)
            TBLPROPERTIES ('format-version'='2', 'write.delete.mode'='merge-on-read')""")
        spark.sql(f"INSERT INTO {name} VALUES (1,1), (2,2), (3,3), (12,2)")
        spark.sql(f"INSERT INTO {name} VALUES (21,1), (22,2), (23,3)")
        spark.sql(f"DELETE FROM {name} WHERE id = 2")
        spark.sql(f"ALTER TABLE {name} CREATE BRANCH audit RETAIN 7 DAYS")
        spark.sql(f"INSERT INTO {name} VALUES (4,4)")
        before = reference_catalog.load_table(name)
        start = before.refs()["audit"]
        tasks = list(before.scan(snapshot_id=start.snapshot_id).plan_files())
        middle = {task.file.file_path for task in tasks if task.file.partition[0] == 2}
        assert len(middle) == 2
        deletes = {delete.file_path for task in tasks for delete in task.delete_files}
        assert len(deletes) == 1
        expected = [(1, 1), (3, 3), (12, 2), (21, 1), (22, 2), (23, 3)]
        assert _rows(before, start.snapshot_id) == expected

        def rewrite(limit):
            return spark.sql(f"""CALL system.rewrite_data_files(table => '{name}', branch => 'audit',
                options => map('rewrite-all', 'true', 'partial-progress.enabled', 'true',
                'partial-progress.max-commits', '{limit}', 'partial-progress.max-failed-commits', '{max_failed or 0}',
                'max-concurrent-file-group-rewrites', '1', 'remove-dangling-deletes', 'true'))""").first()

        if max_failed is None:
            objects = _s3_object_keys(seaweedfs_host_endpoint, before.location())
            for invalid_limit in (0, 2**31):
                with pytest.raises(Exception, match=r"partial-progress\.max-commits"):
                    rewrite(invalid_limit)
                assert reference_catalog.load_table(name).metadata_location == before.metadata_location
                assert _s3_object_keys(seaweedfs_host_endpoint, before.location()) == objects
            result = rewrite(2)
            assert tuple(result) == (6, 3, sum(task.file.file_size_in_bytes for task in tasks), 0, 1)
        else:
            # One missing input fails the whole partition. Restore it before independent readback.
            missing = min(middle)
            with before.io.new_input(missing).open() as source:
                data = source.read()
            before.io.delete(missing)
            try:
                if max_failed == 0:
                    with pytest.raises(Exception, match=r"1 rewrite commits failed.*maximum allowed failures of 0"):
                        rewrite(3)
                else:
                    result = rewrite(3)
                    size = sum(task.file.file_size_in_bytes for task in tasks if task.file.file_path not in middle)
                    assert tuple(result) == (4, 2, size, 2, 0)
            finally:
                with before.io.new_output(missing).create() as dest:
                    dest.write(data)

        after = reference_catalog.load_table(name)
        assert after.metadata_location != before.metadata_location
        assert after.refs()["main"] == before.refs()["main"]
        assert after.history() == before.history()
        assert after.refs()["audit"].max_ref_age_ms == start.max_ref_age_ms
        head = after.refs()["audit"].snapshot_id
        snapshots = after.snapshots()[len(before.snapshots()) :]
        assert [s.summary.get("deleted-data-files") for s in snapshots] == (
            ["4", "2"] if max_failed is None else ["2", "2"]
        )
        assert sum(int(s.summary.get("removed-delete-files") or 0) for s in snapshots) == int(max_failed is None)
        assert len(after.metadata.metadata_log) == len(before.metadata.metadata_log) + len(snapshots)
        parent = start.snapshot_id
        for snapshot in snapshots:
            assert snapshot.summary.operation == Operation.REPLACE
            assert snapshot.parent_snapshot_id == parent
            assert _rows(after, snapshot.snapshot_id) == expected
            parent = snapshot.snapshot_id
        assert parent == head
        current = list(after.scan(snapshot_id=head).plan_files())
        old = {task.file.file_path for task in tasks}
        retained = old & {task.file.file_path for task in current}
        assert retained == (set() if max_failed is None else middle)
        live = {delete.file_path for task in current for delete in task.delete_files}
        assert live == (set() if max_failed is None else deletes)
        assert spark.table(f"{name}.branch_audit").orderBy("id").collect() == expected
        assert _rows(after, after.current_snapshot().snapshot_id) == sorted([*expected, (4, 4)])
    finally:
        spark.sql(f"DROP NAMESPACE {namespace} CASCADE")
