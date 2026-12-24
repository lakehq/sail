# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608
# Semantic cases from Apache Iceberg's TestRemoveOrphanFilesProcedure and TestRemoveOrphanFilesAction.

import os

import pytest
from pyspark.errors import PySparkException
from pyspark.sql.types import StringType, StructField, StructType

from pysail.testing.spark.utils.sql import escape_sql_string_literal
from pysail.tests._dev.spark.iceberg.utils import _local_file_path

OLD = 946684800  # 2000-01-01 UTC


def remove(spark, name, args=""):
    result = spark.sql(f"CALL system.remove_orphan_files('{name}'{args})")
    assert result.schema == StructType([StructField("orphan_file_location", StringType(), False)])
    return sorted(_local_file_path(row.orphan_file_location) for row in result.collect())


@pytest.fixture
def table(spark, tmp_path):
    name = "remove_orphans"
    path = tmp_path / name
    spark.sql(f"CREATE TABLE {name} (id BIGINT) USING iceberg LOCATION '{escape_sql_string_literal(str(path))}'")
    try:
        yield name, path
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_remove_orphan_files(spark, table):
    name, path = table
    assert remove(spark, name) == []
    spark.sql(f"INSERT INTO {name} VALUES (1)")
    snapshot = spark.table(f"{name}.snapshots").first().snapshot_id
    spark.sql(f"INSERT OVERWRITE {name} VALUES (2)")
    stats = spark.sql(f"CALL system.compute_table_stats('{name}')").first().statistics_file
    assert _local_file_path(stats).is_file()
    live = {p: p.read_bytes() for p in path.rglob("*") if p.is_file()}
    data = path / "data" / "abandoned file.parquet"
    metadata = path / "metadata" / "unused.avro"
    hidden = path / "data" / ".staging" / "pending"
    hidden.parent.mkdir()
    for p in (data, metadata, hidden):
        p.touch()
    for p in (*live, data, metadata, hidden):
        os.utime(p, (OLD, OLD))
    recent = path / "data" / "recent"
    recent.touch()

    assert remove(spark, name, ", older_than => TIMESTAMP '2000-01-01 00:00:00'") == []
    assert remove(spark, name, ", dry_run => true") == sorted([data, metadata])
    assert data.is_file()
    assert metadata.is_file()
    location = escape_sql_string_literal(str(path / "metadata"))
    assert remove(spark, name, f", location => '{location}'") == [metadata]
    assert data.is_file()
    assert not metadata.exists()
    assert remove(spark, name, ", max_concurrent_deletes => 2") == [data]
    assert not data.exists()
    assert remove(spark, name) == []
    assert recent.is_file()
    assert hidden.is_file()
    assert all(p.read_bytes() == contents for p, contents in live.items())
    assert spark.read.format("iceberg").option("snapshot-id", snapshot).load(str(path)).first().id == 1
    assert spark.read.format("iceberg").load(str(path)).first().id == 2


def test_remove_orphan_files_preserves_hadoop_discovery_chain(spark, table):
    name, path = table
    metadata = path / "metadata"
    hint = metadata / "version-hint.text"
    spark.sql(f"ALTER TABLE {name} SET TBLPROPERTIES ('write.metadata.previous-versions-max'='1')")
    # Simulate a writer paused just before creating its v2 hint.
    marker = metadata / ".pending-hint-11111111-1111-1111-1111-111111111111"
    marker.touch()
    hint.unlink()
    for value in range(3):
        spark.sql(f"INSERT INTO {name} VALUES ({value})")
    files = [metadata / f"v{i}.metadata.json" for i in range(1, 6)]
    for file in files:
        os.utime(file, (OLD, OLD))
    assert not hint.exists()
    # A supplied inventory need not include the marker itself.
    spark.createDataFrame([(str(file),) for file in files], ["file_path"]).selectExpr(
        "file_path", "TIMESTAMP '2000-01-01' AS last_modified"
    ).createOrReplaceTempView("old_versions")
    try:
        assert remove(spark, name, ", file_list_view => 'old_versions'") == []
    finally:
        spark.catalog.dropTempView("old_versions")

    # Once v2 becomes visible, Hadoop needs every version from v2 through v5.
    hint.write_text("2")
    marker.unlink()
    assert remove(spark, name) == [files[0]]
    assert all(file.exists() for file in files[1:])
    spark.sql(f"INSERT INTO {name} VALUES (3)")
    assert hint.read_text() == "6"
    assert remove(spark, name) == files[1:4]
    assert sorted(spark.table(name).collect()) == [(0,), (1,), (2,), (3,)]


def test_remove_orphan_files_keeps_dv_referenced_only_by_noncurrent_snapshot(spark, table):
    from pysail.testing._dev.spark.steps.iceberg import _find_latest_metadata

    name, path = table
    spark.sql(f"ALTER TABLE {name} SET TBLPROPERTIES ('format-version'='3', 'write.delete.mode'='merge-on-read')")
    spark.range(4).coalesce(1).writeTo(name).append()
    base = _find_latest_metadata(path)["current-snapshot-id"]
    spark.sql(f"DELETE FROM {name} WHERE id = 1")
    deleted = _find_latest_metadata(path)["current-snapshot-id"]
    (file,) = spark.table(f"{name}.files").where("content = 1").select("file_path", "file_format").collect()
    assert file.file_format.upper() == "PUFFIN"
    dv = _local_file_path(file.file_path)
    contents = dv.read_bytes()

    spark.sql(f"CALL system.rollback_to_snapshot('{name}', {base})")
    assert spark.table(f"{name}.files").where("content = 1").count() == 0
    orphan = dv.with_name("unreferenced.puffin")
    orphan.write_bytes(contents)
    for p in (dv, orphan):
        os.utime(p, (OLD, OLD))

    assert remove(spark, name, ", dry_run => true") == [orphan]
    assert remove(spark, name) == [orphan]
    assert not orphan.exists()
    assert dv.read_bytes() == contents
    assert [r.id for r in spark.table(name).orderBy("id").collect()] == [0, 1, 2, 3]
    rows = spark.sql(f"SELECT id FROM {name} VERSION AS OF {deleted} ORDER BY id").collect()
    assert [r.id for r in rows] == [0, 2, 3]


def test_remove_orphan_files_rejects_unsafe_calls(spark, table):
    name, path = table
    candidate = path / "unreferenced"
    candidate.touch()
    os.utime(candidate, (OLD, OLD))
    for args, message in [
        (", older_than => current_timestamp()", "less than 24 hours"),
        (", max_concurrent_deletes => 0", "positive"),
        (f", location => '{escape_sql_string_literal(str(path.parent))}'", "within the table"),
    ]:
        with pytest.raises(PySparkException, match=message):
            remove(spark, name, args)
        assert candidate.is_file()
    spark.sql(f"ALTER TABLE {name} SET TBLPROPERTIES ('gc.enabled'='false')")
    with pytest.raises(PySparkException, match="GC is disabled"):
        remove(spark, name)
    assert candidate.is_file()


def test_remove_orphan_files_from_view(spark, table):
    name, path = table
    spark.sql(f"INSERT INTO {name} VALUES (10)")
    live = spark.table(f"{name}.files").first().file_path
    files = [path / name for name in ("included", "omitted", "recent")]
    marker = path / "metadata" / ".pending-hint-11111111-1111-1111-1111-111111111111"
    outside = path.with_name(path.name + "-other") / "other"
    outside.parent.mkdir()
    for p in [*files, outside, marker]:
        p.touch()
        os.utime(p, (OLD, OLD))
    spark.createDataFrame(
        [
            (str(files[0]), False),
            (str(files[0]), False),
            (str(files[2]), True),
            (live, False),
            (str(outside), False),
            (str(marker), False),
        ],
        ["file_path", "recent"],
    ).selectExpr(
        "file_path", "IF(recent, current_timestamp(), TIMESTAMP '2000-01-01') AS last_modified"
    ).createOrReplaceTempView("orphan_inventory")
    try:
        args = ", file_list_view => 'orphan_inventory'"
        assert remove(spark, name, args + ", dry_run => true") == [files[0]]
        assert remove(spark, name, args + ", stream_results => true") == [files[0]]
        assert not files[0].exists()
        assert all(p.is_file() for p in [*files[1:], outside, marker])
        assert spark.read.format("iceberg").load(str(path)).first().id == 10
        spark.sql("CREATE OR REPLACE TEMP VIEW orphan_inventory AS SELECT 'bad' AS file_path, 1 AS last_modified")
        with pytest.raises(PySparkException, match="timestamp last_modified"):
            remove(spark, name, args)
        spark.sql(
            "CREATE OR REPLACE TEMP VIEW orphan_inventory AS "
            "SELECT 'bad' AS file_path, TIMESTAMP_NTZ '2000-01-01 00:00:00' AS last_modified"
        )
        with pytest.raises(PySparkException, match="timestamp last_modified"):
            remove(spark, name, args)
    finally:
        spark.catalog.dropTempView("orphan_inventory")


def test_remove_orphan_files_aborts_on_unreadable_manifest(spark, table):
    name, path = table
    spark.sql(f"INSERT INTO {name} VALUES (1)")
    manifest = _local_file_path(spark.table(f"{name}.manifests").first().path)
    manifest.write_bytes(b"broken manifest")
    orphan = path / "orphan"
    orphan.touch()
    os.utime(orphan, (OLD, OLD))
    with pytest.raises(PySparkException):
        remove(spark, name)
    assert orphan.is_file()


def test_file_list_with_repeated_local_path_separators(spark, table):
    # Apache Iceberg TestRemoveOrphanFilesAction.testPathsWithExtraSlashes
    name, path = table
    spark.sql(f"INSERT INTO {name} VALUES (1)")
    data = _local_file_path(spark.table(f"{name}.files").first().file_path)
    orphan = path / "data" / "unreferenced"
    orphan.touch()
    rows = [(p.as_uri().replace("/data/", "/data////"),) for p in (data, orphan)]
    view = "files_with_extra_slashes"
    spark.createDataFrame(rows, ["file_path"]).selectExpr(
        "file_path", "TIMESTAMP '2000-01-01' AS last_modified"
    ).createOrReplaceTempView(view)
    try:
        assert remove(spark, name, f", file_list_view => '{view}'") == [orphan]
        assert not orphan.exists()
        assert data.exists()
        assert spark.table(name).first().id == 1
    finally:
        spark.catalog.dropTempView(view)


@pytest.mark.parametrize(
    ("prefix", "equivalence"),
    [
        ("file1://", "equal_schemes => map('file1,file2', 'file')"),
        ("file://localhost", "equal_authorities => map('localhost', '')"),
    ],
)
def test_remove_orphan_files_prefix_conflicts(spark, table, prefix, equivalence):
    from pyiceberg.manifest import write_manifest
    from pyiceberg.table import StaticTable

    from pysail.testing._dev.spark.steps.iceberg import _latest_metadata_path

    name, path = table
    spark.sql(f"INSERT INTO {name} VALUES (1)")
    iceberg = StaticTable.from_metadata(_latest_metadata_path(path).as_uri())
    snapshot = iceberg.current_snapshot()
    manifest = snapshot.manifests(iceberg.io)[0]
    entry = manifest.fetch_manifest_entry(iceberg.io)[0]
    data = _local_file_path(entry.data_file.file_path)
    entry.data_file[1] = prefix + data.as_uri().removeprefix("file://")
    with write_manifest(
        2, iceberg.spec(), iceberg.schema(), iceberg.io.new_output(manifest.manifest_path), snapshot.snapshot_id, "null"
    ) as writer:
        writer.add_entry(entry)
    orphan = path / "unreferenced"
    orphan.touch()
    for p in (data, orphan):
        os.utime(p, (OLD, OLD))
    with pytest.raises(PySparkException, match="Conflicting authorities/schemes"):
        remove(spark, name)
    assert orphan.is_file()
    assert remove(spark, name, f", dry_run => true, {equivalence}") == [orphan]
    assert remove(spark, name, ", dry_run => true, prefix_mismatch_mode => 'DELETE'") == sorted([data, orphan])
    assert remove(spark, name, ", prefix_mismatch_mode => 'IGNORE'") == [orphan]
    assert data.is_file()


def test_remove_orphan_files_v1_inline_manifests(spark, tmp_path):
    from pysail.tests._dev.spark.iceberg.test_iceberg_procedures import _edit_latest_metadata

    name = "inline_orphans"
    path = tmp_path / name
    spark.sql(
        f"CREATE TABLE {name} (id INT) USING iceberg LOCATION '{escape_sql_string_literal(str(path))}' "
        "TBLPROPERTIES ('format-version'='1')"
    )
    try:
        spark.sql(f"INSERT INTO {name} VALUES (1)")
        manifests = [row.path for row in spark.table(f"{name}.manifests").collect()]
        old_list = _local_file_path(spark.table(f"{name}.snapshots").first().manifest_list)

        def use_inline(metadata):
            snapshot = metadata["snapshots"][0]
            del snapshot["manifest-list"]
            snapshot["manifests"] = manifests

        _edit_latest_metadata(path, use_inline)
        for p in path.rglob("*"):
            if p.is_file():
                os.utime(p, (OLD, OLD))
        assert remove(spark, name) == [old_list]
        assert spark.read.format("iceberg").load(str(path)).first().id == 1
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}")


@pytest.mark.parametrize(
    ("prefix", "equivalence"),
    [
        ("file1://", "equal_schemes => map('file1,file2', 'file')"),
        ("file://localhost", "equal_authorities => map('localhost', '')"),
    ],
)
def test_remove_orphan_files_metadata_prefix_equivalence(spark, table, prefix, equivalence):
    from pysail.tests._dev.spark.iceberg.test_iceberg_procedures import _edit_latest_metadata

    name, path = table
    spark.sql(f"INSERT INTO {name} VALUES (1)")
    manifest_list = _local_file_path(spark.table(f"{name}.snapshots").first().manifest_list)

    def rewrite_manifest_list_prefix(metadata):
        snapshot = metadata["snapshots"][0]
        snapshot["manifest-list"] = prefix + manifest_list.as_uri().removeprefix("file://")

    _edit_latest_metadata(path, rewrite_manifest_list_prefix)
    orphan = path / "unreferenced"
    orphan.touch()
    for p in path.rglob("*"):
        if p.is_file():
            os.utime(p, (OLD, OLD))

    with pytest.raises(PySparkException, match="Conflicting authorities/schemes"):
        remove(spark, name)
    assert orphan.is_file()
    assert remove(spark, name, f", {equivalence}") == [orphan]
    assert not orphan.exists()
    assert manifest_list.is_file()
    assert spark.read.format("iceberg").load(str(path)).first().id == 1


@pytest.mark.skipif(os.name == "nt", reason="Creating symlinks requires Windows developer mode or elevation")
def test_remove_orphan_files_skips_symlinked_directories(spark, table):
    name, path = table
    outside = path.with_name("outside")
    outside.mkdir()
    foreign = outside / "foreign"
    foreign.touch()
    os.utime(foreign, (OLD, OLD))
    alias = path / "alias"
    alias.symlink_to(outside, target_is_directory=True)
    dangling = path / "dangling"
    dangling.symlink_to(outside / "missing")
    assert remove(spark, name) == []
    assert foreign.is_file()

    view = "symlink_candidates"
    spark.createDataFrame(
        [(str(alias / "foreign"),), (str(alias / "missing"),), (str(dangling),)],
        ["file_path"],
    ).selectExpr("file_path", "TIMESTAMP '2000-01-01' AS last_modified").createOrReplaceTempView(view)
    try:
        assert remove(spark, name, f", file_list_view => '{view}'") == []
        assert foreign.is_file()
        assert dangling.is_symlink()
    finally:
        spark.catalog.dropTempView(view)
