# SPDX-License-Identifier: Apache-2.0
# SPDX-FileComment: Credit: https://github.com/delta-io/delta/blob/v4.5.0/spark/src/test/scala/org/apache/spark/sql/delta/DeltaGenerateSymlinkManifestSuite.scala

from __future__ import annotations

import json
import os
import shutil
from contextlib import nullcontext
from pathlib import Path
from urllib.parse import unquote

import pytest
from pyspark.sql import Row
from pyspark.sql.types import StructType

from pysail.testing._dev.spark.utils.jvm import classic_spark_mode
from pysail.testing.spark.utils.sql import escape_sql_string_literal
from pysail.tests._dev.spark.delta.utils import (
    _TABLE_NOT_VIEW,
    _active_files,
    _commits,
    _effective,
    _local_path,
    _table_name,
    _tree,
)

_MANIFEST_DIR = "_symlink_format_manifest"
_DEFAULT_PARTITION_NAME = "__HIVE_DEFAULT_PARTITION__"
_CHARS_TO_ESCAPE = set(range(0x01, 0x20)) | {
    0x7F,
    ord('"'),
    ord("#"),
    ord("%"),
    ord("'"),
    ord("*"),
    ord("/"),
    ord(":"),
    ord("="),
    ord("?"),
    ord("\\"),
    ord("{"),
    ord("["),
    ord("]"),
    ord("^"),
}
if os.name == "nt":
    _CHARS_TO_ESCAPE |= {ord(" "), ord("<"), ord(">"), ord("|")}


def _escape_hive_path(value: str) -> str:
    out = []
    for ch in value:
        code = ord(ch)
        if code < 0x80 and code in _CHARS_TO_ESCAPE:
            out.append(f"%{code:02X}")
        else:
            out.append(ch)
    return "".join(out)


def _expected_partition_dir(partition_cols: list[str], partition_values: dict[str, str | None]) -> str:
    parts = []
    for col in partition_cols:
        val = partition_values.get(col)
        escaped_val = _DEFAULT_PARTITION_NAME if val is None or val == "" else _escape_hive_path(val)
        parts.append(f"{_escape_hive_path(col)}={escaped_val}")
    return "/".join(parts)


def _read_manifest_tree(table_path: Path) -> tuple[bool, dict[str, list[str]], dict[str, str], set[str]]:
    manifest_root = table_path / _MANIFEST_DIR
    if not manifest_root.exists():
        return False, {}, {}, set()
    files: dict[str, list[str]] = {}
    raw: dict[str, str] = {}
    dirs: set[str] = set()
    for root, _dirnames, filenames in os.walk(manifest_root):
        rel_root = os.path.relpath(root, manifest_root)
        if rel_root != ".":
            dirs.add(rel_root.replace(os.sep, "/"))
        for name in sorted(filenames):
            if name.endswith(".crc"):
                continue
            full = Path(root) / name
            rel = os.path.relpath(full, manifest_root).replace(os.sep, "/")
            text = full.read_text(encoding="utf-8")
            raw[rel] = text
            files[rel] = text.splitlines()
    return True, files, raw, dirs


def _local_file_uri(path: Path) -> str:
    uri = path.resolve().as_uri()
    if uri.startswith("file:///"):
        uri = f"file:/{uri.removeprefix('file:///')}"
    return unquote(uri).rstrip("/")


def _expected_manifests_from_delta_log(table_path: Path) -> dict[str, list[str]]:
    metadata = _effective(table_path, "metaData")
    partition_cols: list[str] = metadata.get("partitionColumns") or []
    active = _active_files(table_path)
    base = _local_file_uri(table_path)

    def entry_uri(add_path: str) -> str:
        decoded = unquote(add_path)
        return f"{base}/{decoded}"

    if not partition_cols:
        return {"manifest": sorted(entry_uri(f.path) for f in active)}

    grouped: dict[str, list[str]] = {}
    for add in active:
        part_dir = _expected_partition_dir(partition_cols, add.partitionValues or {})
        key = f"{part_dir}/manifest"
        grouped.setdefault(key, []).append(entry_uri(add.path))
    for uris in grouped.values():
        uris.sort()
    return grouped


def _assert_manifest_matches_delta_log(
    table_path: Path,
    *,
    expected_num_files: int | None = None,
    check_no_empty_dirs: bool = True,
) -> dict[str, list[str]]:
    expected = _expected_manifests_from_delta_log(table_path)
    exists, actual_files, raw_contents, dirs = _read_manifest_tree(table_path)

    if not expected:
        assert actual_files == {}
        if check_no_empty_dirs:
            assert dirs == set()
        if expected_num_files is not None:
            assert expected_num_files == 0
        return actual_files

    assert exists
    assert set(actual_files.keys()) == set(expected.keys())

    total_entries = 0
    for rel_path, expected_uris in expected.items():
        actual_uris = actual_files[rel_path]
        assert sorted(actual_uris) == expected_uris
        raw = raw_contents[rel_path]
        if expected_uris:
            assert raw.endswith("\n")
        else:
            assert raw == ""
        for uri in actual_uris:
            assert uri.startswith("file:/")
            assert not uri.startswith("file:///")
            local_file = Path(_local_path(uri))
            assert local_file.is_file(), f"Manifest entry does not exist on disk: {uri}"
        total_entries += len(actual_uris)

    if expected_num_files is not None:
        assert total_entries == expected_num_files

    if check_no_empty_dirs:
        expected_dirs: set[str] = set()
        for rel_path in expected:
            parent = Path(rel_path).parent
            while str(parent) not in (".", ""):
                expected_dirs.add(str(parent).replace(os.sep, "/"))
                parent = parent.parent
        assert dirs == expected_dirs

    return actual_files


def test_generate_manifest_non_partitioned_lifecycle(spark, tmp_path):
    table_name = _table_name("symlink_unpart")
    table_path = tmp_path / "unpart"
    spark.sql(
        f"CREATE TABLE {table_name} (id BIGINT, val STRING) USING delta "
        f"LOCATION '{escape_sql_string_literal(str(table_path))}'"
    ).collect()
    try:
        # Empty non-partitioned table produces an empty _symlink_format_manifest/manifest.
        commits_before = _commits(table_path)
        result = spark.sql(f"GENERATE symlink_ForMat_Manifest FOR TABLE {table_name}")
        assert result.schema == StructType([])
        assert result.collect() == []
        assert _commits(table_path) == commits_before
        _assert_manifest_matches_delta_log(table_path, expected_num_files=0)

        # Multiple inserts -> append active files.
        spark.sql(f"INSERT INTO {table_name} VALUES (1, 'a'), (2, 'b')").collect()  # noqa: S608
        spark.sql(f"INSERT INTO {table_name} VALUES (3, 'c'), (4, 'd')").collect()  # noqa: S608
        spark.sql(f"GENERATE symlink_format_manifest FOR TABLE delta.`{table_path}`").collect()
        _assert_manifest_matches_delta_log(table_path, expected_num_files=len(_active_files(table_path)))
        assert len(_active_files(table_path)) >= 2

        # UPDATE refreshes manifest to point at rewritten files.
        spark.sql(f"UPDATE {table_name} SET val = 'updated' WHERE id = 2").collect()  # noqa: S608
        spark.sql(f"GENERATE symlink_format_manifest FOR TABLE {table_name}").collect()
        _assert_manifest_matches_delta_log(table_path, expected_num_files=len(_active_files(table_path)))

        # OPTIMIZE compaction refreshes manifest to compacted file(s).
        spark.sql(f"OPTIMIZE {table_name}").collect()
        spark.sql(f"GENERATE symlink_format_manifest FOR TABLE {table_name}").collect()
        _assert_manifest_matches_delta_log(table_path, expected_num_files=1)

        # MERGE updates and inserts rows; re-generating refreshes manifest.
        spark.sql(
            f"MERGE INTO {table_name} AS t "  # noqa: S608
            "USING (SELECT 1L AS id, 'merged' AS val UNION ALL SELECT 5L AS id, 'new' AS val) AS s "
            "ON t.id = s.id "
            "WHEN MATCHED THEN UPDATE SET val = s.val "
            "WHEN NOT MATCHED THEN INSERT (id, val) VALUES (s.id, s.val)"
        ).collect()
        spark.sql(f"GENERATE symlink_format_manifest FOR TABLE {table_name}").collect()
        _assert_manifest_matches_delta_log(table_path, expected_num_files=len(_active_files(table_path)))

        # Overwrite with fewer rows/files refreshes manifest.
        spark.sql(f"INSERT OVERWRITE {table_name} VALUES (10, 'only')").collect()  # noqa: S608
        spark.sql(f"GENERATE symlink_format_manifest FOR TABLE {table_name}").collect()
        _assert_manifest_matches_delta_log(table_path, expected_num_files=1)

        # DELETE all rows -> empty manifest file (0 bytes).
        spark.sql(f"DELETE FROM {table_name}").collect()  # noqa: S608
        spark.sql(f"GENERATE symlink_format_manifest FOR TABLE {table_name}").collect()
        _assert_manifest_matches_delta_log(table_path, expected_num_files=0)
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}").collect()


def test_generate_manifest_partitioned_and_dml_refresh(spark, tmp_path):
    table_name = _table_name("symlink_part")
    table_path = tmp_path / "part_multi"
    spark.sql(
        f"CREATE TABLE {table_name} (id BIGINT, part1 STRING, part2 STRING) USING delta "
        f"PARTITIONED BY (part1, part2) "
        f"LOCATION '{escape_sql_string_literal(str(table_path))}'"
    ).collect()
    try:
        # Brand-new empty partitioned table writes no partition manifests.
        spark.sql(f"GENERATE symlink_format_manifest FOR TABLE {table_name}").collect()
        _assert_manifest_matches_delta_log(table_path, expected_num_files=0)

        # Insert multiple partitions.
        spark.sql(
            f"INSERT INTO {table_name} VALUES "  # noqa: S608
            "(1, 'a', 'x'), (2, 'a', 'y'), (3, 'b', 'z'), (4, 'c', 'w')"
        ).collect()
        spark.sql(f"GENERATE symlink_format_manifest FOR TABLE {table_name}").collect()
        manifests = _assert_manifest_matches_delta_log(table_path, expected_num_files=4)
        assert set(manifests.keys()) == {
            "part1=a/part2=x/manifest",
            "part1=a/part2=y/manifest",
            "part1=b/part2=z/manifest",
            "part1=c/part2=w/manifest",
        }

        # Add a second file into part1=a/part2=x and compact it with OPTIMIZE.
        spark.sql(f"INSERT INTO {table_name} VALUES (11, 'a', 'x')").collect()  # noqa: S608
        spark.sql(f"GENERATE symlink_format_manifest FOR TABLE {table_name}").collect()
        manifests = _assert_manifest_matches_delta_log(table_path, expected_num_files=5)
        assert len(manifests["part1=a/part2=x/manifest"]) == 2

        spark.sql(f"OPTIMIZE {table_name} WHERE part1 = 'a' AND part2 = 'x'").collect()
        spark.sql(f"GENERATE symlink_format_manifest FOR TABLE {table_name}").collect()
        manifests = _assert_manifest_matches_delta_log(table_path, expected_num_files=4)
        assert len(manifests["part1=a/part2=x/manifest"]) == 1

        # DELETE an entire partition so part1=b becomes completely empty -> stale manifest & dir removed.
        spark.sql(f"DELETE FROM {table_name} WHERE part1 = 'b'").collect()  # noqa: S608
        spark.sql(f"GENERATE symlink_format_manifest FOR TABLE {table_name}").collect()
        manifests = _assert_manifest_matches_delta_log(table_path, expected_num_files=3)
        assert "part1=b/part2=z/manifest" not in manifests
        assert not (table_path / _MANIFEST_DIR / "part1=b").exists()

        # UPDATE moves row from part1=c/part2=w to part1=a/part2=y -> part1=c removed, part1=a/part2=y updated.
        spark.sql(f"UPDATE {table_name} SET part1 = 'a', part2 = 'y' WHERE id = 4").collect()  # noqa: S608
        spark.sql(f"GENERATE symlink_format_manifest FOR TABLE {table_name}").collect()
        manifests = _assert_manifest_matches_delta_log(table_path, expected_num_files=len(_active_files(table_path)))
        assert "part1=c/part2=w/manifest" not in manifests
        assert not (table_path / _MANIFEST_DIR / "part1=c").exists()

        # MERGE deletes part1=a/part2=x and inserts a new partition part1=d/part2=q.
        spark.sql(
            f"MERGE INTO {table_name} AS t "  # noqa: S608
            "USING (SELECT 1L AS id, 'a' AS part1, 'x' AS part2, true AS del "
            "UNION ALL SELECT 11L AS id, 'a' AS part1, 'x' AS part2, true AS del "
            "UNION ALL SELECT 99L AS id, 'd' AS part1, 'q' AS part2, false AS del) AS s "
            "ON t.id = s.id "
            "WHEN MATCHED AND s.del THEN DELETE "
            "WHEN NOT MATCHED THEN INSERT (id, part1, part2) VALUES (s.id, s.part1, s.part2)"
        ).collect()
        spark.sql(f"GENERATE symlink_format_manifest FOR TABLE {table_name}").collect()
        manifests = _assert_manifest_matches_delta_log(table_path, expected_num_files=len(_active_files(table_path)))
        assert "part1=a/part2=x/manifest" not in manifests
        assert "part1=d/part2=q/manifest" in manifests

        # Overwrite to a single partition -> removes all other partition manifests.
        spark.sql(f"INSERT OVERWRITE {table_name} VALUES (100, 'only', 'one')").collect()  # noqa: S608
        spark.sql(f"GENERATE symlink_format_manifest FOR TABLE {table_name}").collect()
        manifests = _assert_manifest_matches_delta_log(table_path, expected_num_files=1)
        assert set(manifests.keys()) == {"part1=only/part2=one/manifest"}

        # DELETE all rows -> all partition manifests and empty partition directories removed.
        spark.sql(f"DELETE FROM {table_name}").collect()  # noqa: S608
        spark.sql(f"GENERATE symlink_format_manifest FOR TABLE {table_name}").collect()
        _assert_manifest_matches_delta_log(table_path, expected_num_files=0)
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}").collect()


def test_generate_manifest_cleanup_only_removes_manifests_and_checksums(spark, tmp_path):
    path = tmp_path / "table"
    target = f"delta.`{path}`"
    spark.sql(f"CREATE TABLE {target} (id INT, p STRING) USING delta PARTITIONED BY (p)").collect()
    spark.sql(f"INSERT INTO {target} VALUES (1, 'current')").collect()  # noqa: S608

    root = path / _MANIFEST_DIR
    # Include a previous unpartitioned layout, an obsolete partition, and Hadoop checksums.
    for directory in [root, root / "p=old", root / "p=current"]:
        directory.mkdir(parents=True, exist_ok=True)
        (directory / "manifest").write_bytes(b"stale")
        (directory / ".manifest.crc").write_bytes(b"stale")
    unrelated = [root / "_SUCCESS", root / "p=current" / ".staged#1", root / "_archive" / "manifest"]
    for file in unrelated:
        file.parent.mkdir(exist_ok=True)
        file.write_bytes(b"keep")

    # A visible file would be read as another manifest. Fail before touching the existing layout.
    # LocalFileSystem omits interrupted upload names ending in #digits from object listings.
    # Hive also opens interrupted copies that Spark hides.
    for conflict in [
        root / "p=old" / "other",
        root / "manifest#1",
        root / "p=current" / "manifest#23",
        root / "p=current" / "manifest._COPYING_",
        root / "p=old" / "manifest._COPYING_",
    ]:
        conflict.write_bytes(b"file:/other.parquet\n")
        before = _tree(path)
        with pytest.raises(Exception, match="unexpected file"):
            spark.sql(f"GENERATE symlink_format_manifest FOR TABLE {target}").collect()
        assert _tree(path) == before
        conflict.unlink()

    spark.sql(f"GENERATE symlink_format_manifest FOR TABLE {target}").collect()
    assert all(file.read_bytes() == b"keep" for file in unrelated)
    assert not (root / "manifest").exists()
    assert not (root / "p=old").exists()
    assert not list(root.rglob(".manifest.crc"))
    expected = _expected_manifests_from_delta_log(path)["p=current/manifest"]
    assert (root / "p=current" / "manifest").read_text().splitlines() == expected
    assert spark.read.text(str(root)).collect() == [Row(value=expected[0], p="current")]


@pytest.mark.parametrize(("column", "residue"), [(".p", "manifest._COPYING_"), ("p", "interrupted/.file")])
def test_generate_manifest_checks_stale_hive_leaves_even_after_delete_all(spark, tmp_path, column, residue):
    path = tmp_path / "table"
    target = f"delta.`{path}`"
    spark.sql(f"CREATE TABLE {target} (id INT, `{column}` STRING) USING delta PARTITIONED BY (`{column}`)").collect()
    spark.sql(f"INSERT INTO {target} VALUES (1, 'old')").collect()  # noqa: S608
    generate = f"GENERATE symlink_format_manifest FOR TABLE {target}"
    spark.sql(generate).collect()
    root = path / _MANIFEST_DIR
    old = root / f"{column}=old"
    original = (old / "manifest").read_bytes()
    spark.sql(f"DELETE FROM {target}").collect()  # noqa: S608

    conflict = old / residue
    conflict.parent.mkdir(exist_ok=True)
    conflict.write_bytes(original)
    unrelated = root / ".other=old" / "manifest._COPYING_"
    unrelated.parent.mkdir()
    unrelated.write_bytes(b"keep")
    before = _tree(path)
    with pytest.raises(Exception, match="unexpected file"):
        spark.sql(generate).collect()
    assert _tree(path) == before

    conflict.unlink()
    if conflict.parent != old:
        # Hive opens the directory itself even when it contains no files.
        with pytest.raises(Exception, match="unexpected directory"):
            spark.sql(generate).collect()
        assert (old / "manifest").read_bytes() == original
        conflict.parent.rmdir()
    spark.sql(generate).collect()
    assert not old.exists()
    assert unrelated.read_bytes() == b"keep"


def test_generate_manifest_rejects_visible_directories_in_manifest_leaf(spark, tmp_path):
    path = tmp_path / "table"
    target = f"delta.`{path}`"
    spark.sql(f"CREATE TABLE {target} (id INT) USING delta").collect()
    spark.sql(f"INSERT INTO {target} VALUES (1)").collect()  # noqa: S608
    generate = f"GENERATE symlink_format_manifest FOR TABLE {target}"

    root = path / _MANIFEST_DIR
    old = root / "p=old"
    old.mkdir(parents=True)
    # Hive tries to open a visible directory as a manifest, even if it only
    # contains hidden files after stale manifests are removed.
    unrelated = root / "unrelated"
    unrelated.mkdir()
    with pytest.raises(Exception, match="unexpected directory"):
        spark.sql(generate).collect()
    unrelated.rmdir()
    (old / "manifest").write_bytes(b"stale")
    hidden = old / ".manifest-upload#1"
    hidden.write_bytes(b"keep")
    before = _tree(path)
    with pytest.raises(Exception, match="unexpected file"):
        spark.sql(generate).collect()
    assert _tree(path) == before

    hidden.unlink()
    spark.sql(generate).collect()
    assert not old.exists()
    _assert_manifest_matches_delta_log(path, expected_num_files=1)


@pytest.mark.skipif(
    os.name != "posix" or (hasattr(os, "geteuid") and os.geteuid() == 0),
    reason="Requires POSIX directory permissions",
)
def test_generate_manifest_retries_failed_partition_cleanup(spark, tmp_path):
    path = tmp_path / "table"
    target = f"delta.`{path}`"
    spark.sql(f"CREATE TABLE {target} (id INT) USING delta").collect()
    spark.sql(f"INSERT INTO {target} VALUES (1)").collect()  # noqa: S608
    generate = f"GENERATE symlink_format_manifest FOR TABLE {target}"
    root = path / _MANIFEST_DIR
    old = root / "p=old"
    leaf = old / "q=2"
    leaf.mkdir(parents=True)
    (leaf / "manifest").write_bytes(b"stale")
    marker = root / "_SUCCESS"
    marker.write_bytes(b"keep")

    # Allow the obsolete file to be deleted but block removal of its parent directory.
    mode = old.stat().st_mode
    try:
        old.chmod(0o555)
        with pytest.raises(Exception, match=r"(?i)permission denied"):
            spark.sql(generate).collect()
    finally:
        old.chmod(mode)
    assert list(leaf.iterdir()) == []
    spark.sql(generate).collect()
    assert not old.exists()
    assert marker.read_bytes() == b"keep"
    assert (root / "manifest").read_text().splitlines() == _expected_manifests_from_delta_log(path)["manifest"]


@pytest.mark.skipif(
    os.name != "posix" or (hasattr(os, "geteuid") and os.geteuid() == 0),
    reason="Requires POSIX directory permissions",
)
def test_generate_manifest_keeps_repopulated_partition_under_read_only_parent(spark, tmp_path):
    path = tmp_path / "table"
    target = f"delta.`{path}`"
    spark.sql(f"CREATE TABLE {target} (id INT, p STRING) USING delta PARTITIONED BY (p)").collect()
    spark.sql(f"INSERT INTO {target} VALUES (1, 'a')").collect()  # noqa: S608
    root = path / _MANIFEST_DIR
    (root / "p=a").mkdir(parents=True)
    mode = root.stat().st_mode
    try:
        root.chmod(0o555)
        spark.sql(f"GENERATE symlink_format_manifest FOR TABLE {target}").collect()
    finally:
        root.chmod(mode)
    _assert_manifest_matches_delta_log(path, expected_num_files=1)


@pytest.mark.skipif(
    os.name != "posix" or (hasattr(os, "geteuid") and os.geteuid() == 0),
    reason="Requires POSIX directory permissions",
)
def test_generate_manifest_failure_does_not_strand_sibling_uploads(spark, tmp_path):
    path = tmp_path / "table"
    target = f"delta.`{path}`"
    spark.sql(f"CREATE TABLE {target} (id INT, p STRING) USING delta PARTITIONED BY (p)").collect()
    spark.sql(
        f"INSERT INTO {target} VALUES (1,'a'),(2,'b'),(3,'c'),(4,'d'),(5,'e'),(6,'f'),(7,'g'),(8,'h')"  # noqa: S608
    ).collect()
    generate = f"GENERATE symlink_format_manifest FOR TABLE {target}"
    spark.sql(generate).collect()
    root = path / _MANIFEST_DIR
    blocked = root / "p=d"
    mode = blocked.stat().st_mode
    try:
        blocked.chmod(0o555)
        with pytest.raises(Exception, match=r"(?i)permission denied"):
            spark.sql(generate).collect()
    finally:
        blocked.chmod(mode)

    spark.sql(generate).collect()
    assert not list(root.rglob(".manifest-*"))
    # A hidden staged file would keep an old partition visible to Hive.
    spark.createDataFrame([(200, "new")], "id INT, p STRING").write.format("delta").mode("overwrite").option(
        "overwriteSchema", "true"
    ).save(str(path))
    spark.sql(generate).collect()
    assert list(root.iterdir()) == [root / "manifest"]
    _assert_manifest_matches_delta_log(path, expected_num_files=1)


@pytest.mark.parametrize(
    ("column", "block_as_dir", "error_pattern"),
    [
        ("p", True, "unexpected directory"),
        (".p", False, "Expected a directory"),
    ],
)
def test_generate_manifest_preflights_blocked_output_before_replacing_checksummed_manifests(
    spark, tmp_path, column, block_as_dir, error_pattern
):
    path = tmp_path / "table"
    target = f"delta.`{path}`"
    spark.sql(f"CREATE TABLE {target} (id INT, `{column}` STRING) USING delta PARTITIONED BY (`{column}`)").collect()
    spark.sql(f"INSERT INTO {target} VALUES (1, 'a'), (2, 'z')").collect()  # noqa: S608
    root = path / _MANIFEST_DIR
    first = root / f"{column}=a"
    first.mkdir(parents=True)
    (first / "manifest").write_bytes(b"old")
    (first / ".manifest.crc").write_bytes(b"previous checksum")
    if block_as_dir:
        (root / f"{column}=z" / "manifest").mkdir(parents=True)
    else:
        (root / f"{column}=z").write_bytes(b"blocking file")
    before = _tree(path)
    with pytest.raises(Exception, match=error_pattern):
        spark.sql(f"GENERATE symlink_format_manifest FOR TABLE {target}").collect()
    assert _tree(path) == before


def test_generate_manifest_cleans_empty_parent_dirs_for_sibling_subpartitions(spark, tmp_path):
    # 2-level (p1, p2): deleting a parent partition with >= 2 sibling sub-partitions removes p1=a completely.
    two_level_path = tmp_path / "sibling_2level"
    two_target = f"delta.`{two_level_path}`"
    spark.sql(f"CREATE TABLE {two_target} (id INT, p1 STRING, p2 STRING) USING delta PARTITIONED BY (p1, p2)").collect()
    spark.sql(
        f"INSERT INTO {two_target} VALUES (1, 'a', 'x'), (2, 'a', 'y'), (3, 'b', 'z')"  # noqa: S608
    ).collect()
    spark.sql(f"GENERATE symlink_format_manifest FOR TABLE {two_target}").collect()
    _assert_manifest_matches_delta_log(two_level_path, expected_num_files=3, check_no_empty_dirs=True)

    spark.sql(f"DELETE FROM {two_target} WHERE p1 = 'a'").collect()  # noqa: S608
    spark.sql(f"GENERATE symlink_format_manifest FOR TABLE {two_target}").collect()
    manifests = _assert_manifest_matches_delta_log(two_level_path, expected_num_files=1, check_no_empty_dirs=True)
    assert set(manifests.keys()) == {"p1=b/p2=z/manifest"}
    assert not (two_level_path / _MANIFEST_DIR / "p1=a").exists()

    # 3-level (p1, p2, p3): deleting sibling sub-partitions across multiple levels leaves zero empty dirs.
    three_level_path = tmp_path / "sibling_3level"
    three_target = f"delta.`{three_level_path}`"
    spark.sql(
        f"CREATE TABLE {three_target} (id INT, p1 STRING, p2 STRING, p3 STRING) USING delta PARTITIONED BY (p1, p2, p3)"
    ).collect()
    spark.sql(
        f"INSERT INTO {three_target} VALUES "  # noqa: S608
        "(1, 'a', 'x', '1'), (2, 'a', 'x', '2'), (3, 'a', 'y', '1'), (4, 'b', 'z', '1')"
    ).collect()
    spark.sql(f"GENERATE symlink_format_manifest FOR TABLE {three_target}").collect()
    _assert_manifest_matches_delta_log(three_level_path, expected_num_files=4, check_no_empty_dirs=True)

    spark.sql(f"DELETE FROM {three_target} WHERE p1 = 'a'").collect()  # noqa: S608
    spark.sql(f"GENERATE symlink_format_manifest FOR TABLE {three_target}").collect()
    manifests = _assert_manifest_matches_delta_log(three_level_path, expected_num_files=1, check_no_empty_dirs=True)
    assert set(manifests.keys()) == {"p1=b/p2=z/p3=1/manifest"}
    assert not (three_level_path / _MANIFEST_DIR / "p1=a").exists()

    spark.sql(f"DELETE FROM {three_target}").collect()  # noqa: S608
    spark.sql(f"GENERATE symlink_format_manifest FOR TABLE {three_target}").collect()
    _assert_manifest_matches_delta_log(three_level_path, expected_num_files=0, check_no_empty_dirs=True)


def test_generate_manifest_special_values_nulls_and_paths(spark, tmp_path):
    table_path = tmp_path / "table with % space"
    target = f"delta.`{table_path}`"
    spark.sql(
        f"CREATE TABLE {target} (id INT, part1 STRING, part2 STRING) USING delta PARTITIONED BY (part1, part2)"
    ).collect()
    spark.sql(
        f"INSERT INTO {target} VALUES "  # noqa: S608
        "(1, '1', '$0$'), "
        "(2, NULL, '_1_'), "
        "(3, '1', ''), "
        "(4, NULL, ' '), "
        "(5, 'yes space', 'a/b%c=d#e?f:g'), "
        "(6, '库尔 勒', 'val'), "
        "(7, '1', NULL)"
    ).collect()

    def part_manifest(part1: str | None, part2: str | None) -> str:
        return f"{_expected_partition_dir(['part1', 'part2'], {'part1': part1, 'part2': part2})}/manifest"

    spark.sql(f"GENERATE symlink_format_manifest FOR TABLE {target}").collect()
    manifests = _assert_manifest_matches_delta_log(table_path, expected_num_files=len(_active_files(table_path)))
    assert part_manifest("1", None) in manifests
    assert part_manifest(None, "_1_") in manifests
    assert part_manifest(None, " ") in manifests
    assert part_manifest("yes space", "a/b%c=d#e?f:g") in manifests
    assert part_manifest("库尔 勒", "val") in manifests

    # Delete partitions with spaces and non-ASCII characters -> verify stale cleanup works cleanly.
    spark.sql(f"DELETE FROM {target} WHERE part1 IN ('yes space', '库尔 勒')").collect()  # noqa: S608
    spark.sql(f"GENERATE symlink_format_manifest FOR TABLE {target}").collect()
    manifests = _assert_manifest_matches_delta_log(table_path, expected_num_files=len(_active_files(table_path)))
    assert part_manifest("yes space", "a/b%c=d#e?f:g") not in manifests
    assert part_manifest("库尔 勒", "val") not in manifests


@pytest.mark.parametrize(
    ("add_path", "filename"),
    [
        ("unused/../real.parquet", "real.parquet"),
        ("unused/%2e%2e/real.parquet", "real.parquet"),
        ("one%250Atwo.parquet", "one%0Atwo.parquet"),
        ("one%0Atwo.parquet", None),
        ("one%0Dtwo.parquet", None),
    ],
)
def test_generate_manifest_resolves_data_file_paths(spark, tmp_path, add_path, filename):
    path = tmp_path / "table"
    target = f"delta.`{path}`"
    spark.sql(f"CREATE TABLE {target} (id INT) USING delta").collect()
    spark.sql(f"INSERT INTO {target} VALUES (41)").collect()  # noqa: S608
    actions = _commits(path)[1]
    add = next(action["add"] for action in actions if "add" in action)
    # Windows disallows CR and LF in file names. GENERATE only needs the log for those rejections.
    if filename is not None or os.name != "nt":
        (path / add["path"]).rename(path / (filename or unquote(add_path)))
    add["path"] = add_path
    commit = path / "_delta_log" / "00000000000000000001.json"
    commit.write_text("".join(json.dumps(action) + "\n" for action in actions))
    commit.with_suffix(".crc").unlink(missing_ok=True)

    manifest = path / _MANIFEST_DIR / "manifest"
    manifest.parent.mkdir()
    manifest.write_bytes(b"previous\n")
    command = f"GENERATE symlink_format_manifest FOR TABLE {target}"
    if filename is None:
        before = _tree(path)
        with pytest.raises(Exception, match="line break"):
            spark.sql(command).collect()
        assert _tree(path) == before
    else:
        assert spark.table(target).collect() == [Row(id=41)]
        spark.sql(command).collect()
        assert manifest.read_text().splitlines() == [_local_file_uri(path / filename)]


def test_generate_manifest_typed_partitions(spark, tmp_path):
    table_path = tmp_path / "typed_parts"
    target = f"delta.`{table_path}`"
    spark.sql(
        f"CREATE TABLE {target} (id INT, d DATE, ts TIMESTAMP, b BOOLEAN, n INT) "
        "USING delta PARTITIONED BY (d, ts, b, n)"
    ).collect()
    spark.sql(
        f"INSERT INTO {target} VALUES "  # noqa: S608
        "(1, DATE '2024-01-15', TIMESTAMP '2024-01-15 12:34:56', true, 42), "
        "(2, NULL, NULL, false, NULL)"
    ).collect()
    spark.sql(f"GENERATE symlink_format_manifest FOR TABLE {target}").collect()
    _assert_manifest_matches_delta_log(table_path, expected_num_files=len(_active_files(table_path)))


def test_generate_manifest_deletion_vectors(spark, tmp_path):
    table_path = tmp_path / "dv_table"
    target = f"delta.`{table_path}`"
    spark.sql(
        f"CREATE TABLE {target} (id BIGINT, part STRING) USING delta PARTITIONED BY (part) "
        "TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')"
    ).collect()
    # Write 2 distinct partitions.
    spark.sql(f"INSERT INTO {target} VALUES (1, 'a'), (2, 'a'), (3, 'a')").collect()  # noqa: S608
    spark.sql(f"INSERT INTO {target} VALUES (10, 'b'), (11, 'b'), (12, 'b')").collect()  # noqa: S608

    # Deleting an entire partition does not produce a DV; GENERATE must succeed on DV-enabled tables without active DVs.
    spark.sql(f"DELETE FROM {target} WHERE part = 'a'").collect()  # noqa: S608
    assert all(f.deletionVector is None for f in _active_files(table_path))
    spark.sql(f"GENERATE symlink_format_manifest FOR TABLE {target}").collect()
    _assert_manifest_matches_delta_log(table_path, expected_num_files=1)

    # Partial delete produces a persistent DV -> GENERATE must fail and leave table/manifests unchanged.
    spark.sql(f"DELETE FROM {target} WHERE id = 10").collect()  # noqa: S608
    assert any(f.deletionVector is not None for f in _active_files(table_path))
    before = _tree(table_path)
    with pytest.raises(Exception, match="DELTA_UNSUPPORTED_GENERATE_WITH_DELETION_VECTORS"):
        spark.sql(f"GENERATE symlink_format_manifest FOR TABLE {target}").collect()
    assert _tree(table_path) == before

    # Disabling DV creation while an active DV still exists must still fail.
    spark.sql(f"ALTER TABLE {target} SET TBLPROPERTIES ('delta.enableDeletionVectors' = 'false')").collect()
    with pytest.raises(Exception, match="DELTA_UNSUPPORTED_GENERATE_WITH_DELETION_VECTORS"):
        spark.sql(f"GENERATE symlink_format_manifest FOR TABLE {target}").collect()

    # Purging DVs via REORG allows manifest generation to succeed again.
    spark.sql(f"REORG TABLE {target} APPLY (PURGE)").collect()
    assert all(f.deletionVector is None for f in _active_files(table_path))
    spark.sql(f"GENERATE symlink_format_manifest FOR TABLE {target}").collect()
    _assert_manifest_matches_delta_log(table_path, expected_num_files=1)
    assert spark.read.format("delta").load(str(table_path)).orderBy("id").collect() == [
        Row(id=11, part="b"),
        Row(id=12, part="b"),
    ]


@pytest.mark.parametrize("mapping", ["name", "id"])
def test_generate_manifest_rejects_column_mapping(spark, tmp_path, mapping):
    table_path = tmp_path / f"cm_{mapping}"
    target = f"delta.`{table_path}`"
    spark.sql(
        f"CREATE TABLE {target} (id INT, val STRING) USING delta "
        f"TBLPROPERTIES ('delta.columnMapping.mode' = '{mapping}')"
    ).collect()
    spark.sql(f"INSERT INTO {target} VALUES (1, 'a')").collect()  # noqa: S608
    before = _tree(table_path)
    with pytest.raises(Exception, match="DELTA_UNSUPPORTED_MANIFEST_GENERATION_WITH_COLUMN_MAPPING"):
        spark.sql(f"GENERATE symlink_format_manifest FOR TABLE {target}").collect()
    assert _tree(table_path) == before
    assert not (table_path / _MANIFEST_DIR).exists()


def test_generate_manifest_invalid_mode_and_targets(spark, tmp_path):
    delta_path = tmp_path / "valid_delta"
    spark.sql(f"CREATE TABLE delta.`{delta_path}` (id INT) USING delta").collect()
    spark.sql(f"INSERT INTO delta.`{delta_path}` VALUES (1)").collect()  # noqa: S608

    # Unsupported mode mentions supported mode symlink_format_manifest.
    with pytest.raises(Exception, match=r"DELTA_MODE_NOT_SUPPORTED.*symlink_format_manifest"):
        spark.sql(f"GENERATE invalid_mode FOR TABLE delta.`{delta_path}`").collect()

    # String literal path is rejected by SQL syntax, matching Spark.
    with pytest.raises(Exception, match=r"(?i)(parse|syntax|expected|invalid)"):
        spark.sql(
            f"GENERATE symlink_format_manifest FOR TABLE '{escape_sql_string_literal(str(delta_path))}'"
        ).collect()

    # Non-existent catalog table.
    with pytest.raises(Exception, match=r"(?i)(not found|does not exist|cannot be found)"):
        spark.sql("GENERATE symlink_format_manifest FOR TABLE no_such_delta_table").collect()

    # Non-Delta catalog table (Parquet).
    parquet_table = _table_name("non_delta_parquet")
    parquet_path = tmp_path / "parquet_tbl"
    spark.sql(
        f"CREATE TABLE {parquet_table} (id INT) USING parquet LOCATION '{escape_sql_string_literal(str(parquet_path))}'"
    ).collect()
    try:
        with pytest.raises(Exception, match=r"(?i)(delta|format|cannot target)"):
            spark.sql(f"GENERATE symlink_format_manifest FOR TABLE {parquet_table}").collect()
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {parquet_table}").collect()

    # View target rejected.
    view_name = _table_name("symlink_view")
    spark.sql(f"CREATE TEMPORARY VIEW {view_name} AS SELECT 1 AS id").collect()
    try:
        with pytest.raises(Exception, match=_TABLE_NOT_VIEW):
            spark.sql(f"GENERATE symlink_format_manifest FOR TABLE {view_name}").collect()
    finally:
        spark.catalog.dropTempView(view_name)


@pytest.mark.integration
def test_generate_manifest_spark_parity(spark, delta_jvm_spark, tmp_path):
    table_path = tmp_path / "spark parity % table"
    target = f"delta.`{table_path}`"

    with classic_spark_mode():
        delta_jvm_spark.sql(
            f"CREATE TABLE {target} (id INT, p1 STRING, p2 STRING) USING delta PARTITIONED BY (p1, p2)"
        ).collect()
        delta_jvm_spark.sql(
            f"INSERT INTO {target} VALUES "  # noqa: S608
            "(1, 'a', 'x'), "
            "(2, 'a', 'y'), "
            "(3, 'b', 'z'), "
            "(4, NULL, ''), "
            "(5, 'yes space', 'a/b%c=d#e?f:g'), "
            "(6, '库尔 勒', '$0$')"
        ).collect()
        delta_jvm_spark.sql(f"GENERATE symlink_format_manifest FOR TABLE {target}").collect()

    spark_exists, spark_files, spark_raw, _ = _read_manifest_tree(table_path)
    assert spark_exists

    # Regenerate from scratch using Sail and compare directory layout and exact manifest contents with Spark.
    shutil.rmtree(table_path / _MANIFEST_DIR)
    spark.sql(f"GENERATE symlink_format_manifest FOR TABLE {target}").collect()
    sail_exists, sail_files, sail_raw, _ = _read_manifest_tree(table_path)
    assert sail_exists
    assert set(sail_files.keys()) == set(spark_files.keys())
    for rel_path, spark_uris in spark_files.items():
        assert sorted(sail_files[rel_path]) == sorted(spark_uris)
        assert sail_raw[rel_path].endswith("\n") == spark_raw[rel_path].endswith("\n")
    _assert_manifest_matches_delta_log(table_path, expected_num_files=len(_active_files(table_path)))

    # Cross-engine refresh: Spark writes manifests (with .crc files), then Sail deletes a partition and regenerates.
    with classic_spark_mode():
        delta_jvm_spark.sql(f"GENERATE symlink_format_manifest FOR TABLE {target}").collect()

    spark.sql(f"DELETE FROM {target} WHERE p1 = 'b'").collect()  # noqa: S608
    spark.sql(f"GENERATE symlink_format_manifest FOR TABLE {target}").collect()
    _assert_manifest_matches_delta_log(table_path, expected_num_files=len(_active_files(table_path)))

    # Spark reads Sail's refreshed manifest directory directly (verifying no stale .crc ChecksumException and matching partitions).
    manifest_root = str(table_path / _MANIFEST_DIR)
    for session in [spark, delta_jvm_spark]:
        with classic_spark_mode() if session is delta_jvm_spark else nullcontext():
            manifest_df = session.read.text(manifest_root)
            manifest_uris = {row.value for row in manifest_df.select("value").collect()}
            expected_uris = {uri for uris in _expected_manifests_from_delta_log(table_path).values() for uri in uris}
            assert manifest_uris == expected_uris
            manifest_parts = set(manifest_df.select("p1", "p2").distinct().collect())
            table_parts = set(
                session.read.format("delta").load(str(table_path)).select("p1", "p2").distinct().collect()
            )
            assert manifest_parts == table_parts
