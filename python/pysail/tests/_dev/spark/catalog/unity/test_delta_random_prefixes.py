# SPDX-License-Identifier: Apache-2.0

import re

import pyarrow.parquet as pq
import pytest

from pysail.tests._dev.spark.catalog.unity.conftest import (
    _actions,
    _assert_published_unity_commit,
    _delta_commit_actions,
    _delta_commit_file,
    _location_to_path,
    _table_location,
    _unity_table_info,
)


@pytest.mark.parametrize("kind", ["MANAGED", "EXTERNAL"])
def test_delta_random_prefix_length_change(
    spark, database, unity_storage_root, unity_rest_url, unity_uses_delta_api, kind
):
    table = f"{database}.prefixes"
    location = "" if kind == "MANAGED" else f"LOCATION '{(unity_storage_root / database).as_uri()}'"
    spark.sql(
        f"CREATE TABLE {table} (id INT, p STRING) USING delta PARTITIONED BY (p) {location} "
        "TBLPROPERTIES ('delta.randomizeFilePrefixes'='true', 'delta.randomPrefixLength'='6')"
    )
    spark.sql(f"INSERT INTO {table} VALUES (1, 'a/b')")  # noqa: S608
    root = _location_to_path(_table_location(spark, table))
    spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('delta.randomPrefixLength'='3')")
    if kind == "MANAGED":
        # Force the next write to read the ratified metadata from the catalog.
        _assert_published_unity_commit(unity_rest_url, table, root, 2)
        _delta_commit_file(root, 2).unlink()
    spark.sql(f"INSERT INTO {table} VALUES (2, NULL)")  # noqa: S608
    info = _unity_table_info(unity_rest_url, table)
    assert info["table_type"] == kind
    if kind == "MANAGED":
        assert info["properties"]["delta.randomPrefixLength"] == "3"
        _assert_published_unity_commit(unity_rest_url, table, root, 3)
    for version, length, part, row_id in [(1, 6, "a/b", 1), (3, 3, None, 2)]:
        (add,) = _actions(_delta_commit_actions(root, version), "add")
        assert re.fullmatch(rf"[a-zA-Z0-9]{{{length}}}/part-[^/]+\.parquet", add["path"])
        assert list(add["partitionValues"].values()) == [part]
        file = root / add["path"]
        assert file.stat().st_size == add["size"]
        assert pq.ParquetFile(file).read().column(0).to_pylist() == [row_id]
    assert spark.table(table).orderBy("id").collect() == [(1, "a/b"), (2, None)]
    if kind == "MANAGED" and not unity_uses_delta_api:
        with pytest.raises(Exception, match="DATA_CLEANUP"):
            spark.sql(f"VACUUM {table} DRY RUN").collect()
    else:
        assert spark.sql(f"VACUUM {table} DRY RUN").collect() == []
