# SPDX-License-Identifier: Apache-2.0
# SPDX-FileComment: Credit: https://github.com/apache/iceberg/blob/3fabf2a2421062cf45b7822adfd3b6d874d1a5db/core/src/test/java/org/apache/iceberg/catalog/CatalogTests.java#L3314-L3364
import json
from pathlib import Path

import pytest

from pysail.testing.spark.utils.sql import escape_sql_string_literal

MAX = "write.metadata.previous-versions-max"
DELETE = "write.metadata.delete-after-commit.enabled"


@pytest.fixture
def table(spark, tmp_path):
    path = tmp_path / "retention"
    location = escape_sql_string_literal(str(path))
    try:
        spark.sql(f"CREATE TABLE retention (id BIGINT) USING iceberg LOCATION '{location}'")
        yield path
    finally:
        spark.sql("DROP TABLE IF EXISTS retention")


@pytest.mark.parametrize("cleanup", [False, True])
def test_metadata_history_and_file_retention(spark, table, cleanup):
    # Spark 4.1.4 + Iceberg 1.12.0 keep at least one predecessor, independently of deletion.
    directory = table / "metadata"
    history = {}
    files = {}

    def check(version, first):
        current = directory / f"v{version}.metadata.json"
        files.setdefault(version, current.read_bytes())
        metadata = json.loads(files[version])
        history[version] = {"timestamp-ms": metadata["last-updated-ms"], "metadata-file": current.as_uri()}
        assert metadata.get("metadata-log", []) == [history[i] for i in range(first, version)]
        entries = spark.table("retention.metadata_log_entries").collect()
        assert sorted(Path(row.file).name for row in entries) == [
            f"v{i}.metadata.json" for i in range(first, version + 1)
        ]
        assert {p.name: p.read_bytes() for p in directory.glob("*.metadata.json")} == {
            f"v{i}.metadata.json": files[i] for i in range(first if cleanup else 1, version + 1)
        }
        return metadata

    check(1, 1)
    spark.sql("INSERT INTO retention VALUES (1)")
    first_snapshot = check(2, 1)["current-snapshot-id"]
    spark.sql("INSERT INTO retention VALUES (2)")
    check(3, 1)
    spark.sql(f"ALTER TABLE retention SET TBLPROPERTIES ('{MAX}'='2', '{DELETE}'='{str(cleanup).lower()}')")
    check(4, 2)
    spark.sql("INSERT INTO retention VALUES (3)")
    check(5, 3)
    spark.sql(f"ALTER TABLE retention SET TBLPROPERTIES ('{MAX}'='0')")
    check(6, 5)
    spark.sql(f"ALTER TABLE retention SET TBLPROPERTIES ('{MAX}'='-1')")
    check(7, 6)
    with pytest.raises(Exception, match="previous-versions-max"):
        spark.sql(f"ALTER TABLE retention SET TBLPROPERTIES ('{MAX}'='invalid')").collect()
    check(7, 6)
    assert sorted(spark.read.format("iceberg").load(str(table)).collect()) == [(1,), (2,), (3,)]
    spark.sql(f"CALL system.set_current_snapshot(table => 'retention', snapshot_id => {first_snapshot})").collect()
    check(8, 7)
    assert spark.table("retention").collect() == [(1,)]


def test_enabling_cleanup_only_removes_files_evicted_by_this_commit(spark, table):
    spark.sql(f"ALTER TABLE retention SET TBLPROPERTIES ('{MAX}'='1')")
    spark.sql("INSERT INTO retention VALUES (1)")
    spark.sql(f"ALTER TABLE retention SET TBLPROPERTIES ('{DELETE}'='TRUE')")
    spark.sql("REPLACE TABLE retention USING iceberg AS SELECT 9L AS id")
    files = {p.name for p in (table / "metadata").glob("*.metadata.json")}
    # v1 had already left the log before cleanup was enabled.
    assert files == {"v1.metadata.json", "v4.metadata.json", "v5.metadata.json"}
    assert spark.table("retention").collect() == [(9,)]
    spark.sql(f"ALTER TABLE retention SET TBLPROPERTIES ('{MAX}'='3')")
    spark.sql("INSERT INTO retention VALUES (10)")
    metadata = json.loads((table / "metadata" / "v7.metadata.json").read_bytes())
    assert [Path(e["metadata-file"]).name for e in metadata["metadata-log"]] == [
        "v4.metadata.json",
        "v5.metadata.json",
        "v6.metadata.json",
    ]


def test_path_cleanup_preserves_independent_catalog_pointer(spark, sql_catalog):
    from pyiceberg.schema import Schema
    from pyiceberg.types import LongType, NestedField

    from pysail.tests._dev.spark.iceberg.utils import _local_file_path

    name = "default.path_retention"
    catalog_table = sql_catalog.create_table(
        name,
        schema=Schema(NestedField(1, "id", LongType(), required=False)),
        properties={MAX: "1", DELETE: "true"},
    )
    try:
        pointer = _local_file_path(catalog_table.metadata_location)
        original = pointer.read_bytes()
        location = catalog_table.location()
        for value in (1, 2, 3):
            spark.createDataFrame([(value,)], "id long").write.format("iceberg").mode("append").save(location)

        assert pointer.read_bytes() == original
        assert sql_catalog.load_table(name).current_snapshot() is None
        assert sorted(spark.read.format("iceberg").load(location).collect()) == [(1,), (2,), (3,)]
        assert {p.name for p in pointer.parent.glob("v*.metadata.json")} == {"v2.metadata.json", "v3.metadata.json"}
    finally:
        sql_catalog.drop_table(name)


def test_schema_replacement_cleans_up_after_catalog_publication(spark, table):
    spark.sql("INSERT INTO retention VALUES (1)")
    directory = table / "metadata"
    previous = directory / "v2.metadata.json"
    original = previous.read_bytes()
    location = escape_sql_string_literal(str(table))
    spark.sql(
        f"REPLACE TABLE retention (replacement STRING) USING iceberg LOCATION '{location}' "
        f"TBLPROPERTIES ('{MAX}'='1', '{DELETE}'='true')"
    )
    assert spark.table("retention").schema.simpleString() == "struct<replacement:string>"
    assert spark.table("retention").collect() == []
    assert {p.name for p in directory.glob("*.metadata.json")} == {"v2.metadata.json", "v3.metadata.json"}
    assert previous.read_bytes() == original
    metadata = json.loads((directory / "v3.metadata.json").read_bytes())
    assert metadata["metadata-log"] == [
        {"timestamp-ms": json.loads(original)["last-updated-ms"], "metadata-file": previous.as_uri()}
    ]
