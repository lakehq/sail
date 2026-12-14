# SPDX-License-Identifier: Apache-2.0

from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pyspark.sql.functions as F  # noqa: N812
import pytest
from pyiceberg.manifest import DataFileContent, ManifestContent
from pyiceberg.schema import Schema
from pyiceberg.table import TableProperties
from pyiceberg.typedef import Record
from pyiceberg.types import LongType, NestedField, StringType

from pysail.testing._dev.spark.steps.iceberg import (
    _current_manifest_list,
    _current_snapshot,
    _find_latest_metadata,
    _latest_metadata_path,
    _metadata_file_version,
)
from pysail.testing.spark.utils.sql import escape_sql_string_literal
from pysail.tests._dev.spark.iceberg.utils import _current_manifest_entries, _local_file_path

UNPARTITIONED_LAST_PARTITION_ID = 999


def _uri_sql(path: Path) -> str:
    return escape_sql_string_literal(path.as_uri())


def _drop_table(spark, name: str) -> None:
    spark.sql(f"DROP TABLE IF EXISTS {name}")


def _parquet_file_paths(table_path: Path) -> set[Path]:
    return {path.relative_to(table_path) for path in table_path.rglob("*.parquet")}


def _find_data_file_row_position(table_path: Path, target_id: int) -> tuple[Path, int]:
    for relative_path in sorted(_parquet_file_paths(table_path)):
        data_file = table_path / relative_path
        row_offset = 0
        for batch in pq.ParquetFile(data_file).iter_batches(columns=["id"]):
            ids = batch.column("id").to_pylist()
            if target_id in ids:
                return data_file, row_offset + ids.index(target_id)
            row_offset += batch.num_rows
    pytest.fail(f"target id {target_id} was not found in Iceberg data files")


def _current_manifests(table_path: Path) -> list[dict]:
    metadata = _find_latest_metadata(table_path)
    return _current_manifest_list(metadata)["manifests"]


def _manifest_count(manifests: list[dict], *, content: str, key: str) -> int:
    return sum(manifest.get(key) or 0 for manifest in manifests if manifest.get("content") == content)


def _assert_current_snapshot_metadata(
    table_path: Path,
    metadata: dict,
    *,
    expected_metadata_version: int,
    expected_snapshot_count: int,
) -> dict:
    snapshot = _current_snapshot(metadata)
    assert metadata["current-snapshot-id"] == snapshot["snapshot-id"]
    assert metadata["last-sequence-number"] == snapshot["sequence-number"]
    assert metadata["last-partition-id"] == UNPARTITIONED_LAST_PARTITION_ID
    assert metadata["refs"]["main"]["snapshot-id"] == snapshot["snapshot-id"]
    assert metadata["snapshot-log"][-1]["snapshot-id"] == snapshot["snapshot-id"]
    assert len(metadata["snapshots"]) == expected_snapshot_count
    assert _metadata_file_version(_latest_metadata_path(table_path)) == expected_metadata_version
    assert metadata["metadata-log"][-1]["metadata-file"].endswith(
        f"/metadata/v{expected_metadata_version - 1}.metadata.json"
    )
    return snapshot


def test_iceberg_merge_mor_update_delete_insert_writes_delete_manifest_and_reads_rows(spark, tmp_path):
    table_name = "iceberg_merge_mor_rows"
    table_path = tmp_path / table_name

    _drop_table(spark, table_name)
    try:
        spark.sql(
            f"""
            CREATE TABLE {table_name} (
              id INT,
              value STRING,
              flag STRING
            )
            USING iceberg
            LOCATION '{_uri_sql(table_path)}'
            TBLPROPERTIES (
              'format-version' = '2',
              'write.merge.mode' = 'merge-on-read',
              'write.data.path' = 'custom_data'
            )
            """
        )
        spark.sql(
            """
            INSERT INTO iceberg_merge_mor_rows
            SELECT * FROM VALUES
              (1, 'old', 'keep'),
              (2, 'old', 'update'),
              (3, 'old', 'delete')
            """
        )
        spark.sql(
            """
            CREATE OR REPLACE TEMP VIEW iceberg_merge_mor_source AS
            SELECT * FROM VALUES
              (2, 'new', 'insert'),
              (3, 'ignored', 'delete'),
              (4, 'ins', 'insert')
            AS src(id, value, flag)
            """
        )

        spark.sql(
            """
            MERGE INTO iceberg_merge_mor_rows AS t
            USING iceberg_merge_mor_source AS s
            ON t.id = s.id
            WHEN MATCHED AND t.flag = 'update' THEN
              UPDATE SET value = s.value
            WHEN MATCHED AND t.flag = 'delete' THEN
              DELETE
            WHEN NOT MATCHED THEN
              INSERT (id, value, flag) VALUES (s.id, s.value, s.flag)
            """
        )

        rows = [
            tuple(row) for row in spark.sql("SELECT id, value, flag FROM iceberg_merge_mor_rows ORDER BY id").collect()
        ]
        assert rows == [
            (1, "old", "keep"),
            (2, "new", "update"),
            (4, "ins", "insert"),
        ]

        metadata = _find_latest_metadata(table_path)
        current_snapshot = _assert_current_snapshot_metadata(
            table_path,
            metadata,
            expected_metadata_version=3,
            expected_snapshot_count=2,
        )
        assert current_snapshot["summary"]["operation"] == "overwrite"
        assert current_snapshot["summary"]["total-records"] == "5"

        manifests = _current_manifest_list(metadata)["manifests"]
        data_manifests = [manifest for manifest in manifests if manifest.get("content") == "data"]
        delete_manifests = [manifest for manifest in manifests if manifest.get("content") == "deletes"]
        assert any(manifest["sequence-number"] < current_snapshot["sequence-number"] for manifest in data_manifests)
        assert any(
            manifest["sequence-number"] == current_snapshot["sequence-number"]
            and (manifest.get("added-files-count") or 0) > 0
            for manifest in data_manifests
        )
        assert all(manifest["sequence-number"] == current_snapshot["sequence-number"] for manifest in delete_manifests)
        assert _manifest_count(manifests, content="deletes", key="added-files-count") >= 1
        assert _manifest_count(manifests, content="deletes", key="added-rows-count") >= 2
        assert _manifest_count(manifests, content="data", key="deleted-files-count") == 0
        assert _manifest_count(manifests, content="data", key="deleted-rows-count") == 0

        custom_prefix = f"{(table_path / 'custom_data').as_uri()}/"
        data_entries = _current_manifest_entries(table_path, ManifestContent.DATA)
        delete_entries = _current_manifest_entries(table_path, ManifestContent.DELETES)
        assert data_entries
        assert delete_entries
        assert current_snapshot["summary"]["total-data-files"] == str(len(data_entries))
        assert current_snapshot["summary"]["total-delete-files"] == str(len(delete_entries))
        assert all(entry.data_file.file_path.startswith(custom_prefix) for entry in data_entries)
        assert all(entry.data_file.file_path.startswith(f"{custom_prefix}delete-") for entry in delete_entries)
        referenced_data_files = {entry.data_file.file_path for entry in data_entries}
        deleted_row_file_paths = [
            path
            for entry in delete_entries
            for path in pq.read_table(_local_file_path(entry.data_file.file_path), columns=["file_path"])
            .column("file_path")
            .to_pylist()
        ]
        assert deleted_row_file_paths
        assert all(entry.data_file.content == DataFileContent.POSITION_DELETES for entry in delete_entries)
        assert all(path in referenced_data_files for path in deleted_row_file_paths)
        assert all(entry.data_file.sort_order_id is None for entry in delete_entries)
        assert all(not entry.data_file.equality_ids for entry in delete_entries)
        assert all(getattr(entry.data_file, "content_offset", None) is None for entry in delete_entries)
        assert all(getattr(entry.data_file, "content_size_in_bytes", None) is None for entry in delete_entries)
        assert sum(entry.data_file.record_count for entry in delete_entries) >= 2
    finally:
        _drop_table(spark, table_name)


@pytest.mark.spark(version=">=4", reason="Uses DataFrame.mergeInto")
def test_iceberg_dataframe_merge_into_mor_update_delete_insert(spark, tmp_path):
    table_name = "iceberg_dataframe_merge_mor"
    table_path = tmp_path / table_name

    _drop_table(spark, table_name)
    try:
        spark.sql(
            f"""
            CREATE TABLE {table_name} (
              id INT,
              value STRING,
              flag STRING
            )
            USING iceberg
            LOCATION '{_uri_sql(table_path)}'
            TBLPROPERTIES (
              'format-version' = '2',
              'write.merge.mode' = 'merge-on-read'
            )
            """
        )
        spark.sql(
            """
            INSERT INTO iceberg_dataframe_merge_mor
            SELECT * FROM VALUES
              (1, 'old', 'keep'),
              (2, 'old', 'update'),
              (3, 'old', 'delete')
            """
        )

        source_df = spark.createDataFrame(
            [(2, "new", "insert"), (3, "ignored", "delete"), (4, "ins", "insert")],
            "src_id INT, src_value STRING, src_flag STRING",
        )
        (
            source_df.mergeInto(table_name, F.expr("id = src_id"))
            .whenMatched(F.expr("flag = 'update'"))
            .update(assignments={"value": F.col("src_value")})
            .whenMatched(F.expr("flag = 'delete'"))
            .delete()
            .whenNotMatched()
            .insert(
                assignments={
                    "id": F.col("src_id"),
                    "value": F.col("src_value"),
                    "flag": F.col("src_flag"),
                }
            )
            .merge()
        )

        rows = [
            tuple(row)
            for row in spark.sql("SELECT id, value, flag FROM iceberg_dataframe_merge_mor ORDER BY id").collect()
        ]
        assert rows == [
            (1, "old", "keep"),
            (2, "new", "update"),
            (4, "ins", "insert"),
        ]

        metadata = _find_latest_metadata(table_path)
        snapshot = _assert_current_snapshot_metadata(
            table_path,
            metadata,
            expected_metadata_version=3,
            expected_snapshot_count=2,
        )
        assert snapshot["summary"]["operation"] == "overwrite"
        assert snapshot["summary"]["added-position-deletes"] == "2"
        assert snapshot["summary"]["total-records"] == "5"
        data_entries = _current_manifest_entries(table_path, ManifestContent.DATA)
        delete_entries = _current_manifest_entries(table_path, ManifestContent.DELETES)
        assert snapshot["summary"]["total-data-files"] == str(len(data_entries))
        assert snapshot["summary"]["total-delete-files"] == str(len(delete_entries))
    finally:
        _drop_table(spark, table_name)


def test_iceberg_merge_rejects_multiple_source_rows_for_one_target_row(spark, tmp_path):
    table_name = "iceberg_merge_cardinality"
    table_path = tmp_path / table_name

    _drop_table(spark, table_name)
    try:
        spark.sql(
            f"""
            CREATE TABLE {table_name} (
              id INT,
              value STRING
            )
            USING iceberg
            LOCATION '{_uri_sql(table_path)}'
            TBLPROPERTIES (
              'format-version' = '2',
              'write.merge.mode' = 'merge-on-read'
            )
            """
        )
        spark.sql("INSERT INTO iceberg_merge_cardinality VALUES (1, 'target')")
        spark.sql(
            """
            CREATE OR REPLACE TEMP VIEW iceberg_merge_cardinality_source AS
            SELECT * FROM VALUES
              (1, 'source-a'),
              (1, 'source-b')
            AS src(id, value)
            """
        )

        with pytest.raises(Exception, match=r"MERGE_CARDINALITY_VIOLATION|Multiple source rows"):
            spark.sql(
                f"""
                MERGE INTO {table_name} AS t
                USING iceberg_merge_cardinality_source AS s
                ON t.id = s.id
                WHEN MATCHED THEN
                  UPDATE SET value = s.value
                WHEN NOT MATCHED THEN
                  INSERT *
                """
            ).collect()

        rows = [tuple(row) for row in spark.sql("SELECT id, value FROM iceberg_merge_cardinality").collect()]
        assert rows == [(1, "target")]
        assert len(_current_manifests(table_path)) == 1
    finally:
        _drop_table(spark, table_name)


def test_iceberg_merge_rejects_position_deletes_on_v1_table(spark, tmp_path):
    table_name = "iceberg_merge_v1_position_delete"
    table_path = tmp_path / table_name

    _drop_table(spark, table_name)
    try:
        spark.sql(
            f"""
            CREATE TABLE {table_name} (
              id INT,
              value STRING
            )
            USING iceberg
            LOCATION '{_uri_sql(table_path)}'
            TBLPROPERTIES (
              'format-version' = '1',
              'write.merge.mode' = 'merge-on-read'
            )
            """
        )
        spark.sql("INSERT INTO iceberg_merge_v1_position_delete VALUES (1, 'old')")
        spark.sql(
            """
            CREATE OR REPLACE TEMP VIEW iceberg_merge_v1_source AS
            SELECT * FROM VALUES (1, 'new') AS src(id, value)
            """
        )
        before_metadata_path = _latest_metadata_path(table_path)
        before_parquet_files = _parquet_file_paths(table_path)

        with pytest.raises(Exception, match=r"format-version 2|position delete writes"):
            spark.sql(
                f"""
                MERGE INTO {table_name} AS t
                USING iceberg_merge_v1_source AS s
                ON t.id = s.id
                WHEN MATCHED THEN
                  UPDATE SET value = s.value
                """
            ).collect()

        rows = [tuple(row) for row in spark.sql("SELECT id, value FROM iceberg_merge_v1_position_delete").collect()]
        assert rows == [(1, "old")]
        assert _latest_metadata_path(table_path) == before_metadata_path
        assert _parquet_file_paths(table_path) == before_parquet_files
        assert len(_find_latest_metadata(table_path)["snapshots"]) == 1
    finally:
        _drop_table(spark, table_name)


@pytest.mark.parametrize(
    ("column", "action"),
    [
        ("typo", "WHEN MATCHED THEN UPDATE SET typo = s.extra"),
        ("typo", "WHEN NOT MATCHED THEN INSERT (id, typo) VALUES (s.id, s.extra)"),
        ("typo", "WHEN NOT MATCHED BY SOURCE THEN UPDATE SET typo = 1"),
        ("EXTRA", "WHEN MATCHED THEN UPDATE SET EXTRA = s.extra"),
        (
            "extra",
            "WHEN MATCHED THEN UPDATE SET extra = s.extra+7 "
            "WHEN NOT MATCHED THEN INSERT (id, extra) VALUES (s.id, s.extra)",
        ),
        (
            "extra",
            "WHEN MATCHED THEN UPDATE SET extra = s.extra "
            "WHEN NOT MATCHED THEN INSERT (id, extra) VALUES (s.id, DEFAULT)",
        ),
    ],
)
def test_iceberg_merge_schema_evolution_rejects_unrelated_assignments(spark, tmp_path, column, action):
    name = "iceberg_merge_unrelated"
    try:
        spark.sql(f"CREATE TABLE {name} (id INT) USING iceberg LOCATION '{_uri_sql(tmp_path)}'")
        spark.sql(f"INSERT INTO {name} VALUES (1)")  # noqa: S608
        before = _latest_metadata_path(tmp_path)
        with pytest.raises(Exception, match=f"Cannot resolve MERGE target column `{column}`"):
            spark.sql(f"""
                MERGE WITH SCHEMA EVOLUTION INTO {name} t
                USING (SELECT 2 AS id, 7 AS extra) s ON t.id = s.id
                {action}
            """).collect()
        assert _latest_metadata_path(tmp_path) == before
    finally:
        _drop_table(spark, name)


@pytest.mark.parametrize("mode", ["merge-on-read", "copy-on-write"])
@pytest.mark.parametrize(
    "action",
    [
        "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *",
        "WHEN MATCHED THEN UPDATE SET `#0` = s.`#0`, `#2` = s.`#2` "
        "WHEN NOT MATCHED THEN INSERT (id, `#0`, `#2`) VALUES (s.id, s.`#0`, s.`#2`)",
    ],
)
def test_iceberg_merge_schema_evolution_quoted_column_names(spark, tmp_path, mode, action):
    name = "iceberg_merge_quoted"
    try:
        spark.sql(f"""
            CREATE TABLE {name} (id INT, a INT) USING iceberg LOCATION '{_uri_sql(tmp_path)}'
            TBLPROPERTIES ('format-version'='2', 'write.merge.mode'='{mode}')
        """)
        spark.sql("INSERT INTO iceberg_merge_quoted VALUES (1, 2), (2, 4)")
        for row_id in (1, 3):
            spark.sql(f"""
                MERGE WITH SCHEMA EVOLUTION INTO {name} t
                USING (SELECT {row_id} id, 3 `#0`, 5 `#2`) s ON t.id = s.id
                {action}
            """).collect()
        assert spark.table(name).schema.names == ["id", "a", "#0", "#2"]
        assert spark.sql("SELECT * FROM iceberg_merge_quoted ORDER BY id").collect() == [
            (1, 2, 3, 5),
            (2, 4, None, None),
            (3, None, 3, 5),
        ]
        assert _find_latest_metadata(tmp_path)["last-column-id"] == 4
    finally:
        _drop_table(spark, name)


@pytest.mark.parametrize("mode", ["merge-on-read", "copy-on-write"])
def test_iceberg_merge_schema_evolution_nested_assignment(spark, tmp_path, mode):
    name = "iceberg_merge_nested_assignment"
    try:
        spark.sql(f"""
            CREATE TABLE {name} (id INT, v STRUCT<a:INT,b:INT>) USING iceberg LOCATION '{_uri_sql(tmp_path)}'
            TBLPROPERTIES ('format-version'='2', 'write.merge.mode'='{mode}')
        """)
        spark.sql("""
            INSERT INTO iceberg_merge_nested_assignment VALUES
                (1, named_struct('a',1,'b',8)), (2, NULL), (4, named_struct('a',7,'b',9))
        """)
        merge = """
            MERGE WITH SCHEMA EVOLUTION INTO iceberg_merge_nested_assignment t
            USING (
                SELECT id, named_struct('c',id*11,'d',id*12) v FROM VALUES (1),(2),(3) src(id)
            ) s ON t.id = s.id
            WHEN MATCHED THEN UPDATE SET
        """
        before = _latest_metadata_path(tmp_path)
        for invalid in ("v.c=s.v.d", "v.c=s.v.c+1", "v.c=s.v.c,v=s.v"):
            with pytest.raises(Exception, match=r"Cannot resolve MERGE target column|Multiple assignments"):
                spark.sql(merge + invalid).collect()
            assert _latest_metadata_path(tmp_path) == before

        spark.sql(merge + "v.c=s.v.c").collect()
        assert spark.table(name).schema["v"].dataType.names == ["a", "b", "c"]
        assert spark.table(name).orderBy("id").collect() == [
            (1, (1, 8, 11)),
            (2, (None, None, 22)),
            (4, (7, 9, None)),
        ]
    finally:
        _drop_table(spark, name)


@pytest.mark.parametrize("mode", ["merge-on-read", "copy-on-write"])
def test_iceberg_merge_schema_evolution_collection_structs(spark, tmp_path, mode):
    name = "iceberg_merge_collection_structs"
    setting = "spark.sql.mergeNestedTypeCoercion.enabled"
    original = spark.conf.get(setting, "false")
    try:
        spark.conf.set(setting, "true")
        spark.sql(f"""
            CREATE TABLE {name} (id INT, v ARRAY<STRUCT<a:INT,b:INT>>, w MAP<STRING,STRUCT<a:INT>>)
            USING iceberg LOCATION '{_uri_sql(tmp_path)}'
            TBLPROPERTIES ('format-version'='2', 'write.merge.mode'='{mode}')
        """)
        spark.sql("""
            INSERT INTO iceberg_merge_collection_structs VALUES
                (1, array(named_struct('a',1,'b',8)), map('k', named_struct('a',1))),
                (2, array(named_struct('a',3,'b',9)), map('k', named_struct('a',3)))
        """)
        spark.sql("""
            MERGE WITH SCHEMA EVOLUTION INTO iceberg_merge_collection_structs t
            USING (
                SELECT id, array(named_struct('c',id*11,'a',5000000000L+id),NULL) v,
                       map('k',named_struct('c',id*13,'a',id*2)) w
                FROM VALUES (1),(3) src(id)
            ) s ON t.id = s.id
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
        """).collect()
        assert spark.table(name).schema.simpleString() == (
            "struct<id:int,v:array<struct<a:bigint,b:int,c:int>>,w:map<string,struct<a:int,c:int>>>"
        )
        assert spark.table(name).orderBy("id").collect() == [
            (1, [(5000000001, None, 11), None], {"k": (2, 13)}),
            (2, [(3, 9, None)], {"k": (3, None)}),
            (3, [(5000000003, None, 33), None], {"k": (6, 39)}),
        ]
        metadata = _find_latest_metadata(tmp_path)
        schema = next(s for s in metadata["schemas"] if s["schema-id"] == metadata["current-schema-id"])
        array, mapping = [field["type"] for field in schema["fields"][1:]]
        assert [(f["name"], f["id"]) for f in array["element"]["fields"]] == [("a", 5), ("b", 6), ("c", 10)]
        assert [(f["name"], f["id"]) for f in mapping["value"]["fields"]] == [("a", 9), ("c", 11)]
    finally:
        spark.conf.set(setting, original)
        _drop_table(spark, name)


@pytest.mark.parametrize(
    ("condition", "actions", "expected"),
    [
        ("AND t.extra IS NULL", "WHEN MATCHED THEN UPDATE SET *", [(1, 22), (2, None)]),
        ("", "WHEN MATCHED AND t.extra IS NULL THEN UPDATE SET extra=s.extra", [(1, 22), (2, None)]),
        (
            "",
            "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED BY SOURCE AND extra IS NULL THEN UPDATE SET extra=33",
            [(1, 22), (2, 33)],
        ),
    ],
)
def test_iceberg_merge_schema_evolution_conditions_use_new_target_fields(spark, tmp_path, condition, actions, expected):
    name = "iceberg_merge_condition"
    try:
        spark.sql(f"CREATE TABLE {name} (id INT) USING iceberg LOCATION '{_uri_sql(tmp_path)}'")
        spark.sql("INSERT INTO iceberg_merge_condition VALUES (1), (2)")
        spark.sql(f"""
            MERGE WITH SCHEMA EVOLUTION INTO {name} t
            USING (SELECT 1 id, 22 extra) s ON t.id = s.id {condition}
            {actions}
        """).collect()
        assert spark.table(name).orderBy("id").collect() == expected
    finally:
        _drop_table(spark, name)


def test_iceberg_merge_schema_evolution_resolves_existing_struct_roots_first(spark, tmp_path):
    name = "iceberg_merge_initial_struct"
    try:
        spark.sql(f"CREATE TABLE {name} (id INT, v STRUCT<a:INT>) USING iceberg LOCATION '{_uri_sql(tmp_path)}'")
        spark.sql("INSERT INTO iceberg_merge_initial_struct VALUES (1,named_struct('a',1)), (2,NULL)")
        merge = """
            MERGE WITH SCHEMA EVOLUTION INTO iceberg_merge_initial_struct t
            USING (SELECT 1 id, named_struct('a',11,'b',99) v) s ON t.id=s.id
        """
        before = _latest_metadata_path(tmp_path)
        for clauses in (
            "AND t.v.b IS NOT NULL WHEN NOT MATCHED THEN INSERT *",
            "AND t.v.b IS NULL WHEN MATCHED THEN DELETE WHEN NOT MATCHED THEN INSERT *",
            "WHEN MATCHED AND t.v.b IS NULL THEN UPDATE SET v.b=s.v.b",
        ):
            with pytest.raises(Exception, match="cannot resolve attribute"):
                spark.sql(merge + clauses).collect()
        assert _latest_metadata_path(tmp_path) == before
        clauses = """
            WHEN MATCHED AND t.v.a=1 THEN UPDATE SET v.b=s.v.b
            WHEN NOT MATCHED BY SOURCE AND t.v.b IS NULL THEN UPDATE SET v.b=9
        """
        spark.sql(merge + clauses).collect()
        assert spark.table(name).orderBy("id").collect() == [(1, (1, 99)), (2, (None, 9))]
    finally:
        _drop_table(spark, name)


@pytest.mark.parametrize(
    ("target", "source", "clauses"),
    [
        ("STRUCT<a:INT,b:INT NOT NULL>", "named_struct('c',7)", "WHEN NOT MATCHED THEN INSERT *"),
        (
            "STRUCT<a:INT,b:INT NOT NULL>",
            "named_struct('c',7)",
            "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *",
        ),
        (
            "ARRAY<STRUCT<a:INT,b:INT NOT NULL>>",
            "CAST(array() AS ARRAY<STRUCT<a:INT,c:INT>>)",
            "WHEN MATCHED THEN UPDATE SET *",
        ),
        (
            "MAP<STRING,STRUCT<a:INT,b:INT NOT NULL>>",
            "CAST(NULL AS MAP<STRING,STRUCT<a:INT,c:INT>>)",
            "WHEN MATCHED THEN UPDATE SET *",
        ),
    ],
)
def test_iceberg_merge_schema_evolution_cannot_omit_required_replacement_fields(
    spark, tmp_path, target, source, clauses
):
    name = "iceberg_merge_required_replacement"
    setting = "spark.sql.mergeNestedTypeCoercion.enabled"
    original = spark.conf.get(setting, "false")
    try:
        spark.conf.set(setting, "true")
        spark.sql(f"CREATE TABLE {name} (id INT, v {target}) USING iceberg LOCATION '{_uri_sql(tmp_path)}'")
        spark.sql("INSERT INTO iceberg_merge_required_replacement VALUES (1,NULL)")
        before = _latest_metadata_path(tmp_path)
        with pytest.raises(Exception, match="CANNOT_SAFELY_CAST"):
            spark.sql(f"""
                MERGE WITH SCHEMA EVOLUTION INTO {name} t
                USING (SELECT 1 id, {source} v) s ON t.id=s.id {clauses}
            """).collect()
        assert _latest_metadata_path(tmp_path) == before
        assert spark.table(name).collect() == [(1, None)]
    finally:
        spark.conf.set(setting, original)
        _drop_table(spark, name)


@pytest.mark.parametrize(
    ("source", "predicate", "assignments", "expected"),
    [
        ("named_struct('x',21) r", "r.x=21", "r=s.r,v=r.x", (21, (21,))),
        ("named_struct('a',named_struct('x',21)) r", "r.a.x=21", "r=s.r,v=r.a.x", (21, ((21,),))),
        ("named_struct('x',21) t,22 x", "t.x=21", "x=s.x,v=t.x", (21, 22)),
        (
            "named_struct('x',21) r",
            "r.x=21",
            "r=s.r,v=transform(array(named_struct('x',7)), r -> r.x)[0]",
            (7, (21,)),
        ),
    ],
)
def test_iceberg_merge_schema_evolution_keeps_source_paths(spark, tmp_path, source, predicate, assignments, expected):
    name = "iceberg_merge_source_path"
    try:
        spark.sql(f"CREATE TABLE {name} (id INT, v INT) USING iceberg LOCATION '{_uri_sql(tmp_path)}'")
        spark.sql("INSERT INTO iceberg_merge_source_path VALUES (1,101),(2,102)")
        spark.sql(f"""
            MERGE WITH SCHEMA EVOLUTION INTO {name} t
            USING (SELECT 1 id, {source}) s ON t.id=s.id AND {predicate}
            WHEN MATCHED AND {predicate} THEN UPDATE SET {assignments}
        """).collect()
        assert spark.table(name).orderBy("id").collect() == [(1, *expected), (2, 102, None)]
    finally:
        _drop_table(spark, name)


def test_iceberg_merge_schema_evolution_keeps_original_target_paths(spark, tmp_path):
    name = "iceberg_merge_target_path"
    try:
        spark.sql(f"CREATE TABLE {name} (id INT, v INT, t STRUCT<x:INT>) USING iceberg LOCATION '{_uri_sql(tmp_path)}'")
        spark.sql(
            "INSERT INTO iceberg_merge_target_path VALUES (1,101,named_struct('x',56)),(2,102,named_struct('x',7))"
        )
        before = _latest_metadata_path(tmp_path)
        with pytest.raises(Exception, match="ambiguous attribute"):
            spark.sql("""
                MERGE WITH SCHEMA EVOLUTION INTO iceberg_merge_target_path t
                USING (SELECT 1 id,22 x,named_struct('x',21) t) s ON t.id=s.id AND t.x=56
                WHEN MATCHED THEN UPDATE SET x=s.x
            """).collect()
        assert _latest_metadata_path(tmp_path) == before
        spark.sql("""
            MERGE WITH SCHEMA EVOLUTION INTO iceberg_merge_target_path t
            USING (SELECT 1 id,22 x) s ON t.id=s.id AND t.x=56
            WHEN MATCHED THEN UPDATE SET t.x=12,x=s.x,v=t.x
            WHEN NOT MATCHED BY SOURCE AND t.x=7 THEN UPDATE SET v=t.x
        """).collect()
        assert spark.table(name).orderBy("id").collect() == [(1, 56, (12,), 22), (2, 7, (7,), None)]
    finally:
        _drop_table(spark, name)


def test_iceberg_merge_schema_evolution_nested_conditions_and_sibling_updates(spark, tmp_path):
    name = "iceberg_merge_nested_condition"
    try:
        spark.sql(f"CREATE TABLE {name} (id INT, v STRUCT<a:INT,b:INT>) USING iceberg LOCATION '{_uri_sql(tmp_path)}'")
        spark.sql("""
            INSERT INTO iceberg_merge_nested_condition VALUES
                (1, named_struct('a',1,'b',8)), (2, named_struct('a',2,'b',9))
        """)
        spark.sql("""
            MERGE WITH SCHEMA EVOLUTION INTO iceberg_merge_nested_condition t
            USING (SELECT id, named_struct('a',5,'c',id*11) v FROM VALUES (1),(2) src(id)) s ON t.id = s.id
            WHEN MATCHED AND t.id=1 AND t.v.b IS NOT NULL THEN UPDATE SET v.a=s.v.a
            WHEN MATCHED THEN UPDATE SET v.c=s.v.c
        """).collect()
        assert spark.table(name).orderBy("id").collect() == [(1, (5, 8, None)), (2, (2, 9, 22))]
    finally:
        _drop_table(spark, name)


@pytest.mark.parametrize(
    ("action", "source_id", "expected"),
    [
        ("WHEN MATCHED THEN UPDATE SET v=s.v", 1, [(1, (20, None))]),
        ("WHEN MATCHED THEN UPDATE SET *", 1, [(1, (20, 8))]),
        ("WHEN NOT MATCHED THEN INSERT *", 2, [(1, (1, 8)), (2, (20, None))]),
        ("WHEN NOT MATCHED THEN INSERT (id,v) VALUES (s.id,s.v)", 2, [(1, (1, 8)), (2, (20, None))]),
    ],
)
def test_iceberg_merge_schema_evolution_requires_nested_coercion(spark, tmp_path, action, source_id, expected):
    name = "iceberg_merge_nested_coercion"
    setting = "spark.sql.mergeNestedTypeCoercion.enabled"
    original = spark.conf.get(setting, "false")
    try:
        spark.sql(f"CREATE TABLE {name} (id INT, v STRUCT<a:INT,b:INT>) USING iceberg LOCATION '{_uri_sql(tmp_path)}'")
        spark.sql("INSERT INTO iceberg_merge_nested_coercion VALUES (1, named_struct('a',1,'b',8))")
        before = _latest_metadata_path(tmp_path)
        merge = f"""
            MERGE WITH SCHEMA EVOLUTION INTO {name} t
            USING (SELECT {source_id} id, named_struct('a',20) v) s ON t.id = s.id
            {action}
        """
        spark.conf.set(setting, "false")
        with pytest.raises(Exception, match="CANNOT_SAFELY_CAST"):
            spark.sql(merge).collect()
        assert _latest_metadata_path(tmp_path) == before
        assert spark.table(name).collect() == [(1, (1, 8))]
        spark.conf.set(setting, "true")
        spark.sql(merge).collect()
        assert spark.table(name).orderBy("id").collect() == expected
    finally:
        spark.conf.set(setting, original)
        _drop_table(spark, name)


def test_iceberg_merge_schema_evolution_requires_explicit_timestamp_to_date_cast(spark, tmp_path):
    name = "iceberg_merge_date"
    try:
        spark.sql(f"CREATE TABLE {name} (id INT, v DATE) USING iceberg LOCATION '{_uri_sql(tmp_path)}'")
        spark.sql("INSERT INTO iceberg_merge_date VALUES (1, DATE'2020-01-01')")
        before = _latest_metadata_path(tmp_path)
        merge = """
            MERGE WITH SCHEMA EVOLUTION INTO iceberg_merge_date t
            USING (SELECT 1 id, TIMESTAMP'2026-11-01 22:33:59' v, 90 d) s ON t.id=s.id
            WHEN MATCHED THEN UPDATE SET
        """
        for action in ("*", "v=s.v, d=s.d"):
            with pytest.raises(Exception, match="Cannot change column type"):
                spark.sql(merge + action).collect()
            assert _latest_metadata_path(tmp_path) == before
        spark.sql(merge + "v=CAST(s.v AS DATE), d=s.d").collect()
        assert spark.sql("SELECT id, CAST(v AS STRING), d FROM iceberg_merge_date").collect() == [(1, "2026-11-01", 90)]
    finally:
        _drop_table(spark, name)


@pytest.mark.parametrize(
    ("source", "clauses", "expected"),
    [
        (
            "5000000000L a",
            "AND typeof(t.a)='bigint' WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *",
            [(1, 5000000000), (2, 8)],
        ),
        ("5000000000L a", "WHEN MATCHED AND typeof(t.a)='bigint' THEN UPDATE SET *", [(1, 5000000000), (2, 8)]),
        (
            "50 extra",
            "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED BY SOURCE THEN UPDATE SET a=coalesce(t.extra, 27)",
            [(1, 3, 50), (2, 27, None)],
        ),
        (
            "50 extra",
            "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED BY SOURCE THEN UPDATE SET a=coalesce(extra, 27)",
            [(1, 3, 50), (2, 27, None)],
        ),
    ],
)
def test_iceberg_merge_schema_evolution_reads_final_target_types(spark, tmp_path, source, clauses, expected):
    name = "iceberg_merge_final_target"
    try:
        spark.sql(f"CREATE TABLE {name} (id INT, a INT) USING iceberg LOCATION '{_uri_sql(tmp_path)}'")
        spark.sql("INSERT INTO iceberg_merge_final_target VALUES (1, 3), (2, 8)")
        spark.sql(f"""
            MERGE WITH SCHEMA EVOLUTION INTO {name} t
            USING (SELECT 1 id, {source}) s ON t.id=s.id
            {clauses}
        """).collect()
        assert spark.table(name).orderBy("id").collect() == expected
    finally:
        _drop_table(spark, name)


def test_iceberg_merge_schema_evolution_assignment_reads_widened_type(spark, tmp_path):
    name = "iceberg_merge_rhs"
    try:
        spark.sql(f"CREATE TABLE {name} (id INT, a INT, u STRING) USING iceberg LOCATION '{_uri_sql(tmp_path)}'")
        spark.sql("INSERT INTO iceberg_merge_rhs VALUES (1,3,'old'), (2,4,'old')")
        spark.sql("""
            MERGE WITH SCHEMA EVOLUTION INTO iceberg_merge_rhs t
            USING (SELECT 1 id, 5000000000L a) s ON t.id=s.id
            WHEN MATCHED THEN UPDATE SET a=s.a, u=typeof(t.a)
            WHEN NOT MATCHED BY SOURCE THEN UPDATE SET u=typeof(t.a)
        """).collect()
        assert spark.table(name).orderBy("id").collect() == [(1, 5000000000, "bigint"), (2, 4, "bigint")]
    finally:
        _drop_table(spark, name)


def test_iceberg_merge_schema_evolution_rejects_colliding_dotted_names(spark, tmp_path):
    name = "iceberg_merge_paths"
    try:
        spark.sql(f"""
            CREATE TABLE {name} (id INT, v STRUCT<a:INT>, items ARRAY<STRUCT<a:INT>>, vals MAP<STRING,STRUCT<a:INT>>)
            USING iceberg LOCATION '{_uri_sql(tmp_path)}'
        """)
        spark.sql("INSERT INTO iceberg_merge_paths VALUES (1, named_struct('a',1), NULL, NULL)")
        before = _latest_metadata_path(tmp_path)
        files = _parquet_file_paths(tmp_path)
        for source, update in [
            ("88 `v.a`", "*"),
            ("88 `v.a`", "`v.a`=s.`v.a`"),
            ("named_struct('a',3,'b',9) v, 88 `v.b`", "*"),
            ("88 `items.element`", "*"),
            ("88 `items.element.a`", "*"),
            ("88 `items.a`", "*"),
            ("88 `vals.value`", "*"),
            ("88 `vals.value.a`", "*"),
            ("88 `vals.a`", "*"),
        ]:
            with pytest.raises(Exception, match="Ambiguous source column"):
                spark.sql(f"""
                    MERGE WITH SCHEMA EVOLUTION INTO {name} t
                    USING (SELECT 1 id, {source}) s ON t.id=s.id WHEN MATCHED THEN UPDATE SET {update}
                """).collect()
        assert _latest_metadata_path(tmp_path) == before
        assert _parquet_file_paths(tmp_path) == files
        spark.sql("""
            MERGE WITH SCHEMA EVOLUTION INTO iceberg_merge_paths t
            USING (SELECT 1 id, 88 `q.a`) s ON t.id=s.id WHEN MATCHED THEN UPDATE SET *
        """).collect()
        assert spark.sql("SELECT `q.a` FROM iceberg_merge_paths").collect() == [(88,)]
    finally:
        _drop_table(spark, name)


def test_iceberg_merge_schema_evolution_struct_parent_spelling(spark, tmp_path):
    name = "iceberg_merge_struct_spelling"
    try:
        spark.sql(f"CREATE TABLE {name} (id INT, v STRUCT<a:INT>) USING iceberg LOCATION '{_uri_sql(tmp_path)}'")
        spark.sql("INSERT INTO iceberg_merge_struct_spelling VALUES (1, named_struct('a',1))")
        before = _latest_metadata_path(tmp_path)
        with pytest.raises(Exception, match="Cannot change column type"):
            spark.sql("""
                MERGE WITH SCHEMA EVOLUTION INTO iceberg_merge_struct_spelling t
                USING (SELECT 1 id, named_struct('a',42,'c',39) v) s ON t.id=s.id
                WHEN MATCHED THEN UPDATE SET V.c=s.V.c
            """).collect()
        assert _latest_metadata_path(tmp_path) == before
        spark.sql("""
            MERGE WITH SCHEMA EVOLUTION INTO iceberg_merge_struct_spelling t
            USING (SELECT 1 id, named_struct('a',42) v, 8 extra) s ON t.id=s.id
            WHEN MATCHED THEN UPDATE SET V=s.V, extra=s.extra
        """).collect()
        assert spark.table(name).collect() == [(1, (42,), 8)]
    finally:
        _drop_table(spark, name)


@pytest.mark.parametrize("insert", ["*", "(id,extra) VALUES (s.id,s.extra)"])
def test_iceberg_merge_schema_evolution_checks_required_inserts_before_matching(spark, tmp_path, insert):
    name = "iceberg_merge_required_insert"
    try:
        spark.sql(f"CREATE TABLE {name} (id INT, a INT NOT NULL) USING iceberg LOCATION '{_uri_sql(tmp_path)}'")
        spark.sql("INSERT INTO iceberg_merge_required_insert VALUES (1,7)")
        merge = f"""
            MERGE WITH SCHEMA EVOLUTION INTO {name} t
            USING (SELECT 1 id, 4 extra) s ON t.id=s.id
            WHEN MATCHED THEN UPDATE SET *
        """
        before = _latest_metadata_path(tmp_path)
        with pytest.raises(Exception, match="INVALID_ROW_LEVEL_OPERATION_ASSIGNMENTS"):
            spark.sql(f"{merge} WHEN NOT MATCHED THEN INSERT {insert}").collect()
        assert _latest_metadata_path(tmp_path) == before
        assert spark.table(name).collect() == [(1, 7)]
        spark.sql(merge).collect()
        assert spark.table(name).collect() == [(1, 7, 4)]
    finally:
        _drop_table(spark, name)


@pytest.mark.parametrize("assignment", ["*", "v=s.v"])
def test_iceberg_merge_schema_evolution_checks_supplied_required_children_at_runtime(spark, tmp_path, assignment):
    name = "iceberg_merge_required_child"
    try:
        spark.sql(
            f"CREATE TABLE {name} (id INT, v STRUCT<x:INT NOT NULL>) USING iceberg LOCATION '{_uri_sql(tmp_path)}'"
        )
        spark.sql("INSERT INTO iceberg_merge_required_child VALUES (1,named_struct('x',7)),(2,NULL)")

        def merge(value):
            spark.sql(f"""
                MERGE WITH SCHEMA EVOLUTION INTO {name} t
                USING (SELECT 1 id, CAST({value} AS STRUCT<x:INT,y:INT>) v) s ON t.id=s.id
                WHEN MATCHED THEN UPDATE SET {assignment}
            """).collect()

        merge("named_struct('x',42,'y',32)")
        rows = [(1, (42, 32)), (2, None)]
        assert spark.table(name).orderBy("id").collect() == rows
        metadata = _find_latest_metadata(tmp_path)
        schema = next(s for s in metadata["schemas"] if s["schema-id"] == metadata["current-schema-id"])
        assert schema["fields"][1]["type"]["fields"][0]["required"] is True
        with pytest.raises(Exception, match=r"non-nullable|null values|not nullable"):
            merge("named_struct('x',NULL,'y',99)")
        assert _find_latest_metadata(tmp_path) == metadata
        assert spark.table(name).orderBy("id").collect() == rows
        merge("NULL")
        assert spark.table(name).orderBy("id").collect() == [(1, None), (2, None)]
    finally:
        _drop_table(spark, name)


def test_iceberg_merge_schema_evolution_expands_required_struct_only_for_update_star(spark, tmp_path):
    name = "iceberg_merge_required_struct"
    setting = "spark.sql.mergeNestedTypeCoercion.enabled"
    original = spark.conf.get(setting, "false")
    try:
        spark.sql(
            f"CREATE TABLE {name} (id INT, v STRUCT<x:INT> NOT NULL) USING iceberg LOCATION '{_uri_sql(tmp_path)}'"
        )
        spark.sql("INSERT INTO iceberg_merge_required_struct VALUES (1,named_struct('x',7))")
        merge = f"""
            MERGE WITH SCHEMA EVOLUTION INTO {name} t
            USING (SELECT 1 id, CAST(NULL AS STRUCT<x:INT,y:INT>) v) s ON t.id=s.id
            WHEN MATCHED THEN UPDATE SET
        """
        before = _latest_metadata_path(tmp_path)
        for coercion, assignment in [("false", "*"), ("true", "v=s.v")]:
            spark.conf.set(setting, coercion)
            with pytest.raises(Exception, match=r"non-nullable|null values|not nullable"):
                spark.sql(merge + assignment).collect()
            assert _latest_metadata_path(tmp_path) == before
        spark.sql(merge + "*").collect()
        assert spark.table(name).collect() == [(1, (None, None))]
    finally:
        spark.conf.set(setting, original)
        _drop_table(spark, name)


def test_iceberg_merge_schema_evolution_aligns_map_keys_while_evolving_values(spark, tmp_path):
    name = "iceberg_merge_map_key"
    setting = "spark.sql.mergeNestedTypeCoercion.enabled"
    original = spark.conf.get(setting, "false")
    try:
        spark.conf.set(setting, "true")
        spark.sql(f"""
            CREATE TABLE {name} (id INT, v MAP<STRUCT<x:INT,y:INT>,STRUCT<a:INT>>)
            USING iceberg LOCATION '{_uri_sql(tmp_path)}'
        """)
        spark.sql("INSERT INTO iceberg_merge_map_key VALUES (1,NULL)")
        spark.sql("""
            MERGE WITH SCHEMA EVOLUTION INTO iceberg_merge_map_key t
            USING (SELECT id, map(named_struct('Y',9),named_struct('a',7,'b',id*3)) v
                   FROM VALUES (1),(2) source(id)) s ON t.id=s.id
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
        """).collect()
        assert spark.sql("SELECT id,map_keys(v),map_values(v) FROM iceberg_merge_map_key ORDER BY id").collect() == [
            (1, [(None, 9)], [(7, 3)]),
            (2, [(None, 9)], [(7, 6)]),
        ]
    finally:
        spark.conf.set(setting, original)
        _drop_table(spark, name)


@pytest.mark.parametrize("assignment", ["*", "v.c=s.v.c"])
def test_iceberg_merge_schema_evolution_preserves_required_siblings(spark, tmp_path, assignment):
    name = "iceberg_merge_required_sibling"
    setting = "spark.sql.mergeNestedTypeCoercion.enabled"
    original = spark.conf.get(setting, "false")
    try:
        spark.conf.set(setting, "true")
        spark.sql(
            f"CREATE TABLE {name} (id INT, v STRUCT<a:INT NOT NULL>) USING iceberg LOCATION '{_uri_sql(tmp_path)}'"
        )
        spark.sql("""
            INSERT INTO iceberg_merge_required_sibling VALUES (1,named_struct('a',7)),(2,named_struct('a',8)),(3,NULL)
        """)

        def merge(row_id):
            spark.sql(f"""
                MERGE WITH SCHEMA EVOLUTION INTO {name} t
                USING (SELECT {row_id} id, named_struct('c',304) v) s ON t.id=s.id
                WHEN MATCHED THEN UPDATE SET {assignment}
            """).collect()

        merge(2)
        rows = [(1, (7, None)), (2, (8, 304)), (3, None)]
        assert spark.table(name).orderBy("id").collect() == rows
        metadata = _find_latest_metadata(tmp_path)
        schema = next(s for s in metadata["schemas"] if s["schema-id"] == metadata["current-schema-id"])
        assert schema["fields"][1]["type"]["fields"][0]["required"] is True
        before = _latest_metadata_path(tmp_path)
        with pytest.raises(Exception, match=r"non-nullable|null values|not nullable"):
            merge(3)
        assert _latest_metadata_path(tmp_path) == before
        assert spark.table(name).orderBy("id").collect() == rows
    finally:
        spark.conf.set(setting, original)
        _drop_table(spark, name)


def test_iceberg_merge_schema_evolution_matches_requested_top_level_names(spark, tmp_path):
    name = "iceberg_merge_spelling"
    try:
        spark.sql(f"CREATE TABLE {name} (id INT, a INT) USING iceberg LOCATION '{_uri_sql(tmp_path)}'")
        spark.sql("INSERT INTO iceberg_merge_spelling VALUES (1, 3)")
        merge = """
            MERGE WITH SCHEMA EVOLUTION INTO iceberg_merge_spelling t
            USING (SELECT 1 id,5000000000L A,4 extra) s ON t.id=s.id WHEN MATCHED THEN UPDATE SET
        """
        before = _latest_metadata_path(tmp_path)
        with pytest.raises(Exception, match="Cannot resolve MERGE target column"):
            spark.sql(merge + "extra=s.Extra").collect()
        with pytest.raises(Exception, match="Ambiguous new MERGE field"):
            spark.sql(merge + "Extra=s.Extra WHEN NOT MATCHED THEN INSERT *").collect()
        assert _latest_metadata_path(tmp_path) == before
        spark.sql(merge + "a=s.a, Extra=s.Extra").collect()
        result = spark.table(name)
        assert result.schema.names == ["id", "a", "Extra"]
        assert result.collect() == [(1, 5000000000, 4)]
    finally:
        _drop_table(spark, name)


@pytest.mark.parametrize("integer", ["TINYINT", "SMALLINT"])
def test_iceberg_merge_schema_evolution_rejects_narrow_field_additions(spark, tmp_path, integer):
    name = "iceberg_merge_narrow"
    try:
        spark.sql(f"CREATE TABLE {name} (id INT) USING iceberg LOCATION '{_uri_sql(tmp_path)}'")
        spark.sql("INSERT INTO iceberg_merge_narrow VALUES (1)")
        before = _latest_metadata_path(tmp_path)
        with pytest.raises(Exception, match="Cannot add Iceberg MERGE column"):
            spark.sql(f"""
                MERGE WITH SCHEMA EVOLUTION INTO {name} t
                USING (SELECT 1 id, CAST(5 AS {integer}) extra) s ON t.id=s.id WHEN MATCHED THEN UPDATE SET *
            """).collect()
        assert _latest_metadata_path(tmp_path) == before
    finally:
        _drop_table(spark, name)


def test_iceberg_merge_schema_evolution_new_struct_target_only_assignments(spark, tmp_path):
    name = "iceberg_merge_new_struct"
    try:
        spark.sql(f"CREATE TABLE {name} (id INT, a INT) USING iceberg LOCATION '{_uri_sql(tmp_path)}'")
        spark.sql("INSERT INTO iceberg_merge_new_struct VALUES (1, 3), (2, 8)")
        spark.sql("""
            MERGE WITH SCHEMA EVOLUTION INTO iceberg_merge_new_struct t
            USING (SELECT 1 id, named_struct('a',42,'b',12) v) s ON t.id=s.id
            WHEN MATCHED THEN UPDATE SET v=s.v
            WHEN NOT MATCHED BY SOURCE THEN UPDATE SET v.b=77,v.a=7
        """).collect()
        assert spark.table(name).orderBy("id").collect() == [(1, 3, (42, 12)), (2, 8, (7, 77))]
    finally:
        _drop_table(spark, name)


@pytest.mark.parametrize("coercion", ["true", "false"])
@pytest.mark.parametrize(
    ("row_id", "actions"),
    [
        (3, "WHEN NOT MATCHED THEN INSERT *"),
        (1, "WHEN MATCHED THEN UPDATE SET *"),
        (3, "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"),
    ],
)
def test_iceberg_merge_schema_evolution_untyped_null_struct_stars(spark, tmp_path, coercion, row_id, actions):
    name = "iceberg_merge_null_struct_stars"
    setting = "spark.sql.mergeNestedTypeCoercion.enabled"
    original = spark.conf.get(setting, "false")
    try:
        spark.conf.set(setting, coercion)
        spark.sql(f"CREATE TABLE {name} (id INT, v STRUCT<a:INT>) USING iceberg LOCATION '{_uri_sql(tmp_path)}'")
        spark.sql("INSERT INTO iceberg_merge_null_struct_stars VALUES (1, named_struct('a',1))")
        merge = f"""
            MERGE WITH SCHEMA EVOLUTION INTO {name} t
            USING (SELECT {row_id} id, NULL v, 7 extra) s ON t.id=s.id {actions}
        """
        if coercion == "true" and "UPDATE SET *" in actions:
            before = _latest_metadata_path(tmp_path)
            with pytest.raises(Exception, match="CANNOT_SAFELY_CAST"):
                spark.sql(merge).collect()
            assert _latest_metadata_path(tmp_path) == before
        else:
            spark.sql(merge).collect()
            expected = [(1, None, 7)] if row_id == 1 else [(1, (1,), None), (3, None, 7)]
            assert spark.table(name).orderBy("id").collect() == expected
    finally:
        spark.conf.set(setting, original)
        _drop_table(spark, name)


def test_iceberg_merge_schema_evolution_null_containers_and_binary(spark, tmp_path):
    name = "iceberg_merge_null_containers"
    try:
        spark.sql(f"""
            CREATE TABLE {name} (id INT, v STRUCT<a:INT>, items ARRAY<INT>, vals MAP<INT,INT>, b BINARY)
            USING iceberg LOCATION '{_uri_sql(tmp_path)}'
        """)
        spark.sql("""
            INSERT INTO iceberg_merge_null_containers
            VALUES (1, named_struct('a',3), array(3), map(1,3), X'4142')
        """)
        spark.sql("""
            MERGE WITH SCHEMA EVOLUTION INTO iceberg_merge_null_containers t
            USING (SELECT 1 id, 4 extra) s ON t.id=s.id WHEN MATCHED THEN UPDATE SET v=NULL,extra=s.extra
        """).collect()
        spark.sql("""
            MERGE WITH SCHEMA EVOLUTION INTO iceberg_merge_null_containers t
            USING (SELECT 1 id, NULL items, NULL vals, X'4344' b) s ON t.id=s.id WHEN MATCHED THEN UPDATE SET *
        """).collect()
        assert spark.table(name).collect() == [(1, None, None, None, b"CD", 4)]
    finally:
        _drop_table(spark, name)


def test_iceberg_merge_schema_evolution_untyped_null_retains_existing_types(spark, tmp_path):
    name = "iceberg_merge_existing_null"
    try:
        spark.sql(f"""
            CREATE TABLE {name} (id INT, a INT, v STRUCT<a:INT>, items ARRAY<INT>)
            USING iceberg LOCATION '{_uri_sql(tmp_path)}'
        """)
        spark.sql("INSERT INTO iceberg_merge_existing_null VALUES (1, 3, named_struct('a',3), array(3))")
        spark.sql("""
            MERGE WITH SCHEMA EVOLUTION INTO iceberg_merge_existing_null t
            USING (SELECT 1 id, NULL a, named_struct('a',NULL,'b',3) v, array(NULL) items, 7 extra) s
            ON t.id=s.id WHEN MATCHED THEN UPDATE SET *
        """).collect()
        result = spark.table(name)
        assert result.schema.simpleString() == "struct<id:int,a:int,v:struct<a:int,b:int>,items:array<int>,extra:int>"
        assert result.collect() == [(1, None, (None, 3), [None], 7)]
    finally:
        _drop_table(spark, name)


def test_iceberg_merge_schema_evolution_target_only_nested_values(spark, tmp_path):
    name = "iceberg_merge_nested_rhs"
    try:
        spark.sql(
            f"CREATE TABLE {name} (id INT, v STRUCT<a:INT>, u STRING) USING iceberg LOCATION '{_uri_sql(tmp_path)}'"
        )
        spark.sql("INSERT INTO iceberg_merge_nested_rhs VALUES (1, named_struct('a',3), 'old'), (2, NULL, 'old')")
        before = _latest_metadata_path(tmp_path)
        merge = """
            MERGE WITH SCHEMA EVOLUTION INTO iceberg_merge_nested_rhs t
            USING (SELECT 1 id, named_struct('a',5000000000L,'b',15) v) s ON t.id=s.id
        """
        for actions in (
            "WHEN MATCHED THEN UPDATE SET v.B=s.v.B WHEN NOT MATCHED THEN INSERT *",
            "WHEN MATCHED AND s.id=2 THEN UPDATE SET * WHEN MATCHED THEN UPDATE SET v.B=s.v.B",
        ):
            with pytest.raises(Exception, match="Ambiguous new MERGE fields"):
                spark.sql(merge + actions).collect()
        assert _latest_metadata_path(tmp_path) == before

        actions = """
            WHEN MATCHED THEN UPDATE SET v.a=s.v.a, v.b=s.v.b, u=typeof(t.v.a)
            WHEN NOT MATCHED BY SOURCE THEN UPDATE SET v.B=777, u=typeof(t.v.a)
        """
        spark.sql(merge + actions).collect()
        assert spark.table(name).orderBy("id").collect() == [
            (1, (5000000000, 15), "bigint"),
            (2, (None, 777), "bigint"),
        ]
    finally:
        _drop_table(spark, name)


def test_iceberg_merge_schema_evolution_checks_nested_values_after_all_actions(spark, tmp_path):
    name = "iceberg_merge_nested_values"
    try:
        spark.sql(f"CREATE TABLE {name} (id INT, v STRUCT<a:INT>) USING iceberg LOCATION '{_uri_sql(tmp_path)}'")
        spark.sql("INSERT INTO iceberg_merge_nested_values VALUES (1, named_struct('a',1)), (2,NULL)")
        before = _latest_metadata_path(tmp_path)
        merge = """
            MERGE WITH SCHEMA EVOLUTION INTO iceberg_merge_nested_values t
            USING (SELECT 1 id, named_struct('a',11,'b',18) v) s ON t.id=s.id
            WHEN MATCHED THEN UPDATE SET
        """
        with pytest.raises(Exception, match="CANNOT_SAFELY_CAST"):
            spark.sql(merge + "v=named_struct('a',11) WHEN NOT MATCHED THEN INSERT *").collect()
        with pytest.raises(Exception, match="cannot resolve attribute"):
            spark.sql(merge + "* WHEN NOT MATCHED BY SOURCE THEN UPDATE SET v.a=coalesce(t.v.b, 7)").collect()
        for assignment in ("v.a=s.v.A", "v.A=s.v.a", "v.A=s.v.A"):
            with pytest.raises(Exception, match=r"Can't cast|Cannot change column type"):
                spark.sql(f"""
                    MERGE WITH SCHEMA EVOLUTION INTO {name} t
                    USING (SELECT 1 id, named_struct('A',5000000000L) v) s ON t.id=s.id
                    WHEN MATCHED THEN UPDATE SET {assignment}
                """).collect()
        assert _latest_metadata_path(tmp_path) == before
        spark.sql("""
            MERGE WITH SCHEMA EVOLUTION INTO iceberg_merge_nested_values t
            USING (SELECT 1 id, named_struct('A',5000000000L,'b',18) v) s ON t.id=s.id
            WHEN MATCHED THEN UPDATE SET v.a=s.v.a, v.b=s.v.b
        """).collect()
        assert spark.table(name).orderBy("id").collect() == [(1, (5000000000, 18)), (2, None)]
    finally:
        _drop_table(spark, name)


@pytest.mark.parametrize(
    ("actions", "added"),
    [
        (
            "WHEN MATCHED AND t.id=1 THEN UPDATE SET * WHEN MATCHED THEN UPDATE SET v.d=s.v.d "
            "WHEN NOT MATCHED THEN INSERT (id,d) VALUES (s.id,s.d)",
            ["c", "d"],
        ),
        (
            "WHEN MATCHED THEN UPDATE SET d=s.d, v.d=s.v.d WHEN NOT MATCHED THEN INSERT *",
            ["d", "c"],
        ),
    ],
)
def test_iceberg_merge_schema_evolution_star_assignment_order(spark, tmp_path, actions, added):
    name = "iceberg_merge_order"
    try:
        spark.sql(f"CREATE TABLE {name} (id INT, v STRUCT<a:INT>) USING iceberg LOCATION '{_uri_sql(tmp_path)}'")
        spark.sql("INSERT INTO iceberg_merge_order VALUES (1, named_struct('a', 5))")
        spark.sql(f"""
            MERGE WITH SCHEMA EVOLUTION INTO {name} t
            USING (SELECT 1 id, named_struct('a',5,'c',8,'d',9) v, 10 c, 100 d) s ON t.id = s.id
            {actions}
        """).collect()
        schema = spark.table(name).schema
        assert schema.names == ["id", "v", *added]
        assert schema["v"].dataType.names == ["a", *added]
        spark.sql("INSERT INTO iceberg_merge_order VALUES (2, NULL, 20, 200)")
        row = spark.table(name).where("id = 2").first()
        assert (row["c"], row["d"]) == ((20, 200) if added == ["c", "d"] else (200, 20))
    finally:
        _drop_table(spark, name)


@pytest.mark.parametrize(
    ("target_type", "source", "assignment"),
    [
        ("STRING", "TRUE", "v=s.v, c=s.c"),
        ("STRING", "DATE'2024-12-31'", "*"),
        ("STRING", "X'4142'", "*"),
        ("DECIMAL(5,1)", "CAST(23.78 AS DECIMAL(10,2))", "*"),
        ("INT", "CAST(12.4 AS DOUBLE)", "v=s.v, c=s.c"),
        ("STRUCT<a:INT>", "named_struct('a', CAST(12.4 AS DOUBLE))", "v.a=s.v.a, c=s.c"),
        ("ARRAY<INT>", "array(CAST(12.4 AS DOUBLE))", "*"),
        ("MAP<STRING,INT>", "map('key', CAST(12.4 AS DOUBLE))", "*"),
        ("MAP<INT,INT>", "map(CAST(12.4 AS DOUBLE), 1)", "*"),
        ("MAP<INT,INT>", "map(CAST(12 AS BIGINT), 1)", "*"),
    ],
)
def test_iceberg_merge_schema_evolution_rejects_unsupported_type_changes(
    spark, tmp_path, target_type, source, assignment
):
    name = "iceberg_merge_numeric"
    try:
        spark.sql(f"CREATE TABLE {name} (id INT, v {target_type}) USING iceberg LOCATION '{_uri_sql(tmp_path)}'")
        spark.sql("INSERT INTO iceberg_merge_numeric VALUES (1, NULL)")
        before = _latest_metadata_path(tmp_path)
        files = _parquet_file_paths(tmp_path)
        merge = f"""
            MERGE WITH SCHEMA EVOLUTION INTO {name} t
            USING (SELECT 1 id, {source} v, 9 c) s ON t.id = s.id
            WHEN MATCHED THEN UPDATE SET
        """
        with pytest.raises(Exception, match="Cannot change column type"):
            spark.sql(merge + assignment).collect()
        assert _latest_metadata_path(tmp_path) == before
        assert _parquet_file_paths(tmp_path) == files
        assert spark.table(name).collect() == [(1, None)]
        if target_type == "INT":
            spark.sql(merge + "v=CAST(s.v AS INT), c=s.c").collect()
            assert spark.table(name).collect() == [(1, 12, 9)]
        elif source == "TRUE":
            spark.sql(merge + "v=CAST(s.v AS STRING), c=s.c").collect()
            assert spark.table(name).collect() == [(1, "true", 9)]
    finally:
        _drop_table(spark, name)


@pytest.mark.parametrize(
    ("row_id", "first_action"),
    [
        (1, "WHEN MATCHED THEN UPDATE SET *"),
        (1, "WHEN MATCHED THEN UPDATE SET v.items=s.v.items, w=s.w, z=s.z"),
        (2, "WHEN NOT MATCHED THEN INSERT (id, v, w, z) VALUES (s.id, s.v, s.w, s.z)"),
    ],
)
def test_iceberg_merge_schema_evolution_new_collection_fields_are_nullable(spark, tmp_path, row_id, first_action):
    name = "iceberg_merge_nullable_collections"
    try:
        spark.sql(f"CREATE TABLE {name} (id INT, v STRUCT<a:INT>) USING iceberg LOCATION '{_uri_sql(tmp_path)}'")
        spark.sql("INSERT INTO iceberg_merge_nullable_collections VALUES (1, named_struct('a', 5))")
        for value, action in [("1", first_action), ("CAST(NULL AS INT)", "WHEN MATCHED THEN UPDATE SET *")]:
            spark.sql(f"""
                MERGE WITH SCHEMA EVOLUTION INTO {name} t
                USING (
                    SELECT {row_id} id, named_struct('a', 5, 'items', array({value})) v,
                           array({value}) w, map('key', {value}) z
                ) s ON t.id = s.id
                {action}
            """).collect()
            metadata = _find_latest_metadata(tmp_path)
            schema = next(s for s in metadata["schemas"] if s["schema-id"] == metadata["current-schema-id"])
            struct, array, mapping = [field["type"] for field in schema["fields"][1:]]
            assert struct["fields"][1]["type"]["element-required"] is False
            assert array["element-required"] is False
            assert mapping["value-required"] is False
        assert spark.table(name).where(f"id = {row_id}").collect() == [(row_id, (5, [None]), [None], {"key": None})]
    finally:
        _drop_table(spark, name)


@pytest.mark.parametrize(
    "column",
    [
        "_row_id",
        "_LAST_UPDATED_SEQUENCE_NUMBER",
        "__sail_file_row_index",
        "_file",
        "_pos",
        "_deleted",
        "_spec_id",
        "_partition",
    ],
)
def test_iceberg_merge_rejects_reserved_evolved_columns(spark, tmp_path, column):
    name = "iceberg_merge_reserved"
    try:
        spark.sql(
            f"CREATE TABLE {name} (id INT) USING iceberg LOCATION '{_uri_sql(tmp_path)}' "
            "TBLPROPERTIES ('format-version'='2')"
        )
        spark.sql(f"INSERT INTO {name} VALUES (1)")  # noqa: S608
        before = _latest_metadata_path(tmp_path)
        with pytest.raises(Exception, match="MERGE schema evolution cannot add reserved internal column"):
            spark.sql(f"""
                MERGE WITH SCHEMA EVOLUTION INTO {name} t
                USING (SELECT 2 AS id, 7 AS {column}) s ON t.id = s.id
                WHEN NOT MATCHED THEN INSERT *
            """).collect()
        assert _latest_metadata_path(tmp_path) == before
        assert spark.table(name).collect() == [(1,)]
    finally:
        _drop_table(spark, name)


@pytest.mark.parametrize("mode", ["merge-on-read", "copy-on-write"])
@pytest.mark.parametrize("version", [2, 3])
def test_iceberg_merge_schema_evolution_preserves_format_version(spark, tmp_path, mode, version):
    name = "iceberg_merge_null_type"
    try:
        spark.sql(f"""
            CREATE TABLE {name} (id INT) USING iceberg LOCATION '{_uri_sql(tmp_path)}'
            TBLPROPERTIES ('format-version'='{version}', 'write.merge.mode'='{mode}')
        """)
        spark.sql("INSERT INTO iceberg_merge_null_type VALUES (1)")

        def merge(expression):
            spark.sql(f"""
                MERGE WITH SCHEMA EVOLUTION INTO {name} t
                USING (SELECT id, {expression} AS extra FROM VALUES (1), (2) AS src(id)) s ON t.id = s.id
                WHEN MATCHED THEN UPDATE SET *
                WHEN NOT MATCHED THEN INSERT *
            """).collect()  # noqa: S608

        if version == 2:
            before = {p: p.read_bytes() for p in tmp_path.rglob("*") if p.is_file()}
            for expression in ("NULL", "named_struct('nested', NULL)"):
                with pytest.raises(Exception, match="MERGE schema evolution requires format-version 3"):
                    merge(expression)
                assert {p: p.read_bytes() for p in tmp_path.rglob("*") if p.is_file()} == before
                assert spark.table(name).collect() == [(1,)]
            merge("CAST(NULL AS INT)")
        else:
            merge("NULL")
        assert spark.table(name).orderBy("id").collect() == [(1, None), (2, None)]
        assert spark.table(name).schema["extra"].dataType.simpleString() == ("int" if version == 2 else "void")
        assert _find_latest_metadata(tmp_path)["format-version"] == version
    finally:
        _drop_table(spark, name)


@pytest.mark.parametrize(
    ("source", "expected"),
    [
        ("44 AS score, 88 AS SCORE", (1, 44, 88)),
        ("named_struct('a',44,'A',88) v", (1, (44, 88))),
        ("array(named_struct('a',44,'A',88)) v", (1, [(44, 88)])),
    ],
)
def test_iceberg_merge_schema_evolution_checks_ambiguous_star_columns(spark, tmp_path, source, expected):
    name = "iceberg_merge_case_sensitive_evolution"
    setting = "spark.sql.caseSensitive"
    original = spark.conf.get(setting)
    try:
        spark.sql(f"CREATE TABLE {name} (id INT) USING iceberg LOCATION '{_uri_sql(tmp_path)}'")
        spark.sql(f"INSERT INTO {name} VALUES (1)")  # noqa: S608
        before = _latest_metadata_path(tmp_path)
        merge = f"""
            MERGE WITH SCHEMA EVOLUTION INTO {name} t
            USING (SELECT 1 AS id, {source}) s ON t.id = s.id
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
        """
        spark.conf.set(setting, "false")
        with pytest.raises(Exception, match="Ambiguous source column"):
            spark.sql(merge).collect()
        assert _latest_metadata_path(tmp_path) == before
        assert spark.table(name).collect() == [(1,)]

        spark.conf.set(setting, "true")
        spark.sql(merge).collect()
        assert spark.table(name).collect() == [expected]
    finally:
        spark.conf.set(setting, original)
        _drop_table(spark, name)


@pytest.mark.parametrize("mode", ["merge-on-read", "copy-on-write"])
def test_iceberg_merge_schema_evolution_preserves_target_fields_for_null_struct(spark, tmp_path, mode):
    name = "iceberg_merge_null_struct"
    setting = "spark.sql.mergeNestedTypeCoercion.enabled"
    original = spark.conf.get(setting, "false")
    try:
        spark.conf.set(setting, "true")
        spark.sql(f"""
            CREATE TABLE {name} (id INT, val STRUCT<inner_val:STRUCT<a:INT,b:INT>>, plain STRUCT<c:INT>)
            USING iceberg LOCATION '{_uri_sql(tmp_path)}'
            TBLPROPERTIES ('format-version'='2', 'write.merge.mode'='{mode}')
        """)
        spark.sql("""
            INSERT INTO iceberg_merge_null_struct VALUES
              (1, named_struct('inner_val', named_struct('a', 2, 'b', 8)), named_struct('c', 4)),
              (2, NULL, NULL),
              (4, named_struct('inner_val', named_struct('a', 12, 'b', CAST(NULL AS INT))), NULL)
        """)
        spark.sql("""
            MERGE WITH SCHEMA EVOLUTION INTO iceberg_merge_null_struct t
            USING (
                SELECT id, CAST(NULL AS STRUCT<inner_val:STRUCT<a:INT>>) val, CAST(NULL AS STRUCT<c:INT>) plain
                FROM VALUES (1), (2), (3), (4) AS src(id)
            ) s ON t.id = s.id
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
        """).collect()
        assert spark.table(name).orderBy("id").collect() == [
            (1, ((None, 8),), None),
            (2, None, None),
            (3, None, None),
            (4, ((None, None),), None),
        ]
    finally:
        spark.conf.set(setting, original)
        _drop_table(spark, name)


@pytest.mark.parametrize("mode", ["merge-on-read", "copy-on-write"])
def test_iceberg_merge_schema_evolution_preserves_required_fields(spark, tmp_path, mode):
    name = "iceberg_merge_required"
    try:
        spark.sql(
            f"CREATE TABLE {name} (id INT NOT NULL, value INT) USING iceberg LOCATION '{_uri_sql(tmp_path)}' "
            f"TBLPROPERTIES ('format-version'='2', 'write.merge.mode'='{mode}')"
        )
        spark.sql(f"INSERT INTO {name} VALUES (1, 10), (2, 20)")  # noqa: S608
        spark.sql("""
            MERGE WITH SCHEMA EVOLUTION INTO iceberg_merge_required t
            USING (SELECT * FROM VALUES (1,11,'a'),(3,33,'b') AS src(id,value,extra)) s ON t.id = s.id
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
        """).collect()
        assert spark.table(name).orderBy("id").collect() == [(1, 11, "a"), (2, 20, None), (3, 33, "b")]
        metadata = _find_latest_metadata(tmp_path)
        schema = next(s for s in metadata["schemas"] if s["schema-id"] == metadata["current-schema-id"])
        assert [(f["id"], f["name"], f["required"]) for f in schema["fields"]] == [
            (1, "id", True),
            (2, "value", False),
            (3, "extra", False),
        ]

        with pytest.raises(Exception, match=r"non-nullable|null values|not nullable"):
            spark.sql(f"""
                MERGE WITH SCHEMA EVOLUTION INTO {name} t
                USING (SELECT CAST(NULL AS INT) AS id, 44 AS value) s ON t.id = s.id
                WHEN NOT MATCHED THEN INSERT *
            """).collect()
        assert _find_latest_metadata(tmp_path) == metadata
    finally:
        _drop_table(spark, name)


def test_iceberg_merge_with_schema_evolution_adds_columns_and_updates_metadata(spark, tmp_path):
    table_name = "iceberg_merge_schema_evolution"
    table_path = tmp_path / table_name

    _drop_table(spark, table_name)
    try:
        spark.sql(
            f"""
            CREATE TABLE {table_name} (
              id INT,
              value STRING
            )
            USING iceberg
            LOCATION '{_uri_sql(table_path)}'
            TBLPROPERTIES (
              'format-version' = '2',
              'write.merge.mode' = 'merge-on-read'
            )
            """
        )
        spark.sql("INSERT INTO iceberg_merge_schema_evolution VALUES (1, 'old'), (2, 'keep')")
        spark.sql(
            """
            CREATE OR REPLACE TEMP VIEW iceberg_merge_schema_evolution_source AS
            SELECT * FROM VALUES
              (1, 'new', 'extra-1'),
              (3, 'ins', 'extra-3')
            AS src(id, value, extra)
            """
        )

        spark.sql(
            f"""
            MERGE WITH SCHEMA EVOLUTION INTO {table_name} AS t
            USING iceberg_merge_schema_evolution_source AS s
            ON t.id = s.id
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
            """
        ).collect()

        assert spark.table(table_name).schema.names == ["id", "value", "extra"]
        rows = [
            tuple(row)
            for row in spark.sql(f"SELECT id, value, extra FROM {table_name} ORDER BY id").collect()  # noqa: S608
        ]
        assert rows == [
            (1, "new", "extra-1"),
            (2, "keep", None),
            (3, "ins", "extra-3"),
        ]

        metadata = _find_latest_metadata(table_path)
        assert len(metadata["schemas"]) == 2
        assert metadata["current-schema-id"] == 1
        assert metadata["last-column-id"] == 3
    finally:
        _drop_table(spark, table_name)


def test_iceberg_merge_with_schema_evolution_nested_struct_and_type_widening(spark, tmp_path):
    table_name = "iceberg_merge_schema_evolution_nested_widen"
    table_path = tmp_path / table_name

    _drop_table(spark, table_name)
    setting = "spark.sql.mergeNestedTypeCoercion.enabled"
    original = spark.conf.get(setting, "false")
    try:
        spark.conf.set(setting, "true")
        spark.sql(
            f"""
            CREATE TABLE {table_name} (
              id INT,
              cnt INT,
              payload STRUCT<c1: INT, c2: STRING, c3: INT>
            )
            USING iceberg
            LOCATION '{_uri_sql(table_path)}'
            TBLPROPERTIES (
              'format-version' = '2',
              'write.merge.mode' = 'merge-on-read'
            )
            """
        )
        spark.sql(
            """
            INSERT INTO iceberg_merge_schema_evolution_nested_widen VALUES
              (1, 10, named_struct('c1', 100, 'c2', 'aa', 'c3', 1000)),
              (2, 20, named_struct('c1', 200, 'c2', 'bb', 'c3', 2000))
            """
        )
        spark.sql(
            """
            CREATE OR REPLACE TEMP VIEW iceberg_merge_nested_widen_source AS
            SELECT * FROM VALUES
              (1, CAST(5000000000 AS BIGINT), named_struct('c1', 10, 'c2', 'a', 'c4', 'new-1')),
              (3, CAST(9000000000 AS BIGINT), named_struct('c1', 30, 'c2', 'c', 'c4', 'new-3'))
            AS src(id, cnt, payload)
            """
        )

        spark.sql(
            f"""
            MERGE WITH SCHEMA EVOLUTION INTO {table_name} AS t
            USING iceberg_merge_nested_widen_source AS s
            ON t.id = s.id
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
            """
        ).collect()

        rows = [
            (row.id, row.cnt, (row.payload.c1, row.payload.c2, row.payload.c3, row.payload.c4))
            for row in spark.sql(f"SELECT id, cnt, payload FROM {table_name} ORDER BY id").collect()  # noqa: S608
        ]
        assert rows == [
            (1, 5000000000, (10, "a", 1000, "new-1")),
            (2, 20, (200, "bb", 2000, None)),
            (3, 9000000000, (30, "c", None, "new-3")),
        ]

        metadata = _find_latest_metadata(table_path)
        assert len(metadata["schemas"]) == 2
        assert metadata["current-schema-id"] == 1
    finally:
        spark.conf.set(setting, original)
        _drop_table(spark, table_name)


def test_iceberg_merge_with_schema_evolution_disabled_by_table_property(spark, tmp_path):
    table_name = "iceberg_merge_schema_evolution_disabled"
    table_path = tmp_path / table_name

    _drop_table(spark, table_name)
    try:
        spark.sql(
            f"""
            CREATE TABLE {table_name} (
              id INT,
              dep STRING
            )
            USING iceberg
            LOCATION '{_uri_sql(table_path)}'
            TBLPROPERTIES (
              'format-version' = '2',
              'write.merge.mode' = 'merge-on-read',
              'write.spark.auto-schema-evolution.enabled' = 'false'
            )
            """
        )
        spark.sql("INSERT INTO iceberg_merge_schema_evolution_disabled VALUES (1, 'hr'), (2, 'software')")
        spark.sql(
            """
            CREATE OR REPLACE TEMP VIEW iceberg_merge_disabled_source AS
            SELECT * FROM VALUES
              (1, 'hr-updated', 100),
              (3, 'finance', 300)
            AS src(id, dep, salary)
            """
        )

        spark.sql(
            f"""
            MERGE WITH SCHEMA EVOLUTION INTO {table_name} AS t
            USING iceberg_merge_disabled_source AS s
            ON t.id = s.id
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
            """
        ).collect()

        assert spark.table(table_name).schema.names == ["id", "dep"]
        rows = [
            tuple(row)
            for row in spark.sql(f"SELECT id, dep FROM {table_name} ORDER BY id").collect()  # noqa: S608
        ]
        assert rows == [(1, "hr-updated"), (2, "software"), (3, "finance")]

        metadata = _find_latest_metadata(table_path)
        assert len(metadata["schemas"]) == 1
        assert metadata["current-schema-id"] == 0
        assert metadata["last-column-id"] == 2
    finally:
        _drop_table(spark, table_name)


def test_iceberg_merge_updates_rows_beyond_the_first_input_batch(spark, sql_catalog):
    table_name = "iceberg_merge_multi_batch"
    table_identifier = f"default.{table_name}"
    input_batch_size = 8192
    target_id = input_batch_size

    _drop_table(spark, table_name)
    table = sql_catalog.create_table(
        identifier=table_identifier,
        schema=Schema(
            NestedField(field_id=1, name="id", field_type=LongType(), required=False),
            NestedField(field_id=2, name="value", field_type=StringType(), required=False),
        ),
        properties={
            TableProperties.FORMAT_VERSION: "2",
            "write.merge.mode": "merge-on-read",
        },
    )
    try:
        table.append(
            pa.table(
                {
                    "id": pa.array(range(target_id + 1), type=pa.int64()),
                    "value": pa.array(["old"] * (target_id + 1), type=pa.string()),
                }
            )
        )
        table_path = _local_file_path(table.location())
        spark.sql(
            f"""
            CREATE TABLE {table_name}
            USING iceberg
            LOCATION '{_uri_sql(table_path)}'
            """
        )
        _, target_position = _find_data_file_row_position(table_path, target_id)
        assert target_position == input_batch_size
        spark.sql(
            f"""
            CREATE OR REPLACE TEMP VIEW iceberg_merge_multi_batch_source AS
            SELECT {target_id}L AS id, 'updated' AS value
            """
        )

        spark.sql(
            f"""
            MERGE INTO {table_name} AS t
            USING iceberg_merge_multi_batch_source AS s
            ON t.id = s.id
            WHEN MATCHED THEN UPDATE SET value = s.value
            """
        ).collect()

        rows = [
            tuple(row)
            for row in spark.sql(
                f"SELECT id, value FROM iceberg_merge_multi_batch WHERE id = {target_id}"  # noqa: S608
            ).collect()
        ]
        assert rows == [(target_id, "updated")]
    finally:
        _drop_table(spark, table_name)
        sql_catalog.drop_table(table_identifier)


def test_iceberg_merge_uses_absolute_positions_for_large_multi_row_group_file(spark, sql_catalog):
    table_name = "iceberg_merge_split_file_position"
    table_identifier = f"default.{table_name}"
    row_count = 4
    row_group_rows = 2
    target_id = 0
    repartition_file_min_size = 10 * 1024 * 1024
    padding_size = 3 * 1024 * 1024

    _drop_table(spark, table_name)
    table = sql_catalog.create_table(
        identifier=table_identifier,
        schema=Schema(
            NestedField(field_id=1, name="id", field_type=LongType(), required=False),
            NestedField(field_id=2, name="value", field_type=StringType(), required=False),
            NestedField(field_id=3, name="padding", field_type=StringType(), required=False),
        ),
        properties={
            TableProperties.FORMAT_VERSION: "2",
            "write.merge.mode": "merge-on-read",
            TableProperties.PARQUET_ROW_GROUP_LIMIT: str(row_group_rows),
            TableProperties.PARQUET_COMPRESSION: "uncompressed",
            TableProperties.PARQUET_DICT_SIZE_BYTES: "1",
        },
    )
    try:
        table.append(
            pa.table(
                {
                    "id": pa.array(reversed(range(row_count)), type=pa.int64()),
                    "value": pa.array(["old"] * row_count, type=pa.string()),
                    # Cross the file-repartition threshold without making MERGE process millions of rows.
                    "padding": pa.array(
                        [str(row) * padding_size for row in range(row_count)],
                        type=pa.string(),
                    ),
                }
            )
        )
        table_path = _local_file_path(table.location())
        spark.sql(
            f"""
            CREATE TABLE {table_name}
            USING iceberg
            LOCATION '{_uri_sql(table_path)}'
            """
        )

        data_file, expected_position = _find_data_file_row_position(table_path, target_id)
        parquet_file = pq.ParquetFile(data_file)
        assert data_file.stat().st_size > repartition_file_min_size
        assert parquet_file.metadata.num_row_groups == row_count // row_group_rows
        assert parquet_file.metadata.row_group(0).num_rows == row_group_rows
        assert expected_position == row_count - 1

        spark.sql(
            f"""
            CREATE OR REPLACE TEMP VIEW iceberg_merge_split_file_source AS
            SELECT {target_id}L AS id, 'updated' AS value
            """
        )
        spark.sql(
            f"""
            MERGE INTO {table_name} AS t
            USING iceberg_merge_split_file_source AS s
            ON t.id = s.id
            WHEN MATCHED THEN UPDATE SET value = s.value
            """
        ).collect()

        target_row_sql = f"SELECT id, value FROM {table_name} WHERE id = {target_id}"  # noqa: S608
        rows = [tuple(row) for row in spark.sql(target_row_sql).collect()]
        assert rows == [(target_id, "updated")]
        assert [
            tuple(row)
            for row in spark.sql("SELECT id, value FROM iceberg_merge_split_file_position ORDER BY id").collect()
        ] == [(row, "updated" if row == target_id else "old") for row in range(row_count)]

        delete_entries = _current_manifest_entries(table_path, ManifestContent.DELETES)
        positions = sorted(
            position
            for entry in delete_entries
            for position in pq.read_table(_local_file_path(entry.data_file.file_path), columns=["pos"])
            .column("pos")
            .to_pylist()
        )
        assert positions == [expected_position]
    finally:
        _drop_table(spark, table_name)
        sql_catalog.drop_table(table_identifier)


def test_iceberg_merge_metadata_as_data_read_preserves_row_level_metadata(spark, tmp_path):
    table_name = "iceberg_merge_metadata_as_data"
    table_path = tmp_path / table_name

    _drop_table(spark, table_name)
    try:
        spark.sql(
            f"""
            CREATE TABLE {table_name} (
              id INT,
              value STRING
            )
            USING iceberg
            LOCATION '{_uri_sql(table_path)}'
            OPTIONS (metadataAsDataRead 'true')
            TBLPROPERTIES (
              'format-version' = '2',
              'write.merge.mode' = 'merge-on-read'
            )
            """
        )
        spark.sql("INSERT INTO iceberg_merge_metadata_as_data VALUES (1, 'old')")
        spark.sql(
            """
            CREATE OR REPLACE TEMP VIEW iceberg_merge_metadata_as_data_source AS
            SELECT 1 AS id, 'updated' AS value
            """
        )

        spark.sql(
            f"""
            MERGE INTO {table_name} AS t
            USING iceberg_merge_metadata_as_data_source AS s
            ON t.id = s.id
            WHEN MATCHED THEN UPDATE SET value = s.value
            """
        ).collect()

        rows = [
            tuple(row) for row in spark.read.format("iceberg").load(table_path.as_uri()).select("id", "value").collect()
        ]
        assert rows == [(1, "updated")]
    finally:
        _drop_table(spark, table_name)


def test_iceberg_merge_position_delete_round_trips_null_partition_value(spark, tmp_path):
    table_name = "iceberg_merge_null_partition"
    table_path = tmp_path / table_name

    _drop_table(spark, table_name)
    try:
        spark.sql(
            f"""
            CREATE TABLE {table_name} (
              id INT,
              value STRING,
              part STRING
            )
            USING iceberg
            PARTITIONED BY (part)
            LOCATION '{_uri_sql(table_path)}'
            TBLPROPERTIES (
              'format-version' = '2',
              'write.merge.mode' = 'merge-on-read'
            )
            """
        )
        spark.sql("INSERT INTO iceberg_merge_null_partition VALUES (1, 'old', NULL)")
        spark.sql(
            """
            CREATE OR REPLACE TEMP VIEW iceberg_merge_null_partition_source AS
            SELECT 1 AS id, 'updated' AS value
            """
        )

        spark.sql(
            f"""
            MERGE INTO {table_name} AS t
            USING iceberg_merge_null_partition_source AS s
            ON t.id = s.id
            WHEN MATCHED THEN UPDATE SET value = s.value
            """
        ).collect()

        rows = [tuple(row) for row in spark.sql("SELECT id, value, part FROM iceberg_merge_null_partition").collect()]
        assert rows == [(1, "updated", None)]
        delete_entries = _current_manifest_entries(table_path, ManifestContent.DELETES)
        assert len(delete_entries) == 1
        assert delete_entries[0].data_file.partition == Record(None)
    finally:
        _drop_table(spark, table_name)


def test_iceberg_merge_row_delta_snapshot_operation_tracks_written_files(spark, tmp_path):
    table_name = "iceberg_merge_row_delta_operation"
    table_path = tmp_path / table_name

    _drop_table(spark, table_name)
    try:
        spark.sql(
            f"""
            CREATE TABLE {table_name} (
              id INT,
              value STRING
            )
            USING iceberg
            LOCATION '{_uri_sql(table_path)}'
            TBLPROPERTIES (
              'format-version' = '2',
              'write.merge.mode' = 'merge-on-read'
            )
            """
        )
        spark.sql(
            """
            INSERT INTO iceberg_merge_row_delta_operation VALUES
              (1, 'keep'),
              (2, 'delete')
            """
        )
        spark.sql(
            """
            CREATE OR REPLACE TEMP VIEW iceberg_merge_row_delta_source AS
            SELECT 3 AS id, 'insert' AS value
            """
        )

        spark.sql(
            """
            MERGE INTO iceberg_merge_row_delta_operation AS t
            USING iceberg_merge_row_delta_source AS s
            ON t.id = s.id
            WHEN NOT MATCHED THEN INSERT (id, value) VALUES (s.id, s.value)
            """
        ).collect()

        insert_snapshot = _current_snapshot(_find_latest_metadata(table_path))
        assert insert_snapshot["summary"]["operation"] == "append"

        spark.sql(
            """
            CREATE OR REPLACE TEMP VIEW iceberg_merge_row_delta_source AS
            SELECT 2 AS id, 'ignored' AS value
            """
        )
        spark.sql(
            """
            MERGE INTO iceberg_merge_row_delta_operation AS t
            USING iceberg_merge_row_delta_source AS s
            ON t.id = s.id
            WHEN MATCHED THEN DELETE
            """
        ).collect()

        delete_snapshot = _current_snapshot(_find_latest_metadata(table_path))
        assert delete_snapshot["summary"]["operation"] == "delete"
        rows = [
            tuple(row)
            for row in spark.sql("SELECT id, value FROM iceberg_merge_row_delta_operation ORDER BY id").collect()
        ]
        assert rows == [(1, "keep"), (3, "insert")]
    finally:
        _drop_table(spark, table_name)


def test_iceberg_noop_merge_reuses_parent_manifests_with_overwrite_snapshot(spark, tmp_path):
    table_name = "iceberg_merge_noop_snapshot"
    table_path = tmp_path / table_name

    _drop_table(spark, table_name)
    try:
        spark.sql(
            f"""
            CREATE TABLE {table_name} (
              id INT,
              value STRING
            )
            USING iceberg
            LOCATION '{_uri_sql(table_path)}'
            TBLPROPERTIES (
              'format-version' = '2',
              'write.merge.mode' = 'merge-on-read'
            )
            """
        )
        spark.sql("INSERT INTO iceberg_merge_noop_snapshot VALUES (1, 'keep')")
        spark.sql(
            """
            CREATE OR REPLACE TEMP VIEW iceberg_merge_noop_source AS
            SELECT 2 AS id, 'unmatched' AS value
            """
        )

        before_metadata = _find_latest_metadata(table_path)
        before_manifest_paths = {manifest["manifest-path"] for manifest in _current_manifests(table_path)}
        before_manifest_files = set((table_path / "metadata").glob("manifest-*.avro"))

        spark.sql(
            f"""
            MERGE INTO {table_name} AS t
            USING iceberg_merge_noop_source AS s
            ON t.id = s.id
            WHEN MATCHED THEN UPDATE SET value = s.value
            """
        ).collect()

        after_metadata = _find_latest_metadata(table_path)
        after_snapshot = _current_snapshot(after_metadata)
        after_manifest_paths = {manifest["manifest-path"] for manifest in _current_manifests(table_path)}
        after_manifest_files = set((table_path / "metadata").glob("manifest-*.avro"))
        assert len(after_metadata["snapshots"]) == len(before_metadata["snapshots"]) + 1
        assert after_snapshot["summary"]["operation"] == "overwrite"
        assert after_manifest_paths == before_manifest_paths
        assert after_manifest_files == before_manifest_files
        rows = [tuple(row) for row in spark.sql("SELECT id, value FROM iceberg_merge_noop_snapshot").collect()]
        assert rows == [(1, "keep")]
    finally:
        _drop_table(spark, table_name)


@pytest.mark.parametrize("delete_granularity", [None, "partition"])
def test_iceberg_merge_partition_delete_granularity_groups_data_files(
    spark,
    tmp_path,
    delete_granularity,
):
    suffix = delete_granularity or "default"
    table_name = f"iceberg_merge_partition_delete_granularity_{suffix}"
    table_path = tmp_path / table_name
    granularity_property = (
        f", 'write.delete.granularity' = '{delete_granularity}'" if delete_granularity is not None else ""
    )

    _drop_table(spark, table_name)
    try:
        spark.sql(
            f"""
            CREATE TABLE {table_name} (id INT, value STRING, part STRING)
            USING iceberg
            PARTITIONED BY (part)
            LOCATION '{_uri_sql(table_path)}'
            TBLPROPERTIES (
              'format-version' = '2',
              'write.merge.mode' = 'merge-on-read'
              {granularity_property}
            )
            """
        )
        spark.sql(f"INSERT INTO {table_name} VALUES (1, 'one', 'same')")  # noqa: S608
        spark.sql(f"INSERT INTO {table_name} VALUES (2, 'two', 'same')")  # noqa: S608

        before_data_entries = _current_manifest_entries(table_path, ManifestContent.DATA)
        before_data_paths = {entry.data_file.file_path for entry in before_data_entries}
        assert len(before_data_paths) == 2

        spark.sql(
            """
            CREATE OR REPLACE TEMP VIEW iceberg_merge_partition_delete_granularity_source AS
            SELECT * FROM VALUES (1), (2) AS src(id)
            """
        )
        spark.sql(
            f"""
            MERGE INTO {table_name} AS t
            USING iceberg_merge_partition_delete_granularity_source AS s
            ON t.id = s.id
            WHEN MATCHED THEN DELETE
            """
        ).collect()

        assert spark.table(table_name).collect() == []
        delete_entries = _current_manifest_entries(table_path, ManifestContent.DELETES)
        assert len(delete_entries) == 1
        delete_file = delete_entries[0].data_file
        assert delete_file.content == DataFileContent.POSITION_DELETES
        assert delete_file.partition == Record("same")
        assert getattr(delete_file, "referenced_data_file", None) is None
        deleted_row_paths = set(
            pq.read_table(_local_file_path(delete_file.file_path), columns=["file_path"])
            .column("file_path")
            .to_pylist()
        )
        assert deleted_row_paths == before_data_paths
    finally:
        _drop_table(spark, table_name)
