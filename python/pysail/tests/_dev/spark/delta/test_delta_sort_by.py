# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608

import json
import re
import time
import uuid
from pathlib import Path

import pyarrow.parquet as pq


def _delta_parquet_files(path: Path) -> list[Path]:
    return sorted(
        p
        for p in path.rglob("*.parquet")
        if p.is_file() and "_delta_log" not in p.relative_to(path).parts and not p.name.startswith(("_", "."))
    )


def _create_delta_table_with_features(table_path: Path) -> None:
    """Create a Delta table with PascalCase schema, generated column, and CHECK constraint."""
    now_ms = int(time.time() * 1000)
    log_dir = table_path / "_delta_log"
    log_dir.mkdir(parents=True, exist_ok=True)

    schema = {
        "type": "struct",
        "fields": [
            {"name": "MyId", "type": "integer", "nullable": True, "metadata": {}},
            {"name": "Category", "type": "string", "nullable": True, "metadata": {}},
            {
                "name": "Doubled",
                "type": "integer",
                "nullable": True,
                "metadata": {"delta.generationExpression": "MyId * 2"},
            },
        ],
    }
    actions = [
        {
            "commitInfo": {
                "timestamp": now_ms,
                "operation": "CREATE TABLE",
                "operationParameters": {},
                "isBlindAppend": True,
            }
        },
        {
            "protocol": {
                "minReaderVersion": 1,
                "minWriterVersion": 7,
                "writerFeatures": ["generatedColumns", "checkConstraints"],
            }
        },
        {
            "metaData": {
                "id": str(uuid.uuid4()),
                "format": {"provider": "parquet", "options": {}},
                "schemaString": json.dumps(schema, separators=(",", ":")),
                "partitionColumns": [],
                "configuration": {"delta.constraints.positive_id": "MyId IS NULL OR MyId > 0"},
                "createdTime": now_ms,
            }
        },
    ]
    with (log_dir / "00000000000000000000.json").open("w", encoding="utf-8") as f:
        for action in actions:
            f.write(json.dumps(action, separators=(",", ":")))
            f.write("\n")


def test_delta_write_sort_by_plain_and_partitioned_file_order(spark, tmp_path):
    # Plain Delta write: verify actual written Parquet file order (NULLs first).
    plain_path = tmp_path / "delta_plain"
    plain_df = spark.createDataFrame(
        [(30, "a"), (None, "n"), (10, "c"), (20, "b")],
        schema="x INT, y STRING",
    )
    plain_df.coalesce(1).write.format("delta").sortBy("x").save(str(plain_path))
    plain_files = _delta_parquet_files(plain_path)
    assert len(plain_files) == 1
    assert pq.ParquetFile(plain_files[0]).read().column("x").to_pylist() == [None, 10, 20, 30]

    # Partitioned Delta write: `p` precedes `x` and `y` has inverse ordering from `x`.
    # Sorting must bind `x` post-projection (NOT index 1 which becomes `y`).
    part_path = tmp_path / "delta_partitioned"
    part_df = spark.createDataFrame(
        [
            (0, 30, "a"),
            (0, 10, "c"),
            (0, 20, "b"),
            (0, None, "z"),
            (1, 25, "a"),
            (1, 5, "z"),
            (1, 15, "m"),
        ],
        schema="p INT, x INT, y STRING",
    )
    part_df.coalesce(1).write.format("delta").partitionBy("p").sortBy("x").save(str(part_path))
    part_files = _delta_parquet_files(part_path)
    assert len(part_files) >= 2
    by_part = {}
    for file in part_files:
        part_val = int(file.parent.name.removeprefix("p="))
        tbl = pq.ParquetFile(file).read()
        xs = tbl.column("x").to_pylist()
        ys = tbl.column("y").to_pylist()
        non_nulls = [v for v in xs if v is not None]
        assert xs == [None] * (len(xs) - len(non_nulls)) + sorted(non_nulls)
        by_part.setdefault(part_val, []).extend(zip(xs, ys, strict=True))

    assert by_part[0] == [(None, "z"), (10, "c"), (20, "b"), (30, "a")]
    assert by_part[1] == [(5, "z"), (15, "m"), (25, "a")]


def test_delta_write_sort_by_table_feature_schema_rewrite(spark, tmp_path):
    delta_path = tmp_path / "delta_features_sort"
    _create_delta_table_with_features(delta_path)

    # Incoming DF has lowercase column names; table-feature rewrite canonicalizes to `MyId`/`Category`
    # and computes `Doubled` before `sortBy` resolves against the rewritten schema.
    incoming = spark.createDataFrame(
        [(30, "c"), (10, "a"), (20, "b")],
        schema="myid INT, category STRING",
    )
    incoming.coalesce(1).write.format("delta").mode("append").sortBy("myid").save(str(delta_path))
    files = _delta_parquet_files(delta_path)
    assert len(files) == 1
    tbl = pq.ParquetFile(files[0]).read()
    assert tbl.column("MyId").to_pylist() == [10, 20, 30]
    assert tbl.column("Doubled").to_pylist() == [20, 40, 60]

    # Also verify sorting by the generated column introduced by the table-feature rewrite.
    incoming2 = spark.createDataFrame(
        [(9, "y"), (3, "x"), (6, "z")],
        schema="myid INT, category STRING",
    )
    before = set(files)
    incoming2.coalesce(1).write.format("delta").mode("append").sortBy("doubled").save(str(delta_path))
    new_files = [f for f in _delta_parquet_files(delta_path) if f not in before]
    assert len(new_files) == 1
    tbl2 = pq.ParquetFile(new_files[0]).read()
    assert tbl2.column("Doubled").to_pylist() == [6, 12, 18]


def test_delta_save_as_table_sort_by_merge_schema_case_diff(spark, tmp_path):
    table = f"t_delta_sort_merge_{re.sub(r'[^a-zA-Z0-9_]', '_', tmp_path.name)}"
    location = tmp_path / "delta_tbl"
    try:
        df1 = spark.createDataFrame([(30, "c"), (None, "n"), (10, "a")], schema="MyCol INT, y STRING")
        df1.coalesce(1).write.format("delta").mode("overwrite").option("path", str(location)).sortBy(
            "mycol"
        ).saveAsTable(table)
        before = set(_delta_parquet_files(location))
        assert len(before) == 1
        assert pq.ParquetFile(next(iter(before))).read().column("MyCol").to_pylist() == [None, 10, 30]

        # Append with mergeSchema=true using matching-case sort column plus a new column.
        df_same_case = spark.createDataFrame(
            [(40, "d", "s1"), (None, "k", "s0"), (15, "e", "s2")],
            schema="MyCol INT, y STRING, extra STRING",
        )
        df_same_case.coalesce(1).write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(table)
        new_files_same = [f for f in _delta_parquet_files(location) if f not in before]
        assert len(new_files_same) == 1
        assert pq.ParquetFile(new_files_same[0]).read().column("MyCol").to_pylist() == [None, 15, 40]
        assert [r.MyCol for r in spark.read.table(table).orderBy("MyCol").collect()] == [None, None, 10, 15, 30, 40]
        assert "extra" in spark.read.table(table).columns

        # Append with mergeSchema=true using case-differing `mycol` resolves catalog sort `"MyCol"`
        # against incoming `"mycol"` without error and writes the incoming rows sorted by `mycol`.
        before_ci = set(_delta_parquet_files(location))
        df_case_diff = spark.createDataFrame(
            [(25, "b", "e2"), (None, "m", "e0"), (5, "z", "e1")],
            schema="mycol INT, y STRING, extra STRING",
        )
        df_case_diff.coalesce(1).write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(table)
        new_files_ci = [f for f in _delta_parquet_files(location) if f not in before_ci]
        assert len(new_files_ci) == 1
        assert pq.ParquetFile(new_files_ci[0]).read().column("mycol").to_pylist() == [None, 5, 25]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")
