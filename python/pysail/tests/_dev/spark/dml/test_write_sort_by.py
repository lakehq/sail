# SPDX-License-Identifier: Apache-2.0

import csv
import json

import pytest

from pysail.testing.spark.utils.common import is_jvm_spark


def _data_files(path, suffix):
    return sorted(p for p in path.rglob(f"*{suffix}") if p.is_file() and not p.name.startswith(("_", ".")))


@pytest.mark.skipif(is_jvm_spark(), reason="Standalone DataFrameWriter.sortBy is a Sail extension")
def test_csv_and_json_write_sort_by_per_file_order(spark, tmp_path):
    df = spark.createDataFrame(
        [
            (0, 30, "b"),
            (1, 10, "c"),
            (0, None, "z"),
            (0, 10, "a"),
            (1, 20, "a"),
            (0, 20, "z"),
        ],
        schema="p INT, x INT, y STRING",
    )

    expected_rows = [
        (None, "z"),
        (10, "a"),
        (10, "c"),
        (20, "a"),
        (20, "z"),
        (30, "b"),
    ]

    def sort_key(row):
        return (row[0] is not None, row[0] if row[0] is not None else 0, row[1])

    def verify_files(out_dir, suffix, read_rows):
        files = _data_files(out_dir, suffix)
        assert files
        all_rows = []
        for file in files:
            rows = read_rows(file)
            assert rows == sorted(rows, key=sort_key)
            all_rows.extend(rows)
        assert sorted(all_rows, key=sort_key) == expected_rows

    def read_csv_rows(file):
        with file.open(encoding="utf-8", newline="") as f:
            return [(None if row["x"] == "" else int(row["x"]), row["y"]) for row in csv.DictReader(f)]

    def read_json_rows(file):
        with file.open(encoding="utf-8") as f:
            return [(rec.get("x"), rec.get("y")) for line in f if line.strip() for rec in [json.loads(line)]]

    # CSV: inspect raw written CSV files directly (not via DataFrame.orderBy) for per-file sorted order.
    for sub, writer_df in [("csv_coalesce", df.coalesce(1)), ("csv_repart", df.repartition(2))]:
        out_csv = tmp_path / sub
        writer_df.write.option("header", "true").sortBy("x", "y").csv(str(out_csv))
        verify_files(out_csv, ".csv", read_csv_rows)

    # JSON: inspect raw JSON lines directly for per-file sorted order (NULLs first).
    for sub, writer_df in [("json_coalesce", df.coalesce(1)), ("json_repart", df.repartition(2))]:
        out_json = tmp_path / sub
        writer_df.write.sortBy("x", "y").json(str(out_json))
        verify_files(out_json, ".json", read_json_rows)
