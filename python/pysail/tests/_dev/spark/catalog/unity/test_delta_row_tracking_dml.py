# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608
"""Row identity across Delta rewrites resolved through Unity Catalog."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING

import pyarrow.parquet as pq
import pytest

from pysail.testing.spark.session import spark_session_factory
from pysail.testing.spark.utils.sql import escape_sql_string_literal
from pysail.tests._dev.spark.catalog.unity.conftest import (
    _actions,
    _delta_api_table,
    _delta_commit_file,
    _location_to_path,
    _rows,
    _staged_delta_commit_files,
    _unity_table_info,
)
from pysail.tests._dev.spark.delta.test_delta_row_tracking import (
    _ROW_COMMIT_VERSION_COLUMN,
    _ROW_ID_COLUMN,
    _row_tracking_state,
)
from pysail.tests._dev.spark.delta.utils import _commits, _tree

if TYPE_CHECKING:
    from pathlib import Path

    from pyspark.sql import SparkSession


@pytest.mark.parametrize("kind", ["MANAGED", "EXTERNAL"])
def test_row_tracking_dml(
    spark: SparkSession,
    remote: str,
    database: str,
    unity_rest_url: str,
    unity_uses_delta_api: bool,  # noqa: FBT001
    tmp_path: Path,
    kind: str,
) -> None:
    table = f"{database}.tracked"
    location = f"LOCATION '{escape_sql_string_literal(str(tmp_path / 'data'))}'" if kind == "EXTERNAL" else ""
    spark.sql(
        f"CREATE TABLE {table} (id INT, v STRING) USING delta {location} "
        "TBLPROPERTIES ('delta.enableRowTracking'='true')"
    )
    info = _unity_table_info(unity_rest_url, table)
    assert info["table_type"] == kind
    path = _location_to_path(info["storage_location"])
    query = f"SELECT id, v, _metadata.row_id, _metadata.row_commit_version FROM {table}"
    history = {}

    def check(version: int, expected: list[tuple]) -> int:
        state = _row_tracking_state(path)
        assert state["preserved"][version] == "true"
        high_water_mark = state["high_water_mark"]
        assert _rows(spark, f"{query} ORDER BY id") == expected
        history[version] = expected
        if kind == "MANAGED":
            (staged,) = _staged_delta_commit_files(path, version)
            assert staged.read_bytes() == _delta_commit_file(path, version).read_bytes()
            if unity_uses_delta_api:
                published = _delta_api_table(unity_rest_url, table)
                assert published["latest-table-version"] == version
                properties = published["metadata"]["properties"]
                assert properties["delta.rowTracking.rowIdHighWaterMark"] == str(high_water_mark)
                assert published["commits"][-1]["file-name"] == staged.name
        return high_water_mark

    spark.sql(f"INSERT INTO {table} VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd')")
    ids = [row[2] for row in _rows(spark, f"{query} ORDER BY id")]
    assert sorted(ids) == [0, 1, 2, 3]
    a, b = (1, "a", ids[0], 1), (2, "b", ids[1], 1)
    c, d = (3, "c", ids[2], 1), (4, "d", ids[3], 1)
    assert check(1, [a, b, c, d]) == 3

    spark.sql(f"UPDATE {table} SET v = 'A' WHERE id = 1")
    a = (1, "A", ids[0], 2)
    before_merge = check(2, [a, b, c, d])

    spark.sql(
        f"MERGE INTO {table} t USING (SELECT 2 AS id, 'B' AS v UNION ALL SELECT 5, 'E') s "
        "ON t.id = s.id WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"
    )
    b = (2, "B", ids[1], 3)
    inserted_id = spark.sql(f"SELECT _metadata.row_id FROM {table} WHERE id = 5").first()[0]
    e = (5, "E", inserted_id, 3)
    after_merge = check(3, [a, b, c, d, e])
    assert before_merge < inserted_id <= after_merge

    spark.sql(f"DELETE FROM {table} WHERE id = 3")
    before_replace = check(4, [a, b, d, e])

    def replace(key: int) -> None:
        spark.sql(f"SELECT {key} AS id, 'D' AS v").write.format("delta").mode("overwrite").option(
            "replaceWhere", "id = 4"
        ).saveAsTable(table)

    before = _tree(path)
    with pytest.raises(Exception, match="DELTA_REPLACE_WHERE_MISMATCH"):
        replace(8)
    assert _tree(path) == before
    assert check(4, [a, b, d, e]) == before_replace

    replace(4)
    replaced_id = spark.sql(f"SELECT _metadata.row_id FROM {table} WHERE id = 4").first()[0]
    d = (4, "D", replaced_id, 5)
    after_replace = check(5, [a, b, d, e])
    assert before_replace < replaced_id <= after_replace
    assert _unity_table_info(unity_rest_url, table)["table_id"] == info["table_id"]

    with spark_session_factory(remote) as sessions:
        reader = sessions.create()
        assert _rows(reader, f"{query} ORDER BY id") == history[5]
        for version, rows in history.items():
            assert _rows(reader, f"{query} VERSION AS OF {version} ORDER BY id") == rows
    _check_written_files(path, history)


def _check_written_files(path: Path, history: dict[int, list[tuple]]) -> None:
    """Verify each file when first added, including those later removed or masked by deletion vectors."""
    commits = _commits(path)
    assert sorted(commits) == [0, *history]
    config = _actions(commits[0], "metaData")[0]["configuration"]
    written = set()
    for version, rows in history.items():
        for add in _actions(commits[version], "add"):
            file = path / add["path"]
            if file in written:
                continue
            written.add(file)
            assert file.stat().st_size == add["size"]
            data = pq.ParquetFile(file).read().to_pylist()
            assert len(data) == json.loads(add["stats"])["numRecords"]
            for index, row in enumerate(data):
                rid = row.get(config[_ROW_ID_COLUMN])
                rcv = row.get(config[_ROW_COMMIT_VERSION_COLUMN])
                assert (
                    row["id"],
                    row["v"],
                    rid if rid is not None else add["baseRowId"] + index,
                    rcv if rcv is not None else add["defaultRowCommitVersion"],
                ) in rows
    assert written == set(path.glob("*.parquet"))
