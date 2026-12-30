# SPDX-License-Identifier: Apache-2.0
# ruff: noqa: S608

import json
import re

import pytest

from pysail.testing.spark.utils.plan import normalize_plan_text
from pysail.testing.spark.utils.sql import escape_sql_identifier
from pysail.tests._dev.spark.delta.utils import _settings

_ALL_FILES = "spark.databricks.delta.allFilesInCrc.enabled"


def _cost(spark, query, *, scan_bytes=None):
    text = spark.sql(f"EXPLAIN COST {query}").first()[0]
    _, marker, plan = text.partition("== Physical Plan ==")
    assert marker, text
    if scan_bytes is not None:
        # The shared normalizer masks physical file sizes. Check the live scan estimate first.
        sizes = re.findall(r"DeltaScanByAddsExec\(.*?statistics=\[Rows=[^,]+, Bytes=Inexact\((\d+)\)", plan)
        assert list(map(int, sizes)) == scan_bytes, plan
    return normalize_plan_text(plan)


@pytest.mark.yamlsnapshot(group="plan")
def test_partition_group_join(spark, tmp_path, snapshot):
    path = tmp_path / "facts"
    spark.range(1000, numPartitions=1).selectExpr("id", "concat('cat', cast(id % 4 as string)) as cat").write.format(
        "delta"
    ).partitionBy("cat").save(str(path))
    spark.read.format("delta").option("metadataAsDataRead", "false").load(str(path)).createOrReplaceTempView("facts")
    try:
        query = """
            SELECT a.cat, a.total, d.id
            FROM (SELECT cat, SUM(id) AS total FROM facts GROUP BY cat) a
            JOIN (SELECT id, concat('cat', cast(id AS STRING)) AS cat FROM range(0, 200, 1, 1)) d
            ON a.cat = d.cat
        """
        assert sorted(spark.sql(query).collect()) == [(f"cat{i}", sum(range(i, 1000, 4)), i) for i in range(4)]
        assert _cost(spark, query) == snapshot
    finally:
        spark.catalog.dropTempView("facts")


@pytest.mark.yamlsnapshot(group="plan")
def test_dv_live_bytes_and_nulls(spark, tmp_path, snapshot):
    path = tmp_path / "deleted"
    table = f"delta.`{escape_sql_identifier(str(path))}`"
    with _settings(spark, **{_ALL_FILES: "true"}):
        spark.range(1000, numPartitions=1).selectExpr(
            "id", "if(id < 500, null, cast(id as string)) as value"
        ).write.format("delta").option("delta.enableDeletionVectors", "true").save(str(path))
        spark.sql(f"DELETE FROM {table} WHERE id < 990").collect()
    crc = json.loads((path / "_delta_log" / "00000000000000000001.crc").read_text())
    (add,) = crc["allFiles"]
    assert add["deletionVector"]["cardinality"] == 990
    live_bytes = (add["size"] + 99) // 100
    query = f"SELECT id, value FROM {table}"
    count = f"SELECT COUNT(value) FROM {table}"
    assert sorted(spark.sql(query).collect()) == [(i, str(i)) for i in range(990, 1000)]
    # The surviving rows have no nulls even though half of the physical values were null.
    assert spark.sql(count).first()[0] == 10
    assert {"scan": _cost(spark, query, scan_bytes=[live_bytes]), "count": _cost(spark, count)} == snapshot


@pytest.mark.yamlsnapshot(group="plan")
def test_replay_projection_and_join(spark, tmp_path, snapshot):
    with _settings(spark, **{_ALL_FILES: "true"}):
        for name, rows in [("big", 10000), ("small", 8)]:
            path = tmp_path / name
            spark.range(rows, numPartitions=1).selectExpr(
                "int(id) as k", "int(id * 2) as v", "repeat(cast(id as string), 100) as payload"
            ).write.format("delta").save(str(path))
            spark.read.format("delta").option("metadataAsDataRead", "true").load(str(path)).createOrReplaceTempView(
                name
            )
    try:
        query = "SELECT b.k, b.v, s.v FROM big b JOIN small s ON b.k = s.k"
        assert sorted(spark.sql(query).collect()) == [(i, 2 * i, 2 * i) for i in range(8)]
        assert _cost(spark, query, scan_bytes=[64, 80000]) == snapshot
    finally:
        for name in ("big", "small"):
            spark.catalog.dropTempView(name)


@pytest.mark.yamlsnapshot(group="plan")
def test_replay_estimates_cannot_answer_aggregates(spark, tmp_path, snapshot):
    path = tmp_path / "stale"
    with _settings(spark, **{_ALL_FILES: "true"}):
        spark.range(8, numPartitions=1).write.format("delta").save(str(path))
    checksum = path / "_delta_log" / "00000000000000000000.crc"
    crc = json.loads(checksum.read_text())
    (add,) = crc["allFiles"]
    add["stats"] = json.dumps(
        {"numRecords": 42, "minValues": {"id": 99}, "maxValues": {"id": 101}, "nullCount": {"id": 5}}
    )
    checksum.write_text(json.dumps(crc))
    spark.read.format("delta").option("metadataAsDataRead", "true").load(str(path)).createOrReplaceTempView("stale")
    try:
        query = "SELECT count(id), min(id), max(id) FROM stale"
        assert spark.sql(query).collect() == [(8, 0, 7)]
        assert spark.sql("SELECT id FROM stale WHERE id = 1").collect() == [(1,)]
        assert {
            "aggregate": _cost(spark, query),
            "empty": _cost(spark, "SELECT 1 FROM stale", scan_bytes=[0]),
        } == snapshot
    finally:
        spark.catalog.dropTempView("stale")


@pytest.mark.parametrize("replay", ["false", "true"])
def test_boolean_projection_bytes(spark, tmp_path, replay):
    path = tmp_path / "flags"
    with _settings(spark, **{_ALL_FILES: "true"}):
        spark.range(999, numPartitions=1).selectExpr(
            "id", "id % 2 = 0 AS flag", "repeat(cast(id as string), 100) AS payload", "'a' AS part"
        ).write.format("delta").partitionBy("part").save(str(path))
    spark.read.format("delta").option("metadataAsDataRead", replay).load(str(path)).createOrReplaceTempView("flags")
    try:
        for columns, expected in [("flag", 125), ("id, flag", 8117)]:
            text = spark.sql(f"EXPLAIN COST SELECT {columns} FROM flags").first()[0]
            plan = text.split("== Physical Plan ==")[1].strip()
            assert re.search(rf", Bytes=Inexact\({expected}\),", plan.splitlines()[0]), plan
    finally:
        spark.catalog.dropTempView("flags")
