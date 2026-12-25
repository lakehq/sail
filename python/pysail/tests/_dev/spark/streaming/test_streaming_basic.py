# SPDX-License-Identifier: Apache-2.0

import pytest
from pyspark.errors import AnalysisException

pytestmark = pytest.mark.spark(skip_if_jvm=True, reason="Tests Sail streaming query behavior")


def test_streaming_query(spark):
    df = spark.readStream.format("rate").load()
    query = df.writeStream.format("console").queryName("streaming-1").start()

    try:
        assert query.name == "streaming-1"
        assert isinstance(query.id, str)
        assert isinstance(query.runId, str)
        assert query.isActive
        assert isinstance(query.status.get("message"), str)
        # Sail does not report progress yet
        assert query.lastProgress is None
        assert query.recentProgress == []
        assert query.exception() is None
        query.explain()
        query.processAllAvailable()
        query.awaitTermination(0.001)
    finally:
        query.stop()


def test_streaming_query_manager(spark):
    df = spark.readStream.format("rate").load()
    query = df.writeStream.format("console").queryName("streaming-2").start()

    try:
        assert any(query.id == x.id for x in spark.streams.active)
        spark.streams.awaitAnyTermination(0.001)
        assert query.name == spark.streams.get(query.id).name
    finally:
        query.stop()
    assert not query.isActive
    assert all(query.id != x.id for x in spark.streams.active)
    spark.streams.awaitAnyTermination()
    spark.streams.resetTerminated()
    query.stop()
    assert not query.isActive


@pytest.mark.parametrize(
    "hint",
    [("BROADCAST",), ("MERGE",), ("SHUFFLE_HASH",), ("REBALANCE", 2), ("REBALANCE", 2, "value")],
    ids=["broadcast", "merge", "shuffle-hash", "rebalance", "rebalance-by-column"],
)
def test_streaming_query_with_hint(spark, hint):
    df = spark.readStream.format("rate").option("rowsPerSecond", 10).load().hint(*hint)
    query = df.writeStream.format("noop").start()
    try:
        assert query.isActive
        query.awaitTermination(0.001)
    finally:
        query.stop()


def test_streaming_rebalance_validates_columns(spark):
    df = spark.readStream.format("rate").load().hint("REBALANCE", 2, "missing")
    with pytest.raises(AnalysisException, match="missing"):
        _ = df.schema
