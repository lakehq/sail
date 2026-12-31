# SPDX-License-Identifier: Apache-2.0

"""Distributed local-cluster execution tests for native `from_avro`.

Verifies that `FromAvro` (writer schema, parse mode, and session timezone) round-trips cleanly
across Sail's physical-plan protobuf codec and executes correctly on worker tasks.
"""

from __future__ import annotations

import json

import pytest

from pysail.testing.spark.session import spark_connect_server, spark_session_factory

pytestmark = pytest.mark.spark(skip_if_jvm=True, reason="Sail local-cluster mode")


@pytest.fixture(scope="module")
def local_cluster_spark():
    with (
        spark_connect_server(envs={"SAIL_MODE": "local-cluster"}) as server,
        spark_session_factory(server.remote) as sessions,
    ):
        yield sessions.create()


def test_from_avro_local_cluster_preserves_schema_mode_and_timezone(local_cluster_spark):
    from pyspark.sql.avro.functions import from_avro

    spark = local_cluster_spark
    schema = json.dumps(
        {
            "type": "record",
            "name": "Event",
            "fields": [
                {"name": "id", "type": "int"},
                {"name": "time", "type": {"type": "long", "logicalType": "timestamp-millis"}},
                {"name": "region", "type": ["null", "string"]},
            ],
        }
    )
    records = [
        (0, bytes.fromhex("14 00 00")),  # id 10, epoch, region null
        (1, b"\x00"),  # Truncated after id.
        (2, None),
        (3, bytes.fromhex("3c 00 02 04") + b"eu"),  # id 30, epoch, region "eu"
    ]
    timezone = spark.conf.get("spark.sql.session.timeZone")
    try:
        spark.conf.set("spark.sql.session.timeZone", "America/New_York")
        frame = spark.createDataFrame(records, "position INT, payload BINARY").repartition(3)
        decoded = frame.select("position", from_avro("payload", schema, {"mode": "PERMISSIVE"}).alias("event"))
        result = decoded.selectExpr(
            "position",
            "event IS NULL",
            "event.id",
            "CAST(event.time AS STRING)",
            "event.region",
        ).orderBy("position")
        assert result.collect() == [
            (0, False, 10, "1969-12-31 19:00:00", None),
            (1, False, None, None, None),
            (2, True, None, None, None),
            (3, False, 30, "1969-12-31 19:00:00", "eu"),
        ]
    finally:
        spark.conf.set("spark.sql.session.timeZone", timezone)
