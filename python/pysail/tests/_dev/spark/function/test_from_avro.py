# SPDX-License-Identifier: Apache-2.0

"""PySpark from_avro arguments, result columns, and row identity across batches."""

from __future__ import annotations

import json
from decimal import Decimal

import pytest


@pytest.mark.spark(cross_version=True)
def test_pyspark_from_avro_options_and_nested_projection(spark):
    from pyspark.sql import functions as F  # noqa: N812
    from pyspark.sql.avro.functions import from_avro

    schema = json.dumps(
        {
            "type": "record",
            "name": "Event",
            "fields": [
                {"name": "id", "type": "int"},
                {"name": "active", "type": ["null", "boolean"]},
            ],
        }
    )
    options = {"MoDe": "PERMISSIVE"}
    frame = spark.createDataFrame(
        [(0, b"\x0e\x02\x01"), (1, b"\x10\x00"), (2, b""), (3, None)],
        "pos INT, payload BINARY",
    )
    result = frame.select("pos", from_avro("payload", schema, options).alias("event"))
    assert result.schema["event"].dataType.simpleString() == "struct<id:int,active:boolean>"
    assert result.orderBy("pos").select("event.id", "event.active", F.col("event").isNull()).collect() == [
        (7, True, False),
        (8, None, False),
        (None, None, False),
        (None, None, True),
    ]
    assert frame.limit(0).select(from_avro("payload", schema)).collect() == []
    assert spark.range(1).select(from_avro(F.lit(b"\x0e\x02\x01"), schema).id).collect() == [(7,)]


@pytest.mark.spark(version=">=4.0", reason="Spark 4 includes schema and options in the unaliased from_avro name")
def test_pyspark_from_avro_display_name(spark):
    from pyspark.sql.avro.functions import from_avro

    frame = spark.createDataFrame([(b"\x02",)], "payload BINARY")
    decoded = frame.select(from_avro("payload", '"int"'))
    assert decoded.columns == ['from_avro(payload, "int", NULL)']
    assert tuple(decoded.collect()[0]) == (1,)


@pytest.mark.spark(cross_version=True)
def test_pyspark_from_avro_recovery_preserves_row_identity(spark):
    from pyspark.sql import Row
    from pyspark.sql.avro.functions import from_avro

    schema = json.dumps(
        {
            "type": "record",
            "name": "Item",
            "fields": [
                {"name": "id", "type": "int"},
                {"name": "color", "type": {"type": "enum", "name": "Color", "symbols": ["RED", "BLUE"]}},
                {"name": "amount", "type": {"type": "bytes", "logicalType": "decimal", "precision": 2, "scale": 0}},
            ],
        }
    )
    # Mix decode, flush and conversion errors near batch boundaries.
    malformed = Row(id=None, color=None, amount=None)
    records = []
    expected = []
    for position in range(8300):
        match position:
            case 2 | 8192:
                payload, item = None, None
            case 1 | 1023 | 8191:
                payload, item = bytes.fromhex("04 04 02 03"), malformed  # Invalid enum index.
            case 3 | 1024 | 8193:
                payload, item = bytes.fromhex("06 00 02 7f"), malformed  # Decimal precision overflow.
            case 5 | 1025 | 8195:
                payload, item = b"\x0a", malformed  # Truncated after id.
            case _:
                # Single-byte Avro integers have a range of -64 to 63.
                value = position % 64
                payload = bytes([value * 2, (value % 2) * 2, 2, value])
                item = Row(id=value, color="BLUE" if value % 2 else "RED", amount=Decimal(value))
        records.append((position, payload))
        expected.append(Row(position=position, item=item))

    frame = spark.createDataFrame(records, "position INT, payload BINARY").coalesce(1)
    result = frame.select("position", from_avro("payload", schema, {"mode": "PERMISSIVE"}).alias("item"))
    assert result.schema["item"].dataType.simpleString() == "struct<id:int,color:string,amount:decimal(2,0)>"
    assert result.orderBy("position").collect() == expected
