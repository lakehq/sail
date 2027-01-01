# SPDX-License-Identifier: Apache-2.0

"""Unit tests for schema validation, row conversion, and delivery in the Kafka writer."""

from __future__ import annotations

import gc
import weakref

import pyarrow as pa
import pytest

from pysail.tests._dev.spark.datasource.kafka.fakes import TOPIC, FakeProducer

pytestmark = pytest.mark.spark(version=">=4.0", reason="Uses the Python DataSource API")

HEADERS_TYPE = pa.list_(pa.struct([("key", pa.string()), ("value", pa.binary())]))


def make_writer(schema, *, overwrite=False, **options):
    from pysail.spark.datasource.kafka import KafkaDataSource

    return KafkaDataSource(options={"kafka.bootstrap.servers": "localhost:9092", **options}).writer(schema, overwrite)


def write_values(values, **options):
    """Write a single batch with only a ``value`` column to ``TOPIC``."""
    batch = pa.record_batch({"value": values})
    make_writer(batch.schema, topic=TOPIC, **options).write(iter([batch]))


# ----------------------------------------------------------------------------
# Schema validation
# ----------------------------------------------------------------------------


@pytest.mark.parametrize(
    "schema",
    [
        pa.schema({"value": pa.string()}),
        pa.schema({"value": pa.large_binary(), "key": pa.string_view()}),
        pa.schema({"value": pa.binary_view(), "headers": HEADERS_TYPE, "partition": pa.int32()}),
        # Struct field names match in any letter case, as with Spark's default spark.sql.caseSensitive.
        pa.schema({"value": pa.string(), "headers": pa.list_(pa.struct({"Key": pa.string(), "VALUE": pa.binary()}))}),
        # Only columns with these exact names are written, so other columns may have any type.
        pa.schema({"value": pa.string(), "Partition": pa.string(), "extra": pa.float64()}),
        # The topic option replaces the topic column, whatever its type.
        pa.schema({"value": pa.string(), "topic": pa.int64()}),
    ],
)
def test_supported_schemas_are_accepted(schema):
    make_writer(schema, topic=TOPIC)


@pytest.mark.parametrize(
    ("schema", "message"),
    [
        ({"key": pa.string()}, "Required attribute 'value' not found"),
        ({"Value": pa.string()}, "Required attribute 'value' not found"),
        ({"value": pa.int32()}, r"value must be a\(n\) string or binary"),
        ({"value": pa.string(), "key": pa.int64()}, r"key must be a\(n\) string or binary"),
        ({"value": pa.string(), "partition": pa.int64()}, r"partition must be a\(n\) int"),
        ({"value": pa.string(), "headers": pa.map_(pa.string(), pa.binary())}, r"headers must be a\(n\) array"),
        (
            {"value": pa.string(), "headers": pa.list_(pa.struct({"key": pa.string(), "value": pa.string()}))},
            r"headers must be a\(n\) array",
        ),
    ],
)
def test_unsupported_schemas_are_rejected_before_any_task(schema, message):
    with pytest.raises(ValueError, match=message):
        make_writer(pa.schema(schema), topic=TOPIC)


@pytest.mark.parametrize(
    ("schema", "message"),
    [
        ({"value": pa.string()}, "topic option required"),
        ({"value": pa.string(), "topic": pa.int32()}, r"topic must be a\(n\) string"),
    ],
)
def test_topic_column_is_required_without_the_topic_option(schema, message):
    with pytest.raises(ValueError, match=message):
        make_writer(pa.schema(schema))


def test_overwrite_is_rejected():
    with pytest.raises(ValueError, match="Save mode Overwrite not allowed for Kafka"):
        make_writer(pa.schema({"value": pa.string()}), overwrite=True, topic=TOPIC)


# ----------------------------------------------------------------------------
# Row conversion
# ----------------------------------------------------------------------------


def test_rows_become_records(producer_factory):
    producer = producer_factory(FakeProducer())
    batch = pa.record_batch(
        {
            "topic": ["a", "b"],
            "key": ["k", None],
            "value": pa.array([b"v", None], pa.binary()),
            "headers": pa.array([[{"key": "h", "value": b"1"}, {"key": "h", "value": None}], None], HEADERS_TYPE),
            "partition": pa.array([3, None], pa.int32()),
            "extra": [1, 2],
        }
    )
    make_writer(batch.schema).write(iter([batch, batch.slice(0, 0)]))
    assert producer.produced == [
        {"topic": "a", "key": "k", "value": b"v", "headers": [("h", b"1"), ("h", None)], "partition": 3},
        {"topic": "b", "key": None, "value": None, "headers": None, "partition": -1},
    ]
    assert producer.delivered == [b"v", None]


def test_topic_option_overrides_the_column_and_absent_columns_are_null(producer_factory):
    producer = producer_factory(FakeProducer())
    batch = pa.record_batch({"topic": ["ignored", None], "value": ["v0", "v1"]})
    make_writer(batch.schema, topic=TOPIC).write(iter([batch]))
    assert producer.produced == [
        {"topic": TOPIC, "key": None, "value": value, "headers": None, "partition": -1} for value in ("v0", "v1")
    ]


@pytest.mark.parametrize(
    ("column", "message"),
    [
        ({"topic": pa.array([None], pa.string())}, "null topic"),
        ({"topic": [TOPIC], "partition": pa.array([-1], pa.int32())}, "Invalid partition: -1"),
        ({"topic": [TOPIC], "headers": pa.array([[{"key": None, "value": b""}]], HEADERS_TYPE)}, "must not be null"),
        ({"topic": [TOPIC], "headers": pa.array([[None]], HEADERS_TYPE)}, "must not contain null entries"),
        ({"topic": [TOPIC], "headers": pa.array([[{"key": "a\0b", "value": b""}]], HEADERS_TYPE)}, "NUL character"),
    ],
)
def test_invalid_rows_are_rejected(column, message, producer_factory):
    producer = producer_factory(FakeProducer())
    batch = pa.record_batch({"value": ["v"], **column})
    with pytest.raises(ValueError, match=message):
        make_writer(batch.schema).write(iter([batch]))
    assert producer.produced == []


# ----------------------------------------------------------------------------
# Delivery
# ----------------------------------------------------------------------------


def test_full_queue_waits_for_space(producer_factory):
    producer = producer_factory(FakeProducer(queue_size=2))
    values = [f"v{i}" for i in range(10)]
    write_values(values)
    assert producer.delivered == values


def test_record_larger_than_the_queue_fails_instead_of_waiting_forever(producer_factory):
    producer_factory(FakeProducer(queue_size=0))
    with pytest.raises(ValueError, match="larger than the whole producer queue"):
        write_values(["v"])


def test_delivery_failure_stops_the_write(producer_factory):
    producer_factory(FakeProducer(queue_size=2, failing_values=["v0"]))
    batches = iter([pa.record_batch({"value": [f"v{i}"]}) for i in range(10)])
    writer = make_writer(pa.schema({"value": pa.string()}), topic=TOPIC)
    with pytest.raises(RuntimeError, match=f"topic '{TOPIC}': Local: Message timed out"):
        writer.write(batches)
    assert next(batches, None) is not None


def test_flush_waits_until_every_record_is_delivered(producer_factory):
    producer = producer_factory(FakeProducer())
    values = [f"v{i}" for i in range(5)]
    write_values(values)
    assert producer.delivered == values
    assert len(producer) == 0


@pytest.mark.parametrize("failing_value", ["v0", "v4"])
def test_delivery_failure_during_flush_fails_the_write(failing_value, producer_factory):
    producer_factory(FakeProducer(failing_values=[failing_value]))
    with pytest.raises(RuntimeError, match="Failed to deliver"):
        write_values([f"v{i}" for i in range(5)])


def test_failed_write_discards_queued_records(producer_factory):
    producer = producer_factory(FakeProducer())

    def failing_input():
        yield pa.record_batch({"value": ["v0", "v1"]})
        msg = "the input failed"
        raise RuntimeError(msg)

    with pytest.raises(RuntimeError, match="the input failed"):
        make_writer(pa.schema({"value": pa.string()}), topic=TOPIC).write(failing_input())
    assert len(producer) == 0
    assert producer.delivered == []


def test_failed_write_releases_the_producer(monkeypatch):
    """Queued records refer to a real producer, which would keep it and its threads alive."""
    from confluent_kafka import Producer

    from pysail.spark.datasource.kafka import client as kafka_client

    references = []

    class TrackedProducer(Producer):
        def __init__(self, config):
            super().__init__(config)
            references.append(weakref.ref(self))

    monkeypatch.setattr(kafka_client, "Producer", TrackedProducer)
    batch = pa.record_batch({"topic": [TOPIC, None], "value": ["v0", "v1"]})
    writer = make_writer(batch.schema, **{"kafka.bootstrap.servers": "127.0.0.1:1"})
    with pytest.raises(ValueError, match="null topic"):
        writer.write(iter([batch]))
    gc.collect()
    assert [reference() for reference in references] == [None]


def test_unreachable_broker_fails_after_the_message_timeout():
    """A real producer reports undelivered records once ``message.timeout.ms`` has passed."""
    with pytest.raises(RuntimeError, match="Message timed out"):
        write_values(["v"], **{"kafka.bootstrap.servers": "127.0.0.1:1", "kafka.message.timeout.ms": "200"})


# ----------------------------------------------------------------------------
# Distribution to executors
# ----------------------------------------------------------------------------


def test_writer_survives_pickling(producer_factory):
    from pyspark import cloudpickle

    producer = producer_factory(FakeProducer())
    batch = pa.record_batch({"value": ["v"]})
    writer = cloudpickle.loads(cloudpickle.dumps(make_writer(batch.schema, topic=TOPIC)))
    writer.write(iter([batch]))
    assert producer.config["bootstrap.servers"] == "localhost:9092"
    assert producer.delivered == ["v"]


def test_credentials_stay_out_of_errors_and_reprs():
    secret = {"kafka.sasl.username": "alice", "kafka.sasl.password": "test-only-secret"}
    writer = make_writer(pa.schema({"value": pa.string()}), topic=TOPIC, **secret)
    assert "test-only-secret" not in repr(writer) + repr(writer.options)
    with pytest.raises(Exception, match="No such configuration property") as error:
        write_values(["v"], **secret, **{"kafka.max.block.ms": "1"})
    assert "test-only-secret" not in str(error.value)
