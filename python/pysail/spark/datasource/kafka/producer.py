# SPDX-License-Identifier: Apache-2.0

"""Per-task record producer: queueing, delivery tracking, and failure reporting."""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from confluent_kafka import KafkaError, Message, Producer

    from pysail.spark.datasource.kafka.records import KafkaRecord

# How long to wait for delivery reports before checking for a failure again. Keep it below 0.2 s:
# from there on, confluent-kafka 2.15 waits the full time even when reports arrive earlier.
DELIVERY_POLL_S = 0.1

# librdkafka's RD_KAFKA_PARTITION_UA: let the configured partitioner choose.
UNASSIGNED_PARTITION = -1


class RecordProducer:
    """Sends records through one producer and raises on the first delivery failure.

    Sending is asynchronous, so a failure surfaces in a later ``send`` or in ``flush``.
    librdkafka gives up on a record after ``delivery.timeout.ms``, which bounds both waits.
    """

    producer: Producer
    delivery_failure: str | None

    def __init__(self, producer: Producer) -> None:
        self.producer = producer
        self.delivery_failure = None

    def send(self, record: KafkaRecord) -> None:
        """Queue one record, waiting for space while the local queue is full."""
        while True:
            try:
                self.producer.produce(
                    record.topic,
                    key=record.key,
                    value=record.value,
                    headers=record.headers,
                    partition=UNASSIGNED_PARTITION if record.partition is None else record.partition,
                    on_delivery=self.record_delivery,
                )
                break
            except BufferError as e:
                if len(self.producer) == 0:
                    msg = (
                        f"A record for topic {record.topic!r} is larger than the whole producer queue; "
                        f"raise 'kafka.queue.buffering.max.kbytes'"
                    )
                    raise ValueError(msg) from e
                self.producer.poll(DELIVERY_POLL_S)
                self.raise_delivery_failure()
        self.producer.poll(0)
        self.raise_delivery_failure()

    def flush(self) -> None:
        """Wait until every queued record is delivered."""
        while self.producer.flush(DELIVERY_POLL_S) > 0:
            self.raise_delivery_failure()
        self.raise_delivery_failure()

    def record_delivery(self, error: KafkaError | None, message: Message) -> None:
        """Keep the first failure; librdkafka calls this from ``poll`` and ``flush``."""
        if error is not None and self.delivery_failure is None:
            self.delivery_failure = f"Failed to deliver a record to topic {message.topic()!r}: {error.str()}"

    def raise_delivery_failure(self) -> None:
        if self.delivery_failure is not None:
            raise RuntimeError(self.delivery_failure)
