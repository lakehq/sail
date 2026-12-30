# SPDX-License-Identifier: Apache-2.0

"""The Kafka record that a write sends, and its conversion from Arrow rows."""

from __future__ import annotations

from itertools import repeat
from typing import TYPE_CHECKING, NamedTuple

if TYPE_CHECKING:
    from collections.abc import Iterable, Iterator

    import pyarrow as pa


class KafkaRecord(NamedTuple):
    """One record to send; without a partition, the configured partitioner chooses one."""

    topic: str
    key: str | bytes | None
    value: str | bytes | None
    headers: list[tuple[str, bytes | None]] | None
    partition: int | None


def batch_records(batch: pa.RecordBatch, *, topic_option: str | None) -> Iterator[KafkaRecord]:
    """Yield one validated record per row; ``topic_option`` replaces the topic column when set."""
    rows = zip(
        column_values(batch, "topic") if topic_option is None else repeat(topic_option, len(batch)),
        column_values(batch, "key"),
        column_values(batch, "value"),
        column_values(batch, "headers"),
        column_values(batch, "partition"),
        strict=True,
    )
    for topic, key, value, headers, partition in rows:
        yield KafkaRecord(check_topic(topic), key, value, convert_headers(headers), check_partition(partition))


def column_values(batch: pa.RecordBatch, column_name: str) -> Iterator:
    """Yield the Python values of a column, or nulls when the input does not have it."""
    names = batch.schema.names
    if column_name not in names:
        return repeat(None, len(batch))
    return (scalar.as_py() for scalar in batch.column(names.index(column_name)))


def check_topic(topic: str | None) -> str:
    if topic is None:
        msg = "The Kafka message data contains a null topic. Use the 'topic' option for setting a topic."
        raise ValueError(msg)
    return topic


def check_partition(partition: int | None) -> int | None:
    # librdkafka would read -1 as "let the partitioner choose"; the Java client rejects every negative id.
    if partition is not None and partition < 0:
        msg = f"Invalid partition: {partition}. Partition number should always be non-negative or null."
        raise ValueError(msg)
    return partition


def convert_headers(headers: Iterable[dict] | None) -> list[tuple[str, bytes | None]] | None:
    """Convert an Arrow headers value to the (key, value) pairs a producer takes."""
    if headers is None:
        return None
    pairs = []
    for header in headers:
        if header is None:
            msg = "Kafka headers must not contain null entries"
            raise ValueError(msg)
        key, value = header.values()
        if key is None:
            msg = "Kafka header keys must not be null"
            raise ValueError(msg)
        if "\0" in key:
            # confluent-kafka passes the key as a C string, which would silently end at the NUL character.
            msg = f"Kafka header key {key!r} must not contain a NUL character"
            raise ValueError(msg)
        pairs.append((key, value))
    return pairs
