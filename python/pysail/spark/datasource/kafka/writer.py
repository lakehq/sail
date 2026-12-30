# SPDX-License-Identifier: Apache-2.0

"""Spark data source writer: validate the input schema and send each row as one Kafka record."""

from __future__ import annotations

from typing import TYPE_CHECKING

from pyspark.sql.datasource import DataSourceArrowWriter, WriterCommitMessage

from pysail.spark.datasource.kafka.client import open_producer
from pysail.spark.datasource.kafka.producer import RecordProducer
from pysail.spark.datasource.kafka.records import batch_records
from pysail.spark.datasource.kafka.schema import validate_write_schema

if TYPE_CHECKING:
    from collections.abc import Iterator

    import pyarrow as pa

    from pysail.spark.datasource.kafka.options import KafkaWriteOptions


class KafkaDataSourceWriter(DataSourceArrowWriter):
    """Validates the input schema on the driver and sends one input partition per task on the executors.

    Sent records cannot be retracted, so ``commit`` and ``abort`` have nothing to do.
    """

    options: KafkaWriteOptions

    def __init__(self, schema: pa.Schema, *, options: KafkaWriteOptions) -> None:
        validate_write_schema(schema, topic_option=options.topic)
        self.options = options

    def write(self, iterator: Iterator[pa.RecordBatch]) -> WriterCommitMessage:
        """Send every row and return once the brokers have acknowledged all of them."""
        with open_producer(self.options.client_config) as producer:
            record_producer = RecordProducer(producer)
            for batch in iterator:
                for record in batch_records(batch, topic_option=self.options.topic):
                    record_producer.send(record)
            record_producer.flush()
        return WriterCommitMessage()
