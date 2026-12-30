---
title: Kafka
rank: 6
---

# Kafka Data Source

Sail provides a Kafka batch connector exposed under the `kafka` format name for API parity with vanilla
PySpark. The implementation is based on the Python `confluent-kafka` library, which wraps `librdkafka`.
No JVM or Kafka client JAR is involved.

Every read resolves to a bounded `[start, end)` offset range per partition, and every write sends one Kafka
record per row. The schema and batch options follow the Kafka conventions in Spark. The `kafka.*` properties
configure `librdkafka`.

<!--@include: ../../_common/spark-session.md-->

## Installation

Install `pysail` with the `kafka` extra:

```bash
pip install pysail[kafka]
```

PySpark 4.0+ is required. Install compatible versions of `pysail[kafka]` and PySpark in the client,
coordinator, and worker Python environments, and ensure coordinators and workers have broker connectivity
plus any referenced TLS/SASL files.

## Quick Start

Register the data source once per Spark session.

```python
from pysail.spark.datasource.kafka import KafkaDataSource

spark.dataSource.register(KafkaDataSource)
```

Then read from a Kafka topic using the standard PySpark API.

```python
df = (
    spark.read.format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "orders")
    .option("startingOffsets", "earliest")
    .option("endingOffsets", "latest")
    .load()
)
```

Or write a DataFrame to a Kafka topic. See [Writing](#writing) for the columns and options.

```python
(
    spark.range(10)
    .selectExpr("CAST(id AS STRING) AS key", "to_json(struct(*)) AS value")
    .write.format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("topic", "orders")
    .mode("append")
    .save()
)
```

## Schema

Every read returns the fixed Kafka schema used by Spark. All columns are nullable.

| Column          | Type                       | Description                                         |
| --------------- | -------------------------- | --------------------------------------------------- |
| `key`           | `binary`                   | Message key, or `null` if absent.                   |
| `value`         | `binary`                   | Message value, or `null` for a tombstone.           |
| `topic`         | `string`                   | Source topic.                                       |
| `partition`     | `int`                      | Source partition.                                   |
| `offset`        | `bigint`                   | Message offset within the partition.                |
| `timestamp`     | `timestamp` (microsecond)  | Message timestamp (see `timestampType`).            |
| `timestampType` | `int`                      | `-1` = none, `0` = CreateTime, `1` = LogAppendTime. |
| `headers`       | `array<struct<key,value>>` | Present only when `includeHeaders=true`.            |

Cast `key` and `value` to `string` (or decode with `from_json`, `from_avro`, etc.) at the query level.
Headers preserve order, duplicate keys, and null values. Absent or empty headers produce `null`.
When a broker reports no timestamp type, `timestampType` is `-1` and `timestamp` is `-1` ms
(`1969-12-31 23:59:59.999`), matching Spark.

## Options

Options are case-insensitive and follow the
[PySpark Kafka documentation](https://spark.apache.org/docs/latest/structured-streaming-kafka-integration.html).
Unknown options outside `kafka.*` are ignored, including streaming-only options such as
`maxOffsetsPerTrigger`. They do not enable streaming or limit batch reads.

| Name                                 | Required   | Default    | Description                                                                                  |
| ------------------------------------ | ---------- | ---------- | -------------------------------------------------------------------------------------------- |
| `kafka.bootstrap.servers`            | Yes        |            | Comma-separated broker list.                                                                 |
| `assign`                             | One of the |            | JSON of `{"topic": [partition, ...]}`.                                                       |
| `subscribe`                          | three      |            | Comma-separated topic names.                                                                 |
| `subscribePattern`                   |            |            | Regular expression searched within topic names (unanchored, matching Spark).                 |
| `startingOffsets`                    | No         | `earliest` | `earliest`, or per-partition JSON.                                                           |
| `endingOffsets`                      | No         | `latest`   | `latest`, or per-partition JSON.                                                             |
| `startingTimestamp`                  | No         |            | Global start time in milliseconds since epoch.                                               |
| `endingTimestamp`                    | No         |            | Global end time in milliseconds since epoch.                                                 |
| `startingOffsetsByTimestamp`         | No         |            | Per-partition JSON of start timestamps in milliseconds since epoch.                          |
| `endingOffsetsByTimestamp`           | No         |            | Per-partition JSON of end timestamps in milliseconds since epoch.                            |
| `startingOffsetsByTimestampStrategy` | No         | `error`    | `error` or `latest`: behavior when no offset matches a starting timestamp.                   |
| `failOnDataLoss`                     | No         | `true`     | Whether to fail when planned records are no longer in the log.                               |
| `includeHeaders`                     | No         | `false`    | Whether to include the `headers` column.                                                     |
| `minPartitions`                      | No         |            | Approximate target number of input partitions (positive 32-bit integer).                     |
| `maxRecordsPerPartition`             | No         |            | Offset-span splitting hint per partition (positive 64-bit integer).                          |
| `kafkaConsumer.pollTimeoutMs`        | No         | `120000`   | Per-poll timeout in ms (1–2,147,483,647). Takes precedence over the alias `pollTimeoutMs`.   |
| `maxBatchRows`                       | No         | `10000`    | Maximum rows per Arrow `RecordBatch`. Sail-specific.                                         |
| `maxBatchBytes`                      | No         | `8388608`  | Estimated Arrow payload bytes per batch (positive 32-bit integer). Sail-specific.            |
| `adminTimeoutMs`                     | No         | `10000`    | Per-call timeout in ms (1–3,600,000) for planning and task watermark lookups. Sail-specific. |
| `kafka.*`                            | No         |            | Additional `librdkafka` property, forwarded with the `kafka.` prefix stripped.               |

::: info
Exactly one of `assign`, `subscribe`, and `subscribePattern` is required.

When multiple range options are set for the same endpoint, Sail uses the same precedence as Spark.
A global timestamp takes precedence over per-partition timestamps, which take precedence over offsets.
Sail parses only the highest-priority value. Partition map keys must fit in signed 32-bit integers.
Global timestamp strings must represent signed 64-bit integers.
Sail follows the same rules as Spark when converting JSON values to numbers. It treats `null` as zero,
truncates fractions toward zero, clamps floating-point overflow to the integer bounds, and wraps integer
overflow to 32 bits for `assign` or 64 bits for offsets and timestamps. Strings and booleans are not
accepted as JSON numbers.
Sail rejects options set to blank values. Boolean options accept only `true` or `false`, regardless of case.
Timeouts must be positive whole numbers of milliseconds.
:::

::: warning
The consumer properties owned by this source are rejected rather than overridden:
`kafka.auto.offset.reset` (use `startingOffsets`/`endingOffsets`), `kafka.enable.auto.commit`, and
`kafka.enable.partition.eof`.
:::

::: info
**Consumer group id.** This source defaults to `sail-kafka-reader` rather than a generated per-query id.
Consumers use explicit `assign()` without group membership or offset commits, so concurrent queries do not
coordinate partition ownership or modify committed offsets. Override with `kafka.group.id` if your broker
ACLs require a specific id.
:::

## Examples

### Per-Partition Offset Ranges

Use JSON to specify explicit start and exclusive end offsets per partition:

```python
import json

df = (
    spark.read.format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "orders")
    .option("startingOffsets", json.dumps({"orders": {"0": 100, "1": 200}}))
    .option("endingOffsets", json.dumps({"orders": {"0": 500, "1": 600}}))
    .load()
)
```

Sentinels `-2` (`earliest`) and `-1` (`latest`) are accepted in JSON at their valid endpoints only:
`-2`/`earliest` in `startingOffsets` and `-1`/`latest` in `endingOffsets`. The reverse is rejected,
matching Spark.

### Timestamp-Based Reads

`startingTimestamp` and `endingTimestamp` resolve to concrete offsets via broker timestamp lookups. When a
partition has no message with `ts >= T`, ending timestamps fall back to `latest`, while starting timestamps
follow `startingOffsetsByTimestampStrategy` (default `error`, or `latest` to bound at the log end).

```python
df = (
    spark.read.format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "orders")
    .option("startingTimestamp", "1700000000000")
    .load()
)
```

::: info
Timestamp lookups search the stored timestamps for the topic. With the default `CreateTime`, those
timestamps come from producer clocks. With `LogAppendTime`, they reflect broker ingestion times.
:::

### Passing librdkafka Options

Options prefixed with `kafka.` are forwarded to `librdkafka` with the prefix stripped. Configure SASL
and TLS with `librdkafka` properties. Sail forwards JVM-only settings such as `kafka.sasl.jaas.config`
without translating them.

Connection options (including credentials) are serialized to coordinators and workers — use trusted
execution environments, protect the Spark Connect transport, and avoid sharing client debug logs.

```python
df = (
    spark.read.format("kafka")
    .option("kafka.bootstrap.servers", "broker.example.com:9093")
    .option("kafka.security.protocol", "SASL_SSL")
    .option("kafka.sasl.mechanisms", "PLAIN")
    .option("kafka.sasl.username", "alice")
    .option("kafka.sasl.password", "secret")
    .option("subscribe", "orders")
    .load()
)
```

### Selecting Topics

- `subscribe` accepts a comma-separated topic list.
- `subscribePattern` searches each topic name for a match to a Python regular expression, as in Spark.
  Use anchors such as `^orders$` to match the entire name.
- `assign` takes a JSON map of explicit partitions. Empty maps, empty lists, and nonexistent partition
  IDs contribute no input partitions. A nonexistent topic raises an error.
- Broker-flagged internal topics (such as `__consumer_offsets` and `__transaction_state`) are excluded from
  all three strategies. Sail reads user topics with leading underscores, such as `__audit`, normally.

```python
df = (
    spark.read.format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("assign", json.dumps({"orders": [0, 2]}))
    .load()
)
```

### Controlling Parallelism

By default, each Kafka partition becomes one input partition. `minPartitions` requests an approximate
partition target, and `maxRecordsPerPartition` splits large offset spans (neither is a memory limit, and
compacted/transactional logs may contain fewer visible records than offsets).

As in Spark, Sail uses unresolved endpoint values to decide whether to split ranges. The
`earliest`–`latest` range uses `(-2, -1)`, which has size 1, so `maxRecordsPerPartition` alone does
not split it. Use explicit offsets or `minPartitions` when splitting is needed. Outer endpoints remain
late-bound, so log growth or retention can affect outer chunks. Use explicit numeric endpoints for
reproducible splits.
As in Spark, split planning drops ranges whose resolved end is at or before their start. An inverted
range still raises an error if you specify it explicitly or if a task resolves it without splitting.

```python
df = (
    spark.read.format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "orders")
    .option("minPartitions", "16")
    .load()
)
```

## Runtime Behavior

### Offset Resolution

`earliest` and `latest` (including JSON `-2`/`-1`) bind when each task starts reading, matching Spark.
They reflect retention and log growth since planning. Explicit offsets and timestamp lookups fix the
bounds during planning. Split ranges retain the sentinel behavior at their outer endpoints.

::: warning
Because `latest` binds per task, a retry can observe a longer log than the original attempt observed. Use
explicit `endingOffsets` for a stable upper bound across retries.
:::

### Data Loss

`failOnDataLoss` defaults to `true`, matching Spark:

- **Unavailable start offset.** With `failOnDataLoss=true`, the read fails. With `false`, it resumes at
  the earliest available offset in the planned range or returns nothing if there is no overlap.
- **Mid-range gaps.** With `failOnDataLoss=true`, the read fails when the log now starts above the requested offset.
  Unreadable offsets within the available range (compacted records, control markers, aborted transactional
  records under `read_committed`) are skipped, matching Spark.
- **Truncated end.** If a read reaches the end of the log before the planned end offset, it fails with
  `failOnDataLoss=true` or returns the remaining records with `false`.

With `failOnDataLoss=false`, out-of-range recovery or truncated EOF logs one partial-read warning per task.

### Resource Limits and Cancellation

- **Batch flushing:** batches flush on the first of `maxBatchRows` or `maxBatchBytes`. Oversized messages
  are emitted intact as singleton batches, never truncated.
- **Memory & prefetch:** `maxBatchBytes` estimates Arrow payload bytes, not total process RSS. Tune client
  prefetch with `kafka.queued.max.messages.kbytes` and related `librdkafka` settings. Higher partition counts
  increase concurrent consumers and memory use.
- **Cleanup & cancellation:** consumers close on normal completion, read errors, or explicit generator
  closure. Because early exits such as cancellation or `LIMIT` may not finalize the iterator immediately, a
  task can keep polling until it yields a batch or hits `kafkaConsumer.pollTimeoutMs`. Metadata lookups
  (`adminTimeoutMs`) and `Consumer.close()` are not interruptible by the reader.

### Compatibility & Transactional Topics

- On PySpark 4.0 and later, reads follow the behavior of the batch Kafka source in Spark 4.1. Filtering remains above the scan.
- `kafkaConsumer.pollTimeoutMs` defaults to a fixed `120000` ms and does not inherit `spark.network.timeout`.
- `isolation.level` defaults to `read_uncommitted`, as in Spark. The default in `librdkafka` is
  `read_committed`. Pass `kafka.isolation.level=read_committed` to read committed records only.
  Timestamp and split lookups during planning honor the same setting. As in Spark, planning accepts the value
  in any letter case, but a task that creates a consumer fails unless it is spelled exactly `read_committed`
  or `read_uncommitted`. A task whose range is already bound and empty creates no consumer.

## Writing

`df.write.format("kafka")` sends each row as one record and follows the batch Kafka sink in Spark 4.1.

### Columns

| Column      | Type                                     | Required                   | Description                                                            |
| ----------- | ---------------------------------------- | -------------------------- | ---------------------------------------------------------------------- |
| `value`     | `string` or `binary`                     | Yes                        | Message value. `null` writes a tombstone.                              |
| `key`       | `string` or `binary`                     | No                         | Message key.                                                           |
| `topic`     | `string`                                 | Without the `topic` option | Destination topic. A `null` topic fails the write.                     |
| `partition` | `int`                                    | No                         | Destination partition. `null` leaves the choice to the partitioner.    |
| `headers`   | `array<struct<key:string,value:binary>>` | No                         | Message headers. Header keys must not be `null`; header values may be. |

A header key that contains a NUL character fails the write, because the Kafka client cannot send it unchanged.

Column names are case-sensitive, and other columns are ignored. Sail checks the column names and types before it
sends any record.

### Write Options

| Name                      | Required                   | Description                                                                       |
| ------------------------- | -------------------------- | --------------------------------------------------------------------------------- |
| `kafka.bootstrap.servers` | Yes                        | Comma-separated broker list.                                                      |
| `topic`                   | Without the `topic` column | Destination topic for every row. Takes precedence over the `topic` column.        |
| `kafka.*`                 | No                         | Additional `librdkafka` producer property, forwarded without the `kafka.` prefix. |

`kafka.key.serializer` and `kafka.value.serializer` are rejected, as in Spark.

Four properties also have a `librdkafka` name: `acks` (`request.required.acks`), `retries` (`message.send.max.retries`),
`max.in.flight.requests.per.connection` (`max.in.flight`), and `delivery.timeout.ms` (`message.timeout.ms`). If you set
both names, Sail uses the first one. Names with a `topic.` prefix, such as `topic.acks`, count as `librdkafka` names too.

Some defaults differ between `librdkafka` and the Java client that Spark uses:

- **Partitioner.** Sail defaults `kafka.partitioner` to `murmur2_random`, so a key goes to the same partition
  as with Spark. A custom `kafka.partitioner.class` is not supported.
- **Idempotence.** Sail defaults `kafka.enable.idempotence` to `true`. As in the Java client, the default becomes
  `false` when `kafka.acks` is not `all`, `kafka.retries` is `0`, or
  `kafka.max.in.flight.requests.per.connection` is above `5`.
- **Delivery timeout.** `kafka.delivery.timeout.ms` keeps the `librdkafka` default of 5 minutes, compared with
  2 minutes in the Java client. It limits how long a write waits for an unreachable broker, so `0` is rejected.
- **Memory.** Each task buffers up to 100,000 records or 1 GiB before it waits for the brokers. Lower
  `kafka.queue.buffering.max.kbytes` to use less memory.

### Save Modes

Use `append` or `error` (the default). Both add records to the topic, whether or not it already has some.
`overwrite` and `ignore` are rejected, as in Spark.

### Delivery Guarantees

With the default `kafka.acks`, a write succeeds only after the brokers have acknowledged every record. Writes are **at-least-once**:

- A write is not atomic. If it fails, the records that were already sent stay in the topic. Records that are still
  buffered are dropped.
- In cluster mode, Sail retries a failed write, up to `cluster.task_max_attempts` attempts (3 by default). Each
  attempt sends the records again, so a topic can contain duplicates even when the write fails in the end.
- Idempotence only prevents duplicates caused by network retries within one attempt.

Include a unique id in the key, value, or headers if consumers need to remove duplicates.

## Limitations

- **Batch only.** Every read resolves to a bounded offset range, and `df.writeStream` is not supported.
- **No filter pushdown.** Sail applies predicates above the scan. To restrict ranges, use
  `startingOffsets`, `endingOffsets`, or the timestamp options.
