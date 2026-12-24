---
title: Derived TPC-DS Benchmark
rank: 2
---

# Derived TPC-DS Benchmark

We ran a derived TPC-DS benchmark on a cluster to measure the distributed performance of Sail at terabyte scale.
The benchmark consists of 99 queries that cover a wide range of SQL operations, including multi-way joins, window functions, rollups, and common table expressions.

## Setup

- **Dataset Size:** Scale factors 1000 and 3000 (1 TB and 3 TB raw data)
- **Dataset Format:** Parquet on Amazon S3 (Snappy compression, 128 MB row groups)
- **Driver:** AWS EC2 `r8g.2xlarge` (8 vCPU, 64 GB RAM)
- **Workers:** Eight AWS EC2 `r8gn.8xlarge` instances (32 vCPU, 256 GB RAM, 100 Gbps network each)
- **Disk:** One gp3 root volume per node, with no instance storage or separate volume for temporary files (16 GB, 3000 IOPS, 125 MB/s throughput)
- **Network:** One availability zone, with ENA Express enabled and no placement group

The experiments were run using Sail 0.8.0 on Amazon EKS through the LakeSail Platform.
The data was generated using a modified [`tpchgen-rs`](https://github.com/clflushopt/tpchgen-rs) that writes partitioned data. The fact tables and the `customer` table are partitioned, and the other dimension tables have one partition each.

| Scale Factor | Parquet Data Size | Partition Count | File Count |
| ------------ | ----------------- | --------------- | ---------- |
| 1000         | 430.9 GB          | 256             | 2065       |
| 3000         | 1.3 TB            | 768             | 6161       |

The queries are from [SQLBench-DS](https://github.com/sql-benchmarks/sqlbench-ds). Queries q14, q23, q24, and q39 have two statements each, and the reported time for each query is the sum of its two statement times.
The queries ran sequentially from a PySpark client over Spark Connect, on an `r8g.2xlarge` instance in the same availability zone.
Each time is measured at the client from query submission until all results arrive, so it includes planning, execution, and result transfer.

::: info

- The `optimizer.enable_join_reorder` and `optimizer.enable_window_topn` configuration options are turned on (the default in Sail 0.8.0).
- Shuffle data is streamed between workers over Arrow Flight without being written to disk.
- Directory listings, Parquet metadata, and Parquet statistics are cached between queries. Table data is read from S3 for every query.
- The results are from the best of three complete runs at each scale. Only query time was measured, with no memory, disk, or network metrics.

:::

::: details Sail Configuration

These configuration options were explicitly set for the runs, and the shuffle backend is the default `flight`. See the [configuration reference](/reference/configuration/) for details.

| Setting                                                     | 1 TB     | 3 TB      | Default  |
| ----------------------------------------------------------- | -------- | --------- | -------- |
| `cluster.shuffle_backend.flight.compression`                | `lz4`    | `lz4`     | `zstd`   |
| `cluster.shuffle_backend.flight.connection_count`           | 4        | 4         | 1        |
| `cluster.shuffle_backend.flight.initial_stream_window_size` | 8388608  | 8388608   | 0        |
| `cluster.shuffle_write_buffer_size`                         | 67108864 | 201326592 | 33554432 |
| `cluster.task_stream_creation_timeout_secs`                 | 300      | 300       | 60       |
| `cluster.worker_max_idle_time_secs`                         | 7200     | 7200      | 60       |
| `cluster.worker_task_slots`                                 | 96       | 288       | 8        |
| `execution.batch_size`                                      | 65536    | 65536     | 8192     |
| `execution.default_parallelism`                             | 256      | 768       | 0        |
| `execution.file_listing_cache.max_entries`                  | 0        | 0         | 10000    |
| `execution.file_listing_cache.ttl`                          | 7200     | 7200      | 1800     |
| `execution.file_listing_cache.type`                         | `global` | `global`  | `none`   |
| `optimizer.enable_join_reorder`                             | `true`   | `true`    | `true`   |
| `optimizer.enable_window_topn`                              | `true`   | `true`    | `true`   |
| `parquet.file_metadata_cache.size_limit`                    | 0        | 0         | 0        |
| `parquet.file_metadata_cache.ttl`                           | 7200     | 7200      | 1800     |
| `parquet.file_metadata_cache.type`                          | `global` | `global`  | `global` |
| `parquet.file_statistics_cache.max_entries`                 | 0        | 0         | 10000    |
| `parquet.file_statistics_cache.ttl`                         | 7200     | 7200      | 1800     |
| `parquet.file_statistics_cache.type`                        | `global` | `global`  | `global` |
| `spark.session_timeout_secs`                                | 7200     | 7200      | 900      |

A value of 0 means the transport default for the stream window size, the number of CPU cores for the parallelism, and no limit for `max_entries` and `size_limit`.

:::

## Key Findings

| Metric                   | 1 TB                | 3 TB                |
| ------------------------ | ------------------- | ------------------- |
| Total Query Time         | 301.62 seconds      | 806.40 seconds      |
| Median Query Time        | 2.29 seconds        | 5.06 seconds        |
| Queries Under 10 Seconds | 97 of 99            | 77 of 99            |
| Longest Query            | 16.20 seconds (q23) | 54.54 seconds (q23) |

From the results, we can see that the total query time grows 2.7x when the data grows 3x. At 1 TB, 86 of the 99 queries finish in under 5 seconds, and 97 finish in under 10 seconds. At 3 TB, q23, q64, and q14 together take 128 seconds, about 16% of the total.

## Query Time

The following figure shows the query time for individual queries at 1 TB.

<SvgDiagram :svg="data['tpcds-query-time.vega.json']['1tb']" />

The following figure shows the query time for individual queries at 3 TB.

<SvgDiagram :svg="data['tpcds-query-time.vega.json']['3tb']" />

<script setup lang="ts">
import SvgDiagram from "@theme/components/SvgDiagram.vue";
import { data } from "./tpcds.data.ts";
</script>
