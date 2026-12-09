---
title: Benchmark Results
rank: 5
---

# Benchmark Results

We publish results for two derived TPC benchmarks, which are not official TPC results.

- [Derived TPC-H Benchmark](./tpch) compares Sail and Apache Spark on a single machine, with 22 queries over 100 GB of data. Sail completes the workload 10x faster than Spark, with lower peak memory usage and zero disk writes.
- [Derived TPC-DS Benchmark](./tpcds) measures distributed Sail on a cluster of eight workers, with 99 queries over 1 TB and 3 TB of data. In the best of three runs at each scale, Sail completes the workload in 301.62 seconds at 1 TB and 806.40 seconds at 3 TB.
