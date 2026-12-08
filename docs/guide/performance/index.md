---
title: Performance Tuning
rank: 12
---

# Performance Tuning

Sail is designed to provide high performance for data processing workloads. However, several factors can affect the performance of your Sail applications. In this guide, we discuss common performance tuning techniques and best practices to help you optimize your Sail applications.

::: info
Here, we refer to configuration options by their names, such as `execution.batch_size`, but you can typically set these options via environment variables, such as `SAIL_EXECUTION__BATCH_SIZE`.
Refer to the [Configuration Guide](../configuration/) for more information on how Sail configuration works in general.
:::

## Batch Size

`execution.batch_size` controls the number of rows processed in each batch during execution.
Increasing this value can improve performance by reducing the overhead of processing many small batches.
However, setting it too high may lead to potential out-of-memory errors.
Experiment with different batch sizes to find the optimal value for your workload.

## Task Regions and Slot Sharing

Sail divides execution into **stages**, with tasks processing the partitions of each stage.
A **task region** is a set of tasks across stages that are scheduled and retried together.
For example, stages connected by pipelined shuffle can form a task region.

A **task slot** is a logical representation of how tasks occupy worker resources.
Each worker has a fixed number of slots, controlled by `cluster.worker_task_slots`.
Slots track task assignments rather than isolate CPU or memory, so tasks on a worker share its resources.

Tasks from different stages in the same region can share a slot when they belong to the same **slot-sharing** group.
Tasks for different partitions of the same stage must use different slots.
For a pipelined shuffle region whose stages share a slot-sharing group, **the total number of slots required is therefore determined by the widest stage**, meaning the largest number of partitions in any of those stages, rather than the sum across stages.
The required slots must be available together to schedule the region.

## Parallelism and Task Slots

`execution.default_parallelism` determines the default number of partitions for physical operators.
The default value `0` uses the available CPU cores, which is a good default for local mode.
In cluster mode, physical planning happens on the driver, so this default uses the cores available to the driver and does not account for the size of the worker pool.
You should **set the parallelism explicitly for distributed execution**, and choose the number of task slots with the worker count in mind.

Too few slots can delay task scheduling or leave workers underutilized, while too many concurrent tasks can increase CPU and memory contention.
Fewer slots per worker may also require more workers for the same workload, increasing scheduling overhead.
If a task remains unassigned beyond `cluster.task_launch_timeout_secs` because sufficient slots are unavailable, it can fail with a "task scheduling timeout" error.

The **partition expansion factor** describes how the task count of the widest stage compares to the default parallelism.
For example, `UnionExec` concatenates the partitions of its inputs.
For a query whose widest stage contains a union of $k$ inputs with $p$ partitions each, the union produces $k \cdot p$ partitions, so the partition expansion factor is $k$ for the query.
A query without a union typically has a factor of $1$.

As a starting point, for default parallelism $p$, the number of workers $w$, and partition expansion factor $k$, provision at least $\lceil p \cdot k / w \rceil$ task slots per worker.
The appropriate number depends on the physical plan and slot sharing, so adjust it for your workload and available resources.

For example, the following settings use one partition per worker vCPU and keep a fixed number of workers.
Set `worker_count`, `worker_vcpu_count`, `factor`, and `max_idle_time_secs` for your deployment before applying these settings.

```bash
export SAIL_EXECUTION__DEFAULT_PARALLELISM="$((worker_count * worker_vcpu_count))"
export SAIL_CLUSTER__WORKER_INITIAL_COUNT="$worker_count"
export SAIL_CLUSTER__WORKER_MAX_COUNT="$worker_count"
export SAIL_CLUSTER__WORKER_TASK_SLOTS="$((worker_vcpu_count * factor))"
export SAIL_CLUSTER__WORKER_MAX_IDLE_TIME_SECS="$max_idle_time_secs"
```

With this choice of parallelism, **the estimate for task slots per worker depends on both the number of vCPUs per worker and the partition expansion factor**.
For a fixed number of workers, you can size the slots using the partition expansion factor of the widest query in your workload.
Partitions are distributed across workers, and each slot is a logical assignment that does not reserve a fixed share of CPU or memory.
Narrower stages can still distribute their partitions evenly across available workers.
Increasing the slot count alone therefore does not further restrict the worker resources available to each partition.

One partition per worker vCPU is a simple starting point, though you do not need to limit parallelism to the total worker vCPU count.
For large datasets, you can set `execution.default_parallelism` to match the partition count of the input data and size `cluster.worker_task_slots` to at least $\lceil p \cdot k / w \rceil$ for that parallelism.

Higher partition counts scale well with pipelined Arrow Flight shuffles (the default, where `cluster.shuffle_backend.type` is `flight`) because each reader fetches once per worker rather than once per producer task.
On each worker, Sail combines the output of all local producer tasks for a reader into a single stream.
Reads from the local worker stay in-process, while reads from each remote worker use one Arrow Flight (HTTP/2) stream.
For $p$ reader partitions across $w$ workers, a shuffle therefore requires up to $p \cdot w$ per-worker fetches and $p \cdot (w - 1)$ remote HTTP/2 streams, scaling linearly with $p$ rather than growing as $p^2$.
Ordered merge inputs are an exception and still open one stream per input partition.

For example, on an 8-worker cluster, tripling parallelism from 256 to 768 partitions increases per-worker fetches by 3x, from $256 \times 8 = 2{,}048$ to $768 \times 8 = 6{,}144$ (from 1,792 to 5,376 remote HTTP/2 streams).
By contrast, fetching once per producer task would multiply shuffle requests by 9x, from $256 \times 256 = 65{,}536$ to $768 \times 768 = 589{,}824$.

## Shuffle Write Buffer Size

`cluster.shuffle_write_buffer_size` sets the byte limit of the shuffle write buffer for each producer task, defaulting to `33554432` bytes (32 MiB).
For bounded, row-partitioning shuffles (such as hash repartitioning), each producer task buffers rows until the byte budget or row-count threshold is reached, then splits and writes them across output partitions.
The sizing advice below applies to this path; batch-level round-robin shuffles can pass through large input batches immediately, and unbounded inputs flush as batches arrive.

As parallelism $p$ increases, a fixed buffer is split across more output partitions, so each partition receives a smaller piece per write (about $\text{buffer size} / p$ for evenly distributed data).
To avoid shrinking writes into many small batches as you raise parallelism, scale `cluster.shuffle_write_buffer_size` roughly in proportion to the partition count.

For example, at 256 partitions, the 32 MiB default gives each output partition 128 KiB per write (32 MiB / 256).
Doubling `cluster.shuffle_write_buffer_size` to 64 MiB (`67108864` bytes) gives 256 KiB per partition per write.
At 768 partitions (3x as many partitions), keeping a 64 MiB buffer shrinks each partition's share to about 85 KiB per write (64 MiB / 768).
Raising the buffer 3x to 192 MiB (`201326592` bytes) keeps each partition at 256 KiB per write.

You can tune parallelism, task slots, and the shuffle write buffer together from a target per-partition write size.
Set `parallelism`, `worker_count`, `factor`, and `partition_write_bytes` for your deployment before applying these settings.

```bash
export SAIL_EXECUTION__DEFAULT_PARALLELISM="$parallelism"
export SAIL_CLUSTER__WORKER_TASK_SLOTS="$(( (parallelism * factor + worker_count - 1) / worker_count ))"
export SAIL_CLUSTER__SHUFFLE_WRITE_BUFFER_SIZE="$((parallelism * partition_write_bytes))"
```

For example, with `parallelism=768`, `worker_count=8`, `factor=1`, and `partition_write_bytes=262144` (256 KiB), these settings configure 768 partitions, 96 task slots per worker, and a 192 MiB (`201326592` bytes) shuffle write buffer.

Increasing `cluster.shuffle_write_buffer_size` involves two trade-offs:

- **Memory usage and backpressure:** Each active shuffle-writing task uses `cluster.shuffle_write_buffer_size` as a flush threshold, not a hard memory cap: whole input batches can exceed it, and building output batches can temporarily require additional memory.
  In pipelined Arrow Flight shuffles, this setting is also the amount of unread output each task can queue without waiting when worker stream memory reaches `cluster.task_stream_memory_limit` (which defaults to one third of available worker memory).
  Because multiple tasks run concurrently on each worker, raising this limit increases peak worker memory usage and can lead to out-of-memory errors.
- **Interaction with `execution.batch_size`:** A task also flushes when buffered rows approach `execution.batch_size` per output partition.
  Raising `cluster.shuffle_write_buffer_size` therefore only enlarges writes when the byte limit triggers flushes.

## Kubernetes Worker Resources

For Kubernetes deployments, use `kubernetes.worker_pod_template` to configure the resources available to each worker pod.
This option accepts a JSON string representing a Kubernetes `PodTemplateSpec`, which is merged into the generated worker pod spec.
Use it to set CPU and memory requests and limits and control node placement, so that workers receive the resources assumed by the parallelism settings.
See [Overriding the Default Pod Spec](../deployment/kubernetes.md#overriding-the-default-pod-spec) for more information.
