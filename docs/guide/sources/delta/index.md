---
title: Delta Lake
rank: 1
---

# Delta Lake

Sail reads and writes [Delta Lake](https://delta.io/) tables through the `delta` format, using either the Spark DataFrame API or Spark SQL. You can read the current snapshot, evolve schemas and columns, query earlier versions, inspect hidden `_metadata` fields, and change rows with `DELETE`, `UPDATE`, or `MERGE INTO`. Sail also supports liquid clustering (`CLUSTER BY`), row tracking, batch Change Data Feed reads, idempotent writes, shallow clones, `CONVERT TO DELTA`, `OPTIMIZE` (compaction, `ZORDER BY`, and `FULL`), `REORG TABLE ... APPLY (PURGE)`, `RESTORE TABLE`, `VACUUM` (`FULL` and `LITE`), and `GENERATE symlink_format_manifest`. The [supported features](./features) page covers protocol requirements, catalog-specific DDL, and operation limits.

## Topics

<PageList :data="data" :prefix="['guide', 'sources', 'delta']" />

<script setup>
import PageList from "@theme/components/PageList.vue";
import { data } from "./index.data.ts";
</script>
