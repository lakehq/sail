---
title: Iceberg
rank: 2
---

# Iceberg

Sail reads and writes [Apache Iceberg](https://iceberg.apache.org/) tables through the `iceberg` format, using either the Spark DataFrame API or Spark SQL. It supports Parquet tables in format versions 1, 2, and 3, including snapshot reads, schema and column evolution, `MERGE WITH SCHEMA EVOLUTION`, time travel, hidden metadata columns (`_file`, `_pos`, `_spec_id`), incremental append scans, changelog views, and DML statements. New tables use version 2 by default. Sail also supports partition and write-order evolution, branch writes and staged publication, 16 metadata tables (with time travel on snapshot-scoped tables), Puffin table and partition statistics, file import, table path relocation, compaction, and snapshot expiration. See [supported features](./features) for details by version and operation.

## Topics

<PageList :data="data" :prefix="['guide', 'sources', 'iceberg']" />

<script setup>
import PageList from "@theme/components/PageList.vue";
import { data } from "./index.data.ts";
</script>
