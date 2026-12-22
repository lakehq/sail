---
title: Supported Features
rank: 2
---

# Supported Features

The tables below describe which Iceberg features Sail supports.
:white_check_mark: indicates support, :warning: identifies the supported cases in the notes, and :construction: means not supported.

## Format Versions

Sail creates **version 2** Iceberg tables by default. Set the `format-version` table property when creating a table to use another supported version, or change it later to upgrade a table.

| Feature                           | Supported          | Notes                                                                                   |
| --------------------------------- | ------------------ | --------------------------------------------------------------------------------------- |
| Format versions 1, 2, and 3       | :white_check_mark: | Reads and writes table metadata. Version-specific features are listed below.            |
| Format-version upgrades           | :white_check_mark: | Through the `format-version` table property.                                            |
| Format-version downgrades         | :construction:     | Iceberg permits format-version upgrades only.                                           |
| Parquet data and delete files     | :white_check_mark: | Delete-file support is listed by version below.                                         |
| Puffin deletion-vector files      | :white_check_mark: | Version 3 merge-on-read operations.                                                     |
| Avro manifests and manifest lists | :white_check_mark: | —                                                                                       |
| Imported Avro data files          | :warning:          | Reads imported files without associated deletes. New data files are written as Parquet. |
| ORC data files                    | :construction:     | —                                                                                       |

## Core Table Operations

| Feature                                            | Supported          | Notes                                                                                                                                                                                                                                                                                                                                 |
| -------------------------------------------------- | ------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Table creation, CTAS, and replacement              | :white_check_mark: | Atomic replacement with or without `AS SELECT` for path tables, Memory, HMS, Glue, and compatible Iceberg REST endpoints, including OneLake in Iceberg mode. See [Table DDL](#table-ddl).                                                                                                                                             |
| Current snapshot reads, append, and full overwrite | :white_check_mark: | Both partitioned and non-partitioned tables.                                                                                                                                                                                                                                                                                          |
| Incremental append scans                           | :white_check_mark: | Read appends after a starting snapshot through an optional ending snapshot. See [Incremental append scans](./examples#incremental-append-scans).                                                                                                                                                                                      |
| Metadata-as-data reads                             | :white_check_mark: | Optional manifest scanning during query execution instead of loading the file list on the driver.                                                                                                                                                                                                                                     |
| Predicate pushdown and file pruning                | :white_check_mark: | Uses partition transforms and available file metrics (including `!=`, `IS NULL`, `IS NOT NULL`, prefix and complex `LIKE`, and widened casts), preserving residual filters when pruning is partial. MERGE can also prune target files using source keys.                                                                              |
| Metadata aggregate optimization                    | :white_check_mark: | Eligible `COUNT`, `MIN`, and `MAX` queries use exact metadata. Incomplete metrics or applicable deletes can require scanning data.                                                                                                                                                                                                    |
| Schema evolution on write                          | :white_check_mark: | `mergeSchema` adds fields and applies supported promotions. `overwriteSchema` replaces the schema during full overwrite. The two options cannot be combined.                                                                                                                                                                          |
| Predicate overwrite                                | :warning:          | `DataFrameWriterV2.overwrite(condition)` across identity and transformed partitions, evolved partition specs, and data columns when partition values or file metrics prove whole-file replacement. Partial-file matches fail without modifying the table. Handles active position deletes, equality deletes, and v3 deletion vectors. |
| Dynamic partition overwrite                        | :warning:          | `overwritePartitions()` or `overwrite-mode = dynamic` on existing tables with compatible live partition specs. Replaces partitions present in the input and scopes active delete files accordingly. Empty input is a no-op.                                                                                                           |
| Snapshot properties                                | :white_check_mark: | `snapshot-property.<key>` options and `spark.sql.iceberg.snapshot-property.<key>` session settings add the lowercased `<key>` to the snapshot summary. Options win. Session settings stay until unset.                                                                                                                                |
| Time travel                                        | :white_check_mark: | Snapshot ID, timestamp, or an existing branch/tag reference. Requires the referenced metadata and data files.                                                                                                                                                                                                                         |
| Branch/tag lifecycle DDL                           | :white_check_mark: | Create, replace, drop, and retention metadata.                                                                                                                                                                                                                                                                                        |
| Branch-targeted data writes                        | :white_check_mark: | Use `table.branch_<name>` for inserts, overwrites, and row-level DML. Tag selectors are read-only.                                                                                                                                                                                                                                    |
| Table property DDL                                 | :white_check_mark: | `SET/UNSET TBLPROPERTIES` and format upgrades through Memory, HMS, Glue, and Iceberg REST. See [Table DDL](#table-ddl) for catalog requirements.                                                                                                                                                                                      |
| Column type promotion and default DDL              | :white_check_mark: | Supported column changes include nested type promotions and `SET/DROP DEFAULT`. Defaults require format version 3 and typed literals. See [Table DDL](#table-ddl).                                                                                                                                                                    |
| Commit conflict handling                           | :warning:          | Concurrent dynamic and predicate overwrites can retry when the affected partitions are disjoint. Conflicting changes require replanning.                                                                                                                                                                                              |

For predicate overwrite, use literals that allow a lossless column conversion. For example, use `price < 1.1D` for a `FLOAT` or `DOUBLE` column. A decimal literal such as `1.1` can cause a cast to `DECIMAL` that loses precision. Sail also rejects casts from `BIGINT` to `DOUBLE` and decimal casts that reduce the number of available integer digits.

A comparison can still use a literal outside the column’s range. For example, `id IN (1, 1.5, 2)` on an `INT` column matches only 1 and 2. Both this condition and its negation leave rows with a null `id` untouched.

## Table DDL

DDL support varies by catalog provider. See the [Iceberg DDL support matrix](../../catalog/index.md#iceberg) for supported operations and limitations.

## DML Operations

Copy-on-write rewrites affected data files, while merge-on-read records deletes separately. Sail uses copy-on-write by default for `DELETE`, `UPDATE`, and `MERGE INTO`. The `write.delete.mode`, `write.update.mode`, and `write.merge.mode` table properties let you choose a mode for each operation. For merge-on-read, version 2 `UPDATE` and `MERGE` use Parquet position-delete files, while version 3 DML uses Puffin deletion vectors.

| Operation                                       | Copy-on-write (v1–v3) | Merge-on-read (v2) | Merge-on-read (v3) | Notes                                                                                                                                                                                  |
| ----------------------------------------------- | --------------------- | ------------------ | ------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `DELETE`                                        | :white_check_mark:    | :warning:          | :white_check_mark: | V2 uses equality-delete files on unpartitioned tables, with all columns as equality keys. Nested, floating-point, `unknown`, and `variant` fields are unsupported in that writer path. |
| `UPDATE`                                        | :white_check_mark:    | :white_check_mark: | :white_check_mark: | Writes replacement rows and records deleted positions. V3 supports updates that move rows between partitions.                                                                          |
| `MERGE INTO` with inserts, updates, and deletes | :white_check_mark:    | :white_check_mark: | :white_check_mark: | Matched, insert, and `WHEN NOT MATCHED BY SOURCE` clauses. Multiple source matches cannot update one target row.                                                                       |
| `MERGE WITH SCHEMA EVOLUTION`                   | :construction:        | :construction:     | :construction:     | —                                                                                                                                                                                      |

When metadata shows that a delete removes every row in a file, Sail removes the file reference directly, including for partitioned tables. Version 3 merge-on-read works with partitioned and non-partitioned tables. Merge-on-read `UPDATE` and `MERGE` (versions 2 and 3) append replacement data for updated rows.

| Additional operation | Supported          | Notes                                                                       |
| -------------------- | ------------------ | --------------------------------------------------------------------------- |
| `TRUNCATE TABLE`     | :white_check_mark: | Removes current file references and retains historical snapshots and files. |

## Metadata, Schema, and Layout

Across the supported format versions, Sail reads and writes table metadata, tracks fields by ID, and uses available partition and file metrics when planning queries. The table below lists the details and limits.

| Feature                                                  | Supported          | Notes                                                                                                                                                                                                                                                                                                                                                        |
| -------------------------------------------------------- | ------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Table metadata, snapshots, manifest lists, and manifests | :white_check_mark: | Reads and writes the supported version-specific fields.                                                                                                                                                                                                                                                                                                      |
| UUID columns                                             | :white_check_mark: | Iceberg preserves the UUID type in storage. Spark Connect returns the 16-byte value as binary.                                                                                                                                                                                                                                                               |
| Identifier fields                                        | :white_check_mark: | Sail does not enforce uniqueness. To let the planner treat top-level identifier fields as a primary key on live reads, set the `identifier-fields.rely` table property or `spark.sql.iceberg.identifier-fields-rely` session setting to `true`. Time travel and incremental scans skip this inference.                                                       |
| Field IDs and schema history                             | :white_check_mark: | Resolves evolved columns by ID, including nested fields.                                                                                                                                                                                                                                                                                                     |
| Partition transforms                                     | :white_check_mark: | Identity, bucket, truncate, year, month, day, and hour. Existing void transforms are handled.                                                                                                                                                                                                                                                                |
| Partition evolution                                      | :white_check_mark: | Reads existing specs and writes using the current spec. Supports `ADD`, `DROP`, and `REPLACE PARTITION FIELD`. Older files retain their original specs.                                                                                                                                                                                                      |
| Single-source sort orders                                | :white_check_mark: | Supports `WRITE ORDERED BY`, `WRITE LOCALLY ORDERED BY`, `WRITE UNORDERED`, and `WRITE DISTRIBUTED BY PARTITION`. Transforms use a single source column.                                                                                                                                                                                                     |
| Column metrics                                           | :white_check_mark: | Uses file counts, null counts, bounds, and other available metrics for planning.                                                                                                                                                                                                                                                                             |
| NaN value counts                                         | :white_check_mark: | Records `nan_value_counts` for float and double fields and uses existing counts for pruning and metadata aggregates.                                                                                                                                                                                                                                         |
| Name mapping                                             | :white_check_mark: | Reads imported files without field IDs using an existing `schema.name-mapping.default`.                                                                                                                                                                                                                                                                      |
| Table and partition statistics                           | :white_check_mark: | `compute_table_stats` writes distinct-count sketches for primitive columns, and `compute_partition_stats` writes partition statistics (reusing ancestor snapshots when available). Query planning uses matching Puffin distinct counts and partition statistics by snapshot and field ID, falling back along the `parent_snapshot_id` chain within configurable Sail application settings (`execution.iceberg_statistics.puffin_ndv_max_row_drift`, default `0.1`; `execution.iceberg_statistics.puffin_ndv_fallback_operations`, default `["append", "replace", "delete"]`), scaling NDV under merge-on-read deletes, and using inherited sketches only when the snapshot history verifies the replacement chain. If an intermediate snapshot expires, run `compute_table_stats` to refresh the estimates. `rewrite_data_files` passes through compressed Puffin blobs atomically during pure compaction and can refresh sketches when digesting merge-on-read deletes (`execution.iceberg_statistics.rewrite_data_files_mode`: `auto`, `inherit`, `refresh`, or `none`). |
| Snapshot/reference history                               | :white_check_mark: | Preserves history and reads existing refs.                                                                                                                                                                                                                                                                                                                   |

### Metadata Retention

Sail keeps at least one previous metadata file in the log. Set `write.metadata.previous-versions-max` to change the limit and `write.metadata.delete-after-commit.enabled` to `true` to delete files when they leave the log. Cleanup is best effort and waits for catalog publication when required.

For path tables, Sail uses temporary `metadata/.pending-hint-<uuid>` files to coordinate creation of `version-hint.text` among Sail writers. This requires consistent directory listings. Avoid concurrent writes from clients that do not participate in this coordination when cleanup is enabled.

A crash or an unconfirmed write can leave a marker behind. New commits can still succeed, but Sail may skip hint updates and retain extra metadata files. Before removing a marker, stop all writers and confirm that no outstanding storage request can still complete. Verify the latest metadata version and remove a stale hint so Hadoop readers can rediscover the latest file by listing the directory. Then remove the abandoned marker and resume writes.

### Metadata Tables

Query with SQL or `spark.table()`, for example `SELECT * FROM users.snapshots`.

| Metadata table         | Supported          |
| ---------------------- | ------------------ |
| `files`                | :white_check_mark: |
| `history`              | :white_check_mark: |
| `metadata_log_entries` | :white_check_mark: |
| `snapshots`            | :white_check_mark: |
| `refs`                 | :white_check_mark: |
| `manifests`            | :white_check_mark: |

## Version 2: Delete Files

| Feature                              | Read               | Write              | Notes                                                                                                                                               |
| ------------------------------------ | ------------------ | ------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------- |
| Sequence numbers and inheritance     | :white_check_mark: | :white_check_mark: | Used to determine delete applicability.                                                                                                             |
| Manifest and data-file content types | :white_check_mark: | :white_check_mark: | Distinguishes data, equality deletes, and position deletes.                                                                                         |
| Position-delete files                | :white_check_mark: | :white_check_mark: | Written by version 2 merge-on-read `UPDATE` and `MERGE`. Existing files can still be read after an upgrade to version 3.                            |
| Equality-delete files                | :white_check_mark: | :warning:          | Written by version 2 merge-on-read `DELETE`. Reads bind keys by field ID and apply partition/sequence rules. See [DML Operations](#dml-operations). |
| Delete-aware scan planning           | :white_check_mark: | :construction:     | Applies supported deletes before returning rows, including scans with a limit.                                                                      |

## Version 3: Extended Types and Capabilities

| Feature                                       | Supported          | Notes                                                                                                                                                                               |
| --------------------------------------------- | ------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Variant                                       | :white_check_mark: | Reads and writes logical `VARIANT`, including Parquet shredding.                                                                                                                    |
| Unknown type                                  | :white_check_mark: | All-null logical fields, including copy-on-write preservation.                                                                                                                      |
| `timestamp_ns`, `timestamptz_ns`              | :warning:          | Iceberg/Arrow conversion and defaults are implemented. Spark Connect result-schema conversion does not support nanosecond timestamps.                                               |
| Geometry and geography                        | :construction:     | Binary storage conversion does not provide their logical type semantics.                                                                                                            |
| Initial and write defaults                    | :white_check_mark: | Reads existing defaults and supports SQL `DEFAULT`, `CREATE TABLE` defaults, and `ALTER COLUMN SET/DROP DEFAULT`. DDL requires typed literals and a server that supports version 3. |
| Row lineage and first-row-ID inheritance      | :white_check_mark: | Assigns row IDs on insert. Copy-on-write and merge-on-read updates preserve row IDs and advance update sequence numbers.                                                            |
| Multi-argument partition/sort transforms      | :construction:     | —                                                                                                                                                                                   |
| Deletion vectors in Puffin files              | :white_check_mark: | Reads and writes vectors, combining prior positional deletes when replacing the vector for a data file.                                                                             |
| Encryption keys and AES-GCM stream encryption | :construction:     | —                                                                                                                                                                                   |

## Catalogs and Maintenance

Sail works with filesystem-backed tables and tables in [Iceberg REST](../../catalog/iceberg-rest), [AWS Glue](../../catalog/glue), or [Hive Metastore](../../catalog/hms), as well as [OneLake](../../catalog/onelake) in Iceberg mode. For a catalog-backed table, use its catalog name so reads follow the catalog metadata location and commits publish new metadata through the catalog.

| Feature                                    | Supported          | Notes                                                                                                                                                                              |
| ------------------------------------------ | ------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Catalog-backed reads and commits           | :white_check_mark: | Uses the catalog metadata pointer. Filesystem discovery and `version-hint.text` cannot replace it.                                                                                 |
| Iceberg REST views                         | :white_check_mark: | Create, load, list, drop, and atomically replace views on servers that expose the corresponding endpoints.                                                                         |
| Iceberg SQL UDF specification              | :construction:     | —                                                                                                                                                                                  |
| Snapshot expiration                        | :white_check_mark: | `expire_snapshots` removes expired snapshots and files no longer needed by retained snapshots.                                                                                     |
| Orphan-file cleanup                        | :white_check_mark: | `remove_orphan_files` finds unreferenced files older than the cutoff. Use `dry_run => true` to preview candidates.                                                                 |
| Manifest rewrite                           | :white_check_mark: | `rewrite_manifests` reorganizes manifest entries without rewriting table data.                                                                                                     |
| Data-file compaction                       | :warning:          | `rewrite_data_files` supports binpack and sort on named branches, selects Parquet files with `where`, applies deletes, preserves v3 row lineage, and accepts `output-spec-id`.     |
| Snapshot inspection and management         | :white_check_mark: | `ancestors_of`, `rollback_to_snapshot`, `rollback_to_timestamp`, `set_current_snapshot`, and `fast_forward`.                                                                       |
| Position-delete compaction                 | :white_check_mark: | `rewrite_position_delete_files` rewrites v2 Parquet position deletes or v3 deletion vectors. Equality deletes are retained.                                                        |
| Parquet and Avro file import and migration | :white_check_mark: | `add_files` imports Parquet or Avro files. `snapshot` creates a table sharing the source files. `migrate` converts the source registration in a catalog that supports replacement. |
| Table registration                         | :white_check_mark: | `register_table` registers an existing Iceberg metadata JSON file with a compatible catalog.                                                                                       |
| Multi-table atomic transactions            | :construction:     | —                                                                                                                                                                                  |
| Z-order clustering                         | :warning:          | Use `sort_order => 'zorder(x, y)'` in `rewrite_data_files`. Sail skips identity partition columns and requires at least one other column.                                          |
| Write-audit-publish                        | :white_check_mark: | Enable `write.wap.enabled` and set `spark.wap.id` to stage writes for `publish_changes`, or use `spark.wap.branch` to write to an audit branch.                                    |
| Snapshot cherry-picking                    | :white_check_mark: | `cherrypick_snapshot` can fast-forward to a direct child or apply a compatible append or dynamic overwrite.                                                                        |
| Streaming reads and writes                 | :construction:     | —                                                                                                                                                                                  |

Use SQL `CALL` to run supported procedures. See the [maintenance examples](./examples#metadata-and-maintenance).
