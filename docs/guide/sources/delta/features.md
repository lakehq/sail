---
title: Supported Features
rank: 2
---

# Supported Features

The tables below describe which Delta Lake features Sail supports.
:white_check_mark: indicates support, :warning: identifies the supported cases in the notes, and :construction: means not supported.

## Protocol Compatibility

The Delta protocol defines separate requirements for readers and writers. Older tables specify their requirements through protocol versions and table metadata. Newer tables can name required features directly.

| Feature                                  | Supported          | Notes                                                                 |
| ---------------------------------------- | ------------------ | --------------------------------------------------------------------- |
| Reader protocol versions 1–3             | :white_check_mark: | All required `readerFeatures` must be supported.                      |
| Writer protocol versions 1–7             | :white_check_mark: | All required `readerFeatures` and `writerFeatures` must be supported. |
| Unknown or unsupported required features | :construction:     | Sail rejects the operation requiring the feature.                     |

## Core Table Operations

| Feature                                       | Supported          | Notes                                                                                                                                                                                                         |
| --------------------------------------------- | ------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Table creation and CTAS                       | :white_check_mark: | SQL and the DataFrame writer APIs. The Memory catalog also supports table replacement. See [Table DDL](#table-ddl).                                                                                           |
| Snapshot reads, append, and full overwrite    | :white_check_mark: | Both partitioned and non-partitioned tables.                                                                                                                                                                  |
| Conditional overwrite                         | :white_check_mark: | Use `replaceWhere` for target filters, `replaceUsing` for incoming keys, or `replaceOn` with `targetAlias` for source and target predicates. SQL supports `REPLACE WHERE`, `REPLACE USING`, and `REPLACE ON`. |
| Partition clauses on INSERT                   | :white_check_mark: | Static, dynamic, and mixed partition assignments.                                                                                                                                                             |
| Dynamic partition overwrite                   | :white_check_mark: | `overwritePartitions()`, the `partitionOverwriteMode=dynamic` writer option, or SQL `INSERT OVERWRITE` with dynamic partition overwrite enabled. Cannot be combined with `replaceWhere` or `overwriteSchema`. |
| Partition pruning and file-statistics pruning | :white_check_mark: | Uses partition values and statistics recorded in the log. MERGE can also prune target files using source keys.                                                                                                |
| Metadata aggregate optimization               | :white_check_mark: | Eligible aggregates can use exact file statistics. Other queries scan data.                                                                                                                                   |
| Schema validation and evolution               | :white_check_mark: | `mergeSchema`, `overwriteSchema` with full overwrite, and `MERGE WITH SCHEMA EVOLUTION`.                                                                                                                      |
| Time travel                                   | :white_check_mark: | Version or timestamp through read options or SQL. Requires retained log/checkpoint state and data files for that version.                                                                                     |
| Table property DDL                            | :white_check_mark: | `SET/UNSET TBLPROPERTIES` by path or catalog name. See [Table DDL](#table-ddl) for catalog support.                                                                                                           |
| Column type promotion and default DDL         | :white_check_mark: | Supported type widening and `SET/DROP DEFAULT`.                                                                                                                                                               |
| Optimistic commit conflict handling           | :warning:          | Creation and blind appends can retry compatible conflicts. Other writes fail on a competing commit and must be replanned.                                                                                     |

## Table DDL

DDL support varies by catalog provider. See the [Delta Lake DDL support matrix](../../catalog/index.md#delta-lake) for supported operations and limitations.

### Dropping a table feature

`ALTER TABLE ... DROP FEATURE` accepts the feature name as it appears in the Delta protocol. Sail rejects this operation on tables with the `catalogManaged` feature.

- Dropping `deletionVectors`, `columnMapping`, `typeWidening`, `typeWidening-preview`, `v2Checkpoint`, or `vacuumProtocolCheck` adds `checkpointProtection` by default. Use [`TRUNCATE HISTORY`](./examples#dropping-a-table-feature) to remove that protection or to drop one of these features without adding it.
- Dropping `checkConstraints`, `domainMetadata`, `inCommitTimestamp`, `materializePartitionColumns`, or `rowTracking` does not require history truncation. Remove check constraints before dropping `checkConstraints`. Row tracking and clustering both require `domainMetadata`.
- After dropping row tracking, `RESTORE` can recover the original row IDs and their high-water mark. With Change Data Feed enabled, Sail rejects a restore that would both change data and restore tracking metadata on shared files. Otherwise, the change feed would report unchanged rows as inserts.
- Sail can rewrite data files when dropping deletion vectors, column mapping, or type widening. Dropping column mapping requires valid unmapped column names and is unsupported on clustered tables.

Checkpoint protection applies to versions in one table's transaction log. `REPLACE TABLE`, `RESTORE`, and replacement clones preserve the destination's protection boundary. A new shallow clone inherits the writer feature and starts with no protected history. This differs from Delta Spark 4.5, which can copy the source version into a new clone or clear the boundary on replacement.

## DML Operations

| Operation                                       | Copy-on-write      | Deletion vectors   | Notes                                                                                                                                        |
| ----------------------------------------------- | ------------------ | ------------------ | -------------------------------------------------------------------------------------------------------------------------------------------- |
| `DELETE`                                        | :white_check_mark: | :white_check_mark: | —                                                                                                                                            |
| `UPDATE`                                        | :white_check_mark: | :white_check_mark: | —                                                                                                                                            |
| `MERGE INTO` with inserts, updates, and deletes | :white_check_mark: | :white_check_mark: | Supports identity allocation, schema evolution, CDF, and `WHEN NOT MATCHED BY SOURCE`. Multiple source matches cannot update one target row. |

For row changes, Sail can rewrite affected files (copy-on-write) or use deletion vectors. With deletion vectors, an update marks old rows as deleted and appends replacement rows.

| Additional operation  | Supported          | Notes                                                                                                                                                                                                                |
| --------------------- | ------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `DataFrame.mergeInto` | :white_check_mark: | PySpark 4 or later.                                                                                                                                                                                                  |
| `TRUNCATE TABLE`      | :white_check_mark: | Removes all current rows and retains historical files.                                                                                                                                                               |
| `SHALLOW CLONE`       | :warning:          | Clones the current snapshot into an independent log referencing the source files. Supports path and Memory catalog targets on the same storage authority, for reader v1 / writer v1–2 tables without table features. |
| `CONVERT TO DELTA`    | :white_check_mark: | Converts unpartitioned and Hive-partitioned Parquet directories or Parquet catalog tables in-place into Delta tables, with optional `NO STATISTICS` and `PARTITIONED BY`.                                            |

## Table Features

### Reader-Writer Features

| Protocol feature                                                   | Read               | Write              | Notes                                                                                                                            |
| ------------------------------------------------------------------ | ------------------ | ------------------ | -------------------------------------------------------------------------------------------------------------------------------- |
| Column mapping (`columnMapping`)                                   | :white_check_mark: | :white_check_mark: | `name` and `id` modes. Enabling column mapping on an existing table preserves its data files.                                    |
| Deletion vectors (`deletionVectors`)                               | :white_check_mark: | :white_check_mark: | Applies existing vectors on reads and writes them for supported row-level operations.                                            |
| Timestamp without timezone (`timestampNtz`)                        | :white_check_mark: | :white_check_mark: | `TIMESTAMP_NTZ`.                                                                                                                 |
| Type widening (`typeWidening`, `typeWidening-preview`)             | :white_check_mark: | :white_check_mark: | New widening requires `delta.enableTypeWidening`. Only supported type changes are accepted.                                      |
| Variant (`variantType`, `variantType-preview`)                     | :white_check_mark: | :white_check_mark: | Logical `VARIANT` values stored in Parquet.                                                                                      |
| Variant shredding (`variantShredding`, `variantShredding-preview`) | :white_check_mark: | :white_check_mark: | Shredded reads and writes. Writes require shredding enablement.                                                                  |
| V2 checkpoints (`v2Checkpoint`)                                    | :white_check_mark: | :white_check_mark: | Checkpoint policy controls the checkpoint format.                                                                                |
| VACUUM protocol check (`vacuumProtocolCheck`)                      | :white_check_mark: | :white_check_mark: | Accepted for ordinary reads and writes. Command support is listed under [Maintenance and Streaming](#maintenance-and-streaming). |
| Unity Catalog-managed tables (`catalogManaged`)                    | :white_check_mark: | :white_check_mark: | Requires Unity Catalog commit and replay support. See [Catalog Integration](#catalog-integration).                               |

### Writer Features and Constraints

The write behavior of individual table features varies. The table below shows which constraints Sail enforces and which features it can write.

| Feature                                                      | Write support      | Notes                                                                                                                                                                                                                                                                                                                                          |
| ------------------------------------------------------------ | ------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Append-only tables (`appendOnly`)                            | :white_check_mark: | Data-changing removals are rejected when append-only is enabled.                                                                                                                                                                                                                                                                               |
| `NOT NULL` constraints                                       | :white_check_mark: | Enforced during writes.                                                                                                                                                                                                                                                                                                                        |
| Legacy column invariant expressions (`delta.invariants`)     | :construction:     | The `invariants` protocol flag is accepted. Legacy expressions are not enforced.                                                                                                                                                                                                                                                               |
| `CHECK` constraints (`checkConstraints`)                     | :white_check_mark: | Writes must satisfy constraints. `ADD CONSTRAINT` validates existing rows. Both false and null results violate a constraint.                                                                                                                                                                                                                   |
| Generated columns (`generatedColumns`)                       | :white_check_mark: | Computes omitted values and validates explicitly supplied values.                                                                                                                                                                                                                                                                              |
| Default columns (`allowColumnDefaults`)                      | :white_check_mark: | Omitted columns and explicit `DEFAULT`. `ALTER COLUMN SET/DROP DEFAULT`.                                                                                                                                                                                                                                                                       |
| Identity columns (`identityColumns`)                         | :white_check_mark: | Non-partition `BIGINT` columns with nonzero positive or negative steps. `GENERATED ALWAYS` rejects explicit values. `BY DEFAULT` accepts them.                                                                                                                                                                                                 |
| Checkpoint protection (`checkpointProtection`)               | :white_check_mark: | Retains protected checkpoints until log cleanup can expire the history before the last protected downgrade in one operation.                                                                                                                                                                                                                   |
| In-commit timestamps (`inCommitTimestamp`)                   | :white_check_mark: | Writes commit timestamps and uses enablement metadata for time travel.                                                                                                                                                                                                                                                                         |
| Change Data Feed (`changeDataFeed`)                          | :white_check_mark: | Generates changes for supported writes and DML when enabled. See [Change Data Feed](#change-data-feed) for batch reads using `readChangeFeed`.                                                                                                                                                                                                 |
| Row tracking (`rowTracking`)                                 | :construction:     | Writes assign row IDs and row commit versions. Rewritten rows get new row IDs. Row IDs cannot be read. Only `REPLACE TABLE` and `CREATE OR REPLACE TABLE` can enable row tracking on an existing table. On Unity Catalog managed tables, their `AS SELECT` forms and the DataFrameWriterV2 `replace` and `createOrReplace` can also enable it. |
| Domain metadata (`domainMetadata`)                           | :white_check_mark: | Existing domains are kept. The row tracking domain is maintained.                                                                                                                                                                                                                                                                              |
| Iceberg compatibility (`icebergCompatV1`, `icebergCompatV2`) | :construction:     | No UniForm/Iceberg-compatible writer.                                                                                                                                                                                                                                                                                                          |
| Clustered tables (`clustering`)                              | :construction:     | Writes add files without clustering them, keep the clustering columns, and collect statistics for them. A clustered table cannot be partitioned. The clustering columns cannot be set or changed, and the feature can be enabled on `CREATE TABLE`, `REPLACE TABLE`, or `CREATE OR REPLACE TABLE`, not via `ALTER TABLE`.                      |

## Log and Checkpoint Formats

| Format or action                                                    | Read/replay        | Write              | Notes                                                                                                                        |
| ------------------------------------------------------------------- | ------------------ | ------------------ | ---------------------------------------------------------------------------------------------------------------------------- |
| Parquet data files                                                  | :white_check_mark: | :white_check_mark: | Partition values come from the transaction log.                                                                              |
| JSON commits: `protocol`, `metaData`, `add`, `remove`, `commitInfo` | :white_check_mark: | :white_check_mark: | Snapshot reconstruction and table commits.                                                                                   |
| `txn` actions                                                       | :white_check_mark: | :white_check_mark: | Pass both `txnAppId` and `txnVersion` on a write. Sail skips versions at or below the retained version for that application. |
| `domainMetadata` actions                                            | :white_check_mark: | :warning:          | Replays and preserves existing state in checkpoints. No public domain-update operation.                                      |
| Change data files (`cdc`)                                           | :white_check_mark: | :white_check_mark: | Used by batch CDF reads and supported CDF-enabled writes. Ordinary snapshot reads exclude change files.                      |
| Classic Parquet checkpoints                                         | :white_check_mark: | :white_check_mark: | Includes supported parsed statistics and partition fields.                                                                   |
| UUID-named V2 checkpoints and Parquet sidecars                      | :white_check_mark: | :white_check_mark: | Reads JSON or Parquet top-level checkpoints. Writes use `delta.checkpointPolicy = 'v2'`.                                     |
| Multi-part checkpoints                                              | :white_check_mark: | :construction:     | Reads complete sets. Incomplete sets are ignored.                                                                            |
| Log compaction files                                                | :white_check_mark: | :construction:     | Uses compacted ranges during replay. No compaction-file producer.                                                            |
| `_last_checkpoint`                                                  | :white_check_mark: | :white_check_mark: | Checkpoint discovery hint.                                                                                                   |
| Version checksum files                                              | :white_check_mark: | :white_check_mark: | Checksum-based snapshot information and validation.                                                                          |

## Catalog Integration

Delta tables can be registered through [Unity Catalog](../../catalog/unity), [AWS Glue](../../catalog/glue), or [Hive Metastore](../../catalog/hms). Tables using the Delta `catalogManaged` feature require Unity Catalog for reads and writes by name.

| Feature                                          | Supported          | Notes                                                                                                                        |
| ------------------------------------------------ | ------------------ | ---------------------------------------------------------------------------------------------------------------------------- |
| Catalog registration of filesystem-backed tables | :white_check_mark: | Supported through Unity Catalog, AWS Glue, and Hive Metastore.                                                               |
| `catalogManaged` reads and writes by table name  | :white_check_mark: | Uses Unity Catalog to obtain ratified commits and publish writes, including commits not yet published as ordinary log files. |
| `catalogManaged` direct path access              | :construction:     | Requires the replay context supplied by the catalog.                                                                         |
| `catalogManaged` metadata `ALTER TABLE`          | :warning:          | Supports type widening, column defaults, and table property changes. `ADD CONSTRAINT` is not supported.                      |

## Change Data Feed

| Capability              | Supported          | Options / output                                                                                                             |
| ----------------------- | ------------------ | ---------------------------------------------------------------------------------------------------------------------------- |
| Batch change generation | :white_check_mark: | Enable `delta.enableChangeDataFeed` before writing.                                                                          |
| Batch reads             | :white_check_mark: | Requires `readChangeFeed=true` and retained CDF history.                                                                     |
| Version range           | :white_check_mark: | `startingVersion`, optional inclusive `endingVersion`.                                                                       |
| Timestamp range         | :white_check_mark: | `startingTimestamp`, optional inclusive `endingTimestamp`.                                                                   |
| Change metadata         | :white_check_mark: | `_change_type`, `_commit_version`, `_commit_timestamp`.                                                                      |
| SQL batch reads         | :white_check_mark: | `table_changes(table, start[, end])` and `table_changes_by_path(path, start[, end])` accept version or timestamp boundaries. |
| Streaming CDF           | :construction:     | —                                                                                                                            |

See the [batch example](./examples#change-data-feed).

## Maintenance and Streaming

| Operation                   | Supported          | Notes                                                        |
| --------------------------- | ------------------ | ------------------------------------------------------------ |
| `DESCRIBE DETAIL`           | :white_check_mark: | Table metadata and current file statistics.                  |
| `DESCRIBE HISTORY`          | :white_check_mark: | Retained commit information with an optional `LIMIT`.        |
| `SHOW PARTITIONS`           | :white_check_mark: | Distinct partition values with optional partition filters.   |
| `VACUUM FULL`               | :white_check_mark: | FULL-mode file discovery, retention controls, and `DRY RUN`. |
| `VACUUM LITE`               | :white_check_mark: | Log-based file discovery, retention controls, and `DRY RUN`. |
| `OPTIMIZE` file compaction  | :white_check_mark: | File compaction with optional partition-column filters.      |
| `REORG TABLE` with `PURGE`  | :white_check_mark: | Rewrites files containing deleted rows or dropped columns.   |
| `OPTIMIZE FULL` / `ZORDER`  | :construction:     | —                                                            |
| `RESTORE`                   | :white_check_mark: | Restore a retained version by version number or timestamp.   |
| Structured Streaming reads  | :construction:     | —                                                            |
| Structured Streaming writes | :construction:     | —                                                            |

For tables with the `catalogManaged` protocol feature, `REORG TABLE` requires the catalog to grant `DATA_REORGANIZATION` permission, and `VACUUM` must use the table name. Both `FULL` and `LITE` require an explicit `DATA_CLEANUP` grant and the latest ratified commits from the catalog, including for `DRY RUN`. A dry run returns candidate paths without changing data, history, or vacuum progress.

For a catalog-managed table, use the table name in `RESTORE TABLE users TO VERSION AS OF 1` or `RESTORE TABLE users TO TIMESTAMP AS OF '2025-01-01 00:00:00'`. The catalog authorizes the restore as a data change. Restoring an earlier version creates a new commit. If another writer commits first, review the new history before retrying.

Review `VACUUM ... DRY RUN` before deleting files needed by historical reads. Sail rechecks catalog permissions and the table version before each deletion batch. These checks and file deletion are separate operations. Keep the retention period longer than concurrent transactions and avoid restoring expired files during cleanup.
