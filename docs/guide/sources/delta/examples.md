---
title: Examples
rank: 1
---

# Examples

<!--@include: ../../_common/spark-session.md-->

## Basic Usage

The Python example writes a DataFrame to a Delta table, appends the same rows, and reads the result. The SQL example creates a table at a path before inserting and querying rows.

::: code-group

```python [Python]
path = "file:///tmp/sail/users"
df = spark.createDataFrame(
    [(1, "Alice"), (2, "Bob")],
    schema="id INT, name STRING",
)

# This creates a new table or overwrites an existing one.
df.write.format("delta").mode("overwrite").save(path)
# This appends data to an existing table.
df.write.format("delta").mode("append").save(path)

df = spark.read.format("delta").load(path)
df.show()
```

```sql [SQL]
CREATE TABLE users (id INT, name STRING)
USING delta
LOCATION 'file:///tmp/sail/users';

INSERT INTO users VALUES (1, 'Alice'), (2, 'Bob');

SELECT * FROM users;
```

:::

## Data Partitioning

Partitioning a Delta table places rows in directories according to column values. When a query filters on those columns, Sail can skip directories that cannot contain matching rows. Here, both APIs partition `metrics` by `year` and then read only rows from 2025.

::: code-group

```python [Python]
path = "file:///tmp/sail/metrics"
df = spark.createDataFrame(
    [(2024, 1.0), (2025, 2.0)],
    schema="year INT, value FLOAT",
)

df.write.format("delta").mode("overwrite").partitionBy("year").save(path)

df = spark.read.format("delta").load(path).filter("year > 2024")
df.show()
```

```sql [SQL]
CREATE TABLE metrics (year INT, value FLOAT)
USING delta
LOCATION 'file:///tmp/sail/metrics'
PARTITIONED BY (year);

INSERT INTO metrics VALUES (2024, 1.0), (2025, 2.0);

SELECT * FROM metrics WHERE year > 2024;
```

:::

## Dynamic Partition Overwrite

For the `metrics` table from the SQL example, replace only the partitions present in the input:

```python
replacement = spark.createDataFrame([(2025, 3.0)], "year INT, value FLOAT")
replacement.writeTo("metrics").overwritePartitions()
```

The 2024 partition remains unchanged. For path-based writes, use `.mode("overwrite").option("partitionOverwriteMode", "dynamic")`. Do not combine the dynamic partition overwrite option with `replaceWhere`, `replaceUsing`, `replaceOn`, or `overwriteSchema`.

## Replace Rows by Key

To update Bob's name and add Carol to the `users` table from the basic example, match on `id`. Sail removes every row with `id = 2` or `id = 3` and inserts both incoming rows in one Delta commit.

::: code-group

```python [Python]
path = "file:///tmp/sail/users"
updates = spark.createDataFrame([(2, "Robert"), (3, "Carol")], "id INT, name STRING")
updates.write.format("delta").mode("overwrite").option("replaceUsing", "id").save(path)
```

```sql [SQL]
INSERT INTO users REPLACE USING (id)
SELECT * FROM VALUES (2, 'Robert'), (3, 'Carol') AS updates(id, name);
```

:::

Keys can include partition columns, data columns, or both. For multiple columns, use a comma-separated list. All key columns must compare equal for a match. A null in any key column prevents a match, even when both rows have null there. Sail inserts every incoming row, including duplicates.

Each key must exist by name in both the source and target. For positional inserts, supply every target column and keep each key in the same position in both schemas. Sail validates the source schema even when the query returns no rows. A valid empty SQL insert leaves the table unchanged and creates no Delta commit.

SQL inserts and `insertInto` compare keys after casting to the target types. For `save` and `saveAsTable`, supply columns by name with compatible Delta types. Omit the `partitionOverwriteMode` writer option and leave `dataChange` enabled when using `replaceUsing`. For `insertInto` on a partitioned table, keep `spark.sql.sources.partitionOverwriteMode` set to `static`.

## Replace Rows Matching a Source Condition

Use `replaceOn` to compare each target row with incoming rows. For example, the following write replaces a user only when both IDs match and the name has changed. It also inserts every incoming row, including duplicates and rows that match no target.

::: code-group

```python [Python]
updates = spark.createDataFrame([(2, "Robert"), (3, "Carol")], "id INT, name STRING")
(
    updates.alias("s")
    .write.format("delta")
    .mode("overwrite")
    .option("targetAlias", "t")
    .option("replaceOn", "t.id = s.id AND t.name <> s.name")
    .save("file:///tmp/sail/users")
)
```

```sql [SQL]
INSERT INTO users AS t REPLACE ON t.id = s.id AND t.name <> s.name
SELECT * FROM VALUES (2, 'Robert'), (3, 'Carol') AS s(id, name);
```

:::

Qualify columns that exist on both sides. Use `<=>` when two null values should match. Each matching target row is deleted once, even when several incoming rows match it. An empty source leaves all target rows unchanged.

The condition uses the original column names from each input. If case-sensitive analysis is enabled, match the spelling on each side, even when Delta assigns the incoming fields by name ignoring case. Use parentheses when calling functions such as `current_date()` so the name cannot be mistaken for a column.

Use a deterministic condition without aggregates, window functions, or subqueries. Leave `dataChange` enabled and omit `partitionOverwriteMode`, `overwriteSchema`, `replaceWhere`, and `replaceUsing` from this write.

## Schema Evolution

Delta Lake checks incoming data against the table schema. To add fields during an append or overwrite, set `mergeSchema` to `true`. For the `users` table from the basic Python example, the following append adds an `age` column:

```python
path = "file:///tmp/sail/users"
df = spark.createDataFrame([(3, "Carol", 30)], "id INT, name STRING, age INT")
df.write.format("delta").mode("append").option("mergeSchema", "true").save(path)
```

When replacing all the data, `overwriteSchema` can also replace the table schema:

```python
df = spark.createDataFrame([(1, "Alice")], "id BIGINT, name STRING")
df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(path)
```

To apply supported type widening to an existing column, enable `delta.enableTypeWidening` first. For example, the SQL `users` table can widen `id` from `INT` to `BIGINT`:

```sql
ALTER TABLE users SET TBLPROPERTIES ('delta.enableTypeWidening' = 'true');
ALTER TABLE users ALTER COLUMN id TYPE BIGINT;
```

## DML Operations

`DELETE`, `UPDATE`, and `MERGE INTO` change rows in an existing Delta table. The following statements use the `users` table from the SQL example:

```sql
UPDATE users SET name = 'Robert' WHERE id = 2;

DELETE FROM users WHERE id = 1;

MERGE INTO users AS target
USING (SELECT * FROM VALUES (2, 'Bob'), (3, 'Carol') AS s(id, name)) AS source
ON target.id = source.id
WHEN MATCHED THEN UPDATE SET name = source.name
WHEN NOT MATCHED THEN INSERT (id, name) VALUES (source.id, source.name);
```

To use deletion vectors for later changes, enable them on the table:

```sql
ALTER TABLE users SET TBLPROPERTIES ('delta.enableDeletionVectors' = 'true');
UPDATE users SET name = 'Caroline' WHERE id = 3;
```

With deletion vectors enabled, an update can append replacement rows and mark the old rows as deleted without copying unaffected rows from the same data file. See [DML operations](./features#dml-operations) for the supported modes.

## Defaults and Identity Columns

A Delta table can fill in omitted values through column defaults or generated identity columns. This table assigns an identity value to `id` and uses `new` as the default `status`:

```sql
CREATE TABLE orders (
  id BIGINT GENERATED ALWAYS AS IDENTITY,
  status STRING DEFAULT 'new',
  quantity INT
)
USING delta
LOCATION 'file:///tmp/sail/orders'
TBLPROPERTIES ('delta.feature.allowColumnDefaults' = 'supported');

INSERT INTO orders (quantity) VALUES (10), (20);
INSERT INTO orders (status, quantity) VALUES (DEFAULT, 30);

SELECT * FROM orders ORDER BY id;
```

An identity column declared `GENERATED ALWAYS` rejects explicit values. Use `GENERATED BY DEFAULT AS IDENTITY` if inserts also need to supply an `id`. After manual inserts or external writes, reconcile the identity high-water mark with active rows using `SYNC IDENTITY`:

```sql
ALTER TABLE orders ALTER COLUMN id SYNC IDENTITY;
```

## Row Tracking and Hidden Metadata

Enable row tracking to assign stable row IDs and commit versions that are preserved across `UPDATE`, `DELETE`, `MERGE INTO`, `OPTIMIZE`, and `REORG TABLE`, and query them alongside file metadata through the hidden `_metadata` struct:

```sql
CREATE TABLE tracked_users (id BIGINT, name STRING)
USING delta
LOCATION 'file:///tmp/sail/tracked_users'
TBLPROPERTIES ('delta.enableRowTracking' = 'true');

INSERT INTO tracked_users VALUES (1, 'Alice'), (2, 'Bob');
UPDATE tracked_users SET name = 'Robert' WHERE id = 2;

SELECT id, name, _metadata.row_id, _metadata.row_commit_version, _metadata.file_name
FROM tracked_users
ORDER BY id;
```

## Liquid Clustering

Liquid clustering organizes data across up to four clustering columns without rigid directory partitioning. Define clustering keys with `CLUSTER BY` and cluster data incrementally with `OPTIMIZE`, or recluster all files with `OPTIMIZE ... FULL` after changing keys:

```sql
CREATE TABLE events (id INT, category STRING, amount DOUBLE)
USING delta
CLUSTER BY (id, category)
LOCATION 'file:///tmp/sail/events';

INSERT INTO events VALUES (1, 'a', 10.0), (2, 'b', 20.0);
OPTIMIZE events;

ALTER TABLE events CLUSTER BY (category);
OPTIMIZE events FULL;

ALTER TABLE events CLUSTER BY NONE;
```

In PySpark 4 or later, you can also specify clustering keys with `df.write.format("delta").clusterBy("id", "category").save(path)`. Liquid clustering cannot be combined with `PARTITIONED BY`.

## Time Travel

Time travel reads an earlier version of a Delta table by version number or timestamp. A timestamp selects the latest version committed at or before that time.

```python
df = spark.read.format("delta").option("versionAsOf", "0").load(path)
df = spark.read.format("delta").option("timestampAsOf", "2025-01-02T03:04:05.678").load(path)
```

In SQL, use `VERSION AS OF` or `TIMESTAMP AS OF`:

```sql
SELECT * FROM users VERSION AS OF 0;
SELECT * FROM users TIMESTAMP AS OF '2025-01-02T03:04:05.678';
```

Choose a version or timestamp from the retained table history.

To revert a table to an earlier version as a new commit, use `RESTORE TABLE`:

```sql
RESTORE TABLE users TO VERSION AS OF 0;
RESTORE TABLE users TO TIMESTAMP AS OF '2025-01-02T03:04:05.678';
```

## Retrying a Batch Write

Give each writer a stable application ID and each batch an increasing version. Retry the same batch with the same pair:

```python
spark.range(3).write.format("delta").mode("append").options(
    txnAppId="daily-import", txnVersion=1
).save("file:///tmp/sail/daily_import")
```

While the table retains this transaction, repeating the example leaves three rows. Use version 2 for the next batch.

## Change Data Feed

Enable CDF when creating a table to include its initial writes in the change feed:

```python
cdf_path = "file:///tmp/sail/cdf_example"
spark.range(3).write.format("delta").option(
    "delta.enableChangeDataFeed", "true"
).save(cdf_path)

changes = (
    spark.read.format("delta")
    .option("readChangeFeed", "true")
    .option("startingVersion", 0)
    .load(cdf_path)
)
changes.show()
```

The output includes the table columns plus `_change_type`, `_commit_version`, and `_commit_timestamp`. This is a batch read. Enabling CDF on an existing table records only subsequent changes. Select a range for which CDF was enabled and the log and data files are still available.

Read the same changes in SQL by passing the path and an inclusive version range:

```sql
SELECT id, _change_type, _commit_version
FROM table_changes_by_path('file:///tmp/sail/cdf_example', 0, 0)
ORDER BY id;
```

For a registered table, pass its catalog name as a string to `table_changes`.

## Inspection and Maintenance

Inspect the SQL `users` and `metrics` tables, compact files, cluster with Z-ordering, and clean up old files:

```sql
DESCRIBE DETAIL users;
DESCRIBE HISTORY users LIMIT 10;
SHOW PARTITIONS metrics;
TRUNCATE TABLE metrics PARTITION (year = 2024);
OPTIMIZE users;
OPTIMIZE metrics WHERE year = 2025 ZORDER BY (value);
VACUUM users FULL DRY RUN;
VACUUM users LITE DRY RUN;
```

`VACUUM ... DRY RUN` lists eligible files without deleting them. By default, `VACUUM` uses `FULL`, which lists the table directory and can find untracked files. To make `LITE` the default, set `spark.databricks.delta.vacuum.lite.enabled` to `true`.

`LITE` reads the Delta log to find removed data files, obsolete deletion vectors, and change data files. It leaves untracked files and empty directories in place. A LITE dry run can report paths already deleted from storage because it uses the recorded actions. If the required log history has expired, review `VACUUM users FULL DRY RUN` before running `VACUUM users FULL`.

Check the retention period before deleting files. Time travel and CDF reads can no longer use historical files after they are deleted. `OPTIMIZE` supports file compaction, `ZORDER BY` on non-clustered tables (excluding partition columns), and incremental or `FULL` clustering on liquid-clustered tables.

### Shallow Clone, Convert to Delta, and Symlink Manifests

Clone a table at its current or historical snapshot without copying data files, convert an existing Parquet directory in place, or generate Hive symlink manifests:

```sql
CREATE TABLE users_clone
SHALLOW CLONE users VERSION AS OF 0
LOCATION 'file:///tmp/sail/users_clone';

CONVERT TO DELTA parquet.`file:///tmp/sail/raw_metrics`
PARTITIONED BY (year INT);

GENERATE symlink_format_manifest FOR TABLE users;
```

To convert the current Iceberg snapshot in place, use the table root or a Memory catalog table name. Sail creates a Delta log referencing the live Parquet files and preserves Iceberg field IDs using Delta ID column mapping.

```sql
CONVERT TO DELTA iceberg.`file:///tmp/sail/events` NO STATISTICS;
SELECT * FROM delta.`file:///tmp/sail/events`;
```

Sail reads identity partitions from the Iceberg manifests. Omit `PARTITIONED BY`. Conversion requires a single partition spec and unencrypted Parquet files under the table root. Compact row-level deletes first. If you widened a column type in Iceberg, rewrite any live files that still use the old type before converting. Custom name mappings and column defaults are unsupported.

When collecting statistics, Sail omits minimum and maximum values for Iceberg floating-point columns because Parquet bounds can exclude `NaN`.

Stop Iceberg writes before conversion and use Delta for subsequent changes. Path conversion leaves Iceberg metadata and catalog registrations unchanged. The two formats share files, so Iceberg cleanup and Delta vacuum can remove files needed by the other format.

### Layout Rewrites and Write Options

To rewrite file layout without emitting Change Data Feed events (and without violating append-only checks), set `dataChange` to `false`. With `replaceWhere`, the predicate must reference only partition columns. You can also control the Parquet compression codec and per-file record limit per write:

```python
(
    spark.table("metrics")
    .where("year = 2025")
    .coalesce(1)
    .write.mode("overwrite")
    .option("replaceWhere", "year = 2025")
    .option("dataChange", "false")
    .insertInto("metrics")
)

(
    df.write.format("delta")
    .mode("overwrite")
    .option("compression", "zstd")
    .option("maxRecordsPerFile", "100000")
    .save(path)
)
```

### Purging deleted data

`REORG TABLE ... APPLY (PURGE)` rewrites current files that contain rows masked by deletion vectors or columns dropped from the table schema. To limit the rewrite to specific partitions, use a `WHERE` clause that references only partition columns. For example, this command checks the 2025 partition of the `metrics` table.

```sql
REORG TABLE metrics WHERE year = 2025 APPLY (PURGE);
```

Omit `WHERE` to check the whole table. If no files need rewriting, the command leaves the table version unchanged. A rewrite preserves row IDs and commit versions when row tracking is enabled and produces no change feed rows. Historical snapshots can still read the original files until `VACUUM` removes them after the retention period.

### Dropping a table feature

For a table with deletion vectors, the following statement rewrites files with deleted rows, creates checkpoints, and drops `deletionVectors` from the protocol. Older snapshots remain available under the table's retention policy.

```sql
ALTER TABLE users DROP FEATURE deletionVectors;
```

The new protocol requires writers to support `checkpointProtection`. To allow older writers that lack this feature, wait for the retention period and then run the following statement.

```sql
ALTER TABLE users DROP FEATURE checkpointProtection TRUNCATE HISTORY;
```

`TRUNCATE HISTORY` can permanently remove older log versions and prevent time travel to them. Its retention period defaults to 24 hours and is set by `delta.dropFeatureTruncateHistory.retentionDuration`. Keep this period longer than any concurrent transaction.

You can also specify `TRUNCATE HISTORY` on the original `DROP FEATURE deletionVectors` statement. The first attempt may commit cleanup and report that the retention period must pass. Run the same statement again after the wait to finish dropping the feature.

## Column Mapping

Column mapping lets a Delta table track columns by name or ID independently of their Parquet field names. Choose `name` or `id` when creating the table. These examples use separate locations:

```python
df.write.format("delta").option("delta.columnMapping.mode", "name").save(
    "file:///tmp/sail/mapped_by_name"
)
df.write.format("delta").option("delta.columnMapping.mode", "id").save(
    "file:///tmp/sail/mapped_by_id"
)
```

Read an existing table with column mapping in the same way as any other Delta table.

## Catalog-Managed Tables

Read a table with the Delta `catalogManaged` feature by name through a configured [Unity Catalog](../../catalog/unity):

```python
df = spark.table("my_catalog.my_schema.my_table")
```

Replace the identifier with the catalog, schema, and table name. Sail uses commits ratified by the catalog to reconstruct the table snapshot. See [catalog integration](./features#catalog-integration) for supported operations.
