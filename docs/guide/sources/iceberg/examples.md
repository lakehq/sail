---
title: Examples
rank: 1
---

# Examples

<!--@include: ../../_common/spark-session.md-->

## Basic Usage

The Python example writes a DataFrame to an Iceberg table, appends the same rows, and reads the result. The SQL example creates a table at a path before inserting and querying rows.

::: code-group

```python [Python]
path = "file:///tmp/sail/users"
df = spark.createDataFrame(
    [(1, "Alice"), (2, "Bob")],
    schema="id INT, name STRING",
)

# This creates a new table or overwrites an existing one.
df.write.format("iceberg").mode("overwrite").save(path)
# This appends data to an existing table.
df.write.format("iceberg").mode("append").save(path)

df = spark.read.format("iceberg").load(path)
df.show()
```

```sql [SQL]
CREATE TABLE users (id INT, name STRING)
USING iceberg
LOCATION 'file:///tmp/sail/users';

INSERT INTO users VALUES (1, 'Alice'), (2, 'Bob');

SELECT * FROM users;
```

:::

## Data Partitioning

Iceberg records partition values and transforms in table metadata. Sail uses them to skip files that cannot match a query filter. These examples use identity partitioning on `metrics.year` and filter out the 2024 row.

::: code-group

```python [Python]
path = "file:///tmp/sail/metrics"
df = spark.createDataFrame(
    [(2024, 1.0), (2025, 2.0)],
    schema="year INT, value FLOAT",
)

df.write.format("iceberg").mode("overwrite").partitionBy("year").save(path)

df = spark.read.format("iceberg").load(path).filter("year > 2024")
df.show()
```

```sql [SQL]
CREATE TABLE metrics (year INT, value FLOAT)
USING iceberg
LOCATION 'file:///tmp/sail/metrics'
PARTITIONED BY (year);

INSERT INTO metrics VALUES (2024, 1.0), (2025, 2.0);

SELECT * FROM metrics WHERE year > 2024;
```

:::

With hidden partitioning, a transform determines the partition without adding a column to queries. This table partitions events by day, while the query filters on the original `event_time` column:

```sql
CREATE TABLE events (id BIGINT, event_time TIMESTAMP, message STRING)
USING iceberg
PARTITIONED BY (days(event_time))
LOCATION 'file:///tmp/sail/events';

INSERT INTO events VALUES (1, TIMESTAMP '2025-01-02 03:04:05', 'created');

SELECT * FROM events
WHERE event_time >= TIMESTAMP '2025-01-02 00:00:00'
  AND event_time < TIMESTAMP '2025-01-03 00:00:00';
```

## File Layout and Scan Planning

For the `events` table above, distribute new files across hash prefixes, add a Parquet Bloom filter for lookups by `id`, and target 64 MiB per scan task.

```sql
ALTER TABLE events SET TBLPROPERTIES (
  'write.object-storage.enabled' = 'true',
  'write.object-storage.partitioned-paths' = 'false',
  'write.parquet.bloom-filter-enabled.column.id' = 'true',
  'write.parquet.bloom-filter-ndv.column.id' = '100000',
  'write.parquet.bloom-filter-fpp.column.id' = '0.01',
  'write.parquet.compression-codec.column.message' = 'zstd',
  'read.split.target-size' = '67108864',
  'read.split.adaptive-size.enabled' = 'true'
);
```

Setting `write.object-storage.partitioned-paths` to `false` omits partition directories. Iceberg still records each partition in its manifests. Existing files keep their paths and encoding.

Use `write.data.path` for a custom storage root. In object storage mode, Sail also accepts the legacy `write.object-storage.path` after `write.data.path` and before `write.folder-storage.path`. Iceberg 1.12.0 on Spark rejects the legacy properties on write, so migrate them before sharing a writable table with Spark.

Size the filter using the expected number of distinct values per row group and the desired false positive probability. `write.parquet.bloom-filter-max-bytes` caps the filter bitset at 1 MiB by default. For nested fields, use the full Iceberg path, for example `write.parquet.stats-enabled.column.payload.id`. Some readers distinguish signed zeros when filtering floating-point values. To preserve SQL equality, Sail skips Bloom filter pruning on these columns and omits their Bloom filters and dictionary encoding on write, even when explicitly enabled.

With split planning configured, Sail groups small files and splits Parquet files at row group boundaries. When manifest offsets match the row groups, Sail charges the open cost for each split before combining adjacent ranges assigned to the same task. Adaptive sizing can lower the target to use available parallelism. Files with applicable deletes stay whole to preserve row positions. Use `read.split.open-file-cost` to set a minimum weight per split, `read.split.planning-lookback` to limit the number of groups considered, and `read.split.metadata-target-size` to size manifest entry scans.

For a single read, set `split-size`, `file-open-cost`, or `lookback` on the DataFrame reader. An explicit `split-size` overrides adaptive sizing.

```python
df = spark.read.format("iceberg").option("split-size", "33554432").load("file:///tmp/sail/events")
```

## Partition Evolution and Write Ordering

Change the partition spec for future writes without rewriting existing files:

```sql
ALTER TABLE events ADD PARTITION FIELD bucket(4, id) AS id_bucket;
ALTER TABLE events WRITE ORDERED BY event_time DESC NULLS LAST;
```

Existing files keep their original partition specs. The write order applies to newly written files. Use `ORDER BY` in queries when result ordering matters.

## Format Version

Sail creates version 2 Iceberg tables by default. Set `format-version` in `TBLPROPERTIES` to create a table in another supported version:

```sql
CREATE TABLE iceberg_v3_users (id INT, name STRING)
USING iceberg
LOCATION 'file:///tmp/sail/iceberg_v3_users'
TBLPROPERTIES ('format-version' = '3');
```

To upgrade an existing table, change the same property:

```sql
ALTER TABLE users SET TBLPROPERTIES ('format-version' = '3');
```

The [format version reference](./features#format-versions) describes the available features in each version.

## Schema Evolution

Set `mergeSchema` during an append or overwrite to add fields or apply supported type promotions. For the `users` table from the basic Python example, this append adds an `age` column:

```python
path = "file:///tmp/sail/users"
df = spark.createDataFrame([(3, "Carol", 30)], "id INT, name STRING, age INT")
df.write.format("iceberg").mode("append").option("mergeSchema", "true").save(path)
```

Supported promotions include `INT` to `BIGINT`, `FLOAT` to `DOUBLE`, and greater decimal precision with the same scale. To replace the schema instead, use `overwriteSchema` with a full overwrite:

```python
df = spark.createDataFrame([(1, "Alice")], "id BIGINT, name STRING")
df.write.format("iceberg").mode("overwrite").option("overwriteSchema", "true").save(path)
```

## Scoped Overwrite

For the identity-partitioned `metrics` table, a predicate overwrite replaces only the 2025 partition:

```python
from pyspark.sql import functions as F

replacement = spark.createDataFrame([(2025, 3.0)], "year INT, value FLOAT")
replacement.writeTo("metrics").overwrite(F.col("year") == 2025)
```

To replace every partition present in the input, use dynamic partition overwrite:

```python
replacement.writeTo("metrics").overwritePartitions()
```

Both operations leave other partitions intact. An empty input makes a dynamic overwrite a no-op.

## DML Operations

By default, Sail uses copy-on-write for `DELETE`, `UPDATE`, and `MERGE INTO` on format versions 1, 2, and 3. These statements change the `users` table from the SQL example:

```sql
UPDATE users SET name = 'Robert' WHERE id = 2;

DELETE FROM users WHERE id = 1;

MERGE INTO users AS target
USING (SELECT * FROM VALUES (2, 'Bob'), (3, 'Carol') AS s(id, name)) AS source
ON target.id = source.id
WHEN MATCHED THEN UPDATE SET name = source.name
WHEN NOT MATCHED THEN INSERT (id, name) VALUES (source.id, source.name);
```

Version 2 merge-on-read `DELETE`, `UPDATE`, and `MERGE` write Parquet position-delete files (with configurable `write.delete.granularity` / `delete-granularity` and `write.delete.target-file-size-bytes` / `target-delete-file-size-bytes`), and row-level concurrency isolation can be configured with `write.delete.isolation-level`, `write.update.isolation-level`, and `write.merge.isolation-level` (`serializable` by default, or `snapshot`).

`MERGE WITH SCHEMA EVOLUTION` adds new top-level or nested struct columns and widens compatible types during a merge:

```sql
MERGE WITH SCHEMA EVOLUTION INTO users AS target
USING (SELECT * FROM VALUES (1, 'Alice', 30), (4, 'Dave', 25) AS s(id, name, age)) AS source
ON target.id = source.id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;
```

For a version 3 table, set each DML operation to merge-on-read through its table property:

```sql
CREATE TABLE iceberg_mor_users (id INT, name STRING)
USING iceberg
LOCATION 'file:///tmp/sail/iceberg_mor_users'
TBLPROPERTIES (
  'format-version' = '3',
  'write.delete.mode' = 'merge-on-read',
  'write.update.mode' = 'merge-on-read',
  'write.merge.mode' = 'merge-on-read'
);

INSERT INTO iceberg_mor_users VALUES (1, 'Alice'), (2, 'Bob'), (3, 'Carol');

UPDATE iceberg_mor_users SET name = 'Alicia' WHERE id = 1;
DELETE FROM iceberg_mor_users WHERE id = 2;

MERGE INTO iceberg_mor_users AS target
USING (SELECT * FROM VALUES (3, 'Caroline'), (4, 'Dave') AS s(id, name)) AS source
ON target.id = source.id
WHEN MATCHED THEN UPDATE SET name = source.name
WHEN NOT MATCHED THEN INSERT (id, name) VALUES (source.id, source.name);

SELECT * FROM iceberg_mor_users ORDER BY id;
```

The final query returns `(1, 'Alicia')`, `(3, 'Caroline')`, and `(4, 'Dave')`. Version 3 merge-on-read records deleted row positions in Puffin deletion vectors and writes replacement data files for updated rows. See [DML operations](./features#dml-operations) for the supported modes.

## Time Travel

Time travel selects an Iceberg snapshot by ID, timestamp, or an existing branch or tag. A timestamp selects the snapshot that was current at or before that time. Timestamp reads require a populated `snapshot-log` and fail if no entry exists at or before the requested time. You cannot combine time travel with `start-snapshot-id` or `end-snapshot-id`.

```python
df = spark.read.format("iceberg").option("versionAsOf", "123").load(path)
df = spark.read.format("iceberg").option("timestampAsOf", "2025-01-02T03:04:05.678").load(path)
df = spark.read.format("iceberg").option("branch", "main").load(path)
df = spark.read.format("iceberg").option("versionAsOf", "release_1").load(path)
```

Choose one selector per read. Prefer Spark's built-in `versionAsOf` and `timestampAsOf` options for new code. For compatibility with older Apache Iceberg Spark runtimes (Spark 3.5 and 4.0), Sail also accepts the legacy `as-of-timestamp` option (milliseconds since the Unix epoch, e.g. `1735787045678` for the UTC instant above), as well as `snapshot-id` / `snapshotId` and `tag`; Apache Iceberg removed these legacy options in Spark 4.1+.

Use `start-timestamp` and `end-timestamp` only in the `options` map for `system.create_changelog_view`. The changelog excludes the starting commit and includes the ending commit. If the end timestamp precedes the first snapshot, Sail returns an empty changelog even when you specify a starting snapshot ID.

For catalog-backed tables, read and write by table name so Sail follows the catalog metadata pointer. See [catalogs and maintenance](./features#catalogs-and-maintenance) for details.

Create a tag for the current snapshot of the populated SQL `users` table and read it by name:

```sql
ALTER TABLE users CREATE TAG release_1;
SELECT * FROM users VERSION AS OF 'release_1';
ALTER TABLE users DROP TAG release_1;
```

## Writing to an Audit Branch

Create a branch from the current snapshot, write a row, and inspect it before advancing `main`:

```sql
ALTER TABLE users CREATE BRANCH audit;
INSERT INTO users.branch_audit VALUES (5, 'Eve');
SELECT * FROM users.branch_audit WHERE id = 5;
CALL system.fast_forward('users', 'main', 'audit');
```

The insert advances only `audit`. The fast-forward succeeds if the head of `main` is an ancestor of the audit snapshot.

## Incremental Append Scans

Use `start-snapshot-id` to read rows appended after a snapshot. Set `end-snapshot-id` to include appends through a particular snapshot, or omit it to read through the current snapshot. Both options take snapshot IDs. To read through a branch head, pass its snapshot ID as the end. A branch name alone leaves the endpoint on `main`.

The following example records the head of `main` on the populated SQL `users` table, appends a row, and reads the new data.

```python
start = spark.sql("SELECT snapshot_id FROM users.refs WHERE name = 'main'").first().snapshot_id
spark.sql("INSERT INTO users VALUES (6, 'Frank')")
rows = spark.read.format("iceberg").option("start-snapshot-id", start).load("users")
rows.show()
```

The start must be a strict ancestor of the end. Equal IDs and unrelated branches raise an error. A range containing only deletes, overwrites, or compaction returns no rows. Appends remain visible even if a later snapshot in the range removed those rows. The result uses the current table schema.

## Changelog Views

Use `system.create_changelog_view` to inspect row-level inserts, deletes, and updates across a snapshot or timestamp range:

```sql
CALL system.create_changelog_view(
  table => 'users',
  changelog_view => 'users_updates',
  options => map('start-snapshot-id', '<start_id>', 'end-snapshot-id', '<end_id>'),
  compute_updates => true,
  identifier_columns => array('id')
);

SELECT id, name, _change_type, _change_ordinal, _commit_snapshot_id
FROM users_updates
ORDER BY _change_ordinal, id;
```

## Hidden File Metadata Columns

Select `_file`, `_pos`, and `_spec_id` on Parquet Iceberg tables to inspect each row's source file path, 0-based row position, and partition spec ID:

```sql
SELECT id, _file, _pos, _spec_id
FROM users
ORDER BY id;
```

## Metadata and Maintenance

Inspect snapshots, partitions, position deletes, historical metadata tables, and compact the SQL `users` table:

```sql
SELECT snapshot_id, committed_at FROM users.snapshots;
SELECT * FROM users.refs;
SELECT partition.year, record_count, file_count, position_delete_file_count
FROM metrics.partitions;
SELECT file_path, pos, delete_file_path
FROM iceberg_mor_users.position_deletes;
SELECT file_path, record_count
FROM users.data_files VERSION AS OF 'release_1';
CALL system.ancestors_of(table => 'users');
CALL system.rewrite_data_files(
  table => 'users',
  options => map('rewrite-all', 'true')
);
```

By default, `rewrite_data_files` compacts Parquet files on `main` using binpack and the table's current partition spec. Use `strategy => 'sort'` to apply the table's default sort order, or specify `sort_order` for this rewrite. Each file group is sorted independently. The `where` predicate selects files that may contain matching rows, and the rewrite keeps all live rows in those files.

```sql
CALL system.rewrite_data_files(
  table => 'users',
  sort_order => 'name ASC NULLS LAST, id DESC',
  where => 'id >= 3',
  options => map('rewrite-all', 'true')
);
```

To cluster rows by both columns using Z-order, replace the sort expression with `sort_order => 'zorder(name, id)'`. A custom order leaves the table's default sort order unchanged.

To compact a named branch such as `audit` using an earlier partition spec, pass the branch name and an existing spec ID. The following example assumes spec 0 still exists.

```sql
CALL system.rewrite_data_files(
  table => 'users',
  branch => 'audit',
  options => map('rewrite-all', 'true', 'output-spec-id', '0')
);
SELECT spec_id, file_path FROM users.files VERSION AS OF 'audit';
SELECT * FROM users.branch_audit;
```

Only `audit` advances. The table's default partition spec stays the same. You can also select the branch with `table => 'users.branch_audit'`. An explicit `branch` argument takes precedence.

By default, Sail commits all rewritten groups together. To keep progress if a later group fails, enable partial progress. Each successful batch creates a snapshot on the selected branch.

```sql
CALL system.rewrite_data_files(
  table => 'users',
  branch => 'audit',
  options => map(
    'partial-progress.enabled', 'true',
    'partial-progress.max-commits', '4',
    'partial-progress.max-failed-commits', '0',
    'remove-dangling-deletes', 'true'
  )
);
```

The default limit is 10 rewrite commits. The failure limit defaults to the commit limit. Sail checks it after processing the groups, so earlier snapshots remain readable even if the call raises an error. The result reports input files from failed rewrites in `failed_data_files_count`.

Iceberg counts the difference between the smaller of the group count and the commit limit and the number of successful commits. This can include a shortfall from rounding the batch size up. For example, with four groups and a limit of three commits, Sail creates two batches of two groups. A failure limit of zero raises an error even if both commits succeed.

If the rewrite creates the first snapshot on a branch after an upgrade to format version 3, that snapshot assigns row IDs to all live files. Sail commits successful groups together to preserve those IDs. The effective commit limit is one, so a successful commit counts as zero failed commits even if some groups failed to rewrite. The result still reports those files in `failed_data_files_count`. An interruption before the commit leaves no partial snapshot. Subsequent rewrites use the configured limit.

If the table is upgraded during a rewrite and groups remain after the first commit that assigns row IDs, Sail stops. Rerun the procedure to finish the remaining work.

With `remove-dangling-deletes`, Sail checks all live files on the selected branch, including files outside the `where` predicate. If any delete files no longer apply, Sail removes their references in a separate snapshot. This cleanup also runs when no data files qualify for rewriting.

A failed rewrite can leave uncommitted data files. Use `remove_orphan_files` after the retention period to reclaim them. Preview eligible files with a dry run.

```sql
CALL system.remove_orphan_files(table => 'users', dry_run => true);
```

Reorder manifests by partition fields, compact position-delete files with partial progress, compute Puffin table and partition statistics, or stage rewritten metadata for table path relocation:

```sql
CALL system.rewrite_manifests(
  table => 'events',
  sort_by => array('event_time_day', 'id_bucket')
);

CALL system.rewrite_position_delete_files(
  table => 'iceberg_mor_users',
  options => map(
    'rewrite-all', 'true',
    'partial-progress.enabled', 'true',
    'partial-progress.max-commits', '4'
  )
);

CALL system.compute_table_stats(table => 'users');
CALL system.compute_partition_stats(table => 'metrics');

CALL system.rewrite_table_path(
  table => 'users',
  source_prefix => 'file:///tmp/sail/users',
  target_prefix => 'file:///tmp/sail/users_copy',
  staging_location => 'file:///tmp/sail/staging'
);
```

After copying every `(source, target)` pair listed in `file_list_location` returned by `rewrite_table_path`, register the relocated table with `CALL system.register_table(...)`.

See the [feature matrix](./features#catalogs-and-maintenance) for other maintenance procedures.
