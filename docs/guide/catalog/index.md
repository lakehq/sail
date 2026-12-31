---
title: Catalog
rank: 7
---

# Catalog

Sail supports various catalog providers to manage your datasets as external tables. Catalogs organize and maintain metadata so you can refer to datasets by table name in SQL queries.

By default, Sail uses a memory catalog provider that stores table metadata in memory for the duration of your session.
You can configure remote catalog providers to persist your table metadata across sessions. This is done using the Sail configuration options.

For example, you can configure memory catalogs using the `catalog.list` option and set the default catalog using the `catalog.default_catalog` option. The configuration can be done via environment variables before starting the Sail server.

```bash
export SAIL_CATALOG__LIST='[{name="c1", type="memory", initial_database=["default"]}, {name="c2", type="iceberg-rest", uri="https://catalog.example.com"}]'
export SAIL_CATALOG__DEFAULT_CATALOG="c1"
```

Then you can interact with the catalogs using the Spark API.

<!--@include: ../_common/spark-session.md-->

```python
spark.catalog.listCatalogs()
spark.catalog.currentCatalog()
spark.catalog.listTables()
spark.catalog.setCurrentCatalog("c2")
```

You can also interact with catalogs using SQL statements.

```sql
-- show the current catalog
SELECT current_catalog()
-- show tables in the current catalog
SHOW TABLES
```

The next few pages describe the different catalog providers supported by Sail and how to configure them.

## Common Options

All remote catalog providers (excluding the [Memory catalog](./memory)) support the following common options for caching catalog listings and enabling vended storage credentials.

- `database_cache_type` (optional): The scope of the database listing cache. Valid values are `none`, `global`, which shares the cache across sessions, and `session`, which keeps the cache private to one session. The default is `none`.
- `database_cache_size` (optional): The maximum number of entries in the database listing cache. Set this option to `0` for an unbounded cache.
- `database_cache_ttl_secs` (optional): The time-to-live for cached database listings. Set this option in seconds. Set it to `0` to disable expiration.
- `table_cache_type` (optional): The scope of the table listing cache. Valid values are `none`, `global`, and `session`. The default is `none`.
- `table_cache_size` (optional): The maximum number of entries in the table listing cache. Set this option to `0` for an unbounded cache.
- `table_cache_ttl_secs` (optional): The time-to-live for cached table listings. Set this option in seconds. Set it to `0` to disable expiration.
- `view_cache_type` (optional): The scope of the view listing cache. Valid values are `none`, `global`, and `session`. The default is `none`.
- `view_cache_size` (optional): The maximum number of entries in the view listing cache. Set this option to `0` for an unbounded cache.
- `view_cache_ttl_secs` (optional): The time-to-live for cached view listings. Set this option in seconds. Set it to `0` to disable expiration.
- `vended_credentials` (optional): Whether to request and use temporary storage credentials vended by the catalog server for table reads and writes (for catalog providers that support credential vending). When set to `false`, Sail ignores vended storage credentials and accesses storage using Sail's configured or ambient storage credentials. Catalog providers that do not vend storage credentials ignore this option. The default is `false`.

The listing cache is automatically invalidated when a write operation (like `CREATE TABLE` or `DROP DATABASE`) is performed through Sail.

## Support Matrix

The following catalog providers are available in Sail. Table DDL capabilities are listed below.

| Catalog Provider               |     Supported      |
| ------------------------------ | :----------------: |
| [Memory](./memory)             | :white_check_mark: |
| [Iceberg REST](./iceberg-rest) | :white_check_mark: |
| [Unity Catalog](./unity)       | :white_check_mark: |
| [AWS Glue](./glue)             | :white_check_mark: |
| [OneLake](./onelake)           | :white_check_mark: |
| [Hive Metastore](./hms)        | :white_check_mark: |

## Lakehouse DDL

The following matrices show which Delta Lake and Iceberg DDL operations Sail supports for each catalog provider.
For SQL syntax, see [Delta Lake table DDL](https://docs.delta.io/delta-batch/)
and [Iceberg Spark DDL](https://iceberg.apache.org/docs/latest/spark-ddl/).

:white_check_mark: Supported · :warning: Supported with limitations · :construction: Not supported

`ALTER COLUMN` rows refer to top-level columns unless stated otherwise.
HMS refers to [Hive Metastore](./hms).

### Delta Lake

| DDL operation                                                           |       Memory       |        HMS         |      AWS Glue      |  Iceberg REST  |  Unity (managed)   |  Unity (external)  |    OneLake     |
| ----------------------------------------------------------------------- | :----------------: | :----------------: | :----------------: | :------------: | :----------------: | :----------------: | :------------: |
| `CREATE TABLE [IF NOT EXISTS]`                                          | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: | :white_check_mark: | :white_check_mark: | :construction: |
| `CREATE TABLE ... AS SELECT` (CTAS)                                     | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: | :white_check_mark: | :white_check_mark: | :construction: |
| `CREATE TABLE ... LOCATION` (register existing table)                   | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: |   :construction:   | :white_check_mark: | :construction: |
| `CREATE TABLE ... PARTITIONED BY`                                       | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: | :white_check_mark: | :white_check_mark: | :construction: |
| `CREATE TABLE` with column defaults                                     | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: | :white_check_mark: | :white_check_mark: | :construction: |
| `CREATE TABLE` with generated columns                                   | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: | :white_check_mark: | :white_check_mark: | :construction: |
| `CREATE TABLE` with identity columns                                    | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: | :white_check_mark: | :white_check_mark: | :construction: |
| `CREATE TABLE` with `NOT NULL` columns                                  | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: | :white_check_mark: | :white_check_mark: | :construction: |
| `CREATE TABLE` with table/column comments                               | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: | :white_check_mark: | :white_check_mark: | :construction: |
| `REPLACE TABLE` / `CREATE OR REPLACE TABLE`                             | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: | :white_check_mark: |     :warning:      | :construction: |
| `REPLACE TABLE ... AS SELECT` / `CREATE OR REPLACE TABLE ... AS SELECT` | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: | :white_check_mark: |     :warning:      | :construction: |
| `CREATE TABLE ... LIKE`                                                 | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: | :white_check_mark: | :white_check_mark: | :construction: |
| `DROP TABLE [IF EXISTS]`                                                | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: | :white_check_mark: | :white_check_mark: | :construction: |
| `DROP TABLE ... PURGE` (delete data)                                    |     :warning:      |     :warning:      |   :construction:   | :construction: |   :construction:   |   :construction:   | :construction: |
| `TRUNCATE TABLE` / `TRUNCATE TABLE ... PARTITION`                       | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: | :white_check_mark: | :white_check_mark: | :construction: |
| `ALTER TABLE ... RENAME TO`                                             |     :warning:      | :white_check_mark: | :white_check_mark: | :construction: |     :warning:      |     :warning:      | :construction: |
| `ALTER TABLE ... ADD COLUMNS`                                           | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: | :white_check_mark: | :white_check_mark: | :construction: |
| `ALTER TABLE ... DROP COLUMNS`                                          | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: | :white_check_mark: | :white_check_mark: | :construction: |
| `ALTER TABLE ... RENAME COLUMN`                                         | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: | :white_check_mark: | :white_check_mark: | :construction: |
| `ALTER TABLE ... REPLACE COLUMNS`                                       | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: | :white_check_mark: | :white_check_mark: | :construction: |
| `ALTER/CHANGE COLUMN ... TYPE`                                          | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: | :white_check_mark: | :white_check_mark: | :construction: |
| `ALTER/CHANGE COLUMN ... TYPE` (nested field)                           | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: | :white_check_mark: | :white_check_mark: | :construction: |
| `ALTER COLUMN ... SET DEFAULT`                                          | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: | :white_check_mark: | :white_check_mark: | :construction: |
| `ALTER COLUMN ... DROP DEFAULT`                                         | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: | :white_check_mark: | :white_check_mark: | :construction: |
| `ALTER/CHANGE COLUMN ... COMMENT`                                       | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: | :white_check_mark: | :white_check_mark: | :construction: |
| `ALTER/CHANGE COLUMN ... FIRST/AFTER`                                   | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: | :white_check_mark: | :white_check_mark: | :construction: |
| `ALTER COLUMN ... SET/DROP NOT NULL`                                    |     :warning:      |     :warning:      |     :warning:      | :construction: |     :warning:      |     :warning:      | :construction: |
| `ALTER COLUMN ... SYNC IDENTITY`                                        | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: | :white_check_mark: | :white_check_mark: | :construction: |
| `ALTER TABLE ... ADD CONSTRAINT ... CHECK`                              | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: | :white_check_mark: | :white_check_mark: | :construction: |
| `ALTER TABLE ... DROP CONSTRAINT`                                       | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: | :white_check_mark: | :white_check_mark: | :construction: |
| `ALTER TABLE ... SET TBLPROPERTIES`                                     | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: | :white_check_mark: | :white_check_mark: | :construction: |
| `ALTER TABLE ... UNSET TBLPROPERTIES [IF EXISTS]`                       | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: | :white_check_mark: | :white_check_mark: | :construction: |
| `ALTER TABLE ... SET LOCATION`                                          |     :warning:      |     :warning:      |     :warning:      | :construction: |   :construction:   |   :construction:   | :construction: |
| `COMMENT ON TABLE/COLUMN`                                               | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: | :white_check_mark: | :white_check_mark: | :construction: |
| `CREATE/ALTER TABLE ... CLUSTER BY`                                     | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: | :white_check_mark: | :white_check_mark: | :construction: |
| `ALTER TABLE ... DROP FEATURE [TRUNCATE HISTORY]`                       |     :warning:      |     :warning:      |     :warning:      | :construction: |   :construction:   |     :warning:      | :construction: |
| `CREATE [OR REPLACE] TABLE ... SHALLOW CLONE`                           |     :warning:      |   :construction:   |   :construction:   | :construction: |   :construction:   |   :construction:   | :construction: |
| `CONVERT TO DELTA`                                                      | :white_check_mark: |   :construction:   |   :construction:   | :construction: |   :construction:   |   :construction:   | :construction: |

`DROP FEATURE`, `SYNC IDENTITY`, `SHALLOW CLONE`, and `CONVERT TO DELTA` also support path targets (`` delta.`path` ``, `` parquet.`path` ``, `` iceberg.`path` ``). See [Dropping a table feature](../sources/delta/features#dropping-a-table-feature) and the [Delta Lake feature matrix](../sources/delta/features#dml-operations) for protocol, retention, and storage-authority requirements.

Delta type widening requires `delta.enableTypeWidening=true` and a supported type
promotion. Memory, HMS, Glue, and Unity all support nested type widening. Column
defaults target top-level columns in HMS and Glue. `DROP COLUMNS` and `RENAME COLUMN`
require Delta column mapping. `ALTER COLUMN ... DROP NOT NULL` is supported, while
`SET NOT NULL` cannot tighten an existing nullable column. Identity columns must be
non-partition `BIGINT` columns with a nonzero step. `SET LOCATION` repoints the catalog
to an existing Delta table with matching schema and partition columns without moving
data.

`ALTER TABLE ... RENAME TO` is same-database only on Memory and same-catalog,
same-schema only on Unity Catalog. On AWS Glue, rename uses metadata-only
`CreateTable` followed by `DeleteTable` and rejects tables with registered Glue
partitions.

For external Delta tables in Unity Catalog, `ALTER TABLE`, `COMMENT ON`, `CLUSTER BY`,
and constraint updates sync metadata to Unity Catalog when the server supports external
table updates through the Unity Catalog Delta API, falling back to Delta-log-only
commits on servers without that support. External Unity `REPLACE TABLE` is in-place at
the same location and requires unchanged schema and partitioning. Classic
(non-`catalogManaged`) Unity managed tables also reject schema or partitioning changes
during `REPLACE TABLE`.

### Iceberg

| DDL operation                                                           |       Memory       |        HMS         |      AWS Glue      |    Iceberg REST    |     Unity      |
| ----------------------------------------------------------------------- | :----------------: | :----------------: | :----------------: | :----------------: | :------------: |
| `CREATE TABLE [IF NOT EXISTS]`                                          | :white_check_mark: | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: |
| `CREATE TABLE ... AS SELECT` (CTAS)                                     | :white_check_mark: | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: |
| `CREATE TABLE ... LOCATION` (register existing table)                   | :white_check_mark: | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: |
| `CREATE TABLE ... PARTITIONED BY` (including transforms)                | :white_check_mark: | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: |
| `CREATE TABLE` with column defaults                                     | :white_check_mark: | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: |
| `CREATE TABLE` with `NOT NULL` columns                                  | :white_check_mark: | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: |
| `CREATE TABLE` with table/column comments                               | :white_check_mark: | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: |
| `REPLACE TABLE` / `CREATE OR REPLACE TABLE`                             | :white_check_mark: | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: |
| `REPLACE TABLE ... AS SELECT` / `CREATE OR REPLACE TABLE ... AS SELECT` | :white_check_mark: | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: |
| `CREATE TABLE ... LIKE`                                                 | :white_check_mark: | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: |
| `DROP TABLE [IF EXISTS]`                                                | :white_check_mark: | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: |
| `DROP TABLE ... PURGE` (delete data)                                    |     :warning:      |     :warning:      |   :construction:   |     :warning:      | :construction: |
| `TRUNCATE TABLE`                                                        | :white_check_mark: | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: |
| `TRUNCATE TABLE ... PARTITION`                                          |     :warning:      |     :warning:      |     :warning:      |     :warning:      | :construction: |
| `ALTER TABLE ... RENAME TO`                                             |     :warning:      | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: |
| `ALTER TABLE ... ADD COLUMN(S)`                                         | :white_check_mark: | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: |
| `ALTER TABLE ... DROP COLUMN(S)`                                        | :white_check_mark: | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: |
| `ALTER TABLE ... RENAME COLUMN`                                         | :white_check_mark: | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: |
| `ALTER TABLE ... REPLACE COLUMNS`                                       | :white_check_mark: | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: |
| `ALTER/CHANGE COLUMN ... TYPE`                                          | :white_check_mark: | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: |
| `ALTER/CHANGE COLUMN ... TYPE` (nested field)                           | :white_check_mark: | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: |
| `ALTER COLUMN ... SET DEFAULT`                                          | :white_check_mark: | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: |
| `ALTER COLUMN ... DROP DEFAULT`                                         | :white_check_mark: | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: |
| `ALTER COLUMN ... COMMENT`                                              | :white_check_mark: | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: |
| `ALTER COLUMN ... FIRST/AFTER`                                          | :white_check_mark: | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: |
| `ALTER COLUMN ... DROP NOT NULL`                                        | :white_check_mark: | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: |
| `ALTER TABLE ... SET TBLPROPERTIES`                                     | :white_check_mark: | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: |
| `ALTER TABLE ... UNSET TBLPROPERTIES [IF EXISTS]`                       | :white_check_mark: | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: |
| `ALTER TABLE ... SET TBLPROPERTIES ('format-version' = ...)` (upgrade)  | :white_check_mark: | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: |
| `ALTER TABLE ... SET LOCATION`                                          |   :construction:   | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: |
| `COMMENT ON TABLE/COLUMN`                                               | :white_check_mark: | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: |
| `ALTER TABLE ... ADD PARTITION FIELD`                                   | :white_check_mark: | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: |
| `ALTER TABLE ... DROP PARTITION FIELD`                                  | :white_check_mark: | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: |
| `ALTER TABLE ... REPLACE PARTITION FIELD`                               | :white_check_mark: | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: |
| `ALTER TABLE ... WRITE ORDERED BY`                                      | :white_check_mark: | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: |
| `ALTER TABLE ... WRITE LOCALLY ORDERED BY`                              | :white_check_mark: | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: |
| `ALTER TABLE ... WRITE UNORDERED`                                       | :white_check_mark: | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: |
| `ALTER TABLE ... WRITE DISTRIBUTED BY PARTITION`                        | :white_check_mark: | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: |
| `ALTER TABLE ... SET/DROP IDENTIFIER FIELDS`                            | :white_check_mark: | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: |
| `ALTER TABLE ... CREATE/REPLACE/DROP BRANCH`                            | :white_check_mark: | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: |
| `ALTER TABLE ... CREATE/REPLACE/DROP TAG`                               | :white_check_mark: | :white_check_mark: | :white_check_mark: | :white_check_mark: | :construction: |

Iceberg type promotions permit `INT` to `BIGINT`, `FLOAT` to `DOUBLE`, and decimal
precision increases at the same scale. Memory, HMS, Glue, and Iceberg REST all support
nested type promotion; HMS and Glue restrict column default changes to top-level
columns. Column defaults require format version 3 and typed literals.
`TRUNCATE TABLE ... PARTITION` supports identity partition columns (including nested
struct identity partitions) and rejects transformed partition fields.
`ALTER TABLE ... SET LOCATION` requires a catalog-coordinated Iceberg table (HMS, Glue,
or Iceberg REST) and is not supported for path-based Iceberg tables in Memory.

For [OneLake](./onelake) with `api="iceberg"`, use the Iceberg REST column. OneLake forwards catalog operations to its REST endpoint. Atomic replacement requires the endpoint to accept the staged create or replacement commit.

Iceberg REST operations require server support for the requested endpoints and
format version. See [Iceberg REST table DDL](./iceberg-rest#table-ddl) for registration,
namespace/view DDL, format-version, and data-deletion requirements.
Branch/tag rows include the `IF NOT EXISTS` and `CREATE OR REPLACE` variants and
retention options. See [Writing to an Audit Branch](../sources/iceberg/examples#writing-to-an-audit-branch) for branch-targeted writes.

### Catalog and Storage Requirements

Register an existing table using `CREATE TABLE ... USING delta|iceberg LOCATION '...'`
without a column list. The location must be accessible to Sail. Unity location
registration applies to external Delta tables. Native Iceberg DDL uses an Iceberg
REST catalog connection instead of the Unity table API.

For `DROP TABLE ... PURGE`, Memory deletes local managed table directories (respecting
Iceberg `gc.enabled`) while leaving external table data intact and rejecting non-local
managed locations. HMS passes `delete_data=true` with `ifPurge=TRUE`, purging managed
tables or tables marked `external.table.purge=TRUE`, while Sail-created `EXTERNAL_TABLE`
entries drop metadata only. Glue and Unity reject `PURGE`.
