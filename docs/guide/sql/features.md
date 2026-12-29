---
title: Supported Features
rank: 1
---

# Supported Features

This page presents a high-level overview of supported Spark SQL features.

## Literals

Sail supports all Spark SQL literal syntax. Please refer to the [Literals](./literals/) guide for more details.

## Data Types

See the [Data Types](./data-types/) guide for supported types and the [compatibility table](./data-types/compatibility) for Spark Connect restrictions.

## Expressions

Sail supports most Spark SQL expression syntax, including unary and binary operators, predicates, and `CASE` expressions.

Sail supports most Spark SQL functions. The effort to reach full function parity with Spark is tracked in
[this GitHub issue](https://github.com/lakehq/sail/issues/398).

## Statements

### Data Retrieval (Query)

The following table lists the supported clauses in the `SELECT` statement.

| Clause                            | Supported                    |
| --------------------------------- | ---------------------------- |
| `FROM <relation>`                 | :white_check_mark:           |
| `FROM <format>.<path>` (files)    | :white_check_mark:           |
| `WHERE`                           | :white_check_mark:           |
| `GROUP BY`                        | :white_check_mark:           |
| `HAVING`                          | :white_check_mark:           |
| `ORDER BY`                        | :white_check_mark:           |
| `OFFSET`                          | :white_check_mark:           |
| `LIMIT`                           | :white_check_mark:           |
| `JOIN`                            | :white_check_mark:           |
| `UNION`                           | :white_check_mark:           |
| `INTERSECT`                       | :white_check_mark:           |
| `EXCEPT` / `MINUS`                | :white_check_mark:           |
| `WITH` (common table expressions) | :white_check_mark:           |
| `VALUES` (inline tables)          | :white_check_mark:           |
| `OVER <window>`                   | :white_check_mark:           |
| `/*+ ... */` (hints)              | :white_check_mark: (partial) |
| `CLUSTER BY`                      | :construction:               |
| `DISTRIBUTE BY`                   | :construction:               |
| `SORT BY`                         | :white_check_mark:           |
| `PIVOT`                           | :white_check_mark:           |
| `UNPIVOT`                         | :white_check_mark:           |
| `LATERAL VIEW`                    | :white_check_mark:           |
| `LATERAL <subquery>`              | :white_check_mark: (partial) |
| `TABLESAMPLE`                     | :white_check_mark:           |
| `TRANSFORM`                       | :construction:               |

Supported hints include `COALESCE`, `REPARTITION`, and `REPARTITION_BY_RANGE`.

The `EXPLAIN` statement shows the Sail logical and physical plans.

The `DESCRIBE QUERY` statement is not supported yet.

### Data Manipulation

| Statement                           | Supported          |
| ----------------------------------- | ------------------ |
| `INSERT INTO <table>`               | :white_check_mark: |
| `INSERT OVERWRITE <table>`          | :white_check_mark: |
| `INSERT OVERWRITE DIRECTORY <path>` | :white_check_mark: |
| `LOAD DATA`                         | :construction:     |
| `COPY INTO`                         | :construction:     |
| `MERGE INTO`                        | :white_check_mark: |
| `UPDATE`                            | :white_check_mark: |
| `DELETE FROM`                       | :white_check_mark: |

The `COPY INTO`, `MERGE INTO`, `UPDATE`, and `DELETE FROM` statements are not core Spark features.
But some extensions support these statements for lakehouse tables (e.g., Delta Lake).

Sail supports `DELETE`, `UPDATE`, and `MERGE INTO` for Delta Lake and Iceberg tables.
See [Delta Lake DML operations](../sources/delta/features#dml-operations) and [Iceberg DML operations](../sources/iceberg/features#dml-operations) for supported write modes.

### Catalog Management

| Statement               | Supported                    |
| ----------------------- | ---------------------------- |
| `ALTER DATABASE`        | :white_check_mark: (partial) |
| `ALTER TABLE`           | :white_check_mark: (partial) |
| `ALTER VIEW`            | :white_check_mark: (partial) |
| `ANALYZE TABLE`         | :construction:               |
| `COMMENT ON`            | :white_check_mark: (partial) |
| `CREATE DATABASE`       | :white_check_mark:           |
| `CREATE FUNCTION`       | :construction:               |
| `CREATE TABLE`          | :white_check_mark:           |
| `CREATE TEMPORARY VIEW` | :white_check_mark:           |
| `CREATE VIEW`           | :white_check_mark:           |
| `DESCRIBE DATABASE`     | :white_check_mark:           |
| `DESCRIBE FUNCTION`     | :white_check_mark:           |
| `DESCRIBE TABLE`        | :white_check_mark:           |
| `DROP DATABASE`         | :white_check_mark:           |
| `DROP FUNCTION`         | :white_check_mark: (partial) |
| `DROP TABLE`            | :white_check_mark:           |
| `DROP VIEW`             | :white_check_mark:           |
| `REFRESH <path>`        | :construction:               |
| `REFRESH FUNCTION`      | :construction:               |
| `REFRESH TABLE`         | :construction:               |
| `REPAIR TABLE`          | :construction:               |
| `SHOW COLUMNS`          | :white_check_mark:           |
| `SHOW CREATE TABLE`     | :white_check_mark:           |
| `SHOW DATABASES`        | :white_check_mark:           |
| `SHOW FUNCTIONS`        | :white_check_mark:           |
| `SHOW PARTITIONS`       | :white_check_mark: (partial) |
| `SHOW TABLE`            | :white_check_mark:           |
| `SHOW TABLES`           | :white_check_mark:           |
| `SHOW TBLPROPERTIES`    | :white_check_mark:           |
| `SHOW VIEWS`            | :white_check_mark:           |
| `TRUNCATE TABLE`        | :white_check_mark: (partial) |
| `USE [DATABASE]`        | :white_check_mark:           |

`ALTER DATABASE` supports `SET/UNSET DBPROPERTIES` and `SET LOCATION` on Memory and Iceberg REST catalogs. `ALTER VIEW` supports `RENAME TO` on Memory and Iceberg REST catalogs. `COMMENT ON` supports `DATABASE`, `TABLE`, and `COLUMN`.

For Delta Lake, supported `ALTER TABLE` operations include `RENAME TO`, `ADD/DROP/RENAME/REPLACE COLUMNS`, column comments and ordering (`FIRST`/`AFTER`), `DROP NOT NULL`, top-level and nested type widening, `SET/DROP DEFAULT`, `SYNC IDENTITY`, `ADD/DROP CONSTRAINT`, `SET/UNSET TBLPROPERTIES`, `SET LOCATION`, `CLUSTER BY`, and `DROP FEATURE`.
For Iceberg, supported `ALTER TABLE` operations include `RENAME TO`, `ADD/DROP/RENAME/REPLACE COLUMNS`, column comments and ordering (`FIRST`/`AFTER`), `DROP NOT NULL`, top-level and nested type promotion, `SET/DROP DEFAULT`, `SET/UNSET TBLPROPERTIES` (including format-version upgrades), `SET LOCATION`, partition evolution, write ordering and distribution, identifier fields, and branch/tag management.
`CREATE TABLE ... LIKE` and `DROP TABLE ... PURGE` are also supported for compatible catalogs. The available operations vary by [catalog provider](../catalog/#lakehouse-ddl).
See the [Delta Lake](../sources/delta/features#core-table-operations) and [Iceberg](../sources/iceberg/features#core-table-operations) feature checklists for details.

Use `DROP TEMPORARY FUNCTION` to remove a function registered in the current session.
`SHOW PARTITIONS` supports [Delta Lake](../sources/delta/features#maintenance-and-streaming) tables and partitioned catalog file tables (such as AWS Glue and Hive Metastore).
`TRUNCATE TABLE` (including `TRUNCATE TABLE ... PARTITION`) supports managed file tables, [Delta Lake](../sources/delta/features#dml-operations) tables, and [Iceberg](../sources/iceberg/features#dml-operations) tables with identity partitions.

### Configuration Management

| Statement                                    | Supported          |
| -------------------------------------------- | ------------------ |
| `SET key=value`                              | :white_check_mark: |
| `SET TIME ZONE`                              | :white_check_mark: |
| `RESET [key]`                                | :white_check_mark: |
| `SET`, `SET -v`, `SET key` (inspect options) | :construction:     |

In a Spark session, `RESET key` resets one setting and `RESET` resets all session overrides. For native settings, `RESET` restores the startup value. Inspect Spark settings with `spark.conf.get(key)`.

### Artifact Management

| Statement   | Supported |
| ----------- | --------- |
| `ADD FILE`  | :x:       |
| `ADD JAR`   | :x:       |
| `LIST FILE` | :x:       |
| `LIST JAR`  | :x:       |

### Cache Management

| Statement       | Supported      |
| --------------- | -------------- |
| `CACHE TABLE`   | :construction: |
| `CLEAR CACHE`   | :construction: |
| `UNCACHE TABLE` | :construction: |
