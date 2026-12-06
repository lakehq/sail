---
title: File Metadata
rank: 6
---

# File Metadata

File-based reads in Sail expose a hidden column named `_metadata`.
It is a non-null struct that describes the file each row was read from,
so you can filter, group, or report by file without adding any extra columns to your data.
The same column is available in Spark, and Sail follows its semantics.

Sail supports the `_metadata` column for the following sources:
Parquet, CSV, JSON, Avro, Arrow, text, and binary files, as well as [Delta Lake](../delta/) tables.
The files can be on the local file system or in an object store such as `s3://`, `s3a://`, `https://`, or `hf://`.
It also works for catalog tables that are backed by these sources.

::: info
Iceberg tables and Python data sources do not expose the `_metadata` column yet.
:::

## Schema

The `_metadata` column has the following fields.

| Field                    | Type      | Description                                                                                                                                                        |
| ------------------------ | --------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `file_path`              | STRING    | The URI of the file. The path is percent-encoded in the same way as `java.net.URI` (for example, a space becomes `%20`, `%` becomes `%25`, and `#` becomes `%23`). |
| `file_name`              | STRING    | The last segment of the encoded path.                                                                                                                              |
| `file_size`              | BIGINT    | The size of the file in bytes.                                                                                                                                     |
| `file_block_start`       | BIGINT    | The byte offset where the file split that contains the row starts. For a whole file, this is `0`.                                                                  |
| `file_block_length`      | BIGINT    | The length in bytes of the file split that contains the row. For a whole file, this is the file size.                                                              |
| `file_modification_time` | TIMESTAMP | The last modification time of the file, with millisecond precision, shown in the session time zone (`spark.sql.session.timeZone`).                                 |

The `file_path` value depends on how the file is read.
For local files, it looks like `file:/abs/path/to/data.parquet`.
For object stores, it keeps the scheme you used to read the data, for example `s3a://bucket/key`.

## Hidden Column Behavior

The `_metadata` column behaves like a hidden column:

- It does not appear in `df.columns`, `df.schema`, or the result of `SELECT *`.
- You must reference it explicitly, for example with `df.select("*", "_metadata")` or `SELECT _metadata FROM ...`.
- It is computed only when your query references it. If you do not use it, Sail does not evaluate it, and the query plan is the same as without the column.
- If the data has a real column named `_metadata`, the real column takes precedence.

## Examples

### PySpark

Add the metadata column to the output of a read:

```python
df = spark.read.parquet("/data/events")

df.select("*", "_metadata").show(truncate=False)
```

Select individual fields:

```python
df.select("_metadata.file_name", "_metadata.file_size").show()
```

Filter rows by file:

```python
from pyspark.sql.functions import col

df.filter(col("_metadata.file_name") == "part-0000.parquet").show()
```

Use `metadataColumn` to get a reference to the hidden column:

```python
meta = df.metadataColumn("_metadata")
df.select("*", meta.file_path).show()
```

Count rows per file:

```python
df.groupBy("_metadata.file_name").count().show()
```

### SQL

Read a path directly and select a metadata field:

```sql
SELECT _metadata.file_path FROM parquet.`/data/path`;
```

Qualify the column with the table alias:

```sql
SELECT t._metadata.file_size FROM my_table AS t;
```

Group by a file:

```sql
SELECT _metadata.file_name, count(*) AS rows
FROM my_table
GROUP BY _metadata.file_name;
```

## Behavior Across Operations

The `_metadata` column is carried through the operations that keep the rows of a file source, in the same way as Spark 4.3.
The table below summarizes what happens to the column after each operation.

| Operation                                                                                       | `_metadata` available?                      |
| ----------------------------------------------------------------------------------------------- | ------------------------------------------- |
| `select`, `withColumn`, `withColumnsRenamed`, `drop`, `toDF`                                    | :white_check_mark:                          |
| `filter` / `where`, `orderBy`, `limit`, `repartition`                                           | :white_check_mark:                          |
| `distinct`, `dropDuplicates`, `SELECT DISTINCT`                                                 | :white_check_mark:                          |
| Window functions, `explode`, `LATERAL VIEW`                                                     | :white_check_mark:                          |
| Table or subquery aliases (`FROM tbl AS t`, `df.alias("t")`, derived tables, `AS t(a, b)`)      | :white_check_mark:                          |
| Use inside an aggregation (`agg(first("_metadata.file_name"))`, `GROUP BY _metadata.file_name`) | :white_check_mark:                          |
| Join with an `ON` condition, cross join                                                         | :white_check_mark: (qualify with the alias) |
| `LEFT SEMI` / `LEFT ANTI` join                                                                  | :white_check_mark: (left side only)         |
| `union`, `unionByName`, `UNION`                                                                 | :x:                                         |
| `intersect`, `except`                                                                           | :x:                                         |
| Aggregation output (after `groupBy().agg()` or `GROUP BY`)                                      | :x:                                         |
| Join on column names (`join(df2, "id")`, `USING`, `NATURAL`)                                    | :x:                                         |
| Temporary views, views, and common table expressions                                            | :x:                                         |

If you reference `_metadata` after an operation that drops it, Sail returns an error, the same as Spark.

For joins with an `ON` condition and cross joins, both sides keep their own `_metadata`.
Qualify the column with the alias of the side you want, for example `a._metadata.file_name` or `b._metadata.file_name`.
An unqualified reference is ambiguous and returns an error.
For an outer join, the `_metadata` of the side without a match is null.

```python
a = spark.read.parquet("/data/orders").alias("a")
b = spark.read.parquet("/data/customers").alias("b")

from pyspark.sql.functions import col

a.join(b, a.customer_id == b.id).select(
    col("a._metadata.file_name").alias("order_file"),
    col("b._metadata.file_name").alias("customer_file"),
)
```

## Input File Functions

The input file functions share the file information with the `_metadata` column:

- `input_file_name()` returns the file URI of the current row.
  For local files, it uses the `file:///abs/path` form, while `_metadata.file_path` uses `file:/abs/path`.
  Otherwise, the two values are the same.
- `input_file_block_start()` returns the start offset of the file split that contains the row.
  This is the same as `_metadata.file_block_start`.
- `input_file_block_length()` returns the length of the file split that contains the row.
  This is the same as `_metadata.file_block_length`.

When there is no file source, for example with `spark.range(...)`, `input_file_name()` returns an empty string and the two block functions return `-1`.

::: warning
Unlike `_metadata`, these functions are not tied to a specific table.
If the input of these functions contains more than one file source, Sail returns the `MULTI_SOURCES_UNSUPPORTED_FOR_EXPRESSION` error.
This happens after a join of any kind, or after `intersect` or `except`.
Use `_metadata` with a qualified name to get the file of a specific side of a join.
:::

## Limitations

The following differences from Spark are known:

- The `row_index` field of the Parquet metadata is not yet available, although Spark provides it.
- The `_metadata` column is not available when a catalog table is read from multiple object stores (for example, registered partitions in different buckets).
- File split sizes, and therefore the values of `file_block_start` and `file_block_length`, follow the file splitting of Sail.
  They do not follow `spark.sql.files.maxPartitionBytes`.
  Row groups may also be assigned to a different split than in Spark.
- Non-ASCII characters in a file path are percent-encoded, while Spark keeps them as they are.
  The characters `[`, `]`, and `|` are not encoded.
