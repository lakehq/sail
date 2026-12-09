---
title: Arrow Semantics
rank: 3
---

# Arrow Semantics

Sail supports all Arrow data types, including those not supported by JVM Spark.
This improves interoperability with other libraries that use Arrow.
However, since the Spark Connect client is still used,
you need to consider a few limitations when using these data types.

<!--@include: ../../_common/spark-session.md-->

## Data Reading and Writing

Sail allows you to read and write all Arrow data types as long as the data source supports them.
For example, the following operation works in Sail but is not supported in JVM Spark.

```python
spark.sql("SELECT 0::UINT16 AS c").write.parquet("data.parquet")
```

The Arrow schema is stored in the Parquet file metadata.
This allows other libraries that support Arrow to read the data back correctly.
For example, DuckDB will read the data as unsigned 16-bit integers.

If you read the data back in Sail, the data type is preserved.
Note that this behavior is different from JVM Spark, where the data type is changed to **IntegerType** (32-bit signed integer) for the dataset written above.

```python
spark.read.parquet("data.parquet").selectExpr("typeof(c)").show()
```

:::info
We may change this Parquet reading behavior in the future
if it turns out to be important to match the JVM Spark behavior for compatibility reasons.
:::

## Query Results in Python

Sail uses Arrow internally, so all Arrow data types work naturally in the entire query execution process.
For PySpark applications, however, the Spark Connect client library controls how to interpret Arrow data received from the server.
Consider these limitations when data moves from Sail to the PySpark client, such as when you preview query results in Python.

For example, even if a query succeeds in Sail, the following operations may implicitly cast the results to a different type or raise an error because Spark does not support the Arrow type.

```python
spark.sql("SELECT 0::UINT16").collect()
spark.sql("SELECT 0::UINT16").toPandas()
spark.sql("SELECT 0::UINT16").toArrow()
```

You can consider casting the data explicitly to a supported Spark data type before collecting the results in Python.
