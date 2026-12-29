---
title: JDBC
rank: 4
---

# JDBC Data Source

Sail provides a database connector exposed under the `jdbc` format name for API parity with vanilla PySpark.
The implementation is based on the Python `connectorx` library.
No actual JDBC driver or JVM is involved.

<!--@include: ../../_common/spark-session.md-->

## Installation

You need to install the `pysail` package with the `jdbc` extra to use the JDBC data source.

```bash
pip install pysail[jdbc]
```

## Quick Start

Register the data source once per Spark session.

```python
from pysail.spark.datasource.jdbc import JdbcDataSource

spark.dataSource.register(JdbcDataSource)
```

Then read from a database using the standard PySpark API.

```python
df = (
    spark.read.format("jdbc")
    .option("url", "jdbc:postgresql://localhost:5432/mydb")
    .option("dbtable", "public.users")
    .option("user", "alice")
    .option("password", "secret")
    .load()
)
```

Alternatively, you can use the `spark.read.jdbc()` shorthand method.

```python
df = spark.read.jdbc(
    "jdbc:postgresql://localhost:5432/mydb",
    "public.users",
    properties={"user": "alice", "password": "secret"},
)
```

## Options

The data source options are consistent with
the [PySpark JDBC documentation](https://spark.apache.org/docs/latest/sql-data-sources-jdbc.html).

| Name                | Required | Default | Description                                                                                                      |
| ------------------- | -------- | ------- | ---------------------------------------------------------------------------------------------------------------- |
| `url`               | Yes      |         | The JDBC URL in the form of `jdbc:<subprotocol>://<host>:<port>/<db>`.                                           |
| `dbtable`           | Yes      |         | The table name, optionally qualified (`<schema>.<table>`). This is mutually exclusive with `query`.              |
| `query`             | Yes      |         | An arbitrary SQL `SELECT` statement. This is mutually exclusive with `dbtable`.                                  |
| `user`              | No       |         | The database username.                                                                                           |
| `password`          | No       |         | The database password.                                                                                           |
| `accessToken`       | No       |         | A Microsoft Entra ID access token for SQL Server. This cannot be combined with `user` or `password`.             |
| `partitionColumn`   | No       |         | The numeric column for range-stride partitioning. This requires `lowerBound`, `upperBound`, and `numPartitions`. |
| `lowerBound`        | No       |         | The lower bound used to calculate the partition stride.                                                          |
| `upperBound`        | No       |         | The upper bound used to calculate the partition stride.                                                          |
| `numPartitions`     | No       | `1`     | The requested number of parallel read partitions.                                                                |
| `fetchsize`         | No       | `0`     | An advisory rows-per-round-trip hint.                                                                            |
| `pushDownPredicate` | No       | `true`  | Whether to push `WHERE` filters to the database.                                                                 |
| `customSchema`      | No       |         | A Spark DDL string to override inferred column types.                                                            |

::: info
Specify exactly one of the two options, `dbtable` or `query`.
:::

## Examples

### Custom SQL Queries

Use `query` instead of `dbtable` to run arbitrary SQL queries:

```python
df = (
    spark.read.format("jdbc")
    .option("url", "jdbc:postgresql://localhost:5432/mydb")
    .option("query", "SELECT id, name FROM users WHERE active = TRUE")
    .option("user", "alice")
    .option("password", "secret")
    .load()
)
```

The `query` and `partitionColumn` options are mutually exclusive. To partition a custom query, wrap it in `dbtable` as a
subquery:

```python{4-5}
df = (
    spark.read.format("jdbc")
    .option("url", "jdbc:postgresql://localhost:5432/mydb")
    .option("dbtable", "(SELECT * FROM events WHERE type='click') AS t")
    .option("partitionColumn", "user_id")
    .option("user", "alice")
    .option("password", "secret")
    .load()
)
```

### Parallel Reads with Range Partitioning

Provide `partitionColumn`, `lowerBound`, `upperBound`, and `numPartitions` together to split the read into parallel ranges. The bounds determine the partition stride. The read includes rows outside the bounds.

Sail uses a single partition when `numPartitions=1` or when the bounds are equal. With distinct bounds and multiple requested partitions, Sail caps the partition count at `upperBound - lowerBound`.

```python
df = (
    spark.read.format("jdbc")
    .option("url", "jdbc:postgresql://localhost:5432/mydb")
    .option("dbtable", "events")
    .option("partitionColumn", "id")
    .option("lowerBound", "1")
    .option("upperBound", "10000000")
    .option("numPartitions", "8")
    .option("user", "alice")
    .option("password", "secret")
    .load()
)
```

You can also pass the same options to `spark.read.jdbc()`, as shown below.

```python
df = spark.read.jdbc(
    "jdbc:postgresql://localhost:5432/mydb",
    "events",
    column="id",
    lowerBound=1,
    upperBound=10_000_000,
    numPartitions=8,
    properties={"user": "alice", "password": "secret"},
)
```

### Schema Override

Use `customSchema` to override column types after reading:

```python
df = (
    spark.read.format("jdbc")
    .option("url", "jdbc:postgresql://localhost:5432/mydb")
    .option("dbtable", "orders")
    .option("customSchema", "amount DECIMAL(18,2), status STRING")
    .option("user", "alice")
    .option("password", "secret")
    .load()
)
```

Columns not listed in `customSchema` retain their inferred types.

### Microsoft Entra ID Authentication

Use `accessToken` to authenticate against SQL Server or Azure SQL with a Microsoft Entra ID access token instead of a username and password.
This requires `connectorx>=0.4.7`.

```python
from azure.identity import DefaultAzureCredential

token = DefaultAzureCredential().get_token("https://database.windows.net/.default").token

df = (
    spark.read.format("jdbc")
    .option("url", "jdbc:mssql://myserver.database.windows.net:1433/mydb?encrypt=true")
    .option("dbtable", "dbo.users")
    .option("accessToken", token)
    .load()
)
```

The URL must not contain a username or password, and must not set `trusted_connection=true`.
Sail does not obtain or refresh the token, so the application must pass a valid token for each read.
See the [ConnectorX documentation](https://sfu-db.github.io/connector-x/databases/mssql.html#microsoft-entra-id-access-token) for more details.
