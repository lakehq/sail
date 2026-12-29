---
title: Data Storage
rank: 6
---

# Data Storage

Sail provides a unified interface for reading and writing data across storage systems, including local file systems, cloud object stores, and distributed file systems. You can work with data regardless of its location, using the same Spark APIs.

## Quick Examples

<!--@include: ../_common/spark-session.md-->

```python
# Local file system
df = spark.read.parquet("/path/to/local/data")
df = spark.read.parquet("file:///path/to/local/data")

# Cloud storage
df = spark.read.parquet("s3://bucket/data")
df = spark.read.parquet("azure://container/data")
df = spark.read.parquet("gs://bucket/data")

# In-memory storage
df = spark.read.parquet("memory:///cached/data")

# HTTP/HTTPS endpoints
df = spark.read.json("https://api.example.com/data.json")

# Create tables from any storage
spark.sql("""
CREATE TABLE my_table (id INT, name STRING)
USING parquet
LOCATION 's3://bucket/path/to/data'
""")
```

## Storage Support Matrix

The table summarizes supported (:white_check_mark:) and unsupported (:x:) storage features for reading and writing data. It also lists features on the roadmap (:construction:).

| Storage                                   | Read Support       | Write Support      |
| ----------------------------------------- | ------------------ | ------------------ |
| [File Systems](./fs)                      | :white_check_mark: | :white_check_mark: |
| [Memory](./memory)                        | :white_check_mark: | :white_check_mark: |
| [AWS S3](./s3)                            | :white_check_mark: | :white_check_mark: |
| [Cloudflare R2](./s3)                     | :white_check_mark: | :white_check_mark: |
| [Aliyun OSS](./s3#aliyun-oss)             | :white_check_mark: | :white_check_mark: |
| [Azure Data Lake Storage (ADLS)](./azure) | :white_check_mark: | :white_check_mark: |
| [Azure Blob Storage](./azure)             | :white_check_mark: | :white_check_mark: |
| [Google Cloud Storage](./gcs)             | :white_check_mark: | :white_check_mark: |
| [HDFS](./hdfs)                            | :white_check_mark: | :white_check_mark: |
| [Hugging Face](./hf)                      | :white_check_mark: | :x:                |
| HTTP/HTTPS                                | :white_check_mark: | :white_check_mark: |
| JDBC                                      | :x:                | :x:                |

## Cloud Storage Client Timeouts

Set the environment variables for your storage provider before starting Sail.
Each setting is independent and accepts a duration with a unit, such as `45s` or `2m`.
Unset variables keep the client defaults.

| Timeout                                       | Default  | S3                      | Google Cloud Storage       | Azure                     |
| --------------------------------------------- | -------- | ----------------------- | -------------------------- | ------------------------- |
| Entire request, including the response body   | `30s`    | `AWS_TIMEOUT`           | `GOOGLE_TIMEOUT`           | `AZURE_TIMEOUT`           |
| Single read, reset after each successful read | Disabled | `AWS_READ_TIMEOUT`      | `GOOGLE_READ_TIMEOUT`      | `AZURE_READ_TIMEOUT`      |
| Connection setup                              | `5s`     | `AWS_CONNECT_TIMEOUT`   | `GOOGLE_CONNECT_TIMEOUT`   | `AZURE_CONNECT_TIMEOUT`   |
| Idle connection in the pool                   | `90s`    | `AWS_POOL_IDLE_TIMEOUT` | `GOOGLE_POOL_IDLE_TIMEOUT` | `AZURE_POOL_IDLE_TIMEOUT` |

For example, to allow up to 10 minutes per S3 request while limiting each read to 60 seconds, set both variables.

```bash
export AWS_TIMEOUT="600s"
export AWS_READ_TIMEOUT="60s"
```

In [Kubernetes cluster mode](../deployment/kubernetes.md#overriding-the-default-pod-spec),
workers inherit these settings from the server unless you override them in the worker container's `env` list.

## Special URL Handling

Some HTTPS URLs are automatically recognized as cloud storage:

- **S3**: URLs containing `amazonaws.com`, `r2.cloudflarestorage.com`, or Aliyun OSS S3-compatible endpoints such as `<bucket>.s3.oss-<region>.aliyuncs.com` and `s3.oss-<region>.aliyuncs.com`.
- **Azure**: URLs containing `dfs.core.windows.net`, `blob.core.windows.net`, `dfs.fabric.microsoft.com`, or `blob.fabric.microsoft.com`.

These URLs will use the appropriate cloud storage backend instead of the generic HTTP store.
