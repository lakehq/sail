---
title: AWS Glue
rank: 4
---

# AWS Glue Data Catalog

The AWS Glue catalog provider in Sail allows you to connect to an external [AWS Glue Data Catalog](https://aws.amazon.com/glue/).

## Options

You can configure the AWS Glue catalog using the following options.

- `type` (required): The catalog provider. Set this option to `glue`.
- `name` (required): The catalog name.
- `catalog_id` (optional): The AWS Glue Data Catalog ID. If this option is not set, AWS uses the account ID associated with the active credentials.
- `region` (optional): The AWS region. Set this option to a region such as `us-east-1`. If it is not set, AWS uses the default region from the AWS credential provider chain.
- `endpoint_url` (optional): The custom endpoint URL for Glue and Lake Formation.
- `vended_credentials` (optional): Set this option to `true` to request temporary S3 credentials from AWS Lake Formation. The default is `false`.

See [Common Options](./index.md#common-options) for caching and other common options.

You can use any AWS credential provider supported by the AWS SDK to authenticate with AWS Glue.

The catalog option `endpoint_url` overrides the endpoint for both Glue and Lake Formation.
If the services use separate endpoints, omit `endpoint_url` and set the [AWS SDK service-specific endpoints](https://docs.aws.amazon.com/sdkref/latest/guide/feature-ss-endpoints.html) with `AWS_ENDPOINT_URL_GLUE` and `AWS_ENDPOINT_URL_LAKEFORMATION`.

## Lake Formation credentials

Register the S3 location with Lake Formation using a [custom IAM role](https://docs.aws.amazon.com/lake-formation/latest/dg/initial-lf-config.html) that can access the table data.
Enable [full table access](https://docs.aws.amazon.com/lake-formation/latest/dg/full-table-credential-vending.html) and grant the role running Sail the required Lake Formation table permissions.
In the IAM policy for that role, allow the [Lake Formation actions](https://docs.aws.amazon.com/service-authorization/latest/reference/list_lakeformation.html) `lakeformation:GetDataAccess` and `lakeformation:GetTemporaryGlueTableCredentials`.
For [shared tables](https://docs.aws.amazon.com/emr/latest/ManagementGuide/lake-formation-unfiltered-ec2-access.html), enable full table access in both the producer and consumer accounts for cross-account access and in both regions for cross-region access.
Set `vended_credentials=true` on the Glue catalog.

```bash
export SAIL_CATALOG__LIST='[{type="glue", name="sail", region="us-west-2", vended_credentials=true}]'
```

For S3 tables that Glue reports as registered with Lake Formation, Sail calls [GetTemporaryGlueTableCredentials](https://docs.aws.amazon.com/lake-formation/latest/APIReference/API_GetTemporaryGlueTableCredentials.html) with `SELECT` for reads and `ALL` for writes.
Sail caches and refreshes the temporary credentials for the table location within the session.
Sail does not support Lake Formation row, column, or cell filters.

Grant the role `glue:GetDatabase` to resolve database resource links.
When Glue omits `TargetTable.Region` for a registered S3 table, Sail calls [GetDatabase](https://docs.aws.amazon.com/glue/latest/webapi/API_GetDatabase.html) to discover the target catalog, database, and region.
Sail uses the region from `TargetTable.Region` first, then `TargetDatabase.Region`, then the configured Glue region.
If [Glue follows a cross-region link](https://docs.aws.amazon.com/lake-formation/latest/dg/resource-links-glue-apis.html) and omits both region fields, configure a catalog in the target region and query the target database directly.

Sail chooses credentials by S3 path across the session. The longest matching prefix takes precedence, and vended credentials take priority for equal prefixes.
An unregistered table or a table in another catalog can therefore use vended credentials if its location overlaps a registered prefix.
When no prefix matches, Sail uses the configured or ambient storage credentials.
Sail can also fall back to those credentials if Lake Formation denies or fails to issue credentials.
To enforce Lake Formation permissions, restrict direct S3 access for the role running Sail.

## Delta Lake and Iceberg DDL

AWS Glue supports `CREATE TABLE`, `CTAS`, `CREATE TABLE ... LIKE`, atomic `REPLACE TABLE` / `CREATE OR REPLACE TABLE` (with or without `AS SELECT`), `DROP TABLE` (without `PURGE`), and `ALTER TABLE ... RENAME TO` (same- and cross-database via `CreateTable` + `DeleteTable`; tables with registered Glue partitions cannot be renamed) for both Delta Lake and Iceberg.

`ALTER TABLE` supports table properties, `SET LOCATION`, column evolution (`ADD`/`DROP`/`RENAME`/`REPLACE COLUMNS`, `COMMENT`, `FIRST`/`AFTER`, `DROP NOT NULL`, `COMMENT ON TABLE/COLUMN`), top-level and nested column type widening, top-level column defaults, and Delta-specific `CLUSTER BY`, `CHECK` constraints, and `SYNC IDENTITY`. Iceberg maintenance procedures including `expire_snapshots` and `remove_orphan_files` also work with Glue-backed tables. See the [lakehouse DDL support matrix](./index.md#lakehouse-ddl) for details.

## Examples

This example uses the AWS credential provider chain with a catalog in `us-west-2`.

```bash
export SAIL_CATALOG__LIST='[{type="glue", name="sail", region="us-west-2"}]'
```

This example selects an AWS Glue Data Catalog by ID.

```bash
export SAIL_CATALOG__LIST='[{type="glue", name="sail", catalog_id="123456789012", region="us-west-2"}]'
```

This example uses a custom endpoint, such as a LocalStack instance.

```bash
export SAIL_CATALOG__LIST='[{type="glue", name="sail", region="us-east-1", endpoint_url="http://localhost:4566"}]'
```

This example enables shared caching for database and table listings.

```bash
export SAIL_CATALOG__LIST='[{type="glue", name="sail", region="us-west-2", database_cache_type="global", database_cache_size=100, database_cache_ttl_secs=3600, table_cache_type="global", table_cache_size=1000, table_cache_ttl_secs=3600}]'
```

This example uses a session-scoped database cache, which is private to one session.

```bash
export SAIL_CATALOG__LIST='[{type="glue", name="sail", region="us-west-2", database_cache_type="session"}]'
```
