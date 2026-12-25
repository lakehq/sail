---
title: Unity Catalog
rank: 3
---

# Unity Catalog

The Unity Catalog provider in Sail allows you to connect to an external catalog that exposes
the [Unity Catalog API](https://docs.unitycatalog.io/).

## Options

Unity Catalog can be configured using the following options.

- `type` (required): The catalog provider. Set this option to `unity`.
- `name` (required): The catalog name.
- `uri` (optional): The base URI of the Unity Catalog API. The default is `http://localhost:8080/api/2.1/unity-catalog`.
- `default_catalog` (optional): The default catalog name. The default is `unity`.
- `token` (optional): The authentication token for the Unity Catalog API. The default is an empty value, which disables authentication. See [Unity Catalog Authentication and Authorization](https://docs.unitycatalog.io/server/auth/) for more information.
- `user_agent` (optional): The value of the `User-Agent` header that Sail sends with every request to the Unity Catalog API, and with the requests for an access token. The value is a list of products separated by spaces, each written as `<name>` or `<name>/<version>`, such as `MyPlatform/1.2 MyConnector/0.4`. The default is `Sail/<version> Delta Spark`.

See [Common Options](./index.md#common-options) for caching and other common options.

## Environment Variables

::: warning
The environment variables only allow configuring one Unity Catalog provider instance per session. We may stop supporting these environment variables in future versions of Sail when we support the options in the catalog provider list.
:::

Sail automatically loads Unity Catalog configuration from environment variables with the following prefixes:

- `DATABRICKS_*`: Databricks-specific configuration.
- `UNITY_*`: Unity Catalog configuration.
- `UC_*`: Short-form Unity Catalog configuration.

The following list shows the supported environment variables and what they configure.

- `DATABRICKS_HOST`, `DATABRICKS_WORKSPACE_URL`, `UNITY_HOST`, `UNITY_WORKSPACE_URL`, `UC_HOST`, `UC_WORKSPACE_URL`

  The URL of the workspace, such as `https://<workspace>.cloud.databricks.com`. The Unity Catalog API path `/api/2.1/unity-catalog` is added if the URL has no path.

- `DATABRICKS_TOKEN`, `DATABRICKS_ACCESS_TOKEN`, `UNITY_ACCESS_TOKEN`, `UC_ACCESS_TOKEN`

  The access token.

- `DATABRICKS_CLIENT_ID`, `UNITY_CLIENT_ID`, `UC_CLIENT_ID`

  The client ID.

- `DATABRICKS_CLIENT_SECRET`, `UNITY_CLIENT_SECRET`, `UC_CLIENT_SECRET`

  The client secret. When the client ID and the client secret are set without the authority ID, the access token is requested from the OAuth endpoint of the workspace (`/oidc/v1/token` at the host of the `uri`).

- `DATABRICKS_AUTHORITY_ID`, `UNITY_AUTHORITY_ID`, `UC_AUTHORITY_ID`

  The authority ID.

- `DATABRICKS_AUTHORITY_HOST`, `UNITY_AUTHORITY_HOST`, `UC_AUTHORITY_HOST`

  The authority host.

- `DATABRICKS_MSI_ENDPOINT`, `UNITY_MSI_ENDPOINT`, `UC_MSI_ENDPOINT`

  The MSI endpoint.

- `DATABRICKS_MSI_RESOURCE_ID`, `UNITY_MSI_RESOURCE_ID`, `UC_MSI_RESOURCE_ID`

  The MSI resource ID.

- `DATABRICKS_OBJECT_ID`, `UNITY_OBJECT_ID`, `UC_OBJECT_ID`

  The object ID.

- `DATABRICKS_FEDERATED_TOKEN_FILE`, `UNITY_FEDERATED_TOKEN_FILE`, `UC_FEDERATED_TOKEN_FILE`

  The federated token file.

- `DATABRICKS_USE_AZURE_CLI`, `UNITY_USE_AZURE_CLI`, `UC_USE_AZURE_CLI`

  Whether to use the Azure CLI to fetch a token.

- `DATABRICKS_ALLOW_HTTP_URL`, `UNITY_ALLOW_HTTP_URL`, `UC_ALLOW_HTTP_URL`

  Whether to allow HTTP URLs.

- `DATABRICKS_USER_AGENT`, `UNITY_USER_AGENT`, `UC_USER_AGENT`

  The value of the `User-Agent` header. See the `user_agent` option.

## Storage Credentials

By default (`vended_credentials = false`; see [Common Options](./index.md#common-options)), Sail does not request vended storage credentials and accesses storage using Sail's configured or ambient storage credentials. When `vended_credentials` is enabled (`true`), for a managed Delta table Sail asks Unity Catalog for temporary storage credentials for the location of the table, and reads and writes the table with these credentials. This applies whether or not the commits of the table are managed by the catalog. Sail does not request storage credentials for external tables, or from a server without the Unity Catalog Delta API. The credentials are only used in the session that requested them, and Sail requests new credentials before they expire. If the catalog does not issue credentials for a table, Sail accesses the location with the storage credentials of the environment.

### Cluster Mode

When Sail runs in the `local-cluster` or `kubernetes-cluster` mode, the driver requests the storage credentials from the catalog, and the workers get them from the driver.

- The driver sends each worker the locations of the tables that the session uses, and a random token of the session, together with the tasks. No storage credentials are sent with the tasks.
- A worker sends the token to the driver to get the storage credentials for a location when it first reads or writes the location, and again before the credentials expire.
- With the token, a worker can get the storage credentials for reading or writing every table that the session has used, as far as the catalog issues them to the user of the session.

## Delta Lake DDL and Maintenance

- **Managed Delta tables (`catalogManaged`)**: Support `CREATE TABLE`, `CTAS`, `CREATE TABLE ... LIKE`, in-place `REPLACE TABLE` / `CREATE OR REPLACE TABLE` (with or without `AS SELECT`), `ALTER TABLE` (column evolution, nested type widening, defaults, `CLUSTER BY`, `ADD`/`DROP CONSTRAINT`, `SYNC IDENTITY`, table properties, and same-schema `RENAME TO`), `COMMENT ON TABLE/COLUMN`, `OPTIMIZE`, `REORG TABLE ... APPLY (PURGE)`, `VACUUM`, and `RESTORE TABLE`. `DROP FEATURE`, `SET LOCATION`, `DROP TABLE ... PURGE`, and `GENERATE symlink_format_manifest` are not supported on catalog-managed tables.
- **External Delta tables**: Support `CREATE TABLE ... LOCATION`, `ALTER TABLE`, `COMMENT ON`, `CLUSTER BY`, `CHECK` constraints, `SYNC IDENTITY`, same-schema `RENAME TO`, and in-place `REPLACE TABLE` (same location, unchanged schema and partitioning). When the Unity Catalog server supports external table updates through the Unity Catalog Delta API, DDL updates sync metadata back to Unity Catalog; on servers without that support, updates commit to the Delta transaction log only. `SET LOCATION` and `ALTER TABLE` on non-Delta external tables are rejected.

See the [Delta Lake DDL support matrix](./index.md#delta-lake) for the full list of supported operations.

## Example

```bash
export UNITY_ALLOW_HTTP_URL='false'
export SAIL_CATALOG__LIST='[{type="unity", name="sail", uri="https://catalog.example.com", default_catalog="meow", token="..."}]'
```
