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
- `user_agent` (optional): The value of the `User-Agent` header that Sail sends with every request to the Unity Catalog API, and with the requests for an access token. The value is a list of products separated by spaces, each written as `<name>` or `<name>/<version>`, such as `MyPlatform/1.2 MyConnector/0.4`. The default is `Sail/<version> Delta Spark`.

See [Common Options](./index.md#common-options) for caching and other common options.

## Authentication

Each entry in the catalog list can use a different identity. Set the following options directly on that entry.
When more than one method is configured, Sail uses the first matching row.

| Method                            | Catalog options                                                                                               |
| --------------------------------- | ------------------------------------------------------------------------------------------------------------- |
| Bearer token                      | `token`                                                                                                       |
| Microsoft Entra service principal | `client_id`, `client_secret`, `authority_id` (tenant ID), optional `authority_host`                           |
| Workspace OAuth                   | `client_id`, `client_secret`                                                                                  |
| Workload identity                 | `client_id`, `federated_token_file`, `authority_id`, optional `authority_host`                                |
| Azure CLI                         | `use_azure_cli = true`                                                                                        |
| Managed identity                  | `msi_endpoint` or `msi_resource_id`. Use `client_id`, `object_id` or `msi_resource_id` to select an identity. |

When a catalog sets any authentication option, Sail uses only the identity settings in that entry.
For example, an environment token cannot override a catalog's explicit OAuth credentials.
If the entry has no authentication options, Sail checks the environment. Without credentials, Sail sends unauthenticated requests.
See [Unity Catalog Authentication and Authorization](https://docs.unitycatalog.io/server/auth/).

## Environment Variables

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

By default, `vended_credentials = false` and Sail uses its configured storage credentials.
When [credential vending](./index.md#common-options) is enabled, Sail requests temporary storage credentials for reads and writes.

- Managed Delta tables use the Unity Catalog Delta REST API, including its staging endpoint.
- Registered external tables (including Delta) and non-Delta tables use `POST /temporary-table-credentials` with the Unity Catalog table ID and `READ` or `READ_WRITE`.
  Creating an external table can require storage access before registration, when no table ID is available.

Sail supports S3 credentials, Azure SAS tokens and GCS OAuth tokens.
Credentials are scoped to the session and refreshed before expiry.
If the catalog does not issue credentials, Sail tries the storage credentials of the environment.

### Cluster Mode

When Sail runs in the `local-cluster` or `kubernetes-cluster` mode, the driver requests the storage credentials from the catalog, and the workers get them from the driver.

- The driver sends each worker the locations of the tables that the session uses, and a random token of the session, together with the tasks. No storage credentials are sent with the tasks.
- A worker sends the token to the driver to get the storage credentials for a location when it first reads or writes the location, and again before the credentials expire.
- With the token, a worker can get the storage credentials for reading or writing every table that the session has used, as far as the catalog issues them to the user of the session.

## SQL Views

On servers that support Unity Catalog SQL views, Sail can create, query, list and drop persistent views.
`SHOW VIEWS` lists views and `SHOW TABLES` includes both tables and views.
Sail stores the UC catalog and schema used at creation so that unqualified references continue to resolve after the default catalog or database changes.
Sail records the original query column names, case sensitivity, ANSI mode and session time zone using Spark's view properties.
When a source changes, Sail matches the recorded columns by name and casts them to the view's declared types.
Sail supports the default UC schema mode (`COMPENSATION`). Views with other explicit schema modes can be listed but cannot be queried.
Metric views and materialized views appear in view listings. Sail does not support querying or modifying them.
Replacing a view or renaming it within the same schema requires a server that supports the corresponding `PATCH /tables/{full_name}` operation.
Sail leaves the original view in place if the server rejects the update.

## Delta Lake DDL and Maintenance

- **Managed Delta tables (`catalogManaged`)**: Support `CREATE TABLE`, `CTAS`, `CREATE TABLE ... LIKE`, in-place `REPLACE TABLE` / `CREATE OR REPLACE TABLE` (with or without `AS SELECT`), `ALTER TABLE` (column evolution, nested type widening, defaults, `CLUSTER BY`, `ADD`/`DROP CONSTRAINT`, `SYNC IDENTITY`, table properties, and same-schema `RENAME TO`), `COMMENT ON TABLE/COLUMN`, `OPTIMIZE`, `REORG TABLE ... APPLY (PURGE)`, `VACUUM`, and `RESTORE TABLE`. `DROP FEATURE`, `SET LOCATION`, `DROP TABLE ... PURGE`, and `GENERATE symlink_format_manifest` are not supported on catalog-managed tables.
- **External Delta tables**: Support `CREATE TABLE ... LOCATION`, `ALTER TABLE`, `COMMENT ON`, `CLUSTER BY`, `CHECK` constraints, `SYNC IDENTITY`, same-schema `RENAME TO`, and in-place `REPLACE TABLE` (same location, unchanged schema and partitioning). When the Unity Catalog server supports external table updates through the Unity Catalog Delta API, DDL updates sync metadata back to Unity Catalog; on servers without that support, updates commit to the Delta transaction log only. `SET LOCATION` and `ALTER TABLE` on non-Delta external tables are rejected.

See the [Delta Lake DDL support matrix](./index.md#delta-lake) for the full list of supported operations.

## Example

```bash
export UNITY_ALLOW_HTTP_URL='false'
export SAIL_CATALOG__LIST='[{type="unity", name="sail", uri="https://catalog.example.com", default_catalog="meow", token="..."}]'
```
