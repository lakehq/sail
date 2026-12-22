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

## External Table Metadata and Updates

Unity Catalog distinguishes between **managed** and **external** tables for metadata ownership:

- **Managed catalog-managed Delta tables**: Unity Catalog acts as the commit coordinator. Data writes and DDL (`ALTER TABLE`, `COMMENT ON`, `CREATE OR REPLACE`) commit atomically through the catalog's Delta commit API (`POST /delta/v1/catalogs/{catalog}/schemas/{schema}/tables/{table}` with `add-commit`, or the legacy `/delta/preview/commits` endpoint).
- **External Delta tables**: The Delta transaction log (`_delta_log/`) at the table's storage location is the authoritative source of truth for schema, column metadata, table properties, comments, protocol, constraints, and domain metadata.

### Supported Operations on External Delta Tables

When Sail executes `ALTER TABLE` or `COMMENT ON` on an external Delta table (including `ADD`/`DROP`/`RENAME`/`ALTER` column, `REPLACE COLUMNS`, `SET`/`UNSET TBLPROPERTIES`, `COMMENT ON TABLE`/`COLUMN`, `ADD`/`DROP CONSTRAINT`, `CLUSTER BY`, and `SYNC IDENTITY`):

1. Sail commits the change to the authoritative `_delta_log/` on storage.
2. Sail then synchronizes the updated Delta metadata to Unity Catalog when the server supports external Delta table updates over the Unity Catalog Delta REST API (`/delta/v1`):

| Server Capability                                                                                                                                                                                      | Catalog Sync Path                                                                                                                                                                                                                                                             | Behavior                                                                                                                                                                                                                                                                                                                                                          |
| ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Unity Catalog Delta REST API with external table support (for example, OSS Unity Catalog `v0.7.0+`)                                                                                                    | `POST /delta/v1/catalogs/{catalog}/schemas/{schema}/tables/{table}` (`set-columns`, `set-properties`, `remove-properties`, `set-table-comment`, `set-protocol`, `set-domain-metadata`, `remove-domain-metadata`, `set-partition-columns`, `update-metadata-snapshot-version`) | Syncs schema, properties, comments, protocol, clustering metadata, and snapshot version to Unity Catalog immediately after the Delta log commit. Changes are visible on both `/delta/v1` and `/tables/{full_name}`. Genuine catalog failures (authentication, permission denial, missing table, conflict, or schema validation rejection) are surfaced as errors. |
| Managed-only Unity Catalog Delta REST API (servers where `/delta/v1` only accepts managed Delta tables, and where `PATCH /tables/{full_name}` also rejects Delta metadata edits from external engines) | Delta log only (`_delta_log/`)                                                                                                                                                                                                                                                | Sail only calls `/delta/v1` for Delta metadata updates; when it detects that `/delta/v1` does not accept external-table metadata writes, it completes the operation as Delta-log-only without failing the committed alter.                                                                                                                                        |
| Legacy Unity Catalog API without `/delta/v1` (for example, OSS Unity Catalog `v0.4.0` or Unity-compatible endpoints without `/delta/v1`)                                                               | Delta log only (`_delta_log/`)                                                                                                                                                                                                                                                | Sail only calls `/delta/v1` for Delta metadata updates, and legacy servers provide no external Delta metadata update endpoint (`PATCH /tables/{full_name}` returns `405` or `501`); Sail commits to `_delta_log/` only.                                                                                                                                           |

### Metadata Reads and Refresh Behavior

- Sail reads the schema and table properties of external Delta tables from `_delta_log/` for `DESCRIBE TABLE` and `SHOW TBLPROPERTIES`. Comments supplied by the catalog may be stale if the catalog has not refreshed its copy.
- Before publishing a change, Sail checks the catalog's last metadata version and uses its ETag when available to detect concurrent updates. A synchronization conflict leaves the Delta log commit intact. Check the log before retrying the operation. A subsequent external Delta ALTER can reconcile missed changes, including a retry of an unchanged column type or default. When Unity has no last metadata version, Sail limits recovery of no-op retries and removed user properties to 64 recent log versions. Sail ignores changes made before registration and preserves catalog-only properties. If a removal may predate registration and Unity supplies neither a version nor a creation time, Sail reports a conflict. A catalog refresh may be needed if log history is unavailable or inconclusive.
- External catalog explorers or compute engines that read cached external table metadata from Unity Catalog instead of `_delta_log/` may observe stale metadata after external-engine DDL on servers that do not accept external `/delta/v1` updates. On platforms that support it, run `REPAIR TABLE <table> SYNC METADATA` (or `MSCK REPAIR TABLE <table> SYNC METADATA`) to refresh the catalog's cached metadata from `_delta_log/`.

### Unsupported Alter Operations

- `ALTER TABLE ... SET LOCATION` is rejected with an unsupported error on Unity Catalog tables.
- `ALTER TABLE` metadata mutations (`ADD`/`DROP`/`ALTER` column, `SET`/`UNSET TBLPROPERTIES`, `COMMENT ON`) on non-Delta external tables (such as Parquet, CSV, or JSON) are rejected with an unsupported error, because Unity Catalog does not expose a general-purpose schema/property update endpoint for non-Delta tables.

## Example

```bash
export UNITY_ALLOW_HTTP_URL='false'
export SAIL_CATALOG__LIST='[{type="unity", name="sail", uri="https://catalog.example.com", default_catalog="meow", token="..."}]'
```
