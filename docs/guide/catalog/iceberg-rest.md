---
title: Iceberg REST
rank: 2
---

# Iceberg REST Catalog

The Iceberg REST catalog provider in Sail allows you to connect to an external catalog that exposes the [Iceberg REST Catalog API](https://iceberg.apache.org/rest-catalog-spec/).

## Options

An Iceberg REST catalog can be configured using the following options.

- `type` (required): The catalog provider. Set this option to `iceberg-rest`.
- `name` (required): The catalog name.
- `uri` (required): The base URI of the Iceberg REST catalog server.
- `warehouse` (optional): The catalog warehouse location.
- `prefix` (optional): The URL-encoded prefix for catalog API endpoints.
- `namespace_separator` (optional): The client-side fallback for the Iceberg REST `namespace-separator` catalog property. Use the separator that the REST server expects, such as `::` or `/`. Sail also accepts URL-encoded values returned by REST servers, such as `%3A%3A` for `::`. If this option is not set or is empty, Sail uses the Iceberg REST default unit separator.
- `rest_page_size` (optional): The maximum number of items requested per page for paginated Iceberg REST list endpoints (equivalent to Iceberg `rest-page-size`). Must be a positive 32-bit integer. If omitted, Sail requests unpaginated listings and automatically falls back to paginated requests if the server enforces a page size limit (such as Apache Polaris with `LIST_PAGINATION_MAX_PAGE_SIZE`).
- `access_delegation` (optional): The value of the `X-Iceberg-Access-Delegation` header sent when loading a table (and when creating or staging a table when `vended_credentials=true`), such as `vended-credentials`. Using temporary S3, Azure ADLS SAS, or Google Cloud Storage OAuth 2.0 credentials vended by the catalog server requires setting `vended_credentials=true` (see [Common Options](./index.md#common-options)). When `vended_credentials=true`, Sail automatically uses vended credentials, refreshes them before they expire, and defaults `access_delegation` to `vended-credentials` unless explicitly overridden (or disabled by setting this option to `none` or leaving it empty). When `vended_credentials=false` (the default), Sail ignores unsolicited `storage-credentials` responses and `/v1/config` `access-delegation` defaults and overrides, and omits this header by default because some servers (such as Apache Polaris) reject it with `403 Forbidden` when credential vending is disabled.
- `bearer_access_token` (optional): The bearer token for authentication. `oauth_access_token` is accepted as a deprecated alias for this option and cannot be specified together with `bearer_access_token`.
- `bearer_access_token_file` (optional): The path to a file that holds the bearer token. This option takes precedence over `bearer_access_token`. Sail reads the token from this file for every request, so it picks up a rotated token, such as a kubelet-projected service account token, without restarting the server. If a request is rejected with `401 Unauthorized`, Sail reloads the file and retries the request once. The file must contain the raw token without the `Bearer ` prefix for the HTTP `Authorization` header. Surrounding whitespace in the file is trimmed. Empty or unreadable files produce an error rather than falling back to other options.
- `oauth_client_id` (optional): The OAuth 2.0 client ID for the client credentials flow. Requires `oauth_client_secret`. Omit this option for secret-only OAuth endpoints, such as Snowflake Horizon Catalog.
- `oauth_client_secret` (optional): The OAuth 2.0 client secret for the client credentials flow, or a secret-only credential such as a Snowflake Horizon Programmatic Access Token (PAT) or key-pair JWT. Sail exchanges the credential for a bearer access token, caches the token in memory, proactively refreshes it before expiration, and invalidates and refreshes it once if a request receives `401 Unauthorized`. OAuth options cannot be combined with `bearer_access_token`, `bearer_access_token_file`, `username`, or `password`.
- `oauth_server_uri` (optional): The OAuth 2.0 token endpoint URI (equivalent to Iceberg `oauth2-server-uri`). Relative URIs are resolved against `uri`. If this option is omitted, Sail defaults to `<uri>/v1/oauth/tokens`. Requires `oauth_client_secret`.
- `oauth_scope` (optional): The OAuth 2.0 `scope` parameter sent in the token request, such as `PRINCIPAL_ROLE:ALL`, `session:role:<ROLE>`, or `catalog`. Requires `oauth_client_secret`.
- `oauth_audience` (optional): The OAuth 2.0 `audience` parameter sent in the token request. Requires `oauth_client_secret`.
- `oauth_resource` (optional): The OAuth 2.0 `resource` parameter sent in the token request. Requires `oauth_client_secret`.
- `username` (optional): The user name for HTTP Basic authentication, which some REST catalog servers, such as Apache Gravitino, accept instead of a token. Must be set together with `password`.
- `password` (optional): The password for HTTP Basic authentication. Sail sends `Authorization: Basic <base64(username:password)>`. Basic authentication cannot be combined with bearer token or OAuth options.
- `sigv4_enabled` (optional): Whether to sign every request with [AWS Signature Version 4](https://docs.aws.amazon.com/IAM/latest/UserGuide/reference_sigv.html) (SigV4). Use this option for Iceberg REST endpoints that verify SigV4, such as Amazon S3 Tables and RustFS. The default is `false`.
- `signing_region` (optional): The AWS region used for signing, such as `us-east-1`. If this option is not set, Sail resolves the region from the AWS default region provider chain, such as the `AWS_REGION` environment variable or the AWS profile.
- `signing_name` (optional): The service name used for signing. The default is `execute-api`. Use `s3tables` for Amazon S3 Tables and `s3` for RustFS.
- `headers` (optional): A map of custom HTTP headers to send on catalog requests, including `/v1/config` and same-origin OAuth 2.0 token requests (for example `Polaris-Realm` for multi-realm or `polaris.realm-context.require-header=true` Apache Polaris deployments). Reserved headers (`Authorization`, `Proxy-Authorization`, `Host`, `Content-Length`, `Content-Type`, `Transfer-Encoding`, `Connection`, `User-Agent`, `Accept`, `Idempotency-Key`, and `X-Iceberg-Access-Delegation`) cannot be set here.

See [Common Options](./index.md#common-options) for caching and other common options.

## Server Configuration

Sail calls `GET /v1/config` before catalog operations. The final Iceberg REST catalog configuration is merged in this order:

1. Server `defaults`.
2. Sail client configuration.
3. Server `overrides`.

Server overrides take precedence over matching values configured in Sail (except `access-delegation`, which is ignored from `/v1/config` when `vended_credentials=false`). For example, if the REST server returns `namespace-separator` in `overrides`, Sail uses that value to encode multipart namespaces even when `namespace_separator` is configured locally. Configuring `namespace_separator` in Sail does not configure the REST server. The server must already decode the same separator, usually by advertising it from `/v1/config`.

## Table Creation

For `CREATE TABLE` without an explicit `LOCATION`, Sail lets the REST catalog choose the table directory. Staged writes also use the location returned by the catalog. A non-staged `CREATE TABLE AS SELECT` needs a path before it can plan the write, so Sail generates a unique directory to avoid collisions between namespaces that share a warehouse root.

Sail checks the format version and column defaults returned by the catalog. If a catalog accepts a create request but returns a lower version than required or changes the requested defaults, Sail reports an error. For a non-staged create, check the table metadata before retrying. The catalog may already have persisted the table.

## Examples

This example configures an Iceberg REST catalog without authentication.

```bash
export SAIL_CATALOG__LIST='[{type="iceberg-rest", name="sail", uri="https://catalog.example.com"}]'
```

This example uses a bearer token.

```bash
export SAIL_CATALOG__LIST='[{type="iceberg-rest", name="sail", uri="https://catalog.example.com", warehouse="s3://data/warehouse", bearer_access_token="..."}]'
```

This example uses OAuth 2.0 client credentials against the default catalog token endpoint (`<uri>/v1/oauth/tokens`), such as Apache Polaris.

```bash
export SAIL_CATALOG__LIST='[{type="iceberg-rest", name="sail", uri="https://catalog.example.com/api/catalog", warehouse="warehouse", oauth_client_id="...", oauth_client_secret="...", oauth_scope="PRINCIPAL_ROLE:ALL"}]'
```

This example connects to a multi-realm Apache Polaris deployment (or one with `polaris.realm-context.require-header=true`) by sending the `Polaris-Realm` header on both OAuth token requests and catalog API requests.

```bash
export SAIL_CATALOG__LIST='[{type="iceberg-rest", name="polaris", uri="https://catalog.example.com/api/catalog", warehouse="warehouse", oauth_client_id="...", oauth_client_secret="...", oauth_scope="PRINCIPAL_ROLE:ALL", headers={"Polaris-Realm"="PROD_REALM"}, vended_credentials=true}]'
```

This example connects to Snowflake Horizon Catalog using a Programmatic Access Token (PAT) as a secret-only OAuth credential with vended storage credentials enabled. Set `warehouse` to the Snowflake database name. Note that unquoted Snowflake database, schema, and table names are uppercase.

```bash
export SAIL_CATALOG__LIST='[{type="iceberg-rest", name="horizon", uri="https://<org>-<account>.snowflakecomputing.com/polaris/api/catalog", warehouse="ICEBERG_TEST_DB", oauth_client_secret="...", oauth_scope="session:role:DATA_ENGINEER", vended_credentials=true}]'
```

This example uses OAuth 2.0 client credentials with an external authorization server.

```bash
export SAIL_CATALOG__LIST='[{type="iceberg-rest", name="sail", uri="https://catalog.example.com/api/catalog", warehouse="warehouse", oauth_client_id="...", oauth_client_secret="...", oauth_server_uri="https://auth.example.com/oauth2/token", oauth_scope="catalog", oauth_audience="https://catalog.example.com"}]'
```

This example reads a bearer token from a file, such as a kubelet-projected service account token.

```bash
export SAIL_CATALOG__LIST='[{type="iceberg-rest", name="sail", uri="https://catalog.example.com", warehouse="s3://data/warehouse", bearer_access_token_file="/var/run/secrets/tokens/catalog-token"}]'
```

This example uses HTTP Basic authentication.

```bash
export SAIL_CATALOG__LIST='[{type="iceberg-rest", name="sail", uri="https://catalog.example.com", warehouse="s3://data/warehouse", username="...", password="..."}]'
```

This example connects to the Amazon S3 Tables Iceberg REST endpoint with SigV4 authentication. The warehouse is the ARN of the table bucket. The AWS credentials are resolved from the default credential provider chain.

```bash
export SAIL_CATALOG__LIST='[{type="iceberg-rest", name="s3tables", uri="https://s3tables.us-east-1.amazonaws.com/iceberg", warehouse="arn:aws:s3tables:us-east-1:111122223333:bucket/my-table-bucket", sigv4_enabled=true, signing_region="us-east-1", signing_name="s3tables"}]'
```

This example connects to the RustFS Iceberg REST endpoint with SigV4 authentication and static AWS credentials.

```bash
export AWS_REGION="us-east-1"
export AWS_ACCESS_KEY_ID="..."
export AWS_SECRET_ACCESS_KEY="..."
export SAIL_CATALOG__LIST='[{type="iceberg-rest", name="rustfs", uri="http://localhost:9000/iceberg", warehouse="warehouse", access_delegation="none", sigv4_enabled=true, signing_name="s3"}]'
```

This example configures a client-side namespace separator fallback.

```bash
export SAIL_CATALOG__LIST='[{type="iceberg-rest", name="sail", uri="https://catalog.example.com", namespace_separator="::"}]'
```

This example enables vended storage credentials (which defaults `access_delegation` to `vended-credentials`).

```bash
export SAIL_CATALOG__LIST='[{type="iceberg-rest", name="sail", uri="https://catalog.example.com", vended_credentials=true}]'
```

## Table DDL

See the [Iceberg DDL support matrix](./index.md#iceberg) for supported operations.

- Registering an existing table or view (`CALL system.register_table` / `CALL system.register_view`) requires server support for the corresponding register endpoint and access to the metadata file. `CALL system.unregister_table` unbinds a table from the catalog without deleting underlying storage files when the server advertises the unregister endpoint.
- Namespace DDL supports `ALTER DATABASE/NAMESPACE ... SET/UNSET DBPROPERTIES`, `SET LOCATION`, and `COMMENT ON DATABASE/NAMESPACE` on servers that expose the namespace property-update endpoint.
- View DDL supports `ALTER VIEW ... RENAME TO` (same- and cross-namespace) on servers that expose the view-rename endpoint.
- Format upgrades require server support for the target version. Column defaults require Iceberg format version 3 and typed literals.
- `DROP TABLE ... PURGE` requests deletion of the data for the table. Support and deletion behavior depend on the catalog server.
