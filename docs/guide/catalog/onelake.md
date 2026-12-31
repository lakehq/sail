---
title: OneLake
rank: 5
---

# Microsoft OneLake

The OneLake catalog provider in Sail allows you to connect to [Microsoft Fabric OneLake](https://learn.microsoft.com/en-us/fabric/onelake/onelake-overview).

## Options

You can configure a OneLake catalog using the following options.

- `type` (required): The catalog provider. Set this option to `onelake`.
- `name` (required): The catalog name.
- `url` (required): The OneLake item location.
- `api` (optional): The OneLake catalog API. Use `delta` for the Unity Catalog endpoint or `iceberg` for the Iceberg REST catalog endpoint. The default is `iceberg`.
- `bearer_token` (optional): The bearer token for catalog requests and Delta schema directory operations.
- `forward_bearer_token` (optional) allows Sail to reuse `bearer_token` for Delta table storage. It defaults to `false` and requires `api="delta"` with an explicit `bearer_token`.

See [Common Options](./index.md#common-options) for caching and other common options.

The `url` should be in the format <code><SyntaxText raw="<workspace>'/'<item-name>'.'<item-type>" /></code>, or in GUID form as <code><SyntaxText raw="<workspace-id>'/'<item-id>" /></code> without `.<item-type>`.

With `api="iceberg"` (the default), OneLake uses the Iceberg REST catalog surface (including table, view, and namespace DDL supported by the OneLake endpoint).
When using `vended_credentials` without ambient Azure storage credentials or running Iceberg garbage-collection procedures (`expire_snapshots`, `remove_orphan_files`), prefer the GUID `url` format (`<workspace-id>/<item-id>`).

With `api="delta"`, Sail uses the Unity Catalog API for discovery and writes Delta tables directly to OneLake.
Sail creates schema directories under `Tables/<schema>` and stores each Delta table under `Tables/<schema>/<table>`.
Custom schema locations, comments, and properties are unsupported.
A successful Delta log commit publishes the table. It may take a short time for the table to appear in catalog queries.

By default, Delta table reads and writes use storage credentials configured on the driver and workers.
Setting `vended_credentials=true` alone does not forward a catalog token. OneLake Delta does not vend Unity Catalog storage credentials.

::: warning
Enable `forward_bearer_token=true` only when you trust every worker with the catalog identity.
Workers receive a reusable bearer token with the principal's full permissions until it expires.
Sail selects the token by table location, but that selection does not restrict the token's permissions to one table.
:::

Switching from another catalog to a schema-enabled OneLake Lakehouse with `USE CATALOG` selects the `dbo` schema.
If OneLake is the initial catalog, set `SAIL_CATALOG__DEFAULT_DATABASE='["dbo"]'` to start in that schema.

If `bearer_token` is not specified, Sail creates credentials from environment variables, similar to how authentication is handled in [Azure storage](../storage/azure.md).
These credentials acquire Microsoft Entra tokens for the Azure Storage audience required by OneLake.

The following environment variables are supported:

- `AZURE_STORAGE_TOKEN`, `AZURE_ACCESS_TOKEN`

  The bearer token for authorizing requests.

- `AZURE_STORAGE_CLIENT_ID`, `AZURE_CLIENT_ID`

  The service principal client ID for authorizing requests. This can also identify a user-assigned managed identity.

- `AZURE_STORAGE_CLIENT_SECRET`, `AZURE_CLIENT_SECRET`

  The service principal client secret for authorizing requests.

- `AZURE_STORAGE_TENANT_ID`, `AZURE_STORAGE_AUTHORITY_ID`, `AZURE_TENANT_ID`, `AZURE_AUTHORITY_ID`

  The tenant ID used in OAuth flows.

- `AZURE_STORAGE_AUTHORITY_HOST`, `AZURE_AUTHORITY_HOST` (HTTPS only)

  The authority host used in OAuth flows.

- `AZURE_MSI_ENDPOINT`, `AZURE_IDENTITY_ENDPOINT`

  The endpoint for acquiring a managed identity token.

- `AZURE_OBJECT_ID`

  The object ID for use with managed identity authentication.

- `AZURE_MSI_RESOURCE_ID`

  The MSI resource ID for use with managed identity authentication.

- `AZURE_FEDERATED_TOKEN_FILE`

  The file containing a token for Azure AD workload identity federation.

- `AZURE_USE_AZURE_CLI`

  Whether to use the Azure CLI to acquire an access token.

Sail refreshes dynamically acquired tokens before expiry. During a temporary refresh failure, Sail can reuse a valid cached token until it expires or the service rejects it.
For externally rotated tokens, set `AZURE_STORAGE_TOKEN_FILE` or `AZURE_ACCESS_TOKEN_FILE` to the token file path. A token supplied directly as a string must be replaced by the caller.

::: warning
Azure account keys and SAS tokens are not supported for OneLake catalog authentication. OneLake requires Microsoft Entra bearer tokens.
:::

## Examples

This example uses the OneLake Unity Catalog endpoint.

```bash
export SAIL_CATALOG__LIST='[{type="onelake", name="fabric", url="workspace/lakehouse.Lakehouse", api="delta"}]'
```

This example uses the OneLake Iceberg REST catalog endpoint.

```bash
export SAIL_CATALOG__LIST='[{type="onelake", name="fabric", url="workspace/lakehouse.Lakehouse", api="iceberg"}]'
```

This example supplies a bearer token directly.

```bash
export SAIL_CATALOG__LIST='[{type="onelake", name="fabric", url="workspace/lakehouse.Lakehouse", bearer_token="..."}]'
```

This example authenticates with a service principal and tenant ID.

```bash
export AZURE_TENANT_ID="..."
export AZURE_CLIENT_ID="..."
export AZURE_CLIENT_SECRET="..."
export SAIL_CATALOG__LIST='[{type="onelake", name="fabric", url="workspace/lakehouse.Lakehouse"}]'
```

This example uses Azure CLI authentication.

```bash
export AZURE_USE_AZURE_CLI=true
export SAIL_CATALOG__LIST='[{type="onelake", name="fabric", url="workspace/lakehouse.Lakehouse"}]'
```

<script setup>
import SyntaxText from "@theme/components/SyntaxText.vue";
</script>
