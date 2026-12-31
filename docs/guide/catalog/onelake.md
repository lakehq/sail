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

See [Common Options](./index.md#common-options) for caching and other common options.

The `url` should be in the format <code><SyntaxText raw="<workspace>'/'<item-name>'.'<item-type>" /></code>, or in GUID form as <code><SyntaxText raw="<workspace-id>'/'<item-id>" /></code> without `.<item-type>`.

With `api="iceberg"` (the default), OneLake uses the Iceberg REST catalog surface (including table, view, and namespace DDL supported by the OneLake endpoint).
When using `vended_credentials` without ambient Azure storage credentials or running Iceberg garbage-collection procedures (`expire_snapshots`, `remove_orphan_files`), prefer the GUID `url` format (`<workspace-id>/<item-id>`).

With `api="delta"`, Sail uses the Unity Catalog API for discovery and writes Delta tables directly to OneLake.
Sail creates schema directories under `Tables/<schema>` and stores each Delta table under `Tables/<schema>/<table>`.
Custom schema locations, comments, and properties are unsupported.
A successful Delta log commit publishes the table. It may take a short time for the table to appear in catalog queries.

Configure Azure storage credentials on the driver and workers for Delta table reads and writes. OneLake Delta does not vend storage credentials.
Wait for a newly created table to appear in the catalog before replacing it by name.

Switching from another catalog to a schema-enabled OneLake Lakehouse with `USE CATALOG` selects the `dbo` schema.
If OneLake is the initial catalog, set `SAIL_CATALOG__DEFAULT_DATABASE='["dbo"]'` to start in that schema.

If `bearer_token` is not specified, Sail creates credentials from environment variables, similar to how authentication is handled in [Azure storage](../storage/azure.md).
These credentials acquire Microsoft Entra tokens for the Azure Storage audience required by OneLake.

The following environment variables are supported:

- `AZURE_STORAGE_TOKEN`, `AZURE_ACCESS_TOKEN`

  `AZURE_STORAGE_TOKEN` applies to both Azure Storage and OneLake.
  If Azure Storage uses an account key, set `AZURE_ACCESS_TOKEN` for OneLake and leave `AZURE_STORAGE_TOKEN` unset.
  You must replace static tokens when they expire.

- `AZURE_STORAGE_CLIENT_ID`, `AZURE_CLIENT_ID`

  The service principal client ID for authorizing requests. This can also identify a user-assigned managed identity.

- `AZURE_STORAGE_CLIENT_SECRET`, `AZURE_CLIENT_SECRET`

  The service principal client secret for authorizing requests.

- `AZURE_STORAGE_TENANT_ID`, `AZURE_STORAGE_AUTHORITY_ID`, `AZURE_TENANT_ID`, `AZURE_AUTHORITY_ID`

  The tenant ID used in OAuth flows.

- `AZURE_STORAGE_AUTHORITY_HOST`, `AZURE_AUTHORITY_HOST` (HTTPS only)

  The authority host used in OAuth flows.

- `IDENTITY_ENDPOINT`, `AZURE_MSI_ENDPOINT`, `AZURE_IDENTITY_ENDPOINT`

  The endpoint for acquiring a managed identity token.

- `AZURE_OBJECT_ID`

  The object ID for use with managed identity authentication.

- `AZURE_MSI_RESOURCE_ID`

  The MSI resource ID for use with managed identity authentication.

- `AZURE_FEDERATED_TOKEN_FILE`

  The file containing a token for Azure AD workload identity federation.

- `AZURE_USE_AZURE_CLI`

  Set this to `true` to use the Azure CLI for local development.
  Sail does not fall back to the CLI when managed identity fails.

The Azure provider in `object_store` acquires, caches, and refreshes dynamic tokens.
Azure Storage and OneLake can share the same Microsoft Entra identity.
OneLake takes its storage endpoint from the URL and ignores Azure emulator settings.

::: warning
The OneLake catalog requires Microsoft Entra bearer tokens.
Sail ignores account keys and SAS tokens from the environment for OneLake, but can use scoped SAS credentials returned by the Iceberg catalog to access storage.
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
