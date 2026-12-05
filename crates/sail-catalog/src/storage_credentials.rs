// SPDX-License-Identifier: Apache-2.0

use std::borrow::Cow;
use std::sync::Arc;
use std::time::Duration;

use sail_common_datafusion::catalog::{
    CommitAuthority, LakehouseExecutionContext, LakehouseFormat, LakehouseOperation,
    ReplacementAuthority, S3Endpoint, ScopedTableStorageCredentials, StorageAccess,
    TableAccessCleanup, TableReplacement, TableStorageCredentials,
};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_object_store::{StorageCredentialFetch, VendedObjectStores};
use url::Url;

use crate::error::{CatalogError, CatalogResult};
use crate::lakehouse::{
    BeginTableAccessRequest, LakehouseResolvedTable, TableAccessPurpose,
    TableStorageCredentialsRequest,
};
use crate::manager::CatalogManager;
use crate::provider::{CatalogProvider, Namespace};

/// How long the session does not ask the catalog again for the storage credentials
/// of a table, after the catalog did not issue them.
const NOT_ISSUED_TTL: Duration = Duration::from_secs(300);

/// How long the session does not ask the catalog again for the storage credentials
/// of a table, after the catalog failed to issue them (e.g. a server or network error),
/// which may be resolved soon.
const FAILED_TTL: Duration = Duration::from_secs(15);

/// Escapes literal `%` characters in the raw path portion of `location` (after
/// `scheme://authority/` and before any `?` or `#`) so `Url::parse` followed by
/// `Path::from_url_path` preserves literal `%`-sequences while still decoding spaces
/// and non-ASCII UTF-8 bytes back to their raw characters.
fn escape_raw_url_path_percents(location: &str) -> Cow<'_, str> {
    let Some((scheme, rest)) = location.split_once("://") else {
        return Cow::Borrowed(location);
    };
    let Some(delim_idx) = rest.find(['/', '?', '#']) else {
        return Cow::Borrowed(location);
    };
    if rest.as_bytes().get(delim_idx) != Some(&b'/') {
        return Cow::Borrowed(location);
    }
    let (Some(authority), Some(raw_path_and_tail)) = (
        rest.get(..delim_idx),
        rest.get(delim_idx.saturating_add(1)..),
    ) else {
        return Cow::Borrowed(location);
    };
    let (raw_path, tail) = match raw_path_and_tail.find(['?', '#']) {
        Some(idx) => match (raw_path_and_tail.get(..idx), raw_path_and_tail.get(idx..)) {
            (Some(path), Some(tail)) => (path, tail),
            _ => (raw_path_and_tail, ""),
        },
        None => (raw_path_and_tail, ""),
    };
    if !raw_path.contains('%') {
        return Cow::Borrowed(location);
    }
    let escaped_path = raw_path.replace('%', "%25");
    Cow::Owned(format!("{scheme}://{authority}/{escaped_path}{tail}"))
}

/// Normalizes a storage location into the route URL registered with
/// [`VendedObjectStores`], whose [`object_store::path::Path::from_url_path`] prefix
/// matches the exact `Path` emitted by the table format's storage I/O.
///
/// - [`LakehouseFormat::Delta`]: `sail-delta-lake` converts URLs with
///   `Path::from_url_path(url.path())`, so `Url::parse(location)` matches directly.
/// - [`LakehouseFormat::Iceberg`]: `sail-iceberg` parses Hadoop `Path` strings in
///   manifests and data files verbatim with `Path::parse` without URL percent-encoding
///   spaces or non-ASCII UTF-8 and without percent-decoding literal `%` escapes.
///   Escaping literal `%` to `%25` in the raw path portion before `Url::parse` lets
///   `Url::parse` encode raw spaces/UTF-8 (which `Path::from_url_path` decodes back
///   to raw characters) while preserving literal `%`-escapes verbatim.
fn storage_route_url(location: &str, format: &LakehouseFormat) -> Option<Url> {
    match format {
        LakehouseFormat::Iceberg => {
            let escaped = escape_raw_url_path_percents(location);
            Url::parse(&escaped).ok()
        }
        _ => Url::parse(location).ok(),
    }
}

/// Formats a fully-qualified table name (`[catalog, db..., table]`) into an owner key.
///
/// For case-insensitive catalogs (such as Unity Catalog), database and table segments are
/// ASCII-lowercased so DDL operations like `DROP TABLE` / `RENAME TABLE` with different
/// letter case evict the installed routes while keeping the registered catalog name exact.
/// For case-sensitive catalogs (such as Iceberg REST), exact case is preserved so distinct
/// tables like `db.items` and `db.ITEMS` do not collide or evict each other.
fn format_table_owner(name: &[String], case_insensitive: bool) -> String {
    if !case_insensitive {
        return format!("{name:?}");
    }
    let Some((catalog, object_parts)) = name.split_first() else {
        return format!("{name:?}");
    };
    let mut normalized = Vec::with_capacity(name.len());
    normalized.push(catalog.clone());
    normalized.extend(object_parts.iter().map(|part| part.to_ascii_lowercase()));
    format!("{normalized:?}")
}

/// Builds the canonical qualified table parts and session owner key for a resolved table.
fn canonical_table_owner(
    catalog: &str,
    database: &Namespace,
    table_name: &str,
    provider: &dyn CatalogProvider,
) -> (Vec<String>, String) {
    let canonical_db = provider.canonical_namespace(database);
    let mut parts = Vec::with_capacity(canonical_db.tail.len().saturating_add(3));
    parts.push(catalog.to_string());
    parts.extend(Vec::<String>::from(canonical_db));
    parts.push(table_name.to_string());
    let owner = format_table_owner(&parts, provider.case_insensitive_identifiers());
    (parts, owner)
}

/// Returns the name that identifies the table in the session, regardless of the
/// current catalog and database.
fn table_owner(manager: &CatalogManager, table: &[String]) -> CatalogResult<(Vec<String>, String)> {
    let resolved = manager.resolve_object_with_provider(table)?;
    Ok(canonical_table_owner(
        &resolved.catalog,
        &resolved.database,
        &resolved.name,
        resolved.provider.as_ref(),
    ))
}

/// Initial storage credentials supplied to [`install_table_storage_credentials`] or
/// [`install_execution_storage_credentials`].
#[derive(Debug, Clone, Eq, PartialEq)]
pub enum InitialStorageCredentials {
    /// Install the provided scoped credentials directly without making an extra
    /// catalog request. An empty vector is treated as [`Self::NotProvided`].
    Provided(Vec<ScopedTableStorageCredentials>),
    /// The catalog response that produced this table state did not include vended
    /// credentials; return immediately without making an extra catalog request.
    NotProvided,
    /// No initial credentials were provided by the caller; fetch them from the
    /// catalog if not already installed or negatively cached.
    Fetch,
}

impl InitialStorageCredentials {
    /// Converts an optional list of scoped credentials into [`Self::Provided`] when
    /// non-empty, or falls back to [`Self::Fetch`] / [`Self::NotProvided`] depending
    /// on `fetch_if_missing`.
    pub fn from_optional_scoped(
        credentials: Option<Vec<ScopedTableStorageCredentials>>,
        fetch_if_missing: bool,
    ) -> Self {
        match credentials {
            Some(entries) if !entries.is_empty() => Self::Provided(entries),
            _ if fetch_if_missing => Self::Fetch,
            _ => Self::NotProvided,
        }
    }

    /// Resolves initial credentials from table resolution and access-session responses,
    /// preferring non-empty `resolved_credentials` over `session_credentials`, and returning
    /// [`Self::NotProvided`] when neither response returned credentials.
    pub fn from_resolved_and_session(
        resolved_credentials: Option<Vec<ScopedTableStorageCredentials>>,
        session_credentials: Option<Vec<ScopedTableStorageCredentials>>,
    ) -> Self {
        Self::from_optional_scoped(
            resolved_credentials
                .filter(|credentials| !credentials.is_empty())
                .or(session_credentials),
            false,
        )
    }
}

enum CredentialSource {
    Manager {
        manager: Arc<CatalogManager>,
        table: Vec<String>,
    },
    Provider {
        provider: Arc<dyn CatalogProvider>,
        database: Namespace,
        name: String,
    },
}

impl CredentialSource {
    async fn get_table_storage_credentials(
        &self,
        request: TableStorageCredentialsRequest,
    ) -> CatalogResult<Option<TableStorageCredentials>> {
        match self {
            Self::Manager { manager, table } => {
                manager.get_table_storage_credentials(table, request).await
            }
            Self::Provider {
                provider,
                database,
                name,
            } => {
                provider
                    .get_table_storage_credentials(database, name, request)
                    .await
            }
        }
    }
}

/// Accesses the storage location of the table with the storage credentials that the
/// catalog issues for the table, for the rest of the session.
///
/// Nothing changes if the catalog does not issue storage credentials for the table,
/// or refuses to issue them, or fails to issue them, in which case the storage is
/// accessed with the credentials of the environment as before.
/// Only Iceberg REST (`IcebergRestCommit`) tables are considered.
///
/// When `initial` is [`InitialStorageCredentials::Provided`] (for example, credentials
/// returned when loading/creating/staging a table), those credentials are installed
/// immediately without an extra catalog request. When `initial` is
/// [`InitialStorageCredentials::NotProvided`], no catalog request is made.
pub async fn install_table_storage_credentials<C: SessionExtensionAccessor + ?Sized>(
    ctx: &C,
    table: &[String],
    resolved: &LakehouseResolvedTable,
    initial: InitialStorageCredentials,
) -> CatalogResult<()> {
    install_execution_storage_credentials(
        ctx,
        table,
        resolved.status.location.as_deref(),
        &resolved.execution,
        None,
        initial,
    )
    .await
}

/// Accesses the storage location of a resolved lakehouse execution context with the
/// storage credentials issued by its catalog. For a global temporary view over a
/// session-local catalog from another session, `session_catalog` supplies that
/// catalog provider directly.
pub async fn install_execution_storage_credentials<C: SessionExtensionAccessor + ?Sized>(
    ctx: &C,
    table: &[String],
    location: Option<&str>,
    execution: &LakehouseExecutionContext,
    session_catalog: Option<&Arc<dyn CatalogProvider>>,
    initial: InitialStorageCredentials,
) -> CatalogResult<()> {
    let supported = execution.format == LakehouseFormat::Iceberg
        && execution.commit == CommitAuthority::IcebergRestCommit;
    if !supported {
        return Ok(());
    }
    enum InstallAction {
        Provided(Vec<ScopedTableStorageCredentials>),
        Fetch,
    }
    let action = match initial {
        InitialStorageCredentials::NotProvided => return Ok(()),
        InitialStorageCredentials::Provided(entries) if entries.is_empty() => return Ok(()),
        InitialStorageCredentials::Provided(entries) => InstallAction::Provided(entries),
        InitialStorageCredentials::Fetch => InstallAction::Fetch,
    };
    let Ok(stores) = ctx.extension::<VendedObjectStores>() else {
        return Ok(());
    };
    let (owner, name, source) = if let Some(provider) = session_catalog {
        let [catalog, db @ .., table_name] = table else {
            return Ok(());
        };
        if db.is_empty() {
            return Ok(());
        }
        let database = Namespace::try_from(db.to_vec())?;
        let (canonical_parts, owner) =
            canonical_table_owner(catalog, &database, table_name, provider.as_ref());
        let display_name = canonical_parts.join(".");
        let table_name = table_name.clone();
        (
            owner,
            display_name,
            CredentialSource::Provider {
                provider: Arc::clone(provider),
                database,
                name: table_name,
            },
        )
    } else {
        let manager = ctx
            .extension::<CatalogManager>()
            .map_err(|e| CatalogError::Internal(e.to_string()))?;
        // The table is identified as it is resolved now, so that the credentials are
        // fetched for the same table later, even if the current database changes.
        let (table, owner) = table_owner(&manager, table)?;
        let display_name = table.join(".");
        (
            owner,
            display_name,
            CredentialSource::Manager { manager, table },
        )
    };
    let source = Arc::new(source);
    let make_fetch =
        |entry_location: String, s3_defaults: Option<S3Endpoint>| -> StorageCredentialFetch {
            let source = Arc::clone(&source);
            let name = name.clone();
            Arc::new(move |access: StorageAccess| {
                let source = Arc::clone(&source);
                let name = name.clone();
                let request = TableStorageCredentialsRequest {
                    location: entry_location.clone(),
                    access,
                    s3_defaults: s3_defaults.clone(),
                };
                Box::pin(async move {
                    match source.get_table_storage_credentials(request).await {
                        Ok(Some(credentials)) => Ok::<TableStorageCredentials, String>(credentials),
                        Ok(None) => Err(format!(
                            "the catalog does not issue storage credentials for table {name}"
                        )),
                        Err(e) => Err(format!(
                            "failed to get storage credentials for table {name}: {e}"
                        )),
                    }
                })
            })
        };

    match action {
        InstallAction::Provided(entries) => {
            let prepared = entries
                .into_iter()
                .filter_map(|entry| {
                    let url = storage_route_url(&entry.location, &execution.format)?;
                    let s3_defaults = entry.credentials.credential.s3_endpoint().cloned();
                    let fetch = make_fetch(entry.location, s3_defaults);
                    Some((url, entry.credentials, fetch))
                })
                .collect::<Vec<_>>();
            if prepared.is_empty() {
                return Ok(());
            }
            stores
                .install_all(
                    ctx.runtime_env().object_store_registry.as_ref(),
                    &owner,
                    prepared,
                )
                .map_err(|e| CatalogError::External(e.to_string()))
        }
        InstallAction::Fetch => {
            let Some(location) = location.or(execution.table_identity.table_uri.as_deref()) else {
                return Ok(());
            };
            let Some(url) = storage_route_url(location, &execution.format) else {
                return Ok(());
            };
            let requested_access = match execution.operation {
                LakehouseOperation::Write
                | LakehouseOperation::WritePrecondition
                | LakehouseOperation::Create
                | LakehouseOperation::Register
                | LakehouseOperation::Alter => StorageAccess::ReadWrite,
                LakehouseOperation::Read | LakehouseOperation::Maintenance => StorageAccess::Read,
            };
            if stores.contains_access(&url, &owner, requested_access)
                || stores.is_not_issued(&url, &owner, requested_access)
            {
                return Ok(());
            }
            let request = TableStorageCredentialsRequest {
                location: location.to_string(),
                access: requested_access,
                s3_defaults: None,
            };
            let initial_result = source.get_table_storage_credentials(request).await;
            let initial = match initial_result {
                Ok(Some(initial)) => initial,
                Ok(None) => {
                    return not_issued(
                        ctx,
                        &stores,
                        NotIssuedInstall {
                            url: &url,
                            owner: &owner,
                            name: &name,
                            message: None,
                            access: requested_access,
                            duration: NOT_ISSUED_TTL,
                        },
                    );
                }
                // Option B (Delta Spark `UCDeltaTokenBasedRestClient` parity): when a cold
                // `ReadWrite` fetch fails with `403 Forbidden` (e.g. a SELECT-only principal
                // running `EXPLAIN INSERT` or `INSERT` with CHECK constraints), attempt ONE
                // `Read` fetch so cold and warm tables behave identically (`S4` on grant,
                // `S5` on decline/error). Non-`Forbidden` declines stay single-RPC.
                Err(CatalogError::Forbidden(write_message))
                    if requested_access == StorageAccess::ReadWrite
                        && !stores.contains_access(&url, &owner, StorageAccess::Read)
                        && !stores.is_not_issued(&url, &owner, StorageAccess::Read) =>
                {
                    let read_request = TableStorageCredentialsRequest {
                        location: location.to_string(),
                        access: StorageAccess::Read,
                        s3_defaults: None,
                    };
                    let (read_msg, read_ttl) =
                        match source.get_table_storage_credentials(read_request).await {
                            Ok(Some(read_initial)) => {
                                let s3_defaults = read_initial.credential.s3_endpoint().cloned();
                                let fetch = make_fetch(location.to_string(), s3_defaults);
                                let write_reason =
                                    format_not_issued_reason(&name, Some(&write_message));
                                stores.report_refused(&owner, &name, &write_message);
                                stores
                                    .install_read_with_write_not_issued(
                                        ctx.runtime_env().object_store_registry.as_ref(),
                                        &url,
                                        &owner,
                                        read_initial,
                                        fetch,
                                        &write_reason,
                                    )
                                    .map_err(|e| CatalogError::External(e.to_string()))?;
                                stores.set_not_issued(
                                    &url,
                                    &owner,
                                    StorageAccess::ReadWrite,
                                    NOT_ISSUED_TTL,
                                );
                                return Ok(());
                            }
                            Ok(None) => (None, NOT_ISSUED_TTL),
                            Err(
                                CatalogError::Unauthorized(m)
                                | CatalogError::Forbidden(m)
                                | CatalogError::CredentialUnavailable(m),
                            ) => (Some(m), NOT_ISSUED_TTL),
                            Err(CatalogError::External(m)) => (Some(m), FAILED_TTL),
                            Err(err) => (Some(err.to_string()), FAILED_TTL),
                        };
                    not_issued(
                        ctx,
                        &stores,
                        NotIssuedInstall {
                            url: &url,
                            owner: &owner,
                            name: &name,
                            message: Some(&write_message),
                            access: StorageAccess::ReadWrite,
                            duration: NOT_ISSUED_TTL,
                        },
                    )?;
                    return not_issued(
                        ctx,
                        &stores,
                        NotIssuedInstall {
                            url: &url,
                            owner: &owner,
                            name: &name,
                            message: read_msg.as_deref(),
                            access: StorageAccess::Read,
                            duration: read_ttl,
                        },
                    );
                }
                // The storage may be accessible with the credentials of the environment
                // when the catalog refuses or fails to issue credentials. If it is not, the
                // error of the storage has the answer of the catalog.
                Err(
                    CatalogError::Unauthorized(message)
                    | CatalogError::Forbidden(message)
                    | CatalogError::CredentialUnavailable(message),
                ) => {
                    return not_issued(
                        ctx,
                        &stores,
                        NotIssuedInstall {
                            url: &url,
                            owner: &owner,
                            name: &name,
                            message: Some(&message),
                            access: requested_access,
                            duration: NOT_ISSUED_TTL,
                        },
                    );
                }
                Err(CatalogError::External(message)) => {
                    return not_issued(
                        ctx,
                        &stores,
                        NotIssuedInstall {
                            url: &url,
                            owner: &owner,
                            name: &name,
                            message: Some(&message),
                            access: requested_access,
                            duration: FAILED_TTL,
                        },
                    );
                }
                Err(e) => return Err(e),
            };
            let s3_defaults = initial.credential.s3_endpoint().cloned();
            let fetch = make_fetch(location.to_string(), s3_defaults);
            stores
                .install_all(
                    ctx.runtime_env().object_store_registry.as_ref(),
                    &owner,
                    vec![(url, initial, fetch)],
                )
                .map_err(|e| CatalogError::External(e.to_string()))
        }
    }
}

struct NotIssuedInstall<'a> {
    url: &'a Url,
    owner: &'a str,
    name: &'a str,
    message: Option<&'a str>,
    access: StorageAccess,
    duration: Duration,
}

/// Keeps accessing the storage location of the table with the credentials of the
/// environment for the given time, after the catalog refused or failed to issue storage
/// credentials for the table. When a message is provided, it is logged once and added to
/// the errors of the storage that missing access can cause.
fn format_not_issued_reason(name: &str, message: Option<&str>) -> String {
    match message {
        Some(message) => format!(
            "the catalog did not issue storage credentials for table {name}, \
             so the storage credentials of the environment were used: {message}"
        ),
        None => format!(
            "the catalog did not issue storage credentials for table {name}, \
             so the storage credentials of the environment were used"
        ),
    }
}

fn not_issued<C: SessionExtensionAccessor + ?Sized>(
    ctx: &C,
    stores: &VendedObjectStores,
    install: NotIssuedInstall<'_>,
) -> CatalogResult<()> {
    if let Some(message) = install.message {
        stores.report_refused(install.owner, install.name, message);
    }
    let reason = format_not_issued_reason(install.name, install.message);
    stores
        .install_not_issued(
            ctx.runtime_env().object_store_registry.as_ref(),
            install.url,
            install.owner,
            install.access,
            &reason,
        )
        .map_err(|e| CatalogError::External(e.to_string()))?;
    stores.set_not_issued(install.url, install.owner, install.access, install.duration);
    Ok(())
}

/// Begins catalog table access for `execution` and installs any vended storage credentials
/// returned by either table resolution or the access session, always using the post-access
/// [`LakehouseExecutionContext`].
pub async fn begin_table_access_and_install_credentials<C: SessionExtensionAccessor + ?Sized>(
    ctx: &C,
    table: &[String],
    location: Option<&str>,
    session_catalog: Option<&Arc<dyn CatalogProvider>>,
    execution: LakehouseExecutionContext,
    purpose: TableAccessPurpose,
    initial_credentials: Option<Vec<ScopedTableStorageCredentials>>,
) -> CatalogResult<LakehouseExecutionContext> {
    let request = BeginTableAccessRequest {
        context: execution.clone(),
        purpose,
    };
    let session = match session_catalog {
        Some(provider) => {
            let [_, db @ .., name] = table else {
                return Err(CatalogError::Internal(format!(
                    "expected fully qualified table name [catalog, database..., table], got: {table:?}"
                )));
            };
            if db.is_empty() {
                return Err(CatalogError::Internal(format!(
                    "expected fully qualified table name [catalog, database..., table], got: {table:?}"
                )));
            }
            let database = Namespace::try_from(db.to_vec())?;
            provider.begin_table_access(&database, name, request).await
        }
        None => {
            let manager = ctx
                .extension::<CatalogManager>()
                .map_err(|e| CatalogError::Internal(e.to_string()))?;
            manager.begin_table_access(table, request).await
        }
    };
    let (context, session_credentials) = match session {
        Ok(session) => (session.context, session.initial_credentials),
        Err(CatalogError::NotSupported(_) | CatalogError::UnsupportedCapability(_)) => {
            (execution, None)
        }
        Err(error) => return Err(error),
    };
    let initial = InitialStorageCredentials::from_resolved_and_session(
        initial_credentials,
        session_credentials,
    );
    install_execution_storage_credentials(ctx, table, location, &context, session_catalog, initial)
        .await?;
    Ok(context)
}

/// Installs initial storage credentials carried by a staged [`TableReplacement`],
/// returning a generation-scoped [`TableAccessCleanup`] handle when temporary staged-create
/// credentials were installed.
///
/// For `ReplacementAuthority::IcebergRestExisting`, credentials belong to the existing table
/// and are not evicted by staged-create cleanup so concurrent queries on the existing table
/// are not disrupted.
pub async fn install_replacement_storage_credentials<C: SessionExtensionAccessor + ?Sized>(
    ctx: &C,
    table: &[String],
    replacement: &mut TableReplacement,
) -> CatalogResult<Option<TableAccessCleanup>> {
    let is_staged_create = matches!(
        replacement.authority,
        ReplacementAuthority::IcebergRestStagedCreate { .. }
    );
    let credentials = replacement.initial_credentials.take();
    let Some(execution) = replacement.authority.execution() else {
        return Ok(None);
    };
    let initial = InitialStorageCredentials::from_optional_scoped(credentials, false);
    let installed_staging =
        is_staged_create && matches!(initial, InitialStorageCredentials::Provided(_));
    install_execution_storage_credentials(
        ctx,
        table,
        Some(&replacement.location),
        execution,
        None,
        initial,
    )
    .await?;
    Ok(installed_staging
        .then(|| table_storage_credentials_cleanup(ctx, table))
        .flatten())
}

/// Stops accessing the storage location of the table with the storage credentials
/// that the catalog issued for the table, e.g. after the table is dropped.
pub fn remove_table_storage_credentials<C: SessionExtensionAccessor + ?Sized>(
    ctx: &C,
    table: &[String],
) {
    let (Ok(stores), Ok(manager)) = (
        ctx.extension::<VendedObjectStores>(),
        ctx.extension::<CatalogManager>(),
    ) else {
        return;
    };
    if let Ok((_, owner)) = table_owner(&manager, table) {
        stores.remove(&owner);
    }
}

/// Returns a [`TableAccessCleanup`] handle that synchronously removes the storage
/// credentials currently installed for `table` from the session's [`VendedObjectStores`]
/// when run explicitly or when the last clone is dropped.
///
/// The owner key and install generation are captured eagerly against the current
/// catalog/database and vended-store state so eviction targets the exact table even if
/// the session switches databases and never evicts credentials installed by a subsequent
/// statement.
pub fn table_storage_credentials_cleanup<C: SessionExtensionAccessor + ?Sized>(
    ctx: &C,
    table: &[String],
) -> Option<TableAccessCleanup> {
    let (Ok(stores), Ok(manager)) = (
        ctx.extension::<VendedObjectStores>(),
        ctx.extension::<CatalogManager>(),
    ) else {
        return None;
    };
    let Ok((_, owner)) = table_owner(&manager, table) else {
        return None;
    };
    let expected_generation = stores.owner_generation(&owner)?;
    Some(TableAccessCleanup::new(move || {
        let _ = stores.remove_if_generation(&owner, expected_generation);
    }))
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
pub(crate) mod tests {
    use std::sync::Mutex;

    use async_trait::async_trait;
    use datafusion::execution::context::SessionConfig;
    use datafusion::prelude::SessionContext;
    use object_store::memory::InMemory;
    use object_store::path::Path;
    use object_store::{ObjectStore, ObjectStoreExt};
    use sail_common_datafusion::catalog::{
        CatalogProviderId, CatalogTableIdentity, DatabaseStatus, LakehouseAuthority,
        LakehouseExecutionContext, LakehouseOperation, LakehouseStatusHints,
        MetadataPointerAuthority, ScanAuthority, StorageCredential, TableKind, TableLifecycle,
        TableStatus,
    };
    use sail_object_store::VendedStoreFactory;

    use super::*;
    use crate::lakehouse::{LakehouseCapability, ResolveLakehouseTableRequest};
    use crate::manager::CatalogManagerOptions;
    use crate::provider::{
        AlterTableOptions, CreateDatabaseOptions, CreateTableOptions, CreateViewOptions,
        DropDatabaseOptions, DropTableOptions, DropViewOptions,
    };

    const LOCATION: &str = "memory:///warehouse/items";

    pub(crate) type StorageCredentialsAnswer =
        fn() -> CatalogResult<Option<TableStorageCredentials>>;

    /// Storage credentials that a catalog issued for reading and that do not expire.
    pub(crate) fn issued_storage_credentials() -> CatalogResult<Option<TableStorageCredentials>> {
        Ok(Some(TableStorageCredentials {
            credential: StorageCredential::GcsOauth {
                token: "secret-token".to_string(),
            },
            expires_at_ms: None,
            access: StorageAccess::Read,
        }))
    }

    /// A catalog manager with the catalog as the only catalog and `default` as the database.
    pub(crate) fn single_catalog_manager(
        catalog: Arc<dyn CatalogProvider>,
    ) -> CatalogResult<CatalogManager> {
        let name = catalog.get_name().to_string();
        CatalogManager::try_new(CatalogManagerOptions {
            catalogs: std::iter::once((name.clone(), catalog)).collect(),
            default_catalog: name,
            default_database: vec!["default".to_string()],
            global_temporary_database: vec!["global_temp".to_string()],
        })
    }

    fn unsupported<T>() -> CatalogResult<T> {
        Err(CatalogError::NotSupported(
            "unused test catalog operation".to_string(),
        ))
    }

    /// A minimal Iceberg REST test catalog in which every table is at the same location.
    pub(crate) struct IcebergVendingCatalog {
        pub location: String,
        pub credentials: StorageCredentialsAnswer,
        pub credential_requests: Mutex<Vec<(String, TableStorageCredentialsRequest)>>,
        pub case_insensitive: bool,
    }

    impl IcebergVendingCatalog {
        pub(crate) fn vending(location: &str) -> Self {
            Self::with_credentials(location, issued_storage_credentials)
        }

        pub(crate) fn with_credentials(
            location: &str,
            credentials: StorageCredentialsAnswer,
        ) -> Self {
            Self {
                location: location.to_string(),
                credentials,
                credential_requests: Mutex::new(Vec::new()),
                case_insensitive: false,
            }
        }

        pub(crate) fn with_case_insensitive_identifiers(mut self, case_insensitive: bool) -> Self {
            self.case_insensitive = case_insensitive;
            self
        }
    }

    #[async_trait]
    impl CatalogProvider for IcebergVendingCatalog {
        fn get_name(&self) -> &str {
            "iceberg"
        }

        fn case_insensitive_identifiers(&self) -> bool {
            self.case_insensitive
        }

        fn lakehouse_capabilities(&self) -> Vec<LakehouseCapability> {
            vec![
                LakehouseCapability::IcebergRestCommit,
                LakehouseCapability::CredentialVending,
            ]
        }

        async fn get_table_storage_credentials(
            &self,
            database: &Namespace,
            table: &str,
            request: TableStorageCredentialsRequest,
        ) -> CatalogResult<Option<TableStorageCredentials>> {
            let database = Vec::<String>::from(database.clone()).join(".");
            self.credential_requests
                .lock()
                .map_err(|e| CatalogError::Internal(e.to_string()))?
                .push((format!("{database}.{table}"), request));
            (self.credentials)()
        }

        async fn get_database(&self, database: &Namespace) -> CatalogResult<DatabaseStatus> {
            Ok(DatabaseStatus {
                catalog: self.get_name().to_string(),
                database: database.clone().into(),
                comment: None,
                location: None,
                properties: vec![],
            })
        }

        async fn get_table(&self, database: &Namespace, table: &str) -> CatalogResult<TableStatus> {
            Ok(TableStatus {
                catalog: Some(self.get_name().to_string()),
                database: database.clone().into(),
                name: table.to_string(),
                kind: TableKind::Table {
                    columns: vec![],
                    comment: None,
                    constraints: vec![],
                    location: Some(self.location.clone()),
                    format: "iceberg".to_string(),
                    partition_by: vec![],
                    sort_by: vec![],
                    bucket_by: None,
                    properties: vec![],
                    is_external: false,
                },
            })
        }

        async fn alter_table(
            &self,
            _database: &Namespace,
            _table: &str,
            _options: AlterTableOptions,
        ) -> CatalogResult<()> {
            Ok(())
        }

        async fn create_database(
            &self,
            _database: &Namespace,
            _options: CreateDatabaseOptions,
        ) -> CatalogResult<DatabaseStatus> {
            unsupported()
        }

        async fn list_databases(
            &self,
            _prefix: Option<&Namespace>,
        ) -> CatalogResult<Vec<DatabaseStatus>> {
            unsupported()
        }

        async fn drop_database(
            &self,
            _database: &Namespace,
            _options: DropDatabaseOptions,
        ) -> CatalogResult<()> {
            unsupported()
        }

        async fn create_table(
            &self,
            _database: &Namespace,
            _table: &str,
            _options: CreateTableOptions,
        ) -> CatalogResult<TableStatus> {
            unsupported()
        }

        async fn list_tables(&self, _database: &Namespace) -> CatalogResult<Vec<TableStatus>> {
            unsupported()
        }

        async fn drop_table(
            &self,
            _database: &Namespace,
            _table: &str,
            _options: DropTableOptions,
        ) -> CatalogResult<()> {
            unsupported()
        }

        async fn create_view(
            &self,
            _database: &Namespace,
            _view: &str,
            _options: CreateViewOptions,
        ) -> CatalogResult<TableStatus> {
            unsupported()
        }

        async fn get_view(&self, _database: &Namespace, _view: &str) -> CatalogResult<TableStatus> {
            unsupported()
        }

        async fn list_views(&self, _database: &Namespace) -> CatalogResult<Vec<TableStatus>> {
            unsupported()
        }

        async fn drop_view(
            &self,
            _database: &Namespace,
            _view: &str,
            _options: DropViewOptions,
        ) -> CatalogResult<()> {
            unsupported()
        }
    }

    struct TestSession {
        ctx: SessionContext,
        provider: Arc<IcebergVendingCatalog>,
        /// The store that is used with the credentials issued by the catalog.
        vended: Arc<InMemory>,
        fetch: Arc<Mutex<Option<StorageCredentialFetch>>>,
    }

    impl TestSession {
        fn new(
            response: fn() -> CatalogResult<Option<TableStorageCredentials>>,
            stores: bool,
        ) -> Self {
            let provider = Arc::new(IcebergVendingCatalog::with_credentials(LOCATION, response));
            let manager = single_catalog_manager(provider.clone()).unwrap();
            let vended = Arc::new(InMemory::new());
            let fetch = Arc::new(Mutex::new(None));
            let factory: VendedStoreFactory = {
                let (vended, fetch) = (vended.clone(), fetch.clone());
                Arc::new(move |request| {
                    *fetch.lock().unwrap() = Some(request.fetch);
                    Ok(vended.clone() as Arc<dyn ObjectStore>)
                })
            };
            let mut config = SessionConfig::new().with_extension(Arc::new(manager));
            if stores {
                config = config.with_extension(Arc::new(VendedObjectStores::with_factory(factory)));
            }
            let ctx = SessionContext::new_with_config(config);
            ctx.runtime_env()
                .register_object_store(&Url::parse(LOCATION).unwrap(), Arc::new(InMemory::new()));
            Self {
                ctx,
                provider,
                vended,
                fetch,
            }
        }

        async fn install(&self, commit: CommitAuthority) -> CatalogResult<()> {
            self.install_as(&["default", "items"], commit).await
        }

        /// Installs the storage credentials for the table as it is referenced.
        async fn install_as(
            &self,
            reference: &[&str],
            commit: CommitAuthority,
        ) -> CatalogResult<()> {
            let table = vec!["default".to_string(), "items".to_string()];
            let reference = reference.iter().map(|x| x.to_string()).collect::<Vec<_>>();
            let resolved = LakehouseResolvedTable {
                registered_file_table: None,
                status: LakehouseStatusHints {
                    lifecycle: TableLifecycle::Managed,
                    format: LakehouseFormat::Iceberg,
                    location: Some(LOCATION.to_string()),
                    display_properties: vec![],
                    cross_format_summary: None,
                },
                execution: LakehouseExecutionContext::catalog_table_context(
                    CatalogProviderId("iceberg".to_string()),
                    table.clone(),
                    CatalogTableIdentity {
                        table_id: None,
                        table_uri: Some(LOCATION.to_string()),
                    },
                    LakehouseOperation::Read,
                    LakehouseFormat::Iceberg,
                    LakehouseAuthority::CatalogAuthoritative {
                        lifecycle: TableLifecycle::Managed,
                        pointer: MetadataPointerAuthority::IcebergRest,
                        commit,
                    },
                    ScanAuthority::ClientLakeSource,
                ),
                runtime: None,
                initial_credentials: None,
            };
            install_table_storage_credentials(
                &self.ctx,
                &reference,
                &resolved,
                InitialStorageCredentials::Fetch,
            )
            .await
        }

        /// Whether the table location is accessed with the credentials issued by the catalog.
        async fn is_vended(&self) -> bool {
            let path = Path::from("warehouse/items/file");
            self.vended.put(&path, "data".into()).await.unwrap();
            let store = self
                .ctx
                .runtime_env()
                .object_store_registry
                .get_store(&Url::parse(LOCATION).unwrap())
                .unwrap();
            store.get(&path).await.is_ok()
        }

        fn requests(&self) -> Vec<StorageAccess> {
            let requests = self.provider.credential_requests.lock().unwrap();
            for (name, request) in requests.iter() {
                assert_eq!(name, "default.items");
                assert_eq!(request.location, LOCATION);
            }
            requests.iter().map(|(_, request)| request.access).collect()
        }
    }

    #[tokio::test]
    async fn storage_credentials_are_installed_once_for_iceberg_rest_tables() {
        let session = TestSession::new(issued_storage_credentials, true);
        session
            .install(CommitAuthority::IcebergRestCommit)
            .await
            .unwrap();
        assert!(session.is_vended().await);
        session
            .install(CommitAuthority::IcebergRestCommit)
            .await
            .unwrap();
        assert_eq!(session.requests(), vec![StorageAccess::Read]);

        // The credentials are fetched from the catalog again for the requested access.
        let fetch = session.fetch.lock().unwrap().clone().unwrap();
        let fetched = fetch(StorageAccess::ReadWrite).await;
        let expected = issued_storage_credentials()
            .unwrap()
            .map(|x| TableStorageCredentials {
                access: StorageAccess::ReadWrite,
                ..x
            });
        assert_eq!(fetched.ok(), expected);
        // The credential for reading that the session has is not fetched again.
        let fetched = fetch(StorageAccess::Read).await;
        assert_eq!(fetched.ok(), issued_storage_credentials().unwrap());
        assert_eq!(
            session.requests(),
            vec![StorageAccess::Read, StorageAccess::ReadWrite]
        );
    }

    #[tokio::test]
    async fn storage_credentials_are_not_requested_for_other_tables_and_sessions() {
        // The commits of the table are not coordinated by an Iceberg REST catalog.
        let session = TestSession::new(issued_storage_credentials, true);
        session.install(CommitAuthority::Filesystem).await.unwrap();
        // The session does not use storage credentials issued by catalogs.
        let plain = TestSession::new(issued_storage_credentials, false);
        plain
            .install(CommitAuthority::IcebergRestCommit)
            .await
            .unwrap();
        for session in [session, plain] {
            assert!(session.requests().is_empty());
            assert!(!session.is_vended().await);
        }
    }

    #[tokio::test]
    async fn storage_credentials_not_issued_and_refused() {
        let session = TestSession::new(|| Ok(None), true);
        session
            .install(CommitAuthority::IcebergRestCommit)
            .await
            .unwrap();
        assert_eq!(session.requests(), vec![StorageAccess::Read]);
        assert!(!session.is_vended().await);

        // The table is accessed as before if the catalog refuses to issue credentials.
        for response in [
            (|| Err(CatalogError::Forbidden("no privilege".to_string()))) as fn() -> _,
            || Err(CatalogError::Unauthorized("no token".to_string())),
            || Err(CatalogError::CredentialUnavailable("HTTP 400".to_string())),
        ] {
            let session = TestSession::new(response, true);
            session
                .install(CommitAuthority::IcebergRestCommit)
                .await
                .unwrap();
            assert_eq!(session.requests(), vec![StorageAccess::Read]);
            assert!(!session.is_vended().await);
        }

        // The catalog fails to issue credentials.
        let session = TestSession::new(
            || Err(CatalogError::External("server error".to_string())),
            true,
        );
        session
            .install(CommitAuthority::IcebergRestCommit)
            .await
            .unwrap();
        assert!(!session.is_vended().await);

        // Other errors are reported.
        let session = TestSession::new(|| Err(CatalogError::Internal("bug".to_string())), true);
        let result = session.install(CommitAuthority::IcebergRestCommit).await;
        assert!(
            matches!(result, Err(CatalogError::Internal(_))),
            "{result:?}"
        );
    }

    /// When the catalog does not issue credentials and the storage cannot be accessed
    /// with the credentials of the environment either, the error of the storage has the
    /// answer of the catalog.
    #[tokio::test(start_paused = true)]
    async fn storage_errors_have_the_answer_of_the_catalog_that_issued_no_credentials() {
        const ANSWER: &str = "HTTP 400 Bad Request: the client is not allowed";
        let url = Url::parse(LOCATION).unwrap();
        let store = |session: &TestSession| {
            let registry = &session.ctx.runtime_env().object_store_registry;
            registry.get_store(&url).unwrap()
        };
        let path = Path::from("warehouse/items/file");
        let other = Path::from("warehouse/other/file");
        // The in-memory store reports a range that is out of bounds as a generic error,
        // which is the kind of error of a store that has no access.
        let failure = |store: Arc<dyn ObjectStore>, path: Path| async move {
            store.put(&path, "data".into()).await.unwrap();
            store.get_range(&path, 100..200).await.unwrap_err()
        };
        for response in [
            (|| Err(CatalogError::CredentialUnavailable(ANSWER.to_string()))) as fn() -> _,
            || Err(CatalogError::Forbidden(ANSWER.to_string())),
            || Err(CatalogError::External(ANSWER.to_string())),
        ] {
            let session = TestSession::new(response, true);
            session
                .install(CommitAuthority::IcebergRestCommit)
                .await
                .unwrap();
            assert!(!session.is_vended().await);

            let error = failure(store(&session), path.clone()).await;
            assert!(
                matches!(error, object_store::Error::Generic { .. }),
                "{error:?}"
            );
            let message = error.to_string();
            assert!(
                message.contains(ANSWER) && message.contains("default.items"),
                "{message}"
            );
            // An error that missing access does not cause, and the errors of other
            // locations, are as before.
            let error = store(&session)
                .get(&Path::from("warehouse/items/missing"))
                .await
                .unwrap_err();
            assert!(
                matches!(error, object_store::Error::NotFound { .. }),
                "{error:?}"
            );
            assert!(!error.to_string().contains(ANSWER), "{error}");
            let error = failure(store(&session), other.clone()).await;
            assert!(!error.to_string().contains(ANSWER), "{error}");

            // The catalog is asked again when the table is next used, since the storage
            // could not be accessed with the credentials of the environment.
            session
                .install(CommitAuthority::IcebergRestCommit)
                .await
                .unwrap();
            assert_eq!(
                session.requests(),
                vec![StorageAccess::Read, StorageAccess::Read]
            );
            // It is not asked again while the storage is accessed without such an error.
            session
                .install(CommitAuthority::IcebergRestCommit)
                .await
                .unwrap();
            assert_eq!(
                session.requests(),
                vec![StorageAccess::Read, StorageAccess::Read]
            );
        }

        // The credentials are used once the catalog issues them.
        thread_local! {
            static REFUSED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
        }
        let session = TestSession::new(
            || {
                if REFUSED.replace(true) {
                    issued_storage_credentials()
                } else {
                    Err(CatalogError::CredentialUnavailable(ANSWER.to_string()))
                }
            },
            true,
        );
        let install = || session.install(CommitAuthority::IcebergRestCommit);
        install().await.unwrap();
        assert!(!session.is_vended().await);
        tokio::time::advance(NOT_ISSUED_TTL + Duration::from_secs(1)).await;
        install().await.unwrap();
        assert!(session.is_vended().await);
        let error = store(&session)
            .get(&Path::from("warehouse/items/missing"))
            .await
            .unwrap_err();
        assert!(!error.to_string().contains(ANSWER), "{error}");
    }

    #[tokio::test]
    async fn storage_credentials_not_issued_are_not_requested_again_for_a_while() {
        for response in [
            (|| Ok(None)) as fn() -> _,
            || Err(CatalogError::Forbidden("no privilege".to_string())),
            || Err(CatalogError::External("server error".to_string())),
        ] {
            let session = TestSession::new(response, true);
            for _ in 0..3 {
                session
                    .install(CommitAuthority::IcebergRestCommit)
                    .await
                    .unwrap();
            }
            assert_eq!(session.requests(), vec![StorageAccess::Read]);
            assert!(!session.is_vended().await);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn storage_credentials_are_requested_again_sooner_after_a_failure() {
        for (response, ttl) in [
            ((|| Ok(None)) as fn() -> _, NOT_ISSUED_TTL),
            (
                || Err(CatalogError::Forbidden("no privilege".to_string())),
                NOT_ISSUED_TTL,
            ),
            (
                || Err(CatalogError::Unauthorized("no token".to_string())),
                NOT_ISSUED_TTL,
            ),
            (
                || Err(CatalogError::CredentialUnavailable("HTTP 400".to_string())),
                NOT_ISSUED_TTL,
            ),
            (
                || Err(CatalogError::External("server error".to_string())),
                FAILED_TTL,
            ),
        ] {
            let session = TestSession::new(response, true);
            let install = || session.install(CommitAuthority::IcebergRestCommit);
            install().await.unwrap();
            tokio::time::advance(ttl - Duration::from_secs(1)).await;
            install().await.unwrap();
            assert_eq!(session.requests(), vec![StorageAccess::Read], "{ttl:?}");
            tokio::time::advance(Duration::from_secs(2)).await;
            install().await.unwrap();
            assert_eq!(
                session.requests(),
                vec![StorageAccess::Read, StorageAccess::Read],
                "{ttl:?}"
            );
        }
    }

    #[tokio::test]
    async fn storage_credentials_are_fetched_for_the_table_resolved_at_installation() {
        let session = TestSession::new(issued_storage_credentials, true);
        session
            .install_as(&["items"], CommitAuthority::IcebergRestCommit)
            .await
            .unwrap();
        // The same table referenced by another name is the same table.
        session
            .install_as(
                &["iceberg", "default", "items"],
                CommitAuthority::IcebergRestCommit,
            )
            .await
            .unwrap();
        assert_eq!(session.requests(), vec![StorageAccess::Read]);

        // The current database changes before the credentials are fetched again.
        let manager = session.ctx.extension::<CatalogManager>().unwrap();
        manager.set_default_database(vec!["other"]).await.unwrap();
        let fetch = session.fetch.lock().unwrap().clone().unwrap();
        assert!(fetch(StorageAccess::ReadWrite).await.is_ok());
        // All requests are for `default.items`, which is checked here.
        assert_eq!(
            session.requests(),
            vec![StorageAccess::Read, StorageAccess::ReadWrite]
        );
    }

    #[tokio::test]
    async fn storage_credentials_are_removed_with_the_table() {
        let session = TestSession::new(issued_storage_credentials, true);
        session
            .install(CommitAuthority::IcebergRestCommit)
            .await
            .unwrap();
        assert!(session.is_vended().await);
        remove_table_storage_credentials(&session.ctx, &["items".to_string()]);
        assert!(!session.is_vended().await);
        // The table is created again.
        session
            .install(CommitAuthority::IcebergRestCommit)
            .await
            .unwrap();
        assert!(session.is_vended().await);
        assert_eq!(
            session.requests(),
            vec![StorageAccess::Read, StorageAccess::Read]
        );
    }

    #[tokio::test]
    async fn catalog_metadata_resolution_does_not_request_storage_credentials() {
        let table = ["items".to_string()];
        let resolve = TestSession::new(issued_storage_credentials, true);
        let manager = resolve.ctx.extension::<CatalogManager>().unwrap();
        let request = ResolveLakehouseTableRequest {
            catalog_table: table.to_vec(),
            operation: LakehouseOperation::Maintenance,
            requested_format: None,
            options: vec![],
        };
        let resolved = manager
            .resolve_lakehouse_table(&table, request)
            .await
            .unwrap();
        assert!(resolve.requests().is_empty());
        assert!(!resolve.is_vended().await);

        // Explicit installation during table access installs the credentials.
        install_table_storage_credentials(
            &resolve.ctx,
            &table,
            &resolved,
            InitialStorageCredentials::Fetch,
        )
        .await
        .unwrap();
        assert!(resolve.is_vended().await);
        assert_eq!(resolve.requests(), vec![StorageAccess::Read]);
    }

    #[tokio::test]
    async fn iceberg_rest_provided_and_not_provided_credentials_make_zero_extra_calls() {
        let table = vec!["default".to_string(), "items".to_string()];
        let session = TestSession::new(issued_storage_credentials, true);
        let execution = LakehouseExecutionContext::catalog_table_context(
            CatalogProviderId("iceberg_rest".to_string()),
            table.clone(),
            CatalogTableIdentity {
                table_id: None,
                table_uri: Some(LOCATION.to_string()),
            },
            LakehouseOperation::Read,
            LakehouseFormat::Iceberg,
            LakehouseAuthority::CatalogAuthoritative {
                lifecycle: TableLifecycle::Managed,
                pointer: MetadataPointerAuthority::IcebergRest,
                commit: CommitAuthority::IcebergRestCommit,
            },
            ScanAuthority::ClientLakeSource,
        );

        // `NotProvided` returns immediately with zero catalog requests.
        install_execution_storage_credentials(
            &session.ctx,
            &table,
            Some(LOCATION),
            &execution,
            None,
            InitialStorageCredentials::NotProvided,
        )
        .await
        .unwrap();
        assert!(session.requests().is_empty());
        assert!(!session.is_vended().await);

        // `Provided` with `ReadWrite` installs credentials directly without calling
        // `get_table_storage_credentials`, and serves reads/writes from cache with zero calls.
        let endpoint = S3Endpoint {
            url: "http://seaweedfs:8333".to_string(),
            region: Some("us-east-1".to_string()),
            path_style_access: Some(true),
        };
        let creds = TableStorageCredentials {
            credential: StorageCredential::S3 {
                access_key_id: "iceberg-key".to_string(),
                secret_access_key: "iceberg-secret".to_string(),
                session_token: Some("iceberg-token".to_string()),
                endpoint: Some(endpoint.clone()),
            },
            expires_at_ms: None,
            access: StorageAccess::ReadWrite,
        };
        install_execution_storage_credentials(
            &session.ctx,
            &table,
            Some(LOCATION),
            &execution,
            None,
            InitialStorageCredentials::Provided(vec![ScopedTableStorageCredentials {
                location: LOCATION.to_string(),
                credentials: creds.clone(),
            }]),
        )
        .await
        .unwrap();
        assert!(session.requests().is_empty());
        assert!(session.is_vended().await);

        let fetch = session.fetch.lock().unwrap().clone().unwrap();
        assert_eq!(fetch(StorageAccess::ReadWrite).await.unwrap(), creds);
        assert!(session.requests().is_empty());

        // When the cached credential expires, the installed refresh callback forwards
        // `location` and `s3_defaults` to `get_table_storage_credentials`.
        remove_table_storage_credentials(&session.ctx, &table);
        let expired_creds = TableStorageCredentials {
            expires_at_ms: Some(1),
            ..creds
        };
        install_execution_storage_credentials(
            &session.ctx,
            &table,
            Some(LOCATION),
            &execution,
            None,
            InitialStorageCredentials::Provided(vec![ScopedTableStorageCredentials {
                location: LOCATION.to_string(),
                credentials: expired_creds,
            }]),
        )
        .await
        .unwrap();
        assert!(session.requests().is_empty());
        let fetch = session.fetch.lock().unwrap().clone().unwrap();
        let _ = fetch(StorageAccess::ReadWrite).await;
        let requests = session.provider.credential_requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].1.location, LOCATION);
        assert_eq!(requests[0].1.s3_defaults.as_ref(), Some(&endpoint));
    }

    #[tokio::test]
    async fn remove_table_storage_credentials_is_case_insensitive_when_catalog_is_case_insensitive()
    {
        let provider = Arc::new(
            IcebergVendingCatalog::with_credentials(LOCATION, issued_storage_credentials)
                .with_case_insensitive_identifiers(true),
        );
        let manager = single_catalog_manager(provider).unwrap();
        let vended = Arc::new(InMemory::new());
        let factory: VendedStoreFactory = {
            let vended = vended.clone();
            Arc::new(move |_| Ok(vended.clone() as Arc<dyn ObjectStore>))
        };
        let config = SessionConfig::new()
            .with_extension(Arc::new(manager))
            .with_extension(Arc::new(VendedObjectStores::with_factory(factory)));
        let ctx = SessionContext::new_with_config(config);
        let url = Url::parse(LOCATION).unwrap();
        ctx.runtime_env()
            .register_object_store(&url, Arc::new(InMemory::new()));
        let table = vec!["Default".to_string(), "MixedCaseItems".to_string()];
        let execution = LakehouseExecutionContext::catalog_table_context(
            CatalogProviderId("iceberg".to_string()),
            table.clone(),
            CatalogTableIdentity {
                table_id: None,
                table_uri: Some(LOCATION.to_string()),
            },
            LakehouseOperation::Read,
            LakehouseFormat::Iceberg,
            LakehouseAuthority::CatalogAuthoritative {
                lifecycle: TableLifecycle::Managed,
                pointer: MetadataPointerAuthority::IcebergRest,
                commit: CommitAuthority::IcebergRestCommit,
            },
            ScanAuthority::ClientLakeSource,
        );
        install_execution_storage_credentials(
            &ctx,
            &table,
            Some(LOCATION),
            &execution,
            None,
            InitialStorageCredentials::Fetch,
        )
        .await
        .unwrap();
        let path = Path::from("warehouse/items/file");
        vended.put(&path, "vended".into()).await.unwrap();
        assert!(
            ctx.runtime_env()
                .object_store_registry
                .get_store(&url)
                .unwrap()
                .get(&path)
                .await
                .is_ok()
        );

        remove_table_storage_credentials(
            &ctx,
            &["default".to_string(), "mixedcaseitems".to_string()],
        );
        assert!(
            ctx.runtime_env()
                .object_store_registry
                .get_store(&url)
                .unwrap()
                .get(&path)
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn case_sensitive_catalog_tables_coexist_and_evict_independently() {
        const LOC_LOWER: &str = "memory:///warehouse/items_lower";
        const LOC_UPPER: &str = "memory:///warehouse/items_upper";

        let provider = Arc::new(
            IcebergVendingCatalog::with_credentials(LOC_LOWER, issued_storage_credentials)
                .with_case_insensitive_identifiers(false),
        );
        let manager = single_catalog_manager(provider).unwrap();
        let vended_lower = Arc::new(InMemory::new());
        let vended_upper = Arc::new(InMemory::new());
        let factory: VendedStoreFactory = {
            let (vended_lower, vended_upper) = (vended_lower.clone(), vended_upper.clone());
            Arc::new(move |request| {
                if request.location.path().contains("items_upper") {
                    Ok(vended_upper.clone() as Arc<dyn ObjectStore>)
                } else {
                    Ok(vended_lower.clone() as Arc<dyn ObjectStore>)
                }
            })
        };
        let config = SessionConfig::new()
            .with_extension(Arc::new(manager))
            .with_extension(Arc::new(VendedObjectStores::with_factory(factory)));
        let ctx = SessionContext::new_with_config(config);
        let url_lower = Url::parse(LOC_LOWER).unwrap();
        let url_upper = Url::parse(LOC_UPPER).unwrap();
        ctx.runtime_env()
            .register_object_store(&url_lower, Arc::new(InMemory::new()));

        let make_exec = |table: Vec<String>, loc: &str| {
            LakehouseExecutionContext::catalog_table_context(
                CatalogProviderId("iceberg".to_string()),
                table,
                CatalogTableIdentity {
                    table_id: None,
                    table_uri: Some(loc.to_string()),
                },
                LakehouseOperation::Read,
                LakehouseFormat::Iceberg,
                LakehouseAuthority::CatalogAuthoritative {
                    lifecycle: TableLifecycle::Managed,
                    pointer: MetadataPointerAuthority::IcebergRest,
                    commit: CommitAuthority::IcebergRestCommit,
                },
                ScanAuthority::ClientLakeSource,
            )
        };

        let tbl_lower = vec!["default".to_string(), "items".to_string()];
        let tbl_upper = vec!["default".to_string(), "ITEMS".to_string()];
        let creds = issued_storage_credentials().unwrap().unwrap();

        install_execution_storage_credentials(
            &ctx,
            &tbl_lower,
            Some(LOC_LOWER),
            &make_exec(tbl_lower.clone(), LOC_LOWER),
            None,
            InitialStorageCredentials::Provided(vec![ScopedTableStorageCredentials {
                location: LOC_LOWER.to_string(),
                credentials: creds.clone(),
            }]),
        )
        .await
        .unwrap();
        install_execution_storage_credentials(
            &ctx,
            &tbl_upper,
            Some(LOC_UPPER),
            &make_exec(tbl_upper.clone(), LOC_UPPER),
            None,
            InitialStorageCredentials::Provided(vec![ScopedTableStorageCredentials {
                location: LOC_UPPER.to_string(),
                credentials: creds,
            }]),
        )
        .await
        .unwrap();

        let path_lower = Path::from("warehouse/items_lower/data.parquet");
        let path_upper = Path::from("warehouse/items_upper/data.parquet");
        vended_lower.put(&path_lower, "lower".into()).await.unwrap();
        vended_upper.put(&path_upper, "upper".into()).await.unwrap();

        let store_lower = ctx
            .runtime_env()
            .object_store_registry
            .get_store(&url_lower)
            .unwrap();
        let store_upper = ctx
            .runtime_env()
            .object_store_registry
            .get_store(&url_upper)
            .unwrap();
        assert!(store_lower.get(&path_lower).await.is_ok());
        assert!(store_upper.get(&path_upper).await.is_ok());

        remove_table_storage_credentials(&ctx, &tbl_upper);
        let store_lower = ctx
            .runtime_env()
            .object_store_registry
            .get_store(&url_lower)
            .unwrap();
        let store_upper = ctx
            .runtime_env()
            .object_store_registry
            .get_store(&url_upper)
            .unwrap();
        assert!(store_lower.get(&path_lower).await.is_ok());
        assert!(store_upper.get(&path_upper).await.is_err());

        assert_eq!(
            format_table_owner(
                &["UC".to_string(), "MyDb".to_string(), "MyTbl".to_string()],
                true
            ),
            r#"["UC", "mydb", "mytbl"]"#
        );
        assert_ne!(
            format_table_owner(
                &["ice".to_string(), "db".to_string(), "items".to_string()],
                false
            ),
            format_table_owner(
                &["ice".to_string(), "db".to_string(), "ITEMS".to_string()],
                false
            )
        );
    }

    #[tokio::test]
    async fn ok_none_installs_not_issued_wrapper_and_invalidates_on_storage_error() {
        let url = Url::parse(LOCATION).unwrap();
        let path = Path::from("warehouse/items/file");
        let session = TestSession::new(|| Ok(None), true);
        session
            .install(CommitAuthority::IcebergRestCommit)
            .await
            .unwrap();
        assert_eq!(session.requests(), vec![StorageAccess::Read]);
        assert!(!session.is_vended().await);

        // Before any storage error, the 300s negative cache avoids another catalog call.
        session
            .install(CommitAuthority::IcebergRestCommit)
            .await
            .unwrap();
        assert_eq!(session.requests(), vec![StorageAccess::Read]);

        // An access-related storage error immediately invalidates the `Ok(None)` cache.
        let store = session
            .ctx
            .runtime_env()
            .object_store_registry
            .get_store(&url)
            .unwrap();
        store.put(&path, "data".into()).await.unwrap();
        let err = store.get_range(&path, 100..200).await.unwrap_err();
        assert!(
            err.to_string()
                .contains("did not issue storage credentials for table iceberg.default.items"),
            "{err}"
        );

        session
            .install(CommitAuthority::IcebergRestCommit)
            .await
            .unwrap();
        assert_eq!(
            session.requests(),
            vec![StorageAccess::Read, StorageAccess::Read]
        );
    }

    #[tokio::test]
    async fn read_not_issued_does_not_suppress_write_credential_request() {
        let session = TestSession::new(
            || Err(CatalogError::Forbidden("read denied".to_string())),
            true,
        );
        // First, a Read operation is refused and negatively cached for `Read`.
        session
            .install(CommitAuthority::IcebergRestCommit)
            .await
            .unwrap();
        assert_eq!(session.requests(), vec![StorageAccess::Read]);

        // A subsequent Write operation must NOT be skipped by the `Read` negative cache
        // and must ask the catalog for `ReadWrite`.
        let table = vec!["default".to_string(), "items".to_string()];
        let write_execution = LakehouseExecutionContext::catalog_table_context(
            CatalogProviderId("iceberg".to_string()),
            table.clone(),
            CatalogTableIdentity {
                table_id: None,
                table_uri: Some(LOCATION.to_string()),
            },
            LakehouseOperation::Write,
            LakehouseFormat::Iceberg,
            LakehouseAuthority::CatalogAuthoritative {
                lifecycle: TableLifecycle::Managed,
                pointer: MetadataPointerAuthority::IcebergRest,
                commit: CommitAuthority::IcebergRestCommit,
            },
            ScanAuthority::ClientLakeSource,
        );
        install_execution_storage_credentials(
            &session.ctx,
            &table,
            Some(LOCATION),
            &write_execution,
            None,
            InitialStorageCredentials::Fetch,
        )
        .await
        .unwrap();
        assert_eq!(
            session.requests(),
            vec![StorageAccess::Read, StorageAccess::ReadWrite]
        );
    }

    #[test]
    fn storage_route_url_matches_delta_and_iceberg_path_conventions() {
        let cases = [
            (
                "s3://bucket/external data/f1",
                "external data/f1",
                "external data/f1",
            ),
            (
                "s3://bucket/external café/f1",
                "external café/f1",
                "external café/f1",
            ),
            (
                "s3://bucket/external%20data/f1",
                "external data/f1",
                "external%20data/f1",
            ),
            ("s3://b/my table", "my table", "my table"),
            ("s3://b/my%20table", "my table", "my%20table"),
            ("s3://b/my%2520table", "my%20table", "my%2520table"),
            ("s3://b/café", "café", "café"),
            ("s3://b/slash%2Ftable", "slash/table", "slash%2Ftable"),
            (
                "s3://b/mixed space%20and café/f1",
                "mixed space and café/f1",
                "mixed space%20and café/f1",
            ),
        ];

        for (location, expected_delta, expected_iceberg) in cases {
            let delta_url = storage_route_url(location, &LakehouseFormat::Delta).unwrap();
            let delta_path = Path::from_url_path(delta_url.path()).unwrap();
            assert_eq!(delta_path.as_ref(), expected_delta, "delta loc={location}");

            let iceberg_url = storage_route_url(location, &LakehouseFormat::Iceberg).unwrap();
            let iceberg_path = Path::from_url_path(iceberg_url.path()).unwrap();
            assert_eq!(
                iceberg_path.as_ref(),
                expected_iceberg,
                "iceberg loc={location}"
            );

            // Iceberg's registered prefix must equal `Path::parse(raw_path)` verbatim,
            // matching `sail-iceberg::io::StoreContext::resolve_to_absolute_path`.
            let raw_path = location
                .split_once("://")
                .and_then(|(_, rest)| rest.split_once('/'))
                .map(|(_, path)| path)
                .unwrap();
            let iceberg_io_path = Path::parse(raw_path).unwrap();
            assert_eq!(iceberg_path, iceberg_io_path, "iceberg io loc={location}");
        }

        // `my%2520table`, `my%20table`, and `my table` produce distinct Iceberg prefixes.
        let pct25 = Path::from_url_path(
            storage_route_url("s3://b/my%2520table", &LakehouseFormat::Iceberg)
                .unwrap()
                .path(),
        )
        .unwrap();
        let pct20 = Path::from_url_path(
            storage_route_url("s3://b/my%20table", &LakehouseFormat::Iceberg)
                .unwrap()
                .path(),
        )
        .unwrap();
        let space = Path::from_url_path(
            storage_route_url("s3://b/my table", &LakehouseFormat::Iceberg)
                .unwrap()
                .path(),
        )
        .unwrap();
        assert_eq!(pct25.as_ref(), "my%2520table");
        assert_eq!(pct20.as_ref(), "my%20table");
        assert_eq!(space.as_ref(), "my table");
        assert_ne!(pct25, pct20);
        assert_ne!(pct20, space);
        assert_ne!(pct25, space);

        // `slash%2Ftable` stays a single path segment on Iceberg instead of splitting on `/`.
        let slash_iceberg = Path::from_url_path(
            storage_route_url("s3://b/slash%2Ftable", &LakehouseFormat::Iceberg)
                .unwrap()
                .path(),
        )
        .unwrap();
        assert_eq!(slash_iceberg.parts().count(), 1);

        // Empty segments (`//`) remain rejected by `Path::from_url_path` / `VendedObjectStores`.
        let empty_seg = storage_route_url("s3://bucket/a//b", &LakehouseFormat::Iceberg).unwrap();
        assert!(Path::from_url_path(empty_seg.path()).is_err());

        // Query strings and fragments are not double-escaped while path percents are preserved.
        let with_query =
            storage_route_url("s3://bucket/a%20b?k=%20#f%20", &LakehouseFormat::Iceberg).unwrap();
        assert_eq!(
            Path::from_url_path(with_query.path()).unwrap().as_ref(),
            "a%20b"
        );
        assert_eq!(with_query.query(), Some("k=%20"));
        assert_eq!(with_query.fragment(), Some("f%20"));

        // Pathless URLs whose query or fragment contains `/` must not be treated as paths.
        assert_eq!(
            escape_raw_url_path_percents("s3://bucket?a=/b%20c"),
            "s3://bucket?a=/b%20c"
        );
        assert_eq!(
            escape_raw_url_path_percents("s3://bucket#frag/a%20b"),
            "s3://bucket#frag/a%20b"
        );
    }

    #[tokio::test]
    async fn iceberg_percent_and_space_tables_route_independently_and_refresh_raw_location() {
        const LOC_PCT25: &str = "memory:///ice/db/my%2520table";
        const LOC_PCT20: &str = "memory:///ice/db/my%20table";
        const LOC_SPACE: &str = "memory:///ice/db/my table";
        const LOC_UTF8: &str = "memory:///ice/db/café";
        const LOC_SLASH: &str = "memory:///ice/db/slash%2Ftable";

        let provider = Arc::new(
            IcebergVendingCatalog::with_credentials(LOC_PCT25, issued_storage_credentials)
                .with_case_insensitive_identifiers(false),
        );
        let manager = single_catalog_manager(provider.clone()).unwrap();
        let pct25_store = Arc::new(InMemory::new());
        let pct20_store = Arc::new(InMemory::new());
        let space_store = Arc::new(InMemory::new());
        let utf8_store = Arc::new(InMemory::new());
        let slash_store = Arc::new(InMemory::new());
        let fetches: Arc<Mutex<Vec<(String, StorageCredentialFetch)>>> =
            Arc::new(Mutex::new(Vec::new()));

        let factory: VendedStoreFactory = {
            let (pct25_store, pct20_store, space_store, utf8_store, slash_store, fetches) = (
                Arc::clone(&pct25_store),
                Arc::clone(&pct20_store),
                Arc::clone(&space_store),
                Arc::clone(&utf8_store),
                Arc::clone(&slash_store),
                Arc::clone(&fetches),
            );
            Arc::new(move |request| {
                let key = match request.kind {
                    StorageCredential::S3 { access_key_id, .. } => access_key_id.as_str(),
                    _ => {
                        return Err(object_store::Error::Generic {
                            store: "test",
                            source: "expected S3 test credential".into(),
                        });
                    }
                };
                fetches
                    .lock()
                    .unwrap()
                    .push((key.to_string(), request.fetch));
                match key {
                    "KEY_PCT25" => Ok(Arc::clone(&pct25_store) as Arc<dyn ObjectStore>),
                    "KEY_PCT20" => Ok(Arc::clone(&pct20_store) as Arc<dyn ObjectStore>),
                    "KEY_SPACE" => Ok(Arc::clone(&space_store) as Arc<dyn ObjectStore>),
                    "KEY_UTF8" => Ok(Arc::clone(&utf8_store) as Arc<dyn ObjectStore>),
                    "KEY_SLASH" => Ok(Arc::clone(&slash_store) as Arc<dyn ObjectStore>),
                    other => Err(object_store::Error::Generic {
                        store: "test",
                        source: format!("unexpected key: {other}").into(),
                    }),
                }
            })
        };

        let config = SessionConfig::new()
            .with_extension(Arc::new(manager))
            .with_extension(Arc::new(VendedObjectStores::with_factory(factory)));
        let ctx = SessionContext::new_with_config(config);
        let default_store = Arc::new(InMemory::new());
        ctx.runtime_env().register_object_store(
            &Url::parse("memory:///").unwrap(),
            Arc::clone(&default_store) as Arc<dyn ObjectStore>,
        );

        let make_exec = |table: Vec<String>, loc: &str| {
            LakehouseExecutionContext::catalog_table_context(
                CatalogProviderId("iceberg_rest".to_string()),
                table,
                CatalogTableIdentity {
                    table_id: None,
                    table_uri: Some(loc.to_string()),
                },
                LakehouseOperation::Read,
                LakehouseFormat::Iceberg,
                LakehouseAuthority::CatalogAuthoritative {
                    lifecycle: TableLifecycle::Managed,
                    pointer: MetadataPointerAuthority::IcebergRest,
                    commit: CommitAuthority::IcebergRestCommit,
                },
                ScanAuthority::ClientLakeSource,
            )
        };
        let make_creds = |key: &str, expires_at_ms: Option<i64>| TableStorageCredentials {
            credential: StorageCredential::S3 {
                access_key_id: key.to_string(),
                secret_access_key: "secret".to_string(),
                session_token: None,
                endpoint: None,
            },
            expires_at_ms,
            access: StorageAccess::ReadWrite,
        };

        // Install `my%2520table`, `my%20table`, `my table`, UTF-8, and `%2F` tables.
        for (tbl_name, loc, key, expires) in [
            ("tbl_pct25", LOC_PCT25, "KEY_PCT25", Some(1)),
            ("tbl_pct20", LOC_PCT20, "KEY_PCT20", None),
            ("tbl_space", LOC_SPACE, "KEY_SPACE", Some(1)),
            ("tbl_utf8", LOC_UTF8, "KEY_UTF8", None),
            ("tbl_slash", LOC_SLASH, "KEY_SLASH", None),
        ] {
            let tbl = vec!["default".to_string(), tbl_name.to_string()];
            install_execution_storage_credentials(
                &ctx,
                &tbl,
                Some(loc),
                &make_exec(tbl.clone(), loc),
                None,
                InitialStorageCredentials::Provided(vec![ScopedTableStorageCredentials {
                    location: loc.to_string(),
                    credentials: make_creds(key, expires),
                }]),
            )
            .await
            .unwrap();
        }

        let store = ctx
            .runtime_env()
            .object_store_registry
            .get_store(&Url::parse("memory:///").unwrap())
            .unwrap();

        let pct25_path = Path::parse("ice/db/my%2520table/data/part-0.parquet").unwrap();
        let pct20_path = Path::parse("ice/db/my%20table/data/part-0.parquet").unwrap();
        let space_path = Path::parse("ice/db/my table/data/part-0.parquet").unwrap();
        let utf8_path = Path::parse("ice/db/café/data/part-0.parquet").unwrap();
        let slash_path = Path::parse("ice/db/slash%2Ftable/data/part-0.parquet").unwrap();

        store.put(&pct25_path, "pct25".into()).await.unwrap();
        store.put(&pct20_path, "pct20".into()).await.unwrap();
        store.put(&space_path, "space".into()).await.unwrap();
        store.put(&utf8_path, "utf8".into()).await.unwrap();
        store.put(&slash_path, "slash".into()).await.unwrap();

        assert!(pct25_store.get(&pct25_path).await.is_ok());
        assert!(pct20_store.get(&pct25_path).await.is_err());
        assert!(space_store.get(&pct25_path).await.is_err());

        assert!(pct20_store.get(&pct20_path).await.is_ok());
        assert!(space_store.get(&pct20_path).await.is_err());

        assert!(space_store.get(&space_path).await.is_ok());
        assert!(pct20_store.get(&space_path).await.is_err());
        assert!(pct25_store.get(&space_path).await.is_err());

        assert!(utf8_store.get(&utf8_path).await.is_ok());
        assert!(slash_store.get(&slash_path).await.is_ok());
        assert!(default_store.get(&space_path).await.is_err());

        // Expired credential refreshes must send the original unescaped `location` string
        // to the catalog, NOT the escaped route URL.
        let pct25_fetch = fetches
            .lock()
            .unwrap()
            .iter()
            .find(|(k, _)| k == "KEY_PCT25")
            .unwrap()
            .1
            .clone();
        let space_fetch = fetches
            .lock()
            .unwrap()
            .iter()
            .find(|(k, _)| k == "KEY_SPACE")
            .unwrap()
            .1
            .clone();
        let _ = pct25_fetch(StorageAccess::ReadWrite).await;
        let _ = space_fetch(StorageAccess::ReadWrite).await;

        let requests = provider.credential_requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0].1.location, LOC_PCT25);
        assert_eq!(requests[1].1.location, LOC_SPACE);
    }

    #[tokio::test]
    async fn table_storage_credentials_cleanup_evicts_on_last_drop_not_intermediate_clone()
    -> CatalogResult<()> {
        let session = TestSession::new(issued_storage_credentials, true);
        session.install(CommitAuthority::IcebergRestCommit).await?;
        assert!(session.is_vended().await);

        let cleanup = table_storage_credentials_cleanup(&session.ctx, &["items".to_string()])
            .ok_or_else(|| CatalogError::InvalidArgument("expected cleanup handle".to_string()))?;
        let temp_clone = cleanup.clone();

        // Dropping a temporary clone does not evict while a live handle remains.
        drop(temp_clone);
        assert!(session.is_vended().await);

        // Dropping the last handle evicts immediately.
        drop(cleanup);
        assert!(!session.is_vended().await);
        Ok(())
    }

    #[tokio::test]
    async fn stale_table_storage_credentials_cleanup_does_not_evict_newer_install()
    -> CatalogResult<()> {
        let session = TestSession::new(issued_storage_credentials, true);
        let table = vec!["default".to_string(), "items".to_string()];

        // Returns None when nothing is installed yet.
        assert!(table_storage_credentials_cleanup(&session.ctx, &table).is_none());

        // First statement installs credentials and creates a cleanup handle.
        let execution = LakehouseExecutionContext::catalog_table_context(
            CatalogProviderId("iceberg".to_string()),
            table.clone(),
            CatalogTableIdentity {
                table_id: None,
                table_uri: Some(LOCATION.to_string()),
            },
            LakehouseOperation::Write,
            LakehouseFormat::Iceberg,
            LakehouseAuthority::CatalogAuthoritative {
                lifecycle: TableLifecycle::Managed,
                pointer: MetadataPointerAuthority::IcebergRest,
                commit: CommitAuthority::IcebergRestCommit,
            },
            ScanAuthority::ClientLakeSource,
        );
        let first_creds = issued_storage_credentials()?.unwrap();
        install_execution_storage_credentials(
            &session.ctx,
            &table,
            Some(LOCATION),
            &execution,
            None,
            InitialStorageCredentials::Provided(vec![ScopedTableStorageCredentials {
                location: LOCATION.to_string(),
                credentials: first_creds.clone(),
            }]),
        )
        .await?;
        let stale_cleanup = table_storage_credentials_cleanup(&session.ctx, &table)
            .ok_or_else(|| CatalogError::InvalidArgument("expected first cleanup".to_string()))?;

        // Second statement re-installs (in-place reuse) for the same table.
        install_execution_storage_credentials(
            &session.ctx,
            &table,
            Some(LOCATION),
            &execution,
            None,
            InitialStorageCredentials::Provided(vec![ScopedTableStorageCredentials {
                location: LOCATION.to_string(),
                credentials: first_creds,
            }]),
        )
        .await?;
        let fresh_cleanup = table_storage_credentials_cleanup(&session.ctx, &table)
            .ok_or_else(|| CatalogError::InvalidArgument("expected second cleanup".to_string()))?;

        // Running the stale cleanup must NOT evict the second statement's credentials.
        stale_cleanup.run_now();
        assert!(session.is_vended().await);

        // Running the current generation's cleanup evicts normally.
        fresh_cleanup.run_now();
        assert!(!session.is_vended().await);
        Ok(())
    }

    #[tokio::test]
    async fn warm_read_upgrades_to_read_write_and_falls_back_to_ambient_on_decline()
    -> CatalogResult<()> {
        use std::sync::atomic::{AtomicUsize, Ordering};

        #[derive(Clone, Copy)]
        enum WriteBehavior {
            Allow,
            DeclineNone,
            DeclineForbidden,
            DeclineUnavailable,
            DeclineExternal,
        }

        struct AccessSplitCatalog {
            write_behavior: WriteBehavior,
            requests: Mutex<Vec<StorageAccess>>,
        }

        #[async_trait]
        impl CatalogProvider for AccessSplitCatalog {
            fn get_name(&self) -> &str {
                "iceberg"
            }

            fn case_insensitive_identifiers(&self) -> bool {
                true
            }

            fn lakehouse_capabilities(&self) -> Vec<LakehouseCapability> {
                vec![
                    LakehouseCapability::IcebergRestCommit,
                    LakehouseCapability::CredentialVending,
                ]
            }

            async fn get_table_storage_credentials(
                &self,
                _database: &Namespace,
                _table: &str,
                request: TableStorageCredentialsRequest,
            ) -> CatalogResult<Option<TableStorageCredentials>> {
                self.requests.lock().unwrap().push(request.access);
                match request.access {
                    StorageAccess::Read => Ok(Some(TableStorageCredentials {
                        credential: StorageCredential::GcsOauth {
                            token: "ro-token".to_string(),
                        },
                        expires_at_ms: None,
                        access: StorageAccess::Read,
                    })),
                    StorageAccess::ReadWrite => match self.write_behavior {
                        WriteBehavior::Allow => Ok(Some(TableStorageCredentials {
                            credential: StorageCredential::GcsOauth {
                                token: "rw-token".to_string(),
                            },
                            expires_at_ms: None,
                            access: StorageAccess::ReadWrite,
                        })),
                        WriteBehavior::DeclineNone => Ok(None),
                        WriteBehavior::DeclineForbidden => {
                            Err(CatalogError::Forbidden("write forbidden".to_string()))
                        }
                        WriteBehavior::DeclineUnavailable => Err(
                            CatalogError::CredentialUnavailable("write not supported".to_string()),
                        ),
                        WriteBehavior::DeclineExternal => {
                            Err(CatalogError::External("temporary 503".to_string()))
                        }
                    },
                }
            }

            async fn create_database(
                &self,
                _: &Namespace,
                _: CreateDatabaseOptions,
            ) -> CatalogResult<DatabaseStatus> {
                unsupported()
            }
            async fn get_database(&self, _: &Namespace) -> CatalogResult<DatabaseStatus> {
                unsupported()
            }
            async fn list_databases(
                &self,
                _: Option<&Namespace>,
            ) -> CatalogResult<Vec<DatabaseStatus>> {
                unsupported()
            }
            async fn drop_database(
                &self,
                _: &Namespace,
                _: DropDatabaseOptions,
            ) -> CatalogResult<()> {
                unsupported()
            }
            async fn create_table(
                &self,
                _: &Namespace,
                _: &str,
                _: CreateTableOptions,
            ) -> CatalogResult<TableStatus> {
                unsupported()
            }
            async fn get_table(&self, _: &Namespace, _: &str) -> CatalogResult<TableStatus> {
                unsupported()
            }
            async fn list_tables(&self, _: &Namespace) -> CatalogResult<Vec<TableStatus>> {
                unsupported()
            }
            async fn drop_table(
                &self,
                _: &Namespace,
                _: &str,
                _: DropTableOptions,
            ) -> CatalogResult<()> {
                unsupported()
            }
            async fn alter_table(
                &self,
                _: &Namespace,
                _: &str,
                _: AlterTableOptions,
            ) -> CatalogResult<()> {
                unsupported()
            }
            async fn rename_table(
                &self,
                _: &Namespace,
                _: &str,
                _: &Namespace,
                _: &str,
            ) -> CatalogResult<()> {
                unsupported()
            }
            async fn create_view(
                &self,
                _: &Namespace,
                _: &str,
                _: CreateViewOptions,
            ) -> CatalogResult<TableStatus> {
                unsupported()
            }
            async fn get_view(&self, _: &Namespace, _: &str) -> CatalogResult<TableStatus> {
                unsupported()
            }
            async fn list_views(&self, _: &Namespace) -> CatalogResult<Vec<TableStatus>> {
                unsupported()
            }
            async fn drop_view(
                &self,
                _: &Namespace,
                _: &str,
                _: DropViewOptions,
            ) -> CatalogResult<()> {
                unsupported()
            }
        }

        let make_ctx = |write_behavior: WriteBehavior| {
            let provider = Arc::new(AccessSplitCatalog {
                write_behavior,
                requests: Mutex::new(Vec::new()),
            });
            let manager = single_catalog_manager(provider.clone()).unwrap();
            let vended = Arc::new(InMemory::new());
            let ambient = Arc::new(InMemory::new());
            let store_creations = Arc::new(AtomicUsize::new(0));
            let factory: VendedStoreFactory = {
                let vended = Arc::clone(&vended);
                let store_creations = Arc::clone(&store_creations);
                Arc::new(move |_| {
                    store_creations.fetch_add(1, Ordering::SeqCst);
                    Ok(vended.clone() as Arc<dyn ObjectStore>)
                })
            };
            let stores = Arc::new(VendedObjectStores::with_factory(factory));
            let config = SessionConfig::new()
                .with_extension(Arc::new(manager))
                .with_extension(Arc::clone(&stores));
            let ctx = SessionContext::new_with_config(config);
            ctx.runtime_env()
                .register_object_store(&Url::parse(LOCATION).unwrap(), ambient.clone());
            (ctx, provider, stores, vended, ambient, store_creations)
        };

        async fn install_op(ctx: &SessionContext, op: LakehouseOperation) -> CatalogResult<()> {
            let execution = LakehouseExecutionContext::catalog_table_context(
                CatalogProviderId("iceberg".to_string()),
                vec![
                    "iceberg".to_string(),
                    "default".to_string(),
                    "items".to_string(),
                ],
                CatalogTableIdentity {
                    table_id: None,
                    table_uri: Some(LOCATION.to_string()),
                },
                op,
                LakehouseFormat::Iceberg,
                LakehouseAuthority::CatalogAuthoritative {
                    lifecycle: TableLifecycle::Managed,
                    pointer: MetadataPointerAuthority::IcebergRest,
                    commit: CommitAuthority::IcebergRestCommit,
                },
                ScanAuthority::ClientLakeSource,
            );
            install_execution_storage_credentials(
                ctx,
                &["default".to_string(), "items".to_string()],
                Some(LOCATION),
                &execution,
                None,
                InitialStorageCredentials::Fetch,
            )
            .await
        }

        let url = Url::parse(LOCATION).unwrap();
        let owner = format!("{:?}", vec!["iceberg", "default", "items"]);

        // 1. Warm READ -> READ_WRITE upgrade succeeds in place, bumps routes_version,
        //    and subsequent READ_WRITE makes 0 extra catalog requests.
        {
            let (ctx, provider, stores, vended, _, store_creations) =
                make_ctx(WriteBehavior::Allow);
            install_op(&ctx, LakehouseOperation::Read).await?;
            assert_eq!(stores.routes_version(), 1);
            assert!(stores.contains_access(&url, &owner, StorageAccess::Read));
            assert!(!stores.contains_access(&url, &owner, StorageAccess::ReadWrite));

            install_op(&ctx, LakehouseOperation::Write).await?;
            assert_eq!(stores.routes_version(), 2);
            assert!(stores.contains_access(&url, &owner, StorageAccess::ReadWrite));
            assert_eq!(store_creations.load(Ordering::SeqCst), 1);

            install_op(&ctx, LakehouseOperation::Write).await?;
            assert_eq!(
                provider.requests.lock().unwrap().as_slice(),
                &[StorageAccess::Read, StorageAccess::ReadWrite]
            );
            let store = ctx
                .runtime_env()
                .object_store_registry
                .get_store(&url)
                .unwrap();
            let path = Path::from("warehouse/items/vended.txt");
            store.put(&path, "ok".into()).await.unwrap();
            assert!(vended.head(&path).await.is_ok());
        }

        // 2. Warm READ -> READ_WRITE declined (`Ok(None)`, `403`, `501`, `External`) overlays
        //    ambient Write `NotIssued` (S4) while PRESERVING warm vended `Read`, bumps
        //    routes_version, and does not ping-pong on subsequent READ or WRITE.
        for behavior in [
            WriteBehavior::DeclineNone,
            WriteBehavior::DeclineForbidden,
            WriteBehavior::DeclineUnavailable,
            WriteBehavior::DeclineExternal,
        ] {
            let (ctx, provider, stores, vended, ambient, _) = make_ctx(behavior);
            install_op(&ctx, LakehouseOperation::Read).await?;
            assert_eq!(stores.routes_version(), 1);

            install_op(&ctx, LakehouseOperation::Write).await?;
            assert_eq!(stores.routes_version(), 2);
            assert!(stores.contains_access(&url, &owner, StorageAccess::Read));
            assert!(!stores.contains_access(&url, &owner, StorageAccess::ReadWrite));
            assert!(stores.is_not_issued(&url, &owner, StorageAccess::ReadWrite));
            assert!(!stores.is_not_issued(&url, &owner, StorageAccess::Read));

            let store = ctx
                .runtime_env()
                .object_store_registry
                .get_store(&url)
                .unwrap();
            let vended_read_path = Path::from("warehouse/items/vended_read.txt");
            vended
                .put(&vended_read_path, "from-vended".into())
                .await
                .unwrap();
            let read_bytes = store
                .get(&vended_read_path)
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap();
            assert_eq!(read_bytes.as_ref(), b"from-vended");

            let write_path = Path::from("warehouse/items/ambient.txt");
            store.put(&write_path, "ok".into()).await.unwrap();
            assert!(ambient.head(&write_path).await.is_ok());
            assert!(vended.head(&write_path).await.is_err());

            // Subsequent READ and WRITE make 0 extra catalog requests.
            install_op(&ctx, LakehouseOperation::Read).await?;
            install_op(&ctx, LakehouseOperation::Write).await?;
            assert_eq!(
                provider.requests.lock().unwrap().as_slice(),
                &[StorageAccess::Read, StorageAccess::ReadWrite]
            );
        }

        // 3. Cold Write `403 Forbidden` (Option B): automatically falls back to ONE `Read`
        //    fetch and enters hybrid S4 (`Vended(Read)` + `Write = NotIssued`), so cold and
        //    warm `EXPLAIN INSERT` / CHECK-constraint reads behave identically.
        {
            let (ctx, provider, stores, vended, ambient, _) =
                make_ctx(WriteBehavior::DeclineForbidden);
            install_op(&ctx, LakehouseOperation::Write).await?;
            assert_eq!(
                provider.requests.lock().unwrap().as_slice(),
                &[StorageAccess::ReadWrite, StorageAccess::Read]
            );
            assert!(stores.contains_access(&url, &owner, StorageAccess::Read));
            assert!(!stores.contains_access(&url, &owner, StorageAccess::ReadWrite));
            assert!(stores.is_not_issued(&url, &owner, StorageAccess::ReadWrite));
            assert!(!stores.is_not_issued(&url, &owner, StorageAccess::Read));

            let store = ctx
                .runtime_env()
                .object_store_registry
                .get_store(&url)
                .unwrap();
            let read_path = Path::from("warehouse/items/cold_read.txt");
            vended.put(&read_path, "ro-data".into()).await.unwrap();
            assert_eq!(
                store
                    .get(&read_path)
                    .await
                    .unwrap()
                    .bytes()
                    .await
                    .unwrap()
                    .as_ref(),
                b"ro-data"
            );

            let write_path = Path::from("warehouse/items/cold_write.txt");
            store.put(&write_path, "ok".into()).await.unwrap();
            assert!(ambient.head(&write_path).await.is_ok());
            assert!(vended.head(&write_path).await.is_err());

            // Follow-up Read and Write reuse S4 with 0 extra catalog calls, and the cold
            // atomic S4 install bumped routes_version once with `overlay_only = false` so
            // generation-scoped cleanup fully evicts it back to S0.
            assert_eq!(stores.routes_version(), 1);
            install_op(&ctx, LakehouseOperation::Read).await?;
            install_op(&ctx, LakehouseOperation::Write).await?;
            assert_eq!(
                provider.requests.lock().unwrap().as_slice(),
                &[StorageAccess::ReadWrite, StorageAccess::Read]
            );
            let cold_gen = stores.owner_generation(&owner).unwrap();
            assert!(stores.remove_if_generation(&owner, cold_gen));
            assert!(!stores.contains_access(&url, &owner, StorageAccess::Read));
            assert!(!stores.is_not_issued(&url, &owner, StorageAccess::ReadWrite));
        }

        // 4. Cold Write non-403 decline (`501`) followed by Read (`MERGE INTO t USING t`):
        //    Write makes 1 RPC (S3), then Read fetches Read (S3 -> S4) while preserving
        //    Write `NotIssued` negative cache.
        {
            let (ctx, provider, stores, vended, ambient, _) =
                make_ctx(WriteBehavior::DeclineUnavailable);
            install_op(&ctx, LakehouseOperation::Write).await?;
            assert_eq!(
                provider.requests.lock().unwrap().as_slice(),
                &[StorageAccess::ReadWrite]
            );
            assert!(stores.is_not_issued(&url, &owner, StorageAccess::ReadWrite));
            assert!(!stores.is_not_issued(&url, &owner, StorageAccess::Read));
            assert!(!stores.contains_access(&url, &owner, StorageAccess::Read));

            // Read in same statement fetches Read and transitions S3 -> S4 without clobbering
            // Write `NotIssued`.
            install_op(&ctx, LakehouseOperation::Read).await?;
            assert_eq!(
                provider.requests.lock().unwrap().as_slice(),
                &[StorageAccess::ReadWrite, StorageAccess::Read]
            );
            assert!(stores.contains_access(&url, &owner, StorageAccess::Read));
            assert!(stores.is_not_issued(&url, &owner, StorageAccess::ReadWrite));

            let store = ctx
                .runtime_env()
                .object_store_registry
                .get_store(&url)
                .unwrap();
            let read_path = Path::from("warehouse/items/merge_read.txt");
            vended.put(&read_path, "vended".into()).await.unwrap();
            assert_eq!(
                store
                    .get(&read_path)
                    .await
                    .unwrap()
                    .bytes()
                    .await
                    .unwrap()
                    .as_ref(),
                b"vended"
            );
            let write_path = Path::from("warehouse/items/merge_write.txt");
            store.put(&write_path, "ok".into()).await.unwrap();
            assert!(ambient.head(&write_path).await.is_ok());
            assert!(vended.head(&write_path).await.is_err());

            // Follow-up Write stays negatively cached (0 extra catalog calls).
            install_op(&ctx, LakehouseOperation::Write).await?;
            assert_eq!(
                provider.requests.lock().unwrap().as_slice(),
                &[StorageAccess::ReadWrite, StorageAccess::Read]
            );
        }

        Ok(())
    }

    #[tokio::test]
    async fn canonical_namespace_unifies_owner_keys_across_wrappers_and_eviction()
    -> CatalogResult<()> {
        use sail_common::config::CatalogCacheConfig;

        use crate::provider::{CachingCatalogProvider, RuntimeAwareCatalogProvider};

        struct DefaultCatalogAliasProvider {
            name: String,
            default_catalog: String,
            inner: IcebergVendingCatalog,
        }

        #[async_trait]
        impl CatalogProvider for DefaultCatalogAliasProvider {
            fn get_name(&self) -> &str {
                &self.name
            }

            fn canonical_namespace(&self, database: &Namespace) -> Namespace {
                if database.tail.is_empty() {
                    Namespace {
                        head: Arc::from(self.default_catalog.as_str()),
                        tail: vec![Arc::clone(&database.head)],
                    }
                } else {
                    database.clone()
                }
            }

            fn case_insensitive_identifiers(&self) -> bool {
                true
            }

            fn lakehouse_capabilities(&self) -> Vec<LakehouseCapability> {
                self.inner.lakehouse_capabilities()
            }

            async fn get_table_storage_credentials(
                &self,
                database: &Namespace,
                table: &str,
                request: TableStorageCredentialsRequest,
            ) -> CatalogResult<Option<TableStorageCredentials>> {
                self.inner
                    .get_table_storage_credentials(database, table, request)
                    .await
            }

            async fn create_database(
                &self,
                database: &Namespace,
                options: CreateDatabaseOptions,
            ) -> CatalogResult<DatabaseStatus> {
                self.inner.create_database(database, options).await
            }
            async fn get_database(&self, database: &Namespace) -> CatalogResult<DatabaseStatus> {
                self.inner.get_database(database).await
            }
            async fn list_databases(
                &self,
                prefix: Option<&Namespace>,
            ) -> CatalogResult<Vec<DatabaseStatus>> {
                self.inner.list_databases(prefix).await
            }
            async fn drop_database(
                &self,
                _database: &Namespace,
                _options: DropDatabaseOptions,
            ) -> CatalogResult<()> {
                Ok(())
            }
            async fn create_table(
                &self,
                database: &Namespace,
                table: &str,
                options: CreateTableOptions,
            ) -> CatalogResult<TableStatus> {
                self.inner.create_table(database, table, options).await
            }
            async fn get_table(
                &self,
                database: &Namespace,
                table: &str,
            ) -> CatalogResult<TableStatus> {
                let mut status = self.inner.get_table(database, table).await?;
                status.catalog = Some(self.name.clone());
                status.database = self.canonical_namespace(database).into();
                if let TableKind::Table { location, .. } = &mut status.kind {
                    *location = Some(LOCATION.to_string());
                }
                Ok(status)
            }
            async fn list_tables(&self, database: &Namespace) -> CatalogResult<Vec<TableStatus>> {
                Ok(vec![self.get_table(database, "items").await?])
            }
            async fn drop_table(
                &self,
                _database: &Namespace,
                _table: &str,
                _options: DropTableOptions,
            ) -> CatalogResult<()> {
                Ok(())
            }
            async fn alter_table(
                &self,
                database: &Namespace,
                table: &str,
                options: AlterTableOptions,
            ) -> CatalogResult<()> {
                self.inner.alter_table(database, table, options).await
            }
            async fn rename_table(
                &self,
                _database: &Namespace,
                _table: &str,
                _destination_database: &Namespace,
                _destination_table: &str,
            ) -> CatalogResult<()> {
                Ok(())
            }
            async fn create_view(
                &self,
                database: &Namespace,
                view: &str,
                options: CreateViewOptions,
            ) -> CatalogResult<TableStatus> {
                self.inner.create_view(database, view, options).await
            }
            async fn get_view(
                &self,
                database: &Namespace,
                view: &str,
            ) -> CatalogResult<TableStatus> {
                self.inner.get_view(database, view).await
            }
            async fn list_views(&self, database: &Namespace) -> CatalogResult<Vec<TableStatus>> {
                self.inner.list_views(database).await
            }
            async fn drop_view(
                &self,
                database: &Namespace,
                view: &str,
                options: DropViewOptions,
            ) -> CatalogResult<()> {
                self.inner.drop_view(database, view, options).await
            }
        }

        let requests_ref = Arc::new(DefaultCatalogAliasProvider {
            name: "uc".to_string(),
            default_catalog: "unity".to_string(),
            inner: IcebergVendingCatalog::vending(LOCATION),
        });
        // Wrap through BOTH RuntimeAwareCatalogProvider and CachingCatalogProvider.
        let runtime_wrapped = RuntimeAwareCatalogProvider::try_new(
            || {
                Ok(DefaultCatalogAliasProvider {
                    name: "uc".to_string(),
                    default_catalog: "unity".to_string(),
                    inner: IcebergVendingCatalog::vending(LOCATION),
                })
            },
            tokio::runtime::Handle::current(),
        )?;
        let cached: Arc<dyn CatalogProvider> = Arc::new(CachingCatalogProvider::new(
            Arc::new(runtime_wrapped),
            CatalogCacheConfig::default(),
            None,
        ));
        assert_eq!(
            cached.canonical_namespace(&Namespace::try_from(vec!["default"]).unwrap()),
            Namespace::try_from(vec!["unity", "default"]).unwrap()
        );

        let manager = Arc::new(CatalogManager::try_new(CatalogManagerOptions {
            catalogs: std::iter::once((
                "uc".to_string(),
                requests_ref.clone() as Arc<dyn CatalogProvider>,
            ))
            .collect(),
            default_catalog: "uc".to_string(),
            default_database: vec!["default".to_string()],
            global_temporary_database: vec!["global_temp".to_string()],
        })?);
        let vended = Arc::new(InMemory::new());
        let factory: VendedStoreFactory = {
            let vended = Arc::clone(&vended);
            Arc::new(move |_| Ok(vended.clone() as Arc<dyn ObjectStore>))
        };
        let stores = Arc::new(VendedObjectStores::with_factory(factory));
        let config = SessionConfig::new()
            .with_extension(Arc::clone(&manager))
            .with_extension(Arc::clone(&stores));
        let ctx = SessionContext::new_with_config(config);
        let url = Url::parse(LOCATION).unwrap();
        ctx.runtime_env()
            .register_object_store(&url, Arc::new(InMemory::new()));

        let make_execution = || {
            LakehouseExecutionContext::catalog_table_context(
                CatalogProviderId("uc".to_string()),
                vec![
                    "uc".to_string(),
                    "unity".to_string(),
                    "default".to_string(),
                    "items".to_string(),
                ],
                CatalogTableIdentity {
                    table_id: None,
                    table_uri: Some(LOCATION.to_string()),
                },
                LakehouseOperation::Read,
                LakehouseFormat::Iceberg,
                LakehouseAuthority::CatalogAuthoritative {
                    lifecycle: TableLifecycle::Managed,
                    pointer: MetadataPointerAuthority::IcebergRest,
                    commit: CommitAuthority::IcebergRestCommit,
                },
                ScanAuthority::ClientLakeSource,
            )
        };
        let canonical_owner = format!("{:?}", vec!["uc", "unity", "default", "items"]);

        // 1. Short-form and explicit-form aliases share a single credential fetch.
        for alias in [
            vec!["items"],
            vec!["default", "items"],
            vec!["unity", "default", "items"],
            vec!["uc", "default", "items"],
            vec!["uc", "unity", "default", "items"],
            vec!["uc", "UNITY", "Default", "ITEMS"],
        ] {
            let table: Vec<String> = alias.into_iter().map(str::to_string).collect();
            install_execution_storage_credentials(
                &ctx,
                &table,
                Some(LOCATION),
                &make_execution(),
                None,
                InitialStorageCredentials::Fetch,
            )
            .await?;
        }
        // `session_catalog: Some(provider)` path also resolves short-form to canonical owner.
        let session_provider: Arc<dyn CatalogProvider> = requests_ref.clone();
        install_execution_storage_credentials(
            &ctx,
            &["uc".to_string(), "default".to_string(), "items".to_string()],
            Some(LOCATION),
            &make_execution(),
            Some(&session_provider),
            InitialStorageCredentials::Fetch,
        )
        .await?;

        assert!(stores.contains(&url, &canonical_owner));
        assert_eq!(
            requests_ref.inner.credential_requests.lock().unwrap().len(),
            1
        );

        // 2. `table_storage_credentials_cleanup` matches across short vs explicit forms.
        let cleanup = table_storage_credentials_cleanup(
            &ctx,
            &[
                "uc".to_string(),
                "unity".to_string(),
                "default".to_string(),
                "items".to_string(),
            ],
        )
        .unwrap();
        cleanup.run_now();
        assert!(!stores.contains(&url, &canonical_owner));

        // 3. `remove_table_storage_credentials` with explicit form evicts route installed via
        //    short form, and vice versa.
        install_execution_storage_credentials(
            &ctx,
            &["default".to_string(), "items".to_string()],
            Some(LOCATION),
            &make_execution(),
            None,
            InitialStorageCredentials::Fetch,
        )
        .await?;
        assert!(stores.contains(&url, &canonical_owner));
        remove_table_storage_credentials(
            &ctx,
            &[
                "uc".to_string(),
                "unity".to_string(),
                "default".to_string(),
                "items".to_string(),
            ],
        );
        assert!(!stores.contains(&url, &canonical_owner));

        install_execution_storage_credentials(
            &ctx,
            &[
                "uc".to_string(),
                "unity".to_string(),
                "default".to_string(),
                "items".to_string(),
            ],
            Some(LOCATION),
            &make_execution(),
            None,
            InitialStorageCredentials::Fetch,
        )
        .await?;
        assert!(stores.contains(&url, &canonical_owner));
        remove_table_storage_credentials(&ctx, &["default".to_string(), "items".to_string()]);
        assert!(!stores.contains(&url, &canonical_owner));

        Ok(())
    }
}
