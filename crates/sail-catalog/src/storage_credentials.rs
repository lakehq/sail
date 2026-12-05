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
    BeginTableAccessRequest, LakehouseCreatePlan, LakehouseResolvedTable, TableAccessPurpose,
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
    /// Wraps a single-prefix credential for `location` as [`Self::Provided`].
    pub fn from_single(location: impl Into<String>, credentials: TableStorageCredentials) -> Self {
        Self::Provided(vec![ScopedTableStorageCredentials {
            location: location.into(),
            credentials,
        }])
    }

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
    /// preferring non-empty `resolved_credentials` over `session_credentials`, and falling
    /// back to [`Self::Fetch`] for Delta tables or [`Self::NotProvided`] otherwise.
    pub fn from_resolved_and_session(
        resolved_credentials: Option<Vec<ScopedTableStorageCredentials>>,
        session_credentials: Option<Vec<ScopedTableStorageCredentials>>,
        format: LakehouseFormat,
    ) -> Self {
        Self::from_optional_scoped(
            resolved_credentials
                .filter(|credentials| !credentials.is_empty())
                .or(session_credentials),
            format == LakehouseFormat::Delta,
        )
    }
}

/// Installs storage credentials planned by [`CatalogManager::plan_lakehouse_create`],
/// consuming any initial credentials returned on `create_plan.staged` to avoid an extra
/// catalog round-trip.
pub async fn install_create_plan_storage_credentials<C: SessionExtensionAccessor + ?Sized>(
    ctx: &C,
    table: &[String],
    create_plan: &mut LakehouseCreatePlan,
) -> CatalogResult<Option<TableAccessCleanup>> {
    let (staging_table_id, initial_credentials) = create_plan
        .staged
        .as_mut()
        .map(|staged| {
            (
                staged.staging_table_id.clone(),
                staged.initial_credentials.take(),
            )
        })
        .unwrap_or((None, None));
    let initial = match initial_credentials {
        Some(credentials) => create_plan
            .table
            .status
            .location
            .as_deref()
            .or(create_plan
                .table
                .execution
                .table_identity
                .table_uri
                .as_deref())
            .map(|location| InitialStorageCredentials::from_single(location, credentials))
            .unwrap_or(InitialStorageCredentials::NotProvided),
        None if create_plan.table.execution.format == LakehouseFormat::Delta => {
            InitialStorageCredentials::Fetch
        }
        None => InitialStorageCredentials::NotProvided,
    };
    install_table_storage_credentials(ctx, table, &create_plan.table, staging_table_id, initial)
        .await?;
    Ok(create_plan
        .staged
        .is_some()
        .then(|| table_storage_credentials_cleanup(ctx, table))
        .flatten())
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
/// Only catalog-coordinated Delta (`DeltaRatifiedCommit`) and Iceberg REST
/// (`IcebergRestCommit`) tables are considered.
///
/// When `initial` is [`InitialStorageCredentials::Provided`] (for example, credentials
/// returned when loading/creating/staging a table), those credentials are installed
/// immediately without an extra catalog request. When `initial` is
/// [`InitialStorageCredentials::NotProvided`], no catalog request is made.
pub async fn install_table_storage_credentials<C: SessionExtensionAccessor + ?Sized>(
    ctx: &C,
    table: &[String],
    resolved: &LakehouseResolvedTable,
    staging_table_id: Option<String>,
    initial: InitialStorageCredentials,
) -> CatalogResult<()> {
    install_execution_storage_credentials(
        ctx,
        table,
        resolved.status.location.as_deref(),
        &resolved.execution,
        None,
        staging_table_id,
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
    staging_table_id: Option<String>,
    initial: InitialStorageCredentials,
) -> CatalogResult<()> {
    let supported = (execution.format == LakehouseFormat::Delta
        && execution.commit == CommitAuthority::DeltaRatifiedCommit)
        || (execution.format == LakehouseFormat::Iceberg
            && execution.commit == CommitAuthority::IcebergRestCommit);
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
    let make_fetch = |entry_location: String,
                      entry_staging_id: Option<String>,
                      s3_defaults: Option<S3Endpoint>|
     -> StorageCredentialFetch {
        let source = Arc::clone(&source);
        let name = name.clone();
        Arc::new(move |access: StorageAccess| {
            let source = Arc::clone(&source);
            let name = name.clone();
            let request = TableStorageCredentialsRequest {
                location: entry_location.clone(),
                access,
                staging_table_id: entry_staging_id.clone(),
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
                    let fetch = make_fetch(entry.location, staging_table_id.clone(), s3_defaults);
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
                staging_table_id: staging_table_id.clone(),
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
                        staging_table_id: staging_table_id.clone(),
                        s3_defaults: None,
                    };
                    let (read_msg, read_ttl) =
                        match source.get_table_storage_credentials(read_request).await {
                            Ok(Some(read_initial)) => {
                                let s3_defaults = read_initial.credential.s3_endpoint().cloned();
                                let fetch =
                                    make_fetch(location.to_string(), staging_table_id, s3_defaults);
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
            let fetch = make_fetch(location.to_string(), staging_table_id, s3_defaults);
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
        context.format.clone(),
    );
    install_execution_storage_credentials(
        ctx,
        table,
        location,
        &context,
        session_catalog,
        None,
        initial,
    )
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
mod tests {
    use std::sync::Mutex;

    use async_trait::async_trait;
    use datafusion::execution::context::SessionConfig;
    use datafusion::prelude::SessionContext;
    use object_store::ObjectStore;
    use object_store::memory::InMemory;
    use sail_common_datafusion::catalog::{
        CatalogProviderId, CatalogTableIdentity, DatabaseStatus, LakehouseAuthority,
        LakehouseExecutionContext, LakehouseOperation, LakehouseStatusHints,
        MetadataPointerAuthority, ScanAuthority, TableKind, TableLifecycle, TableStatus,
    };
    use sail_object_store::VendedStoreFactory;

    use super::*;
    use crate::lakehouse::ResolveLakehouseTableRequest;
    use crate::testing::{ManagedDeltaCatalog, issued_storage_credentials, single_catalog_manager};
    use crate::lakehouse::LakehouseCapability;
    use crate::manager::CatalogManagerOptions;
    use crate::provider::{
        AlterTableOptions, CreateDatabaseOptions, CreateTableOptions, CreateViewOptions,
        DropDatabaseOptions, DropTableOptions, DropViewOptions,
    };

    const LOCATION: &str = "memory:///warehouse/items";

    fn unsupported<T>() -> CatalogResult<T> {
        Err(CatalogError::NotSupported("unused".to_string()))
    }

    struct TtlCatalog {
        response: fn() -> CatalogResult<Option<TableStorageCredentials>>,
        requests: Mutex<Vec<StorageAccess>>,
    }

    #[async_trait]
    impl CatalogProvider for TtlCatalog {
        fn get_name(&self) -> &str {
            "iceberg"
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
            (self.response)()
        }

        async fn get_database(&self, database: &Namespace) -> CatalogResult<DatabaseStatus> {
            Ok(DatabaseStatus {
                catalog: "iceberg".to_string(),
                database: database.clone().into(),
                comment: None,
                location: None,
                properties: vec![],
            })
        }

        async fn get_table(&self, database: &Namespace, table: &str) -> CatalogResult<TableStatus> {
            Ok(TableStatus {
                catalog: Some("iceberg".to_string()),
                database: database.clone().into(),
                name: table.to_string(),
                kind: TableKind::Table {
                    columns: vec![],
                    comment: None,
                    constraints: vec![],
                    location: Some(LOCATION.to_string()),
                    format: "iceberg".to_string(),
                    partition_by: vec![],
                    sort_by: vec![],
                    bucket_by: None,
                    properties: vec![],
                    is_external: false,
                },
            })
        }

        async fn create_database(
            &self,
            _: &Namespace,
            _: CreateDatabaseOptions,
        ) -> CatalogResult<DatabaseStatus> {
            unsupported()
        }
        async fn list_databases(
            &self,
            _: Option<&Namespace>,
        ) -> CatalogResult<Vec<DatabaseStatus>> {
            unsupported()
        }
        async fn drop_database(&self, _: &Namespace, _: DropDatabaseOptions) -> CatalogResult<()> {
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
        async fn drop_view(&self, _: &Namespace, _: &str, _: DropViewOptions) -> CatalogResult<()> {
            unsupported()
        }
    }

    #[tokio::test(start_paused = true)]
    async fn storage_credentials_are_requested_again_sooner_after_a_failure() {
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
                vec!["default".to_string(), "items".to_string()],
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
            ),
            runtime: None,
            initial_credentials: None,
        };
        let reference = vec!["default".to_string(), "items".to_string()];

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
            let provider = Arc::new(TtlCatalog {
                response,
                requests: Mutex::new(Vec::new()),
            });
            let manager = CatalogManager::try_new(CatalogManagerOptions {
                catalogs: std::iter::once((
                    "iceberg".to_string(),
                    provider.clone() as Arc<dyn CatalogProvider>,
                ))
                .collect(),
                default_catalog: "iceberg".to_string(),
                default_database: vec!["default".to_string()],
                global_temporary_database: vec!["global_temp".to_string()],
            })
            .unwrap();
            let factory: VendedStoreFactory =
                Arc::new(|_| Ok(Arc::new(InMemory::new()) as Arc<dyn ObjectStore>));
            let ctx = SessionContext::new_with_config(
                SessionConfig::new()
                    .with_extension(Arc::new(manager))
                    .with_extension(Arc::new(VendedObjectStores::with_factory(factory))),
            );
            ctx.runtime_env()
                .register_object_store(&Url::parse(LOCATION).unwrap(), Arc::new(InMemory::new()));

            let install = || {
                install_table_storage_credentials(
                    &ctx,
                    &reference,
                    &resolved,
                    None,
                    InitialStorageCredentials::Fetch,
                )
            };
            install().await.unwrap();
            tokio::time::advance(ttl - Duration::from_secs(1)).await;
            install().await.unwrap();
            assert_eq!(
                *provider.requests.lock().unwrap(),
                vec![StorageAccess::Read],
                "{ttl:?}"
            );
            tokio::time::advance(Duration::from_secs(2)).await;
            install().await.unwrap();
            assert_eq!(
                *provider.requests.lock().unwrap(),
                vec![StorageAccess::Read, StorageAccess::Read],
                "{ttl:?}"
            );
        }
    }

    struct TestSession {
        ctx: SessionContext,
        provider: Arc<ManagedDeltaCatalog>,
        /// The store that is used with the credentials issued by the catalog.
        vended: Arc<InMemory>,
        fetch: Arc<Mutex<Option<StorageCredentialFetch>>>,
    }

    impl TestSession {
        fn new(
            response: fn() -> CatalogResult<Option<TableStorageCredentials>>,
            stores: bool,
        ) -> Self {
            let provider = Arc::new(ManagedDeltaCatalog::with_credentials(LOCATION, response));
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
                    format: LakehouseFormat::Delta,
                    location: Some(LOCATION.to_string()),
                    display_properties: vec![],
                    cross_format_summary: None,
                },
                execution: LakehouseExecutionContext::catalog_table_context(
                    CatalogProviderId("unity".to_string()),
                    table.clone(),
                    CatalogTableIdentity {
                        table_id: None,
                        table_uri: Some(LOCATION.to_string()),
                    },
                    LakehouseOperation::Read,
                    LakehouseFormat::Delta,
                    LakehouseAuthority::CatalogAuthoritative {
                        lifecycle: TableLifecycle::Managed,
                        pointer: MetadataPointerAuthority::StorageDiscovery,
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
                None,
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
    async fn storage_credentials_are_installed_once_for_catalog_managed_delta_tables() {
        let session = TestSession::new(issued_storage_credentials, true);
        session
            .install(CommitAuthority::DeltaRatifiedCommit)
            .await
            .unwrap();
        assert!(session.is_vended().await);
        session
            .install(CommitAuthority::DeltaRatifiedCommit)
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
    async fn staging_credentials_are_installed_without_extra_request_and_refresh_with_staging_id() {
        let table = ["items".to_string()];
        let session = TestSession::new(issued_storage_credentials, true);
        let manager = session.ctx.extension::<CatalogManager>().unwrap();
        let resolved = manager
            .resolve_lakehouse_table(
                &table,
                ResolveLakehouseTableRequest {
                    catalog_table: table.to_vec(),
                    operation: LakehouseOperation::Create,
                    requested_format: None,
                    options: vec![],
                },
            )
            .await
            .unwrap();
        let initial = issued_storage_credentials().unwrap().unwrap();
        install_table_storage_credentials(
            &session.ctx,
            &table,
            &resolved,
            Some("staging-uuid-1".to_string()),
            InitialStorageCredentials::from_single(LOCATION, initial),
        )
        .await
        .unwrap();
        assert!(session.is_vended().await);
        assert!(session.requests().is_empty());

        let fetch = session.fetch.lock().unwrap().clone().unwrap();
        fetch(StorageAccess::ReadWrite).await.unwrap();
        let requests = session.provider.credential_requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].1.access, StorageAccess::ReadWrite);
        assert_eq!(
            requests[0].1.staging_table_id.as_deref(),
            Some("staging-uuid-1")
        );
    }

    #[tokio::test]
    async fn remove_table_storage_credentials_is_case_insensitive_on_owner_name() {
        let session = TestSession::new(issued_storage_credentials, true);
        session
            .install_as(
                &["Default", "MixedCaseItems"],
                CommitAuthority::DeltaRatifiedCommit,
            )
            .await
            .unwrap();
        assert!(session.is_vended().await);

        remove_table_storage_credentials(
            &session.ctx,
            &["default".to_string(), "mixedcaseitems".to_string()],
        );
        assert!(!session.is_vended().await);
    }
}
