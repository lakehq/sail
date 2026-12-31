// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;
use std::time::Duration;

use sail_common_datafusion::catalog::{
    LakehouseExecutionContext, LakehouseFormat, LakehouseOperation, ReplacementAuthority,
    ScopedStorageCredentials, ScopedTableStorageCredentials, StorageAccess, StorageLocationPrefix,
    TableAccessCleanup, TableKind, TableStatus, TableStorageCredentials,
};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_object_store::{
    ScopedRouteInstall, StorageCredentialFetch, StorageRouteTarget, TableOwnerKey,
    VendedObjectStores,
};
use url::Url;

use crate::error::{CatalogError, CatalogResult};
use crate::lakehouse::{
    BeginTableAccessRequest, LakehouseCapability, LakehouseCreateMaterialization,
    LakehouseCreatePlan, LakehouseResolvedTable, StagedTableReplacement, TableAccessPurpose,
    TableStorageCredentialsRequest, TableStorageCredentialsUpdate,
};
use crate::manager::CatalogManager;
use crate::provider::{CatalogProvider, Namespace};
use crate::utils::split_fqn_table;

/// How long the session does not ask the catalog again for the storage credentials
/// of a table, after the catalog did not issue them.
const NOT_ISSUED_TTL: Duration = Duration::from_secs(300);

/// How long the session does not ask the catalog again for the storage credentials
/// of a table, after the catalog failed to issue them (e.g. a server or network error),
/// which may be resolved soon.
const FAILED_TTL: Duration = Duration::from_secs(15);

/// Builds the decoupled `(store_url, prefix)` route target registered with
/// [`VendedObjectStores`] so the route prefix matches the exact
/// [`object_store::path::Path`] emitted by the table format's storage I/O.
fn storage_route_target(location: &str, format: &LakehouseFormat) -> Option<StorageRouteTarget> {
    let url = Url::parse(location).ok()?;
    match format {
        LakehouseFormat::Iceberg => {
            let prefix = sail_object_store::iceberg_url_to_object_path(&url).ok()?;
            StorageRouteTarget::from_url_and_prefix(&url, prefix).ok()
        }
        _ => StorageRouteTarget::from_url(&url).ok(),
    }
}

/// Checks that the object-store route matches the exact prefix validated by the catalog.
pub fn storage_route_matches_prefix(
    location: &str,
    format: &LakehouseFormat,
    prefix: &StorageLocationPrefix,
) -> bool {
    storage_route_target(location, format).is_some_and(|target| {
        let place = target.canonical_place();
        place.scheme == prefix.scheme()
            && place.authority == prefix.route_authority()
            && place.prefix.as_ref() == prefix.decoded_segments().join("/")
    })
}

/// Builds the canonical qualified table parts and structured session owner key
/// for a resolved table.
fn canonical_table_owner(
    catalog: &str,
    database: &Namespace,
    table_name: &str,
    provider: &dyn CatalogProvider,
) -> (Vec<String>, TableOwnerKey) {
    let canonical_db = Vec::<String>::from(provider.canonical_namespace(database));
    let mut parts = Vec::with_capacity(canonical_db.len().saturating_add(2));
    parts.push(catalog.to_string());
    parts.extend(canonical_db.iter().cloned());
    parts.push(table_name.to_string());
    let owner = TableOwnerKey::new(
        catalog,
        &canonical_db,
        table_name,
        provider.case_insensitive_identifiers(),
    );
    (parts, owner)
}

/// Returns the canonical parts, structured owner key, and catalog provider that
/// identify the table in the session, regardless of the current catalog and database.
fn table_owner(
    manager: &CatalogManager,
    table: &[String],
) -> CatalogResult<(Vec<String>, TableOwnerKey, Arc<dyn CatalogProvider>)> {
    let resolved = manager.resolve_object_with_provider(table)?;
    let (parts, owner) = canonical_table_owner(
        &resolved.catalog,
        &resolved.database,
        &resolved.name,
        resolved.provider.as_ref(),
    );
    Ok((parts, owner, resolved.provider))
}

struct InstalledTableRoutes {
    stores: Arc<VendedObjectStores>,
    owner: TableOwnerKey,
    generation: u64,
}

impl InstalledTableRoutes {
    fn into_cleanup(self) -> TableAccessCleanup {
        let Self {
            stores,
            owner,
            generation,
        } = self;
        TableAccessCleanup::new(move || {
            let _ = stores.remove_if_generation(&owner, generation);
        })
    }
}

enum FetchOutcome {
    Credentials(TableStorageCredentials),
    NotIssued {
        message: Option<String>,
        ttl: Duration,
    },
}

fn classify_credential_fetch(
    result: CatalogResult<Option<TableStorageCredentials>>,
) -> CatalogResult<FetchOutcome> {
    match result {
        Ok(Some(credentials)) => Ok(FetchOutcome::Credentials(credentials)),
        Ok(None) => Ok(FetchOutcome::NotIssued {
            message: None,
            ttl: NOT_ISSUED_TTL,
        }),
        // The storage may be accessible with the credentials of the environment
        // when the catalog refuses or fails to issue credentials. If it is not,
        // the error of the storage includes the catalog's answer.
        Err(
            CatalogError::Unauthorized(message)
            | CatalogError::Forbidden(message)
            | CatalogError::CredentialUnavailable(message),
        ) => Ok(FetchOutcome::NotIssued {
            message: Some(message),
            ttl: NOT_ISSUED_TTL,
        }),
        Err(CatalogError::External(message)) => Ok(FetchOutcome::NotIssued {
            message: Some(message),
            ttl: FAILED_TTL,
        }),
        Err(error) => Err(error),
    }
}

/// Installs storage credentials planned by [`CatalogManager::plan_lakehouse_create`],
/// consuming any initial credentials returned on `create_plan.table.initial_credentials`
/// to avoid an extra catalog round-trip.
pub async fn install_create_plan_storage_credentials<C: SessionExtensionAccessor + ?Sized>(
    ctx: &C,
    table: &[String],
    create_plan: &mut LakehouseCreatePlan,
) -> CatalogResult<Option<TableAccessCleanup>> {
    if matches!(
        create_plan.materialization,
        LakehouseCreateMaterialization::None
    ) && create_plan.staged.is_none()
        // CTAS may write files directly without a separate metadata creation step.
        && !matches!(create_plan.table.initial_credentials, TableStorageCredentialsUpdate::FetchOnDemand)
    {
        return Ok(None);
    }
    let staging_table_id = create_plan
        .staged
        .as_ref()
        .and_then(|staged| staged.staging_table_id.clone());
    let update = create_plan.table.initial_credentials.take();
    let installed = install_execution_storage_credentials_inner(
        ctx,
        table,
        create_plan.table.status.location.as_deref(),
        &create_plan.table.execution,
        None,
        staging_table_id,
        None,
        update,
    )
    .await?;
    Ok(create_plan
        .staged
        .is_some()
        .then(|| installed.map(InstalledTableRoutes::into_cleanup))
        .flatten())
}

/// Installs credentials returned by a successful catalog create before the writer runs.
pub(crate) async fn install_created_table_storage_credentials<
    C: SessionExtensionAccessor + ?Sized,
>(
    ctx: &C,
    manager: &CatalogManager,
    table: &[String],
    plan: &LakehouseCreatePlan,
    status: &TableStatus,
    update: TableStorageCredentialsUpdate,
) -> CatalogResult<()> {
    // A table dropped by another session can leave a grant or a refusal cached
    // under the same name and location as the newly created Iceberg table.
    if plan.staged.is_none()
        && plan.table.execution.format == LakehouseFormat::Iceberg
        && matches!(update, TableStorageCredentialsUpdate::FetchOnDemand)
        && let Some(eviction) = prepare_table_storage_credentials_eviction(ctx, manager, table)
    {
        eviction.evict();
    }
    let location = match &status.kind {
        TableKind::Table { location, .. } => location.as_deref(),
        _ => None,
    }
    .or(plan.table.status.location.as_deref());
    install_execution_storage_credentials(ctx, table, location, &plan.table.execution, None, update)
        .await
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
/// Nothing changes if vended credentials are disabled on the catalog, the catalog does not
/// advertise [`LakehouseCapability::CredentialVending`], does not issue storage credentials for
/// the table, refuses to issue them, or fails to issue them, in which case the storage
/// is accessed with the credentials of the environment as before.
pub async fn install_table_storage_credentials<C: SessionExtensionAccessor + ?Sized>(
    ctx: &C,
    table: &[String],
    resolved: &LakehouseResolvedTable,
    update: TableStorageCredentialsUpdate,
) -> CatalogResult<()> {
    install_execution_storage_credentials(
        ctx,
        table,
        resolved.status.location.as_deref(),
        &resolved.execution,
        None,
        update,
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
    update: TableStorageCredentialsUpdate,
) -> CatalogResult<()> {
    let _ = install_execution_storage_credentials_inner(
        ctx,
        table,
        location,
        execution,
        session_catalog,
        None,
        None,
        update,
    )
    .await?;
    Ok(())
}

fn required_storage_access(
    operation: LakehouseOperation,
    purpose: Option<TableAccessPurpose>,
) -> StorageAccess {
    match (operation, purpose) {
        (
            LakehouseOperation::Write
            | LakehouseOperation::WritePrecondition
            | LakehouseOperation::Create
            | LakehouseOperation::Register
            | LakehouseOperation::Alter,
            _,
        )
        | (_, Some(TableAccessPurpose::DataWrite | TableAccessPurpose::Commit)) => {
            StorageAccess::ReadWrite
        }
        (LakehouseOperation::Read | LakehouseOperation::Maintenance, _) => StorageAccess::Read,
    }
}

async fn install_execution_storage_credentials_inner<C: SessionExtensionAccessor + ?Sized>(
    ctx: &C,
    table: &[String],
    location: Option<&str>,
    execution: &LakehouseExecutionContext,
    session_catalog: Option<&Arc<dyn CatalogProvider>>,
    staging_table_id: Option<String>,
    purpose: Option<TableAccessPurpose>,
    update: TableStorageCredentialsUpdate,
) -> CatalogResult<Option<InstalledTableRoutes>> {
    enum InstallAction {
        Provided(Vec<ScopedTableStorageCredentials>),
        Fetch,
    }
    let mut binding = None;
    let action = match update {
        TableStorageCredentialsUpdate::NotLoaded | TableStorageCredentialsUpdate::Unchanged => {
            return Ok(None);
        }
        TableStorageCredentialsUpdate::Provided(entries) if entries.is_empty() => return Ok(None),
        TableStorageCredentialsUpdate::Provided(entries) => Some(InstallAction::Provided(entries)),
        TableStorageCredentialsUpdate::NoneIssued => None,
        TableStorageCredentialsUpdate::FetchOnDemand => Some(InstallAction::Fetch),
        TableStorageCredentialsUpdate::ResolvedById {
            table_id,
            resolution,
        } => {
            binding = Some((table_id, resolution));
            Some(InstallAction::Fetch)
        }
    };
    let Ok(stores) = ctx.extension::<VendedObjectStores>() else {
        return Ok(None);
    };
    if action.is_none() && stores.routes_version() == 0 {
        return Ok(None);
    }
    let (owner, name, provider, source) = if let Some(provider) = session_catalog {
        let (catalog, database, table_name) = split_fqn_table(table)?;
        let (canonical_parts, owner) =
            canonical_table_owner(catalog, &database, table_name, provider.as_ref());
        let display_name = canonical_parts.join(".");
        (
            owner,
            display_name,
            Arc::clone(provider),
            CredentialSource::Provider {
                provider: Arc::clone(provider),
                database,
                name: table_name.to_string(),
            },
        )
    } else {
        let manager = ctx
            .extension::<CatalogManager>()
            .map_err(|e| CatalogError::Internal(e.to_string()))?;
        // The table is identified as it is resolved now, so that the credentials are
        // fetched for the same table later, even if the current database changes.
        let (table, owner, provider) = table_owner(&manager, table)?;
        let display_name = table.join(".");
        (
            owner,
            display_name,
            provider,
            CredentialSource::Manager { manager, table },
        )
    };
    if !provider.vended_credentials_enabled()
        || !provider
            .lakehouse_capabilities()
            .contains(&LakehouseCapability::CredentialVending)
    {
        return Ok(None);
    }
    let Some(action) = action else {
        stores.remove(&owner);
        return Ok(None);
    };
    let location = location.or(execution.table_identity.table_uri.as_deref());
    let (table_id, _binding) = if let Some((id, resolution)) = binding {
        let guard = stores
            .bind_table_id(&owner, id.as_deref(), location, resolution)
            .await
            .ok_or_else(|| {
                CatalogError::StaleMetadata(format!("credential target changed for {name}"))
            })?;
        if id.is_none() {
            return Ok(None);
        }
        (id, Some(guard))
    } else {
        (None, None)
    };
    let source = Arc::new(source);
    let make_fetch =
        |entry_location: String, entry_staging_id: Option<String>| -> StorageCredentialFetch {
            let source = Arc::clone(&source);
            let name = name.clone();
            let table_id = table_id.clone();
            let format = execution.format.clone();
            Arc::new(move |access: StorageAccess| {
                let source = Arc::clone(&source);
                let name = name.clone();
                let request = TableStorageCredentialsRequest {
                    format: format.clone(),
                    table_id: table_id.clone(),
                    location: entry_location.clone(),
                    access,
                    staging_table_id: entry_staging_id.clone(),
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
                    let target = storage_route_target(&entry.location, &execution.format)?;
                    match entry.credentials {
                        ScopedStorageCredentials::Vended(credentials) => {
                            let fetch = make_fetch(entry.location, staging_table_id.clone());
                            Some(ScopedRouteInstall::new(target, credentials, fetch))
                        }
                        ScopedStorageCredentials::DefaultStore => {
                            Some(ScopedRouteInstall::default_store(target))
                        }
                    }
                })
                .collect::<Vec<_>>();
            if prepared.is_empty() {
                return Ok(None);
            }
            let generation = stores
                .install_all(&owner, prepared)
                .map_err(|e| CatalogError::External(e.to_string()))?;
            Ok(Some(InstalledTableRoutes {
                stores,
                owner,
                generation,
            }))
        }
        InstallAction::Fetch => {
            let Some(location) = location else {
                return Ok(None);
            };
            let Some(target) = storage_route_target(location, &execution.format) else {
                return Ok(None);
            };
            let requested_access = required_storage_access(execution.operation, purpose);
            if stores.contains_access(&owner, &target, requested_access)
                || stores.is_not_issued(&owner, &target, requested_access)
            {
                return Ok(None);
            }
            let request = TableStorageCredentialsRequest {
                format: execution.format.clone(),
                table_id: table_id.clone(),
                location: location.to_string(),
                access: requested_access,
                staging_table_id: staging_table_id.clone(),
            };
            let initial_result = source.get_table_storage_credentials(request).await;
            match initial_result {
                // When a cold `ReadWrite` fetch fails with `403 Forbidden` or
                // `CredentialUnavailable` (e.g. a SELECT-only principal or a catalog that does
                // not vend `ReadWrite` credentials), attempt one `Read` fetch so cold and warm
                // tables behave identically (vended read with a write-`NotIssued` overlay on
                // grant, split `NotIssued` on decline or error).
                Err(
                    CatalogError::Forbidden(write_message)
                    | CatalogError::CredentialUnavailable(write_message),
                ) if requested_access == StorageAccess::ReadWrite
                    && !stores.contains_access(&owner, &target, StorageAccess::Read)
                    && !stores.is_not_issued(&owner, &target, StorageAccess::Read) =>
                {
                    let read_request = TableStorageCredentialsRequest {
                        format: execution.format.clone(),
                        table_id: table_id.clone(),
                        location: location.to_string(),
                        access: StorageAccess::Read,
                        staging_table_id: staging_table_id.clone(),
                    };
                    match classify_credential_fetch(
                        source.get_table_storage_credentials(read_request).await,
                    )? {
                        FetchOutcome::Credentials(mut read_initial) => {
                            read_initial.access = StorageAccess::Read;
                            let fetch = make_fetch(location.to_string(), staging_table_id);
                            let write_reason =
                                format_not_issued_reason(&name, Some(&write_message));
                            stores.report_refused(&owner, &name, &write_message);
                            let generation = stores
                                .install_read_with_write_not_issued(
                                    &owner,
                                    ScopedRouteInstall::new(target, read_initial, fetch),
                                    write_reason,
                                    Some(NOT_ISSUED_TTL),
                                )
                                .map_err(|e| CatalogError::External(e.to_string()))?;
                            Ok(Some(InstalledTableRoutes {
                                stores,
                                owner,
                                generation,
                            }))
                        }
                        FetchOutcome::NotIssued {
                            message: read_message,
                            ttl: read_ttl,
                        } => {
                            stores.report_refused(&owner, &name, &write_message);
                            if let Some(read_message) = read_message.as_deref() {
                                stores.report_refused(&owner, &name, read_message);
                            }
                            let read_reason =
                                format_not_issued_reason(&name, read_message.as_deref());
                            let write_reason =
                                format_not_issued_reason(&name, Some(&write_message));
                            let generation = stores
                                .install_split_not_issued(
                                    &owner,
                                    target,
                                    read_reason,
                                    Some(read_ttl),
                                    write_reason,
                                    Some(NOT_ISSUED_TTL),
                                )
                                .map_err(|e| CatalogError::External(e.to_string()))?;
                            Ok(Some(InstalledTableRoutes {
                                stores,
                                owner,
                                generation,
                            }))
                        }
                    }
                }
                other => match classify_credential_fetch(other)? {
                    FetchOutcome::Credentials(initial) => {
                        let fetch = make_fetch(location.to_string(), staging_table_id);
                        let generation = stores
                            .install_all(
                                &owner,
                                vec![ScopedRouteInstall::new(target, initial, fetch)],
                            )
                            .map_err(|e| CatalogError::External(e.to_string()))?;
                        Ok(Some(InstalledTableRoutes {
                            stores,
                            owner,
                            generation,
                        }))
                    }
                    FetchOutcome::NotIssued { message, ttl } => {
                        if let Some(message) = message.as_deref() {
                            stores.report_refused(&owner, &name, message);
                        }
                        let reason = format_not_issued_reason(&name, message.as_deref());
                        let generation = stores
                            .install_not_issued(&owner, target, requested_access, reason, Some(ttl))
                            .map_err(|e| CatalogError::External(e.to_string()))?;
                        Ok(Some(InstalledTableRoutes {
                            stores,
                            owner,
                            generation,
                        }))
                    }
                },
            }
        }
    }
}

/// Formats the diagnostic suffix attached to storage errors when the catalog
/// refused or failed to issue credentials and environment credentials were used.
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

/// Begins catalog table access for `execution` and installs any vended storage credentials
/// returned by either table resolution or the access session, always using the post-access
/// [`LakehouseExecutionContext`].
pub async fn begin_table_access_and_install_credentials<C: SessionExtensionAccessor + ?Sized>(
    ctx: &C,
    table: &[String],
    session_catalog: Option<&Arc<dyn CatalogProvider>>,
    execution: LakehouseExecutionContext,
    purpose: TableAccessPurpose,
    initial_credentials: TableStorageCredentialsUpdate,
) -> CatalogResult<LakehouseExecutionContext> {
    let request = BeginTableAccessRequest {
        context: execution.clone(),
        purpose,
    };
    let session = match session_catalog {
        Some(provider) => {
            let (_, database, name) = split_fqn_table(table)?;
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
            (execution, TableStorageCredentialsUpdate::NotLoaded)
        }
        Err(error) => return Err(error),
    };
    let update = initial_credentials.overlay(session_credentials);
    let _ = install_execution_storage_credentials_inner(
        ctx,
        table,
        None,
        &context,
        session_catalog,
        None,
        Some(purpose),
        update,
    )
    .await?;
    Ok(context)
}

/// Installs initial storage credentials carried by a [`StagedTableReplacement`],
/// returning a generation-scoped [`TableAccessCleanup`] handle when temporary
/// staged-create credentials were installed.
///
/// For `ReplacementAuthority::IcebergRestExisting`, credentials belong to the existing table
/// and are not evicted by staged-create cleanup so concurrent queries on the existing table
/// are not disrupted.
pub async fn install_replacement_storage_credentials<C: SessionExtensionAccessor + ?Sized>(
    ctx: &C,
    table: &[String],
    staged: &mut StagedTableReplacement,
) -> CatalogResult<Option<TableAccessCleanup>> {
    let is_staged_create = matches!(
        staged.replacement.authority,
        ReplacementAuthority::IcebergRestStagedCreate { .. }
    );
    let update = staged.initial_credentials.take();
    let Some(execution) = staged.replacement.authority.execution() else {
        return Ok(None);
    };
    let installed = install_execution_storage_credentials_inner(
        ctx,
        table,
        Some(&staged.replacement.location),
        execution,
        None,
        None,
        None,
        update,
    )
    .await?;
    Ok(is_staged_create
        .then(|| installed.map(InstalledTableRoutes::into_cleanup))
        .flatten())
}

/// Pre-captured `'static` handle that evicts vended storage credentials for a table
/// or database namespace without borrowing session state inside a detached task.
pub struct PreparedCredentialEviction(Box<dyn FnOnce() + Send + 'static>);

impl PreparedCredentialEviction {
    pub fn evict(self) {
        (self.0)();
    }
}

// TODO: Invalidate pending credential fetches on table and database eviction, even
// before the first route is installed. A late response can restore a dropped route.

/// Captures a `'static` eviction handle that stops accessing the table's storage
/// location with vended credentials once a drop completes or becomes indeterminate.
pub fn prepare_table_storage_credentials_eviction<C: SessionExtensionAccessor + ?Sized>(
    ctx: &C,
    manager: &CatalogManager,
    table: &[String],
) -> Option<PreparedCredentialEviction> {
    let stores = ctx.extension::<VendedObjectStores>().ok()?;
    if stores.routes_version() == 0 && !stores.has_table_bindings() {
        return None;
    }
    let (_, owner, _) = table_owner(manager, table).ok()?;
    Some(PreparedCredentialEviction(Box::new(move || {
        stores.remove(&owner);
    })))
}

/// Captures a `'static` eviction handle for an already-resolved table reference
/// without re-resolving it through [`CatalogManager`].
pub(crate) fn prepare_resolved_table_storage_credentials_eviction<
    C: SessionExtensionAccessor + ?Sized,
>(
    ctx: &C,
    catalog: &str,
    database: &Namespace,
    table: &str,
    provider: &dyn CatalogProvider,
) -> Option<PreparedCredentialEviction> {
    let stores = ctx.extension::<VendedObjectStores>().ok()?;
    if stores.routes_version() == 0 && !stores.has_table_bindings() {
        return None;
    }
    let (_, owner) = canonical_table_owner(catalog, database, table, provider);
    Some(PreparedCredentialEviction(Box::new(move || {
        stores.remove(&owner);
    })))
}

/// Captures a `'static` eviction handle for all tables within `database` (including
/// nested child namespaces) with a single atomic update and zero catalog RPCs.
pub(crate) fn prepare_database_storage_credentials_eviction<
    C: SessionExtensionAccessor + ?Sized,
>(
    ctx: &C,
    manager: &CatalogManager,
    database: &[String],
) -> Option<PreparedCredentialEviction> {
    let stores = ctx.extension::<VendedObjectStores>().ok()?;
    if stores.routes_version() == 0 && !stores.has_table_bindings() {
        return None;
    }
    let resolved = manager.resolve_database_with_provider(database).ok()?;
    let catalog = resolved.catalog;
    let canonical_db =
        Vec::<String>::from(resolved.provider.canonical_namespace(&resolved.database));
    let case_insensitive = resolved.provider.case_insensitive_identifiers();
    Some(PreparedCredentialEviction(Box::new(move || {
        stores.remove_by_namespace(&catalog, &canonical_db, case_insensitive);
    })))
}

#[cfg(test)]
#[expect(clippy::unwrap_used, clippy::panic)]
mod tests {
    use std::sync::Mutex;

    use async_trait::async_trait;
    use datafusion::execution::context::SessionConfig;
    use datafusion::execution::runtime_env::RuntimeEnv;
    use datafusion::prelude::SessionContext;
    use object_store::ObjectStore;
    use object_store::memory::InMemory;
    use sail_common_datafusion::catalog::{
        CatalogProviderId, CatalogTableIdentity, CommitAuthority, DatabaseStatus,
        LakehouseAuthority, LakehouseExecutionContext, LakehouseOperation, LakehouseStatusHints,
        MetadataPointerAuthority, ScanAuthority, StorageCredential, TableLifecycle,
    };
    use sail_object_store::{StorageCredentialsRequest, VendedRegistryTarget, VendedStoreFactory};

    use super::*;
    use crate::manager::CatalogManagerOptions;
    use crate::provider::{
        AlterTableOptions, CreateDatabaseOptions, CreateTableOptions, CreateViewOptions,
        DropDatabaseOptions, DropTableOptions, DropViewOptions,
    };

    const LOCATION: &str = "memory:///warehouse/items";

    #[test]
    fn iceberg_onelake_route_decodes_only_the_workspace() {
        let location = "https://onelake.dfs.fabric.microsoft.com/My%20Workspace/lake/t%20name/";
        let target = storage_route_target(location, &LakehouseFormat::Iceberg).unwrap();
        assert_eq!(
            target.store_url.as_str(),
            "https://onelake.dfs.fabric.microsoft.com/"
        );
        assert_eq!(target.prefix.as_ref(), "My Workspace/lake/t%20name");
    }

    #[test]
    fn delta_route_matches_equivalent_onelake_authorities_only() {
        let location = "abfss://R%26D@onelake.dfs.fabric.microsoft.com/lh/Tables/dbo/t";
        let matches = |raw: &str| {
            let prefix = StorageLocationPrefix::parse_credential_prefix(raw).unwrap();
            storage_route_matches_prefix(location, &LakehouseFormat::Delta, &prefix)
        };
        let alias = "abfs://R&D@ONELAKE.dfs.fabric.microsoft.com/lh/Tables/dbo/t";
        assert!(matches(alias));
        for other in [
            alias.replace("R&D", "r&D"),
            alias.replace("R&D", "R%2526D"),
            alias.replace("ONELAKE", "westus-onelake"),
            alias.replace(".com/", ".com:8443/"),
            format!("{alias}/child"),
        ] {
            assert!(!matches(&other), "{other}");
        }
    }

    fn unsupported<T>() -> CatalogResult<T> {
        Err(CatalogError::NotSupported("unused".to_string()))
    }

    struct TtlCatalog {
        response: fn() -> CatalogResult<Option<TableStorageCredentials>>,
        requests: Mutex<Vec<StorageAccess>>,
        vended_credentials: bool,
    }

    #[async_trait]
    impl CatalogProvider for TtlCatalog {
        fn get_name(&self) -> &str {
            "iceberg"
        }

        fn vended_credentials_enabled(&self) -> bool {
            self.vended_credentials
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
                catalog_metadata: vec![],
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

    fn test_resolved_table() -> LakehouseResolvedTable {
        LakehouseResolvedTable {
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
            initial_credentials: TableStorageCredentialsUpdate::NotLoaded,
        }
    }

    fn test_session(
        provider: Arc<TtlCatalog>,
    ) -> (SessionContext, Arc<CatalogManager>, Arc<VendedObjectStores>) {
        let manager = Arc::new(
            CatalogManager::try_new(CatalogManagerOptions {
                catalogs: std::iter::once((
                    "iceberg".to_string(),
                    provider as Arc<dyn CatalogProvider>,
                ))
                .collect(),
                default_catalog: "iceberg".to_string(),
                default_database: vec!["default".to_string()],
                global_temporary_database: vec!["global_temp".to_string()],
            })
            .unwrap(),
        );
        let factory: VendedStoreFactory =
            Arc::new(|_| Ok(Arc::new(InMemory::new()) as Arc<dyn ObjectStore>));
        let runtime = Arc::new(RuntimeEnv::default());
        runtime.register_object_store(&Url::parse(LOCATION).unwrap(), Arc::new(InMemory::new()));
        let vended = Arc::new(VendedObjectStores::with_factory(
            VendedRegistryTarget::Generic(Arc::clone(&runtime.object_store_registry)),
            factory,
        ));
        let ctx = SessionContext::new_with_config_rt(
            SessionConfig::new()
                .with_extension(Arc::clone(&manager))
                .with_extension(Arc::clone(&vended)),
            runtime,
        );
        (ctx, manager, vended)
    }

    #[tokio::test(start_paused = true)]
    async fn storage_credentials_are_requested_again_sooner_after_a_failure() {
        let resolved = test_resolved_table();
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
                vended_credentials: true,
            });
            let (ctx, _, _) = test_session(Arc::clone(&provider));

            let install = || {
                install_table_storage_credentials(
                    &ctx,
                    &reference,
                    &resolved,
                    TableStorageCredentialsUpdate::FetchOnDemand,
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

    #[tokio::test]
    async fn eviction_releases_table_bindings_without_routes() {
        let provider = Arc::new(TtlCatalog {
            response: || Ok(None),
            requests: Mutex::new(Vec::new()),
            vended_credentials: true,
        });
        let (ctx, manager, stores) = test_session(provider);
        let reference = vec!["default".to_string(), "items".to_string()];
        let (_, owner, _) = table_owner(&manager, &reference).unwrap();
        for database in [false, true] {
            drop(
                stores
                    .bind_table_id(&owner, None, Some(LOCATION), 1)
                    .await
                    .unwrap(),
            );
            assert_eq!(stores.routes_version(), 0);
            assert!(stores.has_table_bindings());
            let eviction = if database {
                prepare_database_storage_credentials_eviction(&ctx, &manager, &reference[..1])
            } else {
                prepare_table_storage_credentials_eviction(&ctx, &manager, &reference)
            };
            eviction.unwrap().evict();
            assert!(!stores.has_table_bindings());
        }
    }

    #[tokio::test]
    async fn unregister_waits_for_first_credential_fetch_by_id() {
        let provider = Arc::new(TtlCatalog {
            response: || Ok(None),
            requests: Mutex::new(Vec::new()),
            vended_credentials: true,
        });
        let (ctx, manager, stores) = test_session(provider);
        let reference = vec!["default".to_string(), "items".to_string()];
        let (_, owner, _) = table_owner(&manager, &reference).unwrap();
        let resolved = test_resolved_table();
        let target = storage_route_target(LOCATION, &LakehouseFormat::Iceberg).unwrap();
        let binding = stores
            .bind_table_id(&owner, Some("original"), Some(LOCATION), 1)
            .await
            .unwrap();
        let clear = install_table_storage_credentials(
            &ctx,
            &reference,
            &resolved,
            TableStorageCredentialsUpdate::ResolvedById {
                table_id: None,
                resolution: 2,
            },
        );
        tokio::pin!(clear);
        tokio::select! {
            biased;
            _ = &mut clear => panic!("unregistration skipped the pending credential fetch"),
            _ = std::future::ready(()) => {}
        }

        stores
            .install_not_issued(
                &owner,
                target.clone(),
                StorageAccess::Read,
                "denied".into(),
                None,
            )
            .unwrap();
        drop(binding);
        clear.await.unwrap();
        assert!(!stores.is_not_issued(&owner, &target, StorageAccess::Read));
        assert!(
            stores
                .bind_table_id(&owner, Some("original"), Some(LOCATION), 1)
                .await
                .is_none()
        );
    }

    #[tokio::test]
    async fn late_resolution_cannot_restore_a_previous_link_target() {
        let provider = Arc::new(TtlCatalog {
            response: || Ok(None),
            requests: Mutex::new(Vec::new()),
            vended_credentials: true,
        });
        let (ctx, manager, stores) = test_session(Arc::clone(&provider));
        let reference = vec!["default".to_string(), "items".to_string()];
        let (_, owner, _) = table_owner(&manager, &reference).unwrap();
        let resolved = test_resolved_table();
        let target = storage_route_target(LOCATION, &LakehouseFormat::Iceberg).unwrap();
        let install = |id: &str, resolution| {
            install_table_storage_credentials(
                &ctx,
                &reference,
                &resolved,
                TableStorageCredentialsUpdate::ResolvedById {
                    table_id: Some(id.to_string()),
                    resolution,
                },
            )
        };
        install("new", 3).await.unwrap();
        install("new", 1).await.unwrap();
        assert!(matches!(
            install("old", 2).await,
            Err(CatalogError::StaleMetadata(_))
        ));
        assert!(stores.is_not_issued(&owner, &target, StorageAccess::Read));
        assert_eq!(provider.requests.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn iceberg_create_fetches_fresh_credentials_over_cached_grants_and_refusals() {
        fn grant(token: &str) -> TableStorageCredentials {
            TableStorageCredentials {
                credential: StorageCredential::GcsOauth {
                    token: token.into(),
                },
                expires_at_ms: None,
                access: StorageAccess::ReadWrite,
            }
        }

        let reference = vec!["default".to_string(), "items".to_string()];
        let mut plan = LakehouseCreatePlan {
            table: test_resolved_table(),
            materialization: LakehouseCreateMaterialization::None,
            staged: None,
        };
        plan.table.execution.operation = LakehouseOperation::Create;
        for previously_granted in [true, false] {
            let provider = Arc::new(TtlCatalog {
                response: || Ok(Some(grant("new"))),
                requests: Mutex::new(Vec::new()),
                vended_credentials: true,
            });
            let (ctx, manager, stores) = test_session(Arc::clone(&provider));
            let (_, owner, _) = table_owner(&manager, &reference).unwrap();
            let target = storage_route_target(LOCATION, &LakehouseFormat::Iceberg).unwrap();
            let access = StorageAccess::ReadWrite;
            if previously_granted {
                let entry = ScopedTableStorageCredentials::vended(LOCATION, grant("old"));
                install_table_storage_credentials(
                    &ctx,
                    &reference,
                    &plan.table,
                    TableStorageCredentialsUpdate::Provided(vec![entry]),
                )
                .await
                .unwrap();
                assert!(stores.contains_access(&owner, &target, access));
            } else {
                stores
                    .install_not_issued(
                        &owner,
                        target.clone(),
                        access,
                        "denied".into(),
                        Some(NOT_ISSUED_TTL),
                    )
                    .unwrap();
                assert!(stores.is_not_issued(&owner, &target, access));
            }

            let status = manager.get_table(&reference).await.unwrap();
            install_created_table_storage_credentials(
                &ctx,
                &manager,
                &reference,
                &plan,
                &status,
                TableStorageCredentialsUpdate::FetchOnDemand,
            )
            .await
            .unwrap();
            assert_eq!(*provider.requests.lock().unwrap(), [access]);
            let request = StorageCredentialsRequest {
                token: Arc::from(stores.routes().unwrap().token.as_slice()),
                owner,
                target,
                access,
            };
            assert_eq!(stores.credentials(&request).await.unwrap(), grant("new"));

            install_table_storage_credentials(
                &ctx,
                &reference,
                &test_resolved_table(),
                TableStorageCredentialsUpdate::FetchOnDemand,
            )
            .await
            .unwrap();
            assert_eq!(*provider.requests.lock().unwrap(), [access]);
        }
    }

    #[tokio::test]
    async fn create_fetches_requested_credentials_without_metadata_materialization() {
        let provider = Arc::new(TtlCatalog {
            response: || {
                Ok(Some(TableStorageCredentials {
                    credential: StorageCredential::GcsOauth {
                        token: "test-token".into(),
                    },
                    expires_at_ms: None,
                    access: StorageAccess::ReadWrite,
                }))
            },
            requests: Mutex::new(Vec::new()),
            vended_credentials: true,
        });
        let (ctx, _, stores) = test_session(Arc::clone(&provider));
        let reference = vec!["default".to_string(), "items".to_string()];
        let mut plan = LakehouseCreatePlan {
            table: test_resolved_table(),
            materialization: LakehouseCreateMaterialization::None,
            staged: None,
        };
        plan.table.execution.operation = LakehouseOperation::Create;
        install_create_plan_storage_credentials(&ctx, &reference, &mut plan)
            .await
            .unwrap();
        assert_eq!(stores.routes_version(), 0);
        assert!(provider.requests.lock().unwrap().is_empty());

        plan.table.initial_credentials = TableStorageCredentialsUpdate::FetchOnDemand;
        install_create_plan_storage_credentials(&ctx, &reference, &mut plan)
            .await
            .unwrap();
        assert_eq!(
            *provider.requests.lock().unwrap(),
            [StorageAccess::ReadWrite]
        );
        assert_eq!(stores.routes().unwrap().routes.len(), 1);
    }

    #[tokio::test]
    async fn disabled_vended_credentials_skips_fetch_and_route_install() {
        let resolved = test_resolved_table();
        let reference = vec!["default".to_string(), "items".to_string()];

        let provider = Arc::new(TtlCatalog {
            response: || {
                Ok(Some(TableStorageCredentials {
                    credential: StorageCredential::GcsOauth {
                        token: "unused".to_string(),
                    },
                    expires_at_ms: None,
                    access: StorageAccess::Read,
                }))
            },
            requests: Mutex::new(Vec::new()),
            vended_credentials: false,
        });
        let (ctx, manager, vended) = test_session(Arc::clone(&provider));

        let entry = ScopedTableStorageCredentials::vended(
            LOCATION,
            TableStorageCredentials {
                credential: StorageCredential::GcsOauth {
                    token: "unused".to_string(),
                },
                expires_at_ms: None,
                access: StorageAccess::Read,
            },
        );
        install_table_storage_credentials(
            &ctx,
            &reference,
            &resolved,
            TableStorageCredentialsUpdate::Provided(vec![entry]),
        )
        .await
        .unwrap();
        install_table_storage_credentials(
            &ctx,
            &reference,
            &resolved,
            TableStorageCredentialsUpdate::FetchOnDemand,
        )
        .await
        .unwrap();
        assert!(
            manager
                .get_table_storage_credentials(
                    &reference,
                    TableStorageCredentialsRequest {
                        format: LakehouseFormat::Iceberg,
                        table_id: None,
                        location: LOCATION.to_string(),
                        access: StorageAccess::Read,
                        staging_table_id: None,
                    },
                )
                .await
                .unwrap()
                .is_none()
        );
        assert!(provider.requests.lock().unwrap().is_empty());
        assert_eq!(vended.routes_version(), 0);
    }

    #[tokio::test]
    async fn maintenance_access_purpose_controls_requested_credentials() {
        let mut resolved = test_resolved_table();
        resolved.execution.operation = LakehouseOperation::Maintenance;
        let reference = vec!["default".to_string(), "items".to_string()];

        let provider = Arc::new(TtlCatalog {
            response: || {
                Ok(Some(TableStorageCredentials {
                    credential: StorageCredential::GcsOauth {
                        token: "vended-token".to_string(),
                    },
                    expires_at_ms: None,
                    access: StorageAccess::Read,
                }))
            },
            requests: Mutex::new(Vec::new()),
            vended_credentials: true,
        });
        let (ctx, manager, vended) = test_session(Arc::clone(&provider));
        let (_, owner, _) = table_owner(&manager, &reference).unwrap();
        let target = storage_route_target(LOCATION, &LakehouseFormat::Delta).unwrap();

        // MetadataRead installs a Read route only.
        begin_table_access_and_install_credentials(
            &ctx,
            &reference,
            None,
            resolved.execution.clone(),
            TableAccessPurpose::MetadataRead,
            TableStorageCredentialsUpdate::FetchOnDemand,
        )
        .await
        .unwrap();
        assert_eq!(
            *provider.requests.lock().unwrap(),
            vec![StorageAccess::Read]
        );
        assert!(vended.contains_access(&owner, &target, StorageAccess::Read));
        assert!(!vended.contains_access(&owner, &target, StorageAccess::ReadWrite));

        // Commit on a session that already has a Read-only route upgrades it to ReadWrite.
        let upgrade_provider = Arc::new(TtlCatalog {
            response: || {
                Ok(Some(TableStorageCredentials {
                    credential: StorageCredential::GcsOauth {
                        token: "vended-rw-token".to_string(),
                    },
                    expires_at_ms: None,
                    access: StorageAccess::ReadWrite,
                }))
            },
            requests: Mutex::new(Vec::new()),
            vended_credentials: true,
        });
        let (ctx_upgrade, _, vended_upgrade) = test_session(Arc::clone(&upgrade_provider));
        // Seed a Read-only route directly via MetadataRead using a Read-only credential first.
        let read_only = ScopedTableStorageCredentials::vended(
            LOCATION,
            TableStorageCredentials {
                credential: StorageCredential::GcsOauth {
                    token: "vended-read-token".to_string(),
                },
                expires_at_ms: None,
                access: StorageAccess::Read,
            },
        );
        begin_table_access_and_install_credentials(
            &ctx_upgrade,
            &reference,
            None,
            resolved.execution.clone(),
            TableAccessPurpose::MetadataRead,
            TableStorageCredentialsUpdate::Provided(vec![read_only]),
        )
        .await
        .unwrap();
        assert!(vended_upgrade.contains_access(&owner, &target, StorageAccess::Read));
        assert!(!vended_upgrade.contains_access(&owner, &target, StorageAccess::ReadWrite));

        begin_table_access_and_install_credentials(
            &ctx_upgrade,
            &reference,
            None,
            resolved.execution,
            TableAccessPurpose::Commit,
            TableStorageCredentialsUpdate::FetchOnDemand,
        )
        .await
        .unwrap();
        assert_eq!(
            *upgrade_provider.requests.lock().unwrap(),
            vec![StorageAccess::ReadWrite]
        );
        assert!(vended_upgrade.contains_access(&owner, &target, StorageAccess::ReadWrite));
    }
}
