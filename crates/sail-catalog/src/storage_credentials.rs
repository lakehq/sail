// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;
use std::time::Duration;

use sail_common_datafusion::catalog::{
    CommitAuthority, LakehouseExecutionContext, LakehouseFormat, S3Endpoint,
    ScopedTableStorageCredentials, StorageAccess, TableStorageCredentials,
};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_object_store::{StorageCredentialFetch, VendedObjectStores};
use url::Url;

use crate::error::{CatalogError, CatalogResult};
use crate::lakehouse::{LakehouseResolvedTable, TableStorageCredentialsRequest};
use crate::manager::CatalogManager;
use crate::provider::{CatalogProvider, Namespace};

/// How long the session does not ask the catalog again for the storage credentials
/// of a table, after the catalog did not issue them.
const NOT_ISSUED_TTL: Duration = Duration::from_secs(300);

/// How long the session does not ask the catalog again for the storage credentials
/// of a table, after the catalog failed to issue them (e.g. a server or network error),
/// which may be resolved soon.
const FAILED_TTL: Duration = Duration::from_secs(15);

/// Returns the name that identifies the table in the session, regardless of the
/// current catalog and database.
fn table_owner(manager: &CatalogManager, table: &[String]) -> CatalogResult<(Vec<String>, String)> {
    let name = manager.resolve_fully_qualified_object_name(table)?;
    let owner = format!("{name:?}");
    Ok((name, owner))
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
        let [_, db @ .., table_name] = table else {
            return Ok(());
        };
        if db.is_empty() {
            return Ok(());
        }
        let database = Namespace::try_from(db.to_vec())?;
        let table_name = table_name.clone();
        let owner = format!("{table:?}");
        let display_name = table.join(".");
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
                    let url = Url::parse(&entry.location).ok()?;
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
            let Ok(url) = Url::parse(location) else {
                return Ok(());
            };
            if stores.contains(&url, &owner) || stores.is_not_issued(&url, &owner) {
                return Ok(());
            }
            let request = TableStorageCredentialsRequest {
                location: location.to_string(),
                access: StorageAccess::Read,
                s3_defaults: None,
            };
            let initial_result = source.get_table_storage_credentials(request).await;
            let initial = match initial_result {
                Ok(Some(initial)) => initial,
                Ok(None) => {
                    stores.set_not_issued(&url, &owner, NOT_ISSUED_TTL);
                    return Ok(());
                }
                // The storage may be accessible with the credentials of the environment
                // when the catalog refuses or fails to issue credentials. If it is not, the
                // error of the storage has the answer of the catalog.
                Err(
                    CatalogError::Unauthorized(message)
                    | CatalogError::Forbidden(message)
                    | CatalogError::CredentialUnavailable(message),
                ) => {
                    return not_issued(ctx, &stores, &url, &owner, &name, &message, NOT_ISSUED_TTL);
                }
                Err(CatalogError::External(message)) => {
                    return not_issued(ctx, &stores, &url, &owner, &name, &message, FAILED_TTL);
                }
                Err(e) => return Err(e),
            };
            let s3_defaults = initial.credential.s3_endpoint().cloned();
            let fetch = make_fetch(location.to_string(), s3_defaults);
            stores
                .install(
                    ctx.runtime_env().object_store_registry.as_ref(),
                    &url,
                    &owner,
                    initial,
                    fetch,
                )
                .map_err(|e| CatalogError::External(e.to_string()))
        }
    }
}

/// Keeps accessing the storage location of the table with the credentials of the
/// environment for the given time, after the catalog refused or failed to issue storage
/// credentials for the table with the given message. The message is logged once, and
/// is added to the errors of the storage that missing access can cause.
fn not_issued<C: SessionExtensionAccessor + ?Sized>(
    ctx: &C,
    stores: &VendedObjectStores,
    url: &Url,
    owner: &str,
    name: &str,
    message: &str,
    duration: Duration,
) -> CatalogResult<()> {
    stores.report_refused(owner, name, message);
    stores.set_not_issued(url, owner, duration);
    let reason = format!(
        "the catalog did not issue storage credentials for table {name}, \
         so the storage credentials of the environment were used: {message}"
    );
    stores
        .install_not_issued(
            ctx.runtime_env().object_store_registry.as_ref(),
            url,
            owner,
            &reason,
        )
        .map_err(|e| CatalogError::External(e.to_string()))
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
            }
        }
    }

    #[async_trait]
    impl CatalogProvider for IcebergVendingCatalog {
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
        for (response, ttl) in [
            (
                (|| Err(CatalogError::CredentialUnavailable(ANSWER.to_string()))) as fn() -> _,
                NOT_ISSUED_TTL,
            ),
            (
                || Err(CatalogError::Forbidden(ANSWER.to_string())),
                NOT_ISSUED_TTL,
            ),
            (
                || Err(CatalogError::External(ANSWER.to_string())),
                FAILED_TTL,
            ),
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
            let _ = ttl;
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
}
