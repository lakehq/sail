// SPDX-License-Identifier: Apache-2.0

//! The storage credentials that catalogs issue for tables stay in the session of
//! the driver. The workers of the session get the storage locations that are accessed
//! with such credentials with each task batch, and request the credentials from
//! the driver when a location is first read or written, and before they expire.

use sail_common_datafusion::catalog::{
    S3Endpoint, StorageAccess, StorageCredential, TableStorageCredentials,
};
use sail_object_store::{FailedNotIssuedRoute, StorageRoute, StorageRoutes};

use crate::driver::r#gen as driver;
use crate::driver::r#gen::get_storage_credentials_response::Credential;
use crate::error::{ExecutionError, ExecutionResult};
use crate::worker::r#gen as worker;

impl From<&StorageRoutes> for worker::StorageRoutes {
    fn from(value: &StorageRoutes) -> Self {
        Self {
            version: value.version,
            token: value.token.clone(),
            routes: value
                .routes
                .iter()
                .map(|route| worker::StorageRoute {
                    location: route.location.clone(),
                    owner: route.owner.clone(),
                    not_issued: route.not_issued.clone(),
                    write_not_issued: route.write_not_issued.clone(),
                    version: route.version,
                })
                .collect(),
        }
    }
}

impl From<worker::StorageRoutes> for StorageRoutes {
    fn from(value: worker::StorageRoutes) -> Self {
        Self {
            version: value.version,
            token: value.token,
            routes: value
                .routes
                .into_iter()
                .map(|route| StorageRoute {
                    location: route.location,
                    owner: route.owner,
                    version: route.version,
                    not_issued: route.not_issued,
                    write_not_issued: route.write_not_issued,
                })
                .collect(),
        }
    }
}

impl From<FailedNotIssuedRoute> for driver::FailedNotIssuedRoute {
    fn from(value: FailedNotIssuedRoute) -> Self {
        Self {
            owner: value.owner,
            location: value.location,
            access: driver::StorageAccess::from(value.access) as i32,
            version: value.version,
        }
    }
}

impl TryFrom<driver::FailedNotIssuedRoute> for FailedNotIssuedRoute {
    type Error = ExecutionError;

    fn try_from(value: driver::FailedNotIssuedRoute) -> ExecutionResult<Self> {
        let access = driver::StorageAccess::try_from(value.access)?;
        Ok(Self {
            owner: value.owner,
            location: value.location,
            access: access.into(),
            version: value.version,
        })
    }
}

impl From<StorageAccess> for driver::StorageAccess {
    fn from(value: StorageAccess) -> Self {
        match value {
            StorageAccess::Read => Self::Read,
            StorageAccess::ReadWrite => Self::ReadWrite,
        }
    }
}

impl From<driver::StorageAccess> for StorageAccess {
    fn from(value: driver::StorageAccess) -> Self {
        match value {
            driver::StorageAccess::Read => Self::Read,
            driver::StorageAccess::ReadWrite => Self::ReadWrite,
        }
    }
}

impl From<S3Endpoint> for driver::S3StorageEndpoint {
    fn from(value: S3Endpoint) -> Self {
        Self {
            url: value.url,
            region: value.region,
            path_style_access: value.path_style_access,
        }
    }
}

impl From<driver::S3StorageEndpoint> for S3Endpoint {
    fn from(value: driver::S3StorageEndpoint) -> Self {
        Self {
            url: value.url,
            region: value.region,
            path_style_access: value.path_style_access,
        }
    }
}

impl From<TableStorageCredentials> for driver::GetStorageCredentialsResponse {
    fn from(value: TableStorageCredentials) -> Self {
        let credential = match value.credential {
            StorageCredential::S3 {
                access_key_id,
                secret_access_key,
                session_token,
                endpoint,
            } => Credential::S3(driver::S3StorageCredential {
                access_key_id,
                secret_access_key,
                session_token,
                endpoint: endpoint.map(Into::into),
            }),
            StorageCredential::S3Environment { endpoint } => {
                Credential::S3Environment(endpoint.into())
            }
            StorageCredential::AzureSas { token } => {
                Credential::AzureSas(driver::AzureSasStorageCredential { token })
            }
            StorageCredential::GcsOauth { token } => {
                Credential::GcsOauth(driver::GcsOauthStorageCredential { token })
            }
        };
        Self {
            credential: Some(credential),
            expires_at_ms: value.expires_at_ms,
        }
    }
}

/// Returns the storage credentials in the response to a request for the access level.
pub(crate) fn storage_credentials_from_response(
    response: driver::GetStorageCredentialsResponse,
    access: StorageAccess,
) -> ExecutionResult<TableStorageCredentials> {
    let driver::GetStorageCredentialsResponse {
        credential,
        expires_at_ms,
    } = response;
    let credential = match credential {
        Some(Credential::S3(driver::S3StorageCredential {
            access_key_id,
            secret_access_key,
            session_token,
            endpoint,
        })) => StorageCredential::S3 {
            access_key_id,
            secret_access_key,
            session_token,
            endpoint: endpoint.map(Into::into),
        },
        Some(Credential::S3Environment(endpoint)) => StorageCredential::S3Environment {
            endpoint: endpoint.into(),
        },
        Some(Credential::AzureSas(driver::AzureSasStorageCredential { token })) => {
            StorageCredential::AzureSas { token }
        }
        Some(Credential::GcsOauth(driver::GcsOauthStorageCredential { token })) => {
            StorageCredential::GcsOauth { token }
        }
        None => {
            return Err(ExecutionError::InvalidArgument(
                "the driver returned no storage credential".to_string(),
            ));
        }
    };
    Ok(TableStorageCredentials {
        credential,
        expires_at_ms,
        access,
    })
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn storage_routes_are_sent_without_showing_the_token() {
        let routes = StorageRoutes {
            version: 3,
            token: vec![7; 32],
            routes: vec![
                StorageRoute {
                    location: "s3://bucket/table".to_string(),
                    owner: "[\"c\", \"s\", \"t\"]".to_string(),
                    version: 1,
                    not_issued: None,
                    write_not_issued: None,
                },
                StorageRoute {
                    location: "s3://bucket/other".to_string(),
                    owner: "other".to_string(),
                    version: 3,
                    not_issued: Some("no privilege".to_string()),
                    write_not_issued: None,
                },
                StorageRoute {
                    location: "s3://bucket/hybrid".to_string(),
                    owner: "hybrid".to_string(),
                    version: 4,
                    not_issued: None,
                    write_not_issued: Some("write 403".to_string()),
                },
                StorageRoute {
                    location: "s3://bucket/split".to_string(),
                    owner: "split".to_string(),
                    version: 5,
                    not_issued: Some("read 403".to_string()),
                    write_not_issued: Some("write 403".to_string()),
                },
            ],
        };
        let message = worker::StorageRoutes::from(&routes);
        let request = worker::RunTaskBatchRequest {
            job_id: 1,
            stage: 0,
            tasks: vec![],
            definition: vec![],
            peers: vec![],
            session: None,
            storage_routes: Some(message.clone()),
        };
        let debug = format!("{request:?} {message:?}");
        assert!(debug.contains("s3://bucket/table"), "{debug}");
        assert!(debug.contains("<redacted>"), "{debug}");
        assert!(!debug.contains("7, 7"), "{debug}");
        assert_eq!(StorageRoutes::from(message), routes);
    }

    #[tokio::test]
    async fn task_requests_have_no_storage_credentials() {
        use std::sync::Arc;

        use object_store::ObjectStore;
        use object_store::memory::InMemory;
        use prost::Message;
        use sail_common::runtime::RuntimeHandle;
        use sail_object_store::{
            DynamicObjectStoreRegistry, StorageCredentialFetch, VendedObjectStores,
            VendedStoreFactory,
        };

        let credentials = || TableStorageCredentials {
            credential: StorageCredential::S3 {
                access_key_id: "key-value".to_string(),
                secret_access_key: "secret-value".to_string(),
                session_token: Some("token-value".to_string()),
                endpoint: None,
            },
            expires_at_ms: None,
            access: StorageAccess::ReadWrite,
        };
        let factory: VendedStoreFactory =
            Arc::new(|_| Ok(Arc::new(InMemory::new()) as Arc<dyn ObjectStore>));
        let stores = VendedObjectStores::with_factory(factory);
        let handle = tokio::runtime::Handle::current();
        let registry = DynamicObjectStoreRegistry::new(RuntimeHandle::new(handle.clone(), handle));
        let fetch: StorageCredentialFetch =
            Arc::new(move |_| Box::pin(async move { Ok(credentials()) }));
        let location = url::Url::parse("memory:///warehouse/items").unwrap();
        stores
            .install(&registry, &location, "table", credentials(), fetch)
            .unwrap();
        let routes = stores.routes().unwrap();
        let request = worker::RunTaskBatchRequest {
            job_id: 1,
            stage: 0,
            tasks: vec![],
            definition: vec![],
            peers: vec![],
            session: None,
            storage_routes: Some(routes.as_ref().into()),
        };
        let bytes = request.encode_to_vec();
        let text = format!("{} {request:?}", String::from_utf8_lossy(&bytes));
        assert!(text.contains("memory:///warehouse/items"), "{text}");
        for secret in ["key-value", "secret-value", "token-value"] {
            assert!(!text.contains(secret), "{text}");
        }
    }

    /// A session accesses a table location with storage credentials. A task that reads
    /// the location runs on a worker of the session, which has the location with the
    /// task batch and gets the storage credentials from the driver server.
    #[tokio::test]
    async fn workers_read_with_the_storage_credentials_of_the_session()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::sync::{Arc, Mutex};

        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::datasource::listing::PartitionedFile;
        use datafusion::datasource::object_store::ObjectStoreUrl;
        use datafusion::datasource::physical_plan::{FileScanConfigBuilder, JsonSource};
        use datafusion::datasource::source::DataSourceExec;
        use datafusion::execution::SessionStateBuilder;
        use datafusion::execution::runtime_env::RuntimeEnvBuilder;
        use datafusion::physical_plan::common::collect;
        use datafusion::prelude::{SessionConfig, SessionContext};
        use object_store::memory::InMemory;
        use object_store::path::Path;
        use object_store::{ObjectStore, ObjectStoreExt};
        use sail_common::actor::ActorSystem;
        use sail_common::config::{AppConfig, SystemCatalogStore};
        use sail_common::runtime::RuntimeHandle;
        use sail_common_datafusion::session::job::JobRunner;
        use sail_common_datafusion::session::repartition::RepartitionBufferConfig;
        use sail_common_datafusion::session::shuffle::ShuffleWriteConfig;
        use sail_object_store::{
            DynamicObjectStoreRegistry, StorageCredentialFetch, VendedObjectStores,
            VendedStoreFactory,
        };

        use crate::driver::job_scheduler::event_reporter;
        use crate::driver::{
            DriverComponents, DriverGateway, DriverGatewayOptions, DriverHandle, DriverOptions,
            DriverRegistryAccessor,
        };
        use crate::id::DriverId;
        use crate::job_runner::ClusterJobRunner;
        use crate::worker_manager::LocalWorkerManager;

        struct OneDriver(DriverHandle);

        #[tonic::async_trait]
        impl DriverRegistryAccessor for OneDriver {
            async fn get(&self, _driver_id: DriverId) -> ExecutionResult<DriverHandle> {
                Ok(self.0.clone())
            }
        }

        let handle = tokio::runtime::Handle::current();
        let runtime = RuntimeHandle::new(handle.clone(), handle);
        // A session whose object stores for storage credentials are in memory. The key
        // of the credential that each object store starts with is recorded.
        let session = |vended: Arc<InMemory>, keys: Arc<Mutex<Vec<String>>>| {
            let factory: VendedStoreFactory = Arc::new(move |request| {
                if let Some(StorageCredential::S3 { access_key_id, .. }) =
                    request.initial.map(|x| x.credential)
                {
                    keys.lock().unwrap().push(access_key_id);
                }
                Ok(Arc::clone(&vended) as Arc<dyn ObjectStore>)
            });
            let stores = Arc::new(VendedObjectStores::with_factory(factory));
            let registry = Arc::new(DynamicObjectStoreRegistry::new(runtime.clone()));
            let env = RuntimeEnvBuilder::new()
                .with_object_store_registry(registry)
                .build_arc()?;
            let state = SessionStateBuilder::new()
                .with_config(
                    SessionConfig::new()
                        .with_extension(Arc::clone(&stores))
                        .with_extension(Arc::new(RepartitionBufferConfig::new(1 << 20)))
                        .with_extension(Arc::new(ShuffleWriteConfig::new(1 << 20))),
                )
                .with_runtime_env(env)
                .build();
            Ok::<_, Box<dyn std::error::Error>>((SessionContext::new_with_state(state), stores))
        };
        let credentials = TableStorageCredentials {
            credential: StorageCredential::S3 {
                access_key_id: "session-key".to_string(),
                secret_access_key: "secret-value".to_string(),
                session_token: None,
                endpoint: None,
            },
            expires_at_ms: None,
            access: StorageAccess::Read,
        };

        // The file is only in the storage that is accessed with storage credentials.
        let location = url::Url::parse("memory:///warehouse/items")?;
        let location2 = url::Url::parse("memory:///warehouse/other")?;
        let data = "{\"x\": 1}\n{\"x\": 2}\n";
        let data2 = "{\"x\": 3}\n";
        let storage = Arc::new(InMemory::new());
        storage
            .put(&Path::from("warehouse/items/data.json"), data.into())
            .await?;
        storage
            .put(&Path::from("warehouse/other/data.json"), data2.into())
            .await?;
        let worker_keys = Arc::new(Mutex::new(Vec::new()));
        let (worker, _) = session(Arc::clone(&storage), Arc::clone(&worker_keys))?;
        let (driver, stores) = session(storage, Arc::default())?;
        assert_eq!(stores.routes_version(), 0);
        let fetch: StorageCredentialFetch = {
            let credentials = credentials.clone();
            Arc::new(move |_| {
                let credentials = credentials.clone();
                Box::pin(async move { Ok(credentials) })
            })
        };
        stores.install(
            driver.runtime_env().object_store_registry.as_ref(),
            &location,
            "table",
            credentials,
            fetch,
        )?;
        let version1 = stores.routes_version();
        assert!(version1 > 0);

        let mut config = AppConfig::load()?;
        config.cluster.worker_initial_count = 1;
        config.cluster.worker_max_count = 1;
        config.catalog.system.store = SystemCatalogStore::Memory;
        config.telemetry.export_traces = false;
        config.telemetry.export_metrics = false;
        config.telemetry.export_logs = false;
        let reporter = event_reporter(&config)?;
        let mut gateway = DriverGateway::try_new(DriverGatewayOptions::new(&config)).await?;
        let options = DriverOptions::try_new(
            &config,
            runtime.clone(),
            "storage-credentials".into(),
            DriverId::from(1),
            gateway.port(),
        )?;
        let mut system = ActorSystem::new();
        let runner = ClusterJobRunner::new(
            &mut system,
            options,
            DriverComponents {
                worker_manager: Box::new(LocalWorkerManager::new(runtime, worker)),
                event_reporter: reporter,
            },
        );
        gateway.start(Arc::new(OneDriver(runner.driver())));
        runner.driver().activate().await?;

        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, true)]));
        let scan_file = |path: &str, len: usize| -> Result<_, Box<dyn std::error::Error>> {
            let scan = FileScanConfigBuilder::new(
                ObjectStoreUrl::parse("memory://")?,
                Arc::new(JsonSource::new(Arc::clone(&schema))),
            )
            .with_file(PartitionedFile::new(path, len as u64))
            .build();
            Ok(DataSourceExec::from_data_source(scan))
        };

        // First job ships storage routes version 1 to the worker.
        let stream = runner
            .execute(&driver, scan_file("warehouse/items/data.json", data.len())?)
            .await?;
        let batches = tokio::time::timeout(std::time::Duration::from_secs(60), collect(stream));
        let rows = batches.await??.iter().map(|x| x.num_rows()).sum::<usize>();
        assert_eq!(rows, 2);
        assert_eq!(worker_keys.lock().unwrap().clone(), ["session-key"]);

        // Second job runs with unchanged route version (deduplicated to None on the wire)
        // and still reads using the worker's cached session routes without refetching.
        let stream = runner
            .execute(&driver, scan_file("warehouse/items/data.json", data.len())?)
            .await?;
        let batches = tokio::time::timeout(std::time::Duration::from_secs(60), collect(stream));
        let rows = batches.await??.iter().map(|x| x.num_rows()).sum::<usize>();
        assert_eq!(rows, 2);
        assert_eq!(worker_keys.lock().unwrap().clone(), ["session-key"]);

        // Installing a new route bumps the version so the next job ships updated routes.
        let credentials2 = TableStorageCredentials {
            credential: StorageCredential::S3 {
                access_key_id: "session-key-2".to_string(),
                secret_access_key: "secret-value-2".to_string(),
                session_token: None,
                endpoint: None,
            },
            expires_at_ms: None,
            access: StorageAccess::Read,
        };
        let fetch2: StorageCredentialFetch = {
            let credentials2 = credentials2.clone();
            Arc::new(move |_| {
                let credentials2 = credentials2.clone();
                Box::pin(async move { Ok(credentials2) })
            })
        };
        stores.install(
            driver.runtime_env().object_store_registry.as_ref(),
            &location2,
            "table2",
            credentials2,
            fetch2,
        )?;
        assert!(stores.routes_version() > version1);
        let stream = runner
            .execute(
                &driver,
                scan_file("warehouse/other/data.json", data2.len())?,
            )
            .await?;
        let batches = tokio::time::timeout(std::time::Duration::from_secs(60), collect(stream));
        let rows = batches.await??.iter().map(|x| x.num_rows()).sum::<usize>();
        assert_eq!(rows, 1);
        assert_eq!(
            worker_keys.lock().unwrap().clone(),
            ["session-key", "session-key-2"]
        );

        runner.driver().shutdown_and_wait().await?;
        gateway.stop().await;
        Ok(())
    }

    #[tokio::test]
    async fn worker_storage_sessions_isolate_multiple_sessions_for_same_location()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::sync::Arc;

        use datafusion::common::config::ConfigOptions;
        use datafusion::execution::SessionStateBuilder;
        use datafusion::execution::object_store::ObjectStoreUrl;
        use datafusion::execution::runtime_env::RuntimeEnvBuilder;
        use datafusion::prelude::{SessionConfig, SessionContext};
        use object_store::memory::InMemory;
        use object_store::path::Path;
        use object_store::{ObjectStore, ObjectStoreExt};
        use sail_common::runtime::RuntimeHandle;
        use sail_common_datafusion::extension::SessionExtensionAccessor;
        use sail_common_datafusion::session::multipart::MultipartStoreProvider;
        use sail_object_store::{
            DynamicObjectStoreRegistry, SessionStorageCredentialFetch, VendedStoreFactory,
        };

        use crate::worker::{WorkerStorageState, create_job_context_with_storage};

        let handle = tokio::runtime::Handle::current();
        let runtime = RuntimeHandle::new(handle.clone(), handle);
        let store_a = Arc::new(InMemory::new());
        let store_b = Arc::new(InMemory::new());
        let file_path = Path::from("warehouse/items/data.txt");
        store_a.put(&file_path, "from-session-a".into()).await?;
        store_b.put(&file_path, "from-session-b".into()).await?;

        let token_a = vec![1u8; 32];
        let token_b = vec![2u8; 32];
        let fetch: SessionStorageCredentialFetch = {
            let token_a = token_a.clone();
            let token_b = token_b.clone();
            Arc::new(move |request| {
                let token_a = token_a.clone();
                let token_b = token_b.clone();
                Box::pin(async move {
                    let key = if request.token.as_ref() == token_a.as_slice() {
                        "key-a"
                    } else if request.token.as_ref() == token_b.as_slice() {
                        "key-b"
                    } else {
                        return Err("unexpected token".to_string());
                    };
                    Ok(TableStorageCredentials {
                        credential: StorageCredential::S3 {
                            access_key_id: key.to_string(),
                            secret_access_key: "secret".to_string(),
                            session_token: None,
                            endpoint: None,
                        },
                        expires_at_ms: None,
                        access: request.access,
                    })
                })
            })
        };
        let factory: VendedStoreFactory = {
            let store_a = Arc::clone(&store_a);
            let store_b = Arc::clone(&store_b);
            Arc::new(move |request| match request.initial.map(|x| x.credential) {
                Some(StorageCredential::S3 { access_key_id, .. }) if access_key_id == "key-a" => {
                    Ok(Arc::clone(&store_a) as Arc<dyn ObjectStore>)
                }
                Some(StorageCredential::S3 { access_key_id, .. }) if access_key_id == "key-b" => {
                    Ok(Arc::clone(&store_b) as Arc<dyn ObjectStore>)
                }
                _ => Err(object_store::Error::Generic {
                    store: "test",
                    source: "unexpected credential".into(),
                }),
            })
        };

        let base_registry = Arc::new(DynamicObjectStoreRegistry::new(runtime.clone()));
        let base_env = RuntimeEnvBuilder::new()
            .with_object_store_registry(base_registry)
            .build_arc()?;
        let worker = SessionContext::new_with_state(
            SessionStateBuilder::new()
                .with_config(SessionConfig::new())
                .with_runtime_env(base_env)
                .build(),
        )
        .task_ctx();

        let location = "memory:///warehouse/items".to_string();
        let routes_a = StorageRoutes {
            version: 1,
            token: token_a.clone(),
            routes: vec![StorageRoute {
                location: location.clone(),
                owner: "table".to_string(),
                version: 1,
                not_issued: None,
                write_not_issued: None,
            }],
        };
        let routes_b = StorageRoutes {
            version: 1,
            token: token_b.clone(),
            routes: vec![StorageRoute {
                location,
                owner: "table".to_string(),
                version: 1,
                not_issued: None,
                write_not_issued: None,
            }],
        };

        let mut worker_a = WorkerStorageState::new(runtime.clone(), Arc::clone(&fetch))
            .with_store_factory(Arc::clone(&factory));
        let mut worker_b = WorkerStorageState::new(runtime, fetch).with_store_factory(factory);

        // Worker A binds to Session A and rejects foreign Session B routes without
        // mutating or hijacking Session A's storage environment.
        worker_a.apply(&worker, &routes_a)?;
        let foreign_err = worker_a
            .apply(&worker, &routes_b)
            .err()
            .unwrap()
            .to_string();
        assert!(
            foreign_err.contains("not from the session"),
            "{foreign_err}"
        );

        // Two workers sharing the same base worker `TaskContext` stay isolated from
        // each other and from the base worker `RuntimeEnv`.
        worker_b.apply(&worker, &routes_b)?;

        let session_a = worker_a.session().unwrap();
        let session_b = worker_b.session().unwrap();
        assert!(!Arc::ptr_eq(
            session_a.runtime_env(),
            session_b.runtime_env()
        ));
        assert!(!Arc::ptr_eq(session_a.runtime_env(), &worker.runtime_env()));
        assert!(!Arc::ptr_eq(session_b.runtime_env(), &worker.runtime_env()));

        let ctx_a =
            create_job_context_with_storage(&worker, ConfigOptions::default(), Some(session_a));
        let ctx_b =
            create_job_context_with_storage(&worker, ConfigOptions::default(), Some(session_b));

        let url = ObjectStoreUrl::parse("memory://")?;
        let bytes_a = ctx_a
            .runtime_env()
            .object_store(&url)?
            .get(&file_path)
            .await?
            .bytes()
            .await?;
        let bytes_b = ctx_b
            .runtime_env()
            .object_store(&url)?
            .get(&file_path)
            .await?
            .bytes()
            .await?;
        assert_eq!(bytes_a.as_ref(), b"from-session-a");
        assert_eq!(bytes_b.as_ref(), b"from-session-b");

        // Each isolated session also wires a MultipartStoreProvider to its own registry.
        assert!(ctx_a.extension::<MultipartStoreProvider>().is_ok());
        assert!(ctx_b.extension::<MultipartStoreProvider>().is_ok());

        // The base worker RuntimeEnv remains untouched and has neither session's data.
        assert!(
            worker
                .runtime_env()
                .object_store(&url)?
                .get(&file_path)
                .await
                .is_err()
        );
        Ok(())
    }

    #[test]
    fn storage_credentials_are_sent_for_each_storage() {
        for credential in [
            StorageCredential::S3 {
                access_key_id: "key".to_string(),
                secret_access_key: "secret".to_string(),
                session_token: Some("token".to_string()),
                endpoint: None,
            },
            StorageCredential::S3 {
                access_key_id: "key".to_string(),
                secret_access_key: "secret".to_string(),
                session_token: None,
                endpoint: Some(S3Endpoint {
                    url: "http://storage:9000".to_string(),
                    region: Some("us-east-1".to_string()),
                    path_style_access: Some(true),
                }),
            },
            StorageCredential::S3 {
                access_key_id: "key".to_string(),
                secret_access_key: "secret".to_string(),
                session_token: None,
                endpoint: Some(S3Endpoint {
                    url: "https://s3.example.com".to_string(),
                    region: Some("us-west-2".to_string()),
                    path_style_access: Some(false),
                }),
            },
            StorageCredential::S3Environment {
                endpoint: S3Endpoint {
                    url: "http://storage:9000".to_string(),
                    region: None,
                    path_style_access: None,
                },
            },
            StorageCredential::AzureSas {
                token: "sas".to_string(),
            },
            StorageCredential::GcsOauth {
                token: "oauth".to_string(),
            },
        ] {
            for (expires_at_ms, access) in [
                (Some(1_700_000_000_000), StorageAccess::Read),
                (None, StorageAccess::ReadWrite),
            ] {
                let credentials = TableStorageCredentials {
                    credential: credential.clone(),
                    expires_at_ms,
                    access,
                };
                let response = driver::GetStorageCredentialsResponse::from(credentials.clone());
                assert_eq!(
                    storage_credentials_from_response(response, access).unwrap(),
                    credentials
                );
                assert_eq!(
                    StorageAccess::from(driver::StorageAccess::from(access)),
                    access
                );
            }
        }
        let empty = driver::GetStorageCredentialsResponse {
            credential: None,
            expires_at_ms: None,
        };
        assert!(storage_credentials_from_response(empty, StorageAccess::Read).is_err());
    }

    #[tokio::test]
    async fn worker_storage_session_routes_multiple_prefixes_for_single_owner()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::sync::Arc;

        use datafusion::common::config::ConfigOptions;
        use datafusion::execution::SessionStateBuilder;
        use datafusion::execution::object_store::ObjectStoreUrl;
        use datafusion::execution::runtime_env::RuntimeEnvBuilder;
        use datafusion::prelude::{SessionConfig, SessionContext};
        use object_store::memory::InMemory;
        use object_store::path::Path as ObjectPath;
        use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
        use sail_common::runtime::RuntimeHandle;
        use sail_object_store::{
            DynamicObjectStoreRegistry, SessionStorageCredentialFetch, VendedStoreFactory,
        };

        use crate::worker::{WorkerStorageState, create_job_context_with_storage};

        let handle = tokio::runtime::Handle::current();
        let runtime = RuntimeHandle::new(handle.clone(), handle);

        let root_store = Arc::new(InMemory::new());
        let data_store = Arc::new(InMemory::new());
        let meta_path = ObjectPath::from("warehouse/t1/metadata/v1.json");
        let data_path = ObjectPath::from("warehouse/t1/data/part-0.parquet");
        root_store
            .put(&meta_path, PutPayload::from_static(b"meta-bytes"))
            .await?;
        data_store
            .put(&data_path, PutPayload::from_static(b"data-bytes"))
            .await?;

        let token = vec![9u8; 32];
        let root_loc = "memory:///warehouse/t1".to_string();
        let data_loc = "memory:///warehouse/t1/data".to_string();

        let fetch: SessionStorageCredentialFetch = {
            let (root_loc, data_loc) = (root_loc.clone(), data_loc.clone());
            Arc::new(move |request| {
                let key = if request.location == data_loc {
                    "key-data"
                } else if request.location == root_loc {
                    "key-root"
                } else {
                    "unexpected"
                }
                .to_string();
                Box::pin(async move {
                    Ok(TableStorageCredentials {
                        credential: StorageCredential::S3 {
                            access_key_id: key,
                            secret_access_key: "secret".to_string(),
                            session_token: None,
                            endpoint: None,
                        },
                        expires_at_ms: None,
                        access: request.access,
                    })
                })
            })
        };

        let factory: VendedStoreFactory = {
            let (root_store, data_store) = (Arc::clone(&root_store), Arc::clone(&data_store));
            Arc::new(
                move |request| match request.initial.as_ref().map(|c| &c.credential) {
                    Some(StorageCredential::S3 { access_key_id, .. })
                        if access_key_id == "key-root" =>
                    {
                        Ok(Arc::clone(&root_store) as Arc<dyn ObjectStore>)
                    }
                    Some(StorageCredential::S3 { access_key_id, .. })
                        if access_key_id == "key-data" =>
                    {
                        Ok(Arc::clone(&data_store) as Arc<dyn ObjectStore>)
                    }
                    _ => Err(object_store::Error::Generic {
                        store: "test",
                        source: "unexpected credential".into(),
                    }),
                },
            )
        };

        let base_registry = Arc::new(DynamicObjectStoreRegistry::new(runtime.clone()));
        let base_env = RuntimeEnvBuilder::new()
            .with_object_store_registry(base_registry)
            .build_arc()?;
        let worker = SessionContext::new_with_state(
            SessionStateBuilder::new()
                .with_config(SessionConfig::new())
                .with_runtime_env(base_env)
                .build(),
        )
        .task_ctx();

        let routes = StorageRoutes {
            version: 1,
            token: token.clone(),
            routes: vec![
                StorageRoute {
                    location: root_loc,
                    owner: "iceberg.db.t1".to_string(),
                    version: 1,
                    not_issued: None,
                    write_not_issued: None,
                },
                StorageRoute {
                    location: data_loc,
                    owner: "iceberg.db.t1".to_string(),
                    version: 1,
                    not_issued: None,
                    write_not_issued: None,
                },
            ],
        };

        let mut storage_state = WorkerStorageState::new(runtime, fetch).with_store_factory(factory);
        storage_state.apply(&worker, &routes)?;

        let session = storage_state.session().unwrap();
        let ctx = create_job_context_with_storage(&worker, ConfigOptions::default(), Some(session));
        let url = ObjectStoreUrl::parse("memory://")?;
        let store = ctx.runtime_env().object_store(&url)?;

        let meta = store.get(&meta_path).await?.bytes().await?;
        let data = store.get(&data_path).await?.bytes().await?;
        assert_eq!(meta.as_ref(), b"meta-bytes");
        assert_eq!(data.as_ref(), b"data-bytes");
        Ok(())
    }

    /// Regression test for `[local-cluster]`: when `LocalWorkerManager` clones one
    /// `worker_session` across multiple workers, every worker must get its own
    /// `VendedObjectStores` bound to its own `DynamicObjectStoreRegistry` so all
    /// workers apply routes and read with vended credentials.
    #[tokio::test]
    async fn local_cluster_multi_worker_all_workers_apply_vended_routes()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::sync::{Arc, Mutex};

        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::datasource::listing::PartitionedFile;
        use datafusion::datasource::object_store::ObjectStoreUrl;
        use datafusion::datasource::physical_plan::{FileGroup, FileScanConfigBuilder, JsonSource};
        use datafusion::datasource::source::DataSourceExec;
        use datafusion::execution::SessionStateBuilder;
        use datafusion::execution::runtime_env::RuntimeEnvBuilder;
        use datafusion::physical_plan::common::collect;
        use datafusion::prelude::{SessionConfig, SessionContext};
        use object_store::memory::InMemory;
        use object_store::path::Path;
        use object_store::{ObjectStore, ObjectStoreExt};
        use sail_common::actor::ActorSystem;
        use sail_common::config::{AppConfig, SystemCatalogStore};
        use sail_common::runtime::RuntimeHandle;
        use sail_common_datafusion::session::job::JobRunner;
        use sail_common_datafusion::session::repartition::RepartitionBufferConfig;
        use sail_common_datafusion::session::shuffle::ShuffleWriteConfig;
        use sail_object_store::{
            DynamicObjectStoreRegistry, StorageCredentialFetch, VendedObjectStores,
            VendedStoreFactory,
        };

        use crate::driver::job_scheduler::event_reporter;
        use crate::driver::{
            DriverComponents, DriverGateway, DriverGatewayOptions, DriverHandle, DriverOptions,
            DriverRegistryAccessor,
        };
        use crate::id::DriverId;
        use crate::job_runner::ClusterJobRunner;
        use crate::worker_manager::LocalWorkerManager;

        struct OneDriver(DriverHandle);

        #[tonic::async_trait]
        impl DriverRegistryAccessor for OneDriver {
            async fn get(&self, _driver_id: DriverId) -> ExecutionResult<DriverHandle> {
                Ok(self.0.clone())
            }
        }

        let handle = tokio::runtime::Handle::current();
        let runtime = RuntimeHandle::new(handle.clone(), handle);
        let make_session = |vended: Arc<InMemory>, keys: Arc<Mutex<Vec<String>>>| {
            let factory: VendedStoreFactory = Arc::new(move |request| {
                if let Some(StorageCredential::S3 { access_key_id, .. }) =
                    request.initial.map(|x| x.credential)
                {
                    keys.lock().unwrap().push(access_key_id);
                }
                Ok(Arc::clone(&vended) as Arc<dyn ObjectStore>)
            });
            let stores = Arc::new(VendedObjectStores::with_factory(factory));
            let registry = Arc::new(DynamicObjectStoreRegistry::new(runtime.clone()));
            let env = RuntimeEnvBuilder::new()
                .with_object_store_registry(registry)
                .build_arc()?;
            let state = SessionStateBuilder::new()
                .with_config(
                    SessionConfig::new()
                        .with_extension(Arc::clone(&stores))
                        .with_extension(Arc::new(RepartitionBufferConfig::new(1 << 20)))
                        .with_extension(Arc::new(ShuffleWriteConfig::new(1 << 20))),
                )
                .with_runtime_env(env)
                .build();
            Ok::<_, Box<dyn std::error::Error>>((SessionContext::new_with_state(state), stores))
        };

        let storage = Arc::new(InMemory::new());
        let file_count = 8usize;
        let mut file_groups = Vec::with_capacity(file_count);
        for i in 0..file_count {
            let path = format!("warehouse/items/part-{i}.json");
            let data = format!("{{\"x\": {i}}}\n");
            storage
                .put(&Path::from(path.as_str()), data.clone().into())
                .await?;
            file_groups.push(FileGroup::new(vec![PartitionedFile::new(
                path,
                data.len() as u64,
            )]));
        }

        let worker_keys = Arc::new(Mutex::new(Vec::new()));
        let (worker, _) = make_session(Arc::clone(&storage), Arc::clone(&worker_keys))?;
        let (driver, stores) = make_session(storage, Arc::default())?;

        let credentials = TableStorageCredentials {
            credential: StorageCredential::S3 {
                access_key_id: "multi-worker-key".to_string(),
                secret_access_key: "secret-value".to_string(),
                session_token: None,
                endpoint: None,
            },
            expires_at_ms: None,
            access: StorageAccess::Read,
        };
        let fetch: StorageCredentialFetch = {
            let credentials = credentials.clone();
            Arc::new(move |_| {
                let credentials = credentials.clone();
                Box::pin(async move { Ok(credentials) })
            })
        };
        let location = url::Url::parse("memory:///warehouse/items")?;
        stores.install(
            driver.runtime_env().object_store_registry.as_ref(),
            &location,
            "table",
            credentials,
            fetch,
        )?;

        let mut config = AppConfig::load()?;
        config.cluster.worker_initial_count = 4;
        config.cluster.worker_max_count = 4;
        config.catalog.system.store = SystemCatalogStore::Memory;
        config.telemetry.export_traces = false;
        config.telemetry.export_metrics = false;
        config.telemetry.export_logs = false;
        let reporter = event_reporter(&config)?;
        let mut gateway = DriverGateway::try_new(DriverGatewayOptions::new(&config)).await?;
        let options = DriverOptions::try_new(
            &config,
            runtime.clone(),
            "multi-worker-vended".into(),
            DriverId::from(1),
            gateway.port(),
        )?;
        let mut system = ActorSystem::new();
        let runner = ClusterJobRunner::new(
            &mut system,
            options,
            DriverComponents {
                worker_manager: Box::new(LocalWorkerManager::new(runtime, worker)),
                event_reporter: reporter,
            },
        );
        gateway.start(Arc::new(OneDriver(runner.driver())));
        runner.driver().activate().await?;

        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, true)]));
        let scan = FileScanConfigBuilder::new(
            ObjectStoreUrl::parse("memory://")?,
            Arc::new(JsonSource::new(schema)),
        )
        .with_file_groups(file_groups)
        .build();
        let plan = DataSourceExec::from_data_source(scan);

        let stream = runner.execute(&driver, plan).await?;
        let batches =
            tokio::time::timeout(std::time::Duration::from_secs(60), collect(stream)).await??;
        let rows = batches.iter().map(|x| x.num_rows()).sum::<usize>();
        assert_eq!(rows, file_count);
        let keys = worker_keys.lock().unwrap().clone();
        assert!(
            !keys.is_empty() && keys.iter().all(|k| k == "multi-worker-key"),
            "{keys:?}"
        );

        runner.driver().shutdown_and_wait().await?;
        gateway.stop().await;
        Ok(())
    }

    #[test]
    fn failed_not_issued_route_round_trips_through_proto() -> ExecutionResult<()> {
        for access in [StorageAccess::Read, StorageAccess::ReadWrite] {
            let route = FailedNotIssuedRoute {
                owner: "[\"c\", \"s\", \"t\"]".to_string(),
                location: "s3://bucket/wh/t".to_string(),
                access,
                version: 7,
            };
            let proto = driver::FailedNotIssuedRoute::from(route.clone());
            let decoded = FailedNotIssuedRoute::try_from(proto)?;
            assert_eq!(decoded, route);
        }
        let invalid = driver::FailedNotIssuedRoute {
            owner: "owner".to_string(),
            location: "s3://bucket/wh/t".to_string(),
            access: 99,
            version: 1,
        };
        assert!(FailedNotIssuedRoute::try_from(invalid).is_err());
        Ok(())
    }
}
