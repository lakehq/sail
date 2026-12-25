// SPDX-License-Identifier: Apache-2.0

//! The storage credentials that catalogs issue for tables stay in the session of
//! the driver. The workers of the session get the storage locations that are accessed
//! with such credentials with each task batch, and request the credentials from
//! the driver when a location is first read or written, and before they expire.

use object_store::path::Path;
use sail_common_datafusion::catalog::{
    S3Endpoint, S3EnvironmentEndpoint, StorageAccess, StorageCredential, TableStorageCredentials,
};
use sail_object_store::{
    FailedNotIssuedRoute, StorageRoute, StorageRouteMode, StorageRouteTarget, StorageRoutes,
    TableOwnerKey,
};
use url::Url;

use crate::driver::r#gen as driver;
use crate::driver::r#gen::get_storage_credentials_response::Credential;
use crate::error::{ExecutionError, ExecutionResult};
use crate::worker::r#gen as worker;

impl From<&TableOwnerKey> for worker::TableOwnerKey {
    fn from(value: &TableOwnerKey) -> Self {
        Self {
            catalog: value.catalog().to_string(),
            namespace: value.namespace().to_vec(),
            table: value.table().to_string(),
        }
    }
}

impl From<worker::TableOwnerKey> for TableOwnerKey {
    fn from(value: worker::TableOwnerKey) -> Self {
        Self::from_canonical(value.catalog, value.namespace, value.table)
    }
}

impl From<TableOwnerKey> for driver::TableOwnerKey {
    fn from(value: TableOwnerKey) -> Self {
        let (catalog, namespace, table) = value.into_parts();
        Self {
            catalog,
            namespace,
            table,
        }
    }
}

impl From<driver::TableOwnerKey> for TableOwnerKey {
    fn from(value: driver::TableOwnerKey) -> Self {
        Self::from_canonical(value.catalog, value.namespace, value.table)
    }
}

pub(crate) fn decode_driver_owner(
    owner: Option<driver::TableOwnerKey>,
) -> ExecutionResult<TableOwnerKey> {
    owner.map(TableOwnerKey::from).ok_or_else(|| {
        ExecutionError::InvalidArgument("storage route is missing owner".to_string())
    })
}

pub(crate) fn decode_route_target(
    store_url: &str,
    prefix: &str,
) -> ExecutionResult<StorageRouteTarget> {
    let url = Url::parse(store_url).map_err(|error| {
        ExecutionError::InvalidArgument(format!("invalid storage route store_url: {error}"))
    })?;
    let prefix = Path::parse(prefix).map_err(|error| {
        ExecutionError::InvalidArgument(format!("invalid storage route prefix: {error}"))
    })?;
    StorageRouteTarget::from_url_and_prefix(&url, prefix).map_err(|error| {
        ExecutionError::InvalidArgument(format!("invalid storage route target: {error}"))
    })
}

impl From<StorageAccess> for worker::StorageAccess {
    fn from(value: StorageAccess) -> Self {
        match value {
            StorageAccess::Read => Self::Read,
            StorageAccess::ReadWrite => Self::ReadWrite,
        }
    }
}

impl From<worker::StorageAccess> for StorageAccess {
    fn from(value: worker::StorageAccess) -> Self {
        match value {
            worker::StorageAccess::Read => Self::Read,
            worker::StorageAccess::ReadWrite => Self::ReadWrite,
        }
    }
}

impl From<&StorageRouteMode> for worker::storage_route::Mode {
    fn from(value: &StorageRouteMode) -> Self {
        match value {
            StorageRouteMode::Vended => Self::Vended(worker::VendedRouteMode {}),
            StorageRouteMode::VendedReadWriteNotIssued { write_reason } => {
                Self::VendedReadWriteNotIssued(worker::VendedReadWriteNotIssuedRouteMode {
                    write_reason: write_reason.clone(),
                })
            }
            StorageRouteMode::NotIssued { access, reason } => {
                Self::NotIssued(worker::NotIssuedRouteMode {
                    access: worker::StorageAccess::from(*access) as i32,
                    reason: reason.clone(),
                })
            }
            StorageRouteMode::SplitNotIssued {
                read_reason,
                write_reason,
            } => Self::SplitNotIssued(worker::SplitNotIssuedRouteMode {
                read_reason: read_reason.clone(),
                write_reason: write_reason.clone(),
            }),
            StorageRouteMode::DefaultStore => Self::DefaultStore(worker::DefaultStoreRouteMode {}),
        }
    }
}

impl TryFrom<worker::storage_route::Mode> for StorageRouteMode {
    type Error = ExecutionError;

    fn try_from(value: worker::storage_route::Mode) -> ExecutionResult<Self> {
        match value {
            worker::storage_route::Mode::Vended(worker::VendedRouteMode {}) => Ok(Self::Vended),
            worker::storage_route::Mode::VendedReadWriteNotIssued(
                worker::VendedReadWriteNotIssuedRouteMode { write_reason },
            ) => Ok(Self::VendedReadWriteNotIssued { write_reason }),
            worker::storage_route::Mode::NotIssued(worker::NotIssuedRouteMode {
                access,
                reason,
            }) => {
                let access = worker::StorageAccess::try_from(access)?;
                Ok(Self::NotIssued {
                    access: access.into(),
                    reason,
                })
            }
            worker::storage_route::Mode::SplitNotIssued(worker::SplitNotIssuedRouteMode {
                read_reason,
                write_reason,
            }) => Ok(Self::SplitNotIssued {
                read_reason,
                write_reason,
            }),
            worker::storage_route::Mode::DefaultStore(worker::DefaultStoreRouteMode {}) => {
                Ok(Self::DefaultStore)
            }
        }
    }
}

impl From<&StorageRoutes> for worker::StorageRoutes {
    fn from(value: &StorageRoutes) -> Self {
        Self {
            version: value.version,
            token: value.token.clone(),
            routes: value
                .routes
                .iter()
                .map(|route| worker::StorageRoute {
                    store_url: route.target.store_url.to_string(),
                    prefix: route.target.prefix.as_ref().to_string(),
                    owner: Some((&route.owner).into()),
                    version: route.version,
                    mode: Some((&route.mode).into()),
                })
                .collect(),
        }
    }
}

impl TryFrom<worker::StorageRoutes> for StorageRoutes {
    type Error = ExecutionError;

    fn try_from(value: worker::StorageRoutes) -> ExecutionResult<Self> {
        let routes = value
            .routes
            .into_iter()
            .map(|route| {
                let owner = route.owner.map(TableOwnerKey::from).ok_or_else(|| {
                    ExecutionError::InvalidArgument("storage route is missing owner".to_string())
                })?;
                let target = decode_route_target(&route.store_url, &route.prefix)?;
                let mode = route
                    .mode
                    .ok_or_else(|| {
                        ExecutionError::InvalidArgument("storage route is missing mode".to_string())
                    })?
                    .try_into()?;
                Ok(StorageRoute {
                    owner,
                    target,
                    version: route.version,
                    mode,
                })
            })
            .collect::<ExecutionResult<Vec<_>>>()?;
        Ok(Self {
            version: value.version,
            token: value.token,
            routes,
        })
    }
}

impl From<FailedNotIssuedRoute> for driver::FailedNotIssuedRoute {
    fn from(value: FailedNotIssuedRoute) -> Self {
        Self {
            owner: Some(value.owner.into()),
            store_url: value.target.store_url.to_string(),
            prefix: value.target.prefix.as_ref().to_string(),
            access: driver::StorageAccess::from(value.access) as i32,
            version: value.version,
        }
    }
}

impl TryFrom<driver::FailedNotIssuedRoute> for FailedNotIssuedRoute {
    type Error = ExecutionError;

    fn try_from(value: driver::FailedNotIssuedRoute) -> ExecutionResult<Self> {
        let owner = decode_driver_owner(value.owner)?;
        let target = decode_route_target(&value.store_url, &value.prefix)?;
        let access = driver::StorageAccess::try_from(value.access)?;
        Ok(Self {
            owner,
            target,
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

impl TryFrom<driver::S3StorageEndpoint> for S3Endpoint {
    type Error = ExecutionError;

    fn try_from(value: driver::S3StorageEndpoint) -> ExecutionResult<Self> {
        if let Some(url) = value.url.as_deref()
            && url.trim().is_empty()
        {
            return Err(ExecutionError::InvalidArgument(
                "S3 storage endpoint URL must not be empty".to_string(),
            ));
        }
        Ok(Self {
            url: value.url,
            region: value.region,
            path_style_access: value.path_style_access,
        })
    }
}

impl From<S3EnvironmentEndpoint> for driver::S3EnvironmentStorageEndpoint {
    fn from(value: S3EnvironmentEndpoint) -> Self {
        Self {
            url: value.url,
            region: value.region,
            path_style_access: value.path_style_access,
        }
    }
}

impl TryFrom<driver::S3EnvironmentStorageEndpoint> for S3EnvironmentEndpoint {
    type Error = ExecutionError;

    fn try_from(value: driver::S3EnvironmentStorageEndpoint) -> ExecutionResult<Self> {
        if value.url.trim().is_empty() {
            return Err(ExecutionError::InvalidArgument(
                "S3 environment storage endpoint URL must not be empty".to_string(),
            ));
        }
        Ok(Self {
            url: value.url,
            region: value.region,
            path_style_access: value.path_style_access,
        })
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
            StorageCredential::OneLakeBearer { token } => {
                Credential::OneLakeBearer(driver::OneLakeBearerStorageCredential { token })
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
            endpoint: endpoint.map(TryInto::try_into).transpose()?,
        },
        Some(Credential::S3Environment(endpoint)) => StorageCredential::S3Environment {
            endpoint: endpoint.try_into()?,
        },
        Some(Credential::AzureSas(driver::AzureSasStorageCredential { token })) => {
            StorageCredential::AzureSas { token }
        }
        Some(Credential::OneLakeBearer(driver::OneLakeBearerStorageCredential { token })) => {
            StorageCredential::OneLakeBearer { token }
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
    fn one_lake_bearer_round_trips_through_credential_response() {
        use prost::Message;

        let credentials = TableStorageCredentials {
            credential: StorageCredential::OneLakeBearer {
                token: "test-token".into(),
            },
            expires_at_ms: None,
            access: StorageAccess::ReadWrite,
        };
        let bytes =
            driver::GetStorageCredentialsResponse::from(credentials.clone()).encode_to_vec();
        let response = driver::GetStorageCredentialsResponse::decode(bytes.as_slice()).unwrap();
        assert_eq!(
            storage_credentials_from_response(response, credentials.access).unwrap(),
            credentials
        );
    }

    #[test]
    fn storage_routes_are_sent_without_showing_the_token() {
        let bucket = Url::parse("s3://bucket").unwrap();
        let owner = |table: &str| TableOwnerKey::new("c", ["s"], table, false);
        let routes = StorageRoutes {
            version: 5,
            token: vec![7; 32],
            routes: vec![
                StorageRoute {
                    owner: owner("t"),
                    target: StorageRouteTarget::new(bucket.clone(), Path::from("table")),
                    version: 1,
                    mode: StorageRouteMode::Vended,
                },
                StorageRoute {
                    owner: owner("other"),
                    target: StorageRouteTarget::new(bucket.clone(), Path::from("other")),
                    version: 3,
                    mode: StorageRouteMode::NotIssued {
                        access: StorageAccess::Read,
                        reason: "no privilege".to_string(),
                    },
                },
                StorageRoute {
                    owner: owner("hybrid"),
                    target: StorageRouteTarget::new(bucket.clone(), Path::from("hybrid")),
                    version: 4,
                    mode: StorageRouteMode::VendedReadWriteNotIssued {
                        write_reason: "write 403".to_string(),
                    },
                },
                StorageRoute {
                    owner: owner("split"),
                    target: StorageRouteTarget::new(bucket.clone(), Path::from("split")),
                    version: 5,
                    mode: StorageRouteMode::SplitNotIssued {
                        read_reason: "read 403".to_string(),
                        write_reason: "write 403".to_string(),
                    },
                },
                StorageRoute {
                    owner: owner("t"),
                    target: StorageRouteTarget::new(bucket.clone(), Path::from("table/data")),
                    version: 5,
                    mode: StorageRouteMode::DefaultStore,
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
        assert!(debug.contains("s3://bucket"), "{debug}");
        assert!(debug.contains("table"), "{debug}");
        assert!(debug.contains("<redacted>"), "{debug}");
        assert!(!debug.contains("7, 7"), "{debug}");
        assert_eq!(StorageRoutes::try_from(message).unwrap(), routes);

        // FailedNotIssuedRoute round-trips cleanly and ReportFailedStorageRoutesRequest
        // omits `Debug` via `build.rs` `skip_debug` so its session token cannot be formatted.
        let failed = FailedNotIssuedRoute {
            owner: owner("other"),
            target: StorageRouteTarget::new(bucket, Path::from("other")),
            access: StorageAccess::ReadWrite,
            version: 3,
        };
        let failed_proto = driver::FailedNotIssuedRoute::from(failed.clone());
        assert_eq!(
            FailedNotIssuedRoute::try_from(failed_proto.clone()).unwrap(),
            failed
        );
        let failed_request = driver::ReportFailedStorageRoutesRequest {
            driver_id: 1,
            token: vec![7; 32],
            routes: vec![failed_proto],
        };
        struct DebugProbe<T>(std::marker::PhantomData<T>);
        fn debug_probe<T>(_: &T) -> DebugProbe<T> {
            DebugProbe(std::marker::PhantomData)
        }
        trait HasDebug: Sized {
            fn has_debug(self) -> bool;
        }
        impl<T: std::fmt::Debug> HasDebug for DebugProbe<T> {
            fn has_debug(self) -> bool {
                let Self(_) = self;
                true
            }
        }
        trait NoDebug {
            fn has_debug(&self) -> bool {
                false
            }
        }
        impl<T> NoDebug for DebugProbe<T> {}
        assert!(debug_probe(&request).has_debug());
        assert!(!debug_probe(&failed_request).has_debug());

        // Endpoint decode rejects empty URL sentinels cleanly.
        assert!(
            S3EnvironmentEndpoint::try_from(driver::S3EnvironmentStorageEndpoint {
                url: String::new(),
                region: None,
                path_style_access: None,
            })
            .is_err()
        );
        assert!(
            S3Endpoint::try_from(driver::S3StorageEndpoint {
                url: Some("  ".to_string()),
                region: None,
                path_style_access: None,
            })
            .is_err()
        );
        assert_eq!(
            S3Endpoint::try_from(driver::S3StorageEndpoint {
                url: None,
                region: Some("us-east-1".to_string()),
                path_style_access: Some(false),
            })
            .unwrap(),
            S3Endpoint {
                url: None,
                region: Some("us-east-1".to_string()),
                path_style_access: Some(false),
            }
        );
    }

    #[tokio::test]
    async fn task_requests_have_no_storage_credentials() {
        use std::sync::Arc;

        use object_store::ObjectStore;
        use object_store::memory::InMemory;
        use prost::Message;
        use sail_common::runtime::RuntimeHandle;
        use sail_object_store::{
            DynamicObjectStoreRegistry, ScopedRouteInstall, StorageCredentialFetch,
            VendedObjectStores, VendedRegistryTarget, VendedStoreFactory,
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
        let handle = tokio::runtime::Handle::current();
        let registry = Arc::new(DynamicObjectStoreRegistry::new(RuntimeHandle::new(
            handle.clone(),
            handle,
        )));
        let factory: VendedStoreFactory =
            Arc::new(|_| Ok(Arc::new(InMemory::new()) as Arc<dyn ObjectStore>));
        let stores =
            VendedObjectStores::with_factory(VendedRegistryTarget::Dynamic(registry), factory);
        let fetch: StorageCredentialFetch =
            Arc::new(move |_| Box::pin(async move { Ok(credentials()) }));
        let location = Url::parse("memory:///warehouse/items").unwrap();
        let target = StorageRouteTarget::from_url(&location).unwrap();
        let owner = TableOwnerKey::new("cat", ["db"], "table", false);
        stores
            .install_all(
                &owner,
                vec![ScopedRouteInstall::new(target, credentials(), fetch)],
            )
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
        assert!(text.contains("memory://"), "{text}");
        assert!(text.contains("warehouse/items"), "{text}");
        for secret in ["key-value", "secret-value", "token-value"] {
            assert!(!text.contains(secret), "{text}");
        }
    }
}
