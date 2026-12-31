// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;

use datafusion_common::Result as DataFusionResult;
use object_store::aws::{AwsCredential, AwsCredentialProvider};
use object_store::azure::{
    AzureConfigKey, AzureCredential, AzureCredentialProvider, MicrosoftAzure, MicrosoftAzureBuilder,
};
use object_store::gcp::{
    GcpCredential, GcpCredentialProvider, GoogleCloudStorage, GoogleCloudStorageBuilder,
    GoogleConfigKey,
};
use object_store::multipart::MultipartStore;
use object_store::{ClientOptions, ObjectStore, Result};
use sail_common::runtime::RuntimeHandle;
use sail_common_datafusion::catalog::{
    StorageAccess, TableStorageCredentials, canonical_storage_key, canonical_storage_scheme,
};
use tokio::runtime::Handle;
use url::Url;

use super::VendedObjectStores;
use super::azure_sas::VendedAzureSasStore;
use super::credentials::{SessionCredentials, VendedCredentialAdapter, VendedCredentialProvider};
use super::routing::PrefixRoutingObjectStore;
use super::state::{StoreKey, StoreMap};
use super::types::{
    StorageCredentialFetch, StorageKind, StorageRouteTarget, VendedRegistryTarget,
    VendedStoreFactory, VendedStoreRequest,
};
use crate::StoreWithMultipart;
use crate::layers::lazy::{LazyObjectStore, StorePairObjectStore};
use crate::layers::logging::LoggingObjectStore;
use crate::layers::multipart::RuntimeAwareMultipartStore;
use crate::layers::runtime::RuntimeAwareObjectStore;
use crate::onelake_https::OneLakeHttpsStore;
use crate::registry::{
    canonical_object_store_url, is_path_style_https_cloud_host, rewrite_url_scheme, with_multipart,
};
use crate::s3::{
    BucketRegions, apply_env_client_options, get_s3_object_store_for_endpoint_with_env_credentials,
    get_s3_object_store_with_vended_credentials,
};

pub(super) type DriverStores = (
    Arc<dyn ObjectStore>,
    Arc<dyn ObjectStore>,
    Option<Arc<dyn MultipartStore>>,
);

pub(super) enum StoreFactory {
    Default {
        runtime: RuntimeHandle,
        regions: Arc<BucketRegions>,
    },
    Custom(VendedStoreFactory),
}

impl StoreFactory {
    pub(super) fn primary_handle(&self) -> Option<Handle> {
        match self {
            Self::Default { runtime, .. } => Some(runtime.primary().clone()),
            Self::Custom(_) => None,
        }
    }

    pub(super) fn supports_multipart(&self) -> bool {
        matches!(self, Self::Default { .. })
    }

    pub(super) fn build_driver_stores(
        &self,
        location: &Url,
        kind: &StorageKind,
        initial: TableStorageCredentials,
        credentials: &Arc<SessionCredentials>,
    ) -> Result<DriverStores> {
        match self {
            Self::Default { runtime, regions } => {
                // Production cloud stores are constructed lazily and adapt credentials
                // directly from `SessionCredentials` without a second refresh layer.
                let (read, _) = create_vended_store(
                    runtime,
                    regions,
                    location,
                    kind,
                    credentials.provider(StorageAccess::Read),
                )?;
                let (write, write_multipart) = create_vended_store(
                    runtime,
                    regions,
                    location,
                    kind,
                    credentials.provider(StorageAccess::ReadWrite),
                )?;
                Ok((read, write, write_multipart))
            }
            Self::Custom(factory) => {
                let fetch = session_fetch_callback(Arc::clone(credentials));
                let read = factory(VendedStoreRequest {
                    location,
                    access: StorageAccess::Read,
                    kind,
                    initial: Some(initial),
                    fetch: Arc::clone(&fetch),
                })?;
                // The object store for writing is created when the location is first written.
                let write_lazy = {
                    let factory = Arc::clone(factory);
                    let location = location.clone();
                    let kind = kind.clone();
                    let credentials = Arc::clone(credentials);
                    Arc::new(LazyObjectStore::new(move || {
                        let pair = factory(VendedStoreRequest {
                            location: &location,
                            access: StorageAccess::ReadWrite,
                            kind: &kind,
                            initial: credentials.current_credentials(StorageAccess::ReadWrite),
                            fetch: Arc::clone(&fetch),
                        })
                        .map(|store| StorePairObjectStore::new(store, None));
                        async move { pair }
                    }))
                };
                Ok((read, write_lazy as Arc<dyn ObjectStore>, None))
            }
        }
    }
}

pub(super) fn session_fetch_callback(
    credentials: Arc<SessionCredentials>,
) -> StorageCredentialFetch {
    Arc::new(move |access| {
        let credentials = Arc::clone(&credentials);
        Box::pin(async move { credentials.get(access).await })
    })
}

fn canonical_url_string(location: &Url) -> String {
    canonical_object_store_url(location)
        .unwrap_or_else(|| location.clone())
        .to_string()
}

/// Returns the store-construction URL for `target`.
///
/// For scheme-with-bucket URLs (`s3://bucket`, `gs://bucket`, `abfss://container@account`,
/// `memory:///`, `file:///`), `target.store_url` already identifies the store. For path-style
/// HTTPS cloud URLs (such as `https://s3.<region>.amazonaws.com/<bucket>/...`, Cloudflare R2,
/// Aliyun OSS, or Azure `https://<account>.blob.core.windows.net/<container>/...`), attaches
/// only the leading bucket/container segment from `target.prefix` without any object key path.
pub(super) fn target_store_location(target: &StorageRouteTarget) -> Url {
    let mut url = target.store_url.clone();
    let needs_first_segment = matches!(url.scheme(), "http" | "https")
        && matches!(url.path(), "" | "/")
        && url.host_str().is_some_and(is_path_style_https_cloud_host);
    if needs_first_segment
        && let Some(first) = target
            .prefix
            .parts()
            .next()
            .filter(|part| !part.as_ref().is_empty())
    {
        url.set_path(&format!("/{}", first.as_ref()));
    }
    url
}

pub(super) fn build_vended_onelake_store(
    location: &Url,
    provider: VendedCredentialProvider,
) -> Result<MicrosoftAzure> {
    // Account and endpoint overrides from the environment must never receive a catalog token.
    let options = apply_env_client_options(ClientOptions::new(), "AZURE_");
    crate::azure::apply_onelake_url(
        MicrosoftAzureBuilder::new().with_client_options(options),
        location,
    )?
    .with_credentials(Arc::new(VendedCredentialAdapter::<AzureCredential>::new(
        provider,
    )))
    .build()
}

/// Builds a vended Azure object store isolated from ambient secrets and encryption keys.
///
/// Uses [`MicrosoftAzureBuilder::new`] with an explicit non-secret allowlist rather than
/// `from_env()` because upstream `MicrosoftAzureBuilder::from_env()` unconditionally reads
/// ambient credentials, `AZURE_STORAGE_ENCRYPTION_KEY` (CPK headers), and
/// `AZURE_USE_FABRIC_ENDPOINT` overrides (which would hijack `core.windows.net` URLs).
/// `Endpoint` is preserved for Azurite / local emulators, while Fabric endpoints are still
/// parsed directly from the target URL.
fn build_vended_azure_store(
    location: &Url,
    provider: AzureCredentialProvider,
) -> Result<VendedAzureSasStore> {
    let client_options = apply_env_client_options(ClientOptions::new(), "AZURE_");
    let builder = vended_azure_builder(location, std::env::vars_os())?
        .with_client_options(client_options.clone());
    // The SDK and the single-blob DELETE client must use the same endpoint.
    let endpoint = builder.get_config_value(&AzureConfigKey::Endpoint);
    let account_override = builder.get_config_value(&AzureConfigKey::AccountName);
    let inner = builder
        .with_credentials(Arc::clone(&provider))
        .with_skip_signature(false)
        .build()?;
    VendedAzureSasStore::try_new(
        inner,
        location,
        endpoint.as_deref(),
        account_override.as_deref(),
        provider,
        &client_options,
    )
}

pub(super) fn vended_azure_builder(
    location: &Url,
    env: impl IntoIterator<Item = (std::ffi::OsString, std::ffi::OsString)>,
) -> Result<MicrosoftAzureBuilder> {
    let onelake = crate::azure::is_onelake_url(location);
    let mut builder = MicrosoftAzureBuilder::new();
    for (key, value) in env {
        if let (Ok(key), Ok(value)) = (key.into_string(), value.into_string())
            && key.starts_with("AZURE_")
            && let Ok(config_key) = key.to_ascii_lowercase().parse::<AzureConfigKey>()
            && (config_key == AzureConfigKey::DisableTagging
                || (!onelake
                    && matches!(
                        config_key,
                        AzureConfigKey::Endpoint | AzureConfigKey::AccountName
                    )))
        {
            builder = builder.with_config(config_key, value);
        }
    }
    if onelake {
        crate::azure::apply_onelake_url(builder, location)
    } else {
        Ok(builder.with_url(canonical_url_string(location)))
    }
}

/// Builds a vended Google Cloud Storage object store isolated from ambient service-account
/// credentials.
///
/// Uses [`GoogleCloudStorageBuilder::new`] with an explicit non-secret allowlist rather than
/// `from_env()` because upstream `GoogleCloudStorageBuilder::build()` eagerly opens
/// `service_account_path` / `service_account_key` whenever set even if explicit credentials
/// were provided via `with_credentials`, causing ambient env files to override or break vended
/// OAuth tokens. Preserves `GoogleCloudStorageBuilder::default()`'s `allow_http(true)` client
/// default so local emulators (such as `fake-gcs-server`) continue to work.
fn build_vended_gcs_store(
    location: &Url,
    provider: GcpCredentialProvider,
) -> Result<GoogleCloudStorage> {
    let client_options =
        apply_env_client_options(ClientOptions::new().with_allow_http(true), "GOOGLE_");
    let mut builder = GoogleCloudStorageBuilder::new().with_client_options(client_options);
    for (key, value) in std::env::vars_os() {
        if let (Ok(key), Ok(value)) = (key.into_string(), value.into_string())
            && key.starts_with("GOOGLE_")
            && let Ok(config_key) = key.to_ascii_lowercase().parse::<GoogleConfigKey>()
            && matches!(config_key, GoogleConfigKey::BaseUrl)
        {
            builder = builder.with_config(config_key, value);
        }
    }
    builder
        .with_url(canonical_url_string(location))
        .with_credentials(provider)
        .with_skip_signature(false)
        .build()
}

/// Creates a vended cloud object store and its multipart upload interface using uniform
/// `<Cloud>Builder::new()` + non-secret ambient isolation across S3, Azure, and GCS.
///
/// All cloud backends are initialized lazily on first I/O and share a single credential
/// cache via [`VendedCredentialAdapter`] without retaining initial secrets.
pub(super) fn create_vended_store(
    runtime: &RuntimeHandle,
    regions: &Arc<BucketRegions>,
    location: &Url,
    kind: &StorageKind,
    provider: VendedCredentialProvider,
) -> Result<StoreWithMultipart> {
    let primary = runtime.primary();
    let mut multipart = None;
    let store = RuntimeAwareObjectStore::try_new(
        || {
            let (store, store_multipart) = match kind {
                StorageKind::S3(endpoint) => {
                    let aws_provider: AwsCredentialProvider =
                        Arc::new(VendedCredentialAdapter::<AwsCredential>::new(provider));
                    let url = location.clone();
                    let regions = Arc::clone(regions);
                    let endpoint = endpoint.clone();
                    with_multipart(LazyObjectStore::new(move || {
                        let url = url.clone();
                        let aws_provider = Arc::clone(&aws_provider);
                        let regions = Arc::clone(&regions);
                        let endpoint = endpoint.clone();
                        async move {
                            get_s3_object_store_with_vended_credentials(
                                &url,
                                aws_provider,
                                Some(regions.as_ref()),
                                endpoint.as_ref(),
                            )
                            .await
                        }
                    }))
                }
                StorageKind::S3Environment(endpoint) => {
                    // The storage is accessed with the credentials of the environment
                    // when the catalog only names an S3-compatible endpoint.
                    let url = location.clone();
                    let endpoint = endpoint.clone();
                    with_multipart(LazyObjectStore::new(move || {
                        let url = url.clone();
                        let endpoint = endpoint.clone();
                        async move {
                            get_s3_object_store_for_endpoint_with_env_credentials(&url, &endpoint)
                                .await
                        }
                    }))
                }
                StorageKind::OneLakeBearer => {
                    let location = location.clone();
                    with_multipart(LazyObjectStore::new(move || {
                        let location = location.clone();
                        let provider = provider.clone();
                        async move { build_vended_onelake_store(&location, provider) }
                    }))
                }
                StorageKind::AzureSas => {
                    let azure_provider: AzureCredentialProvider =
                        Arc::new(VendedCredentialAdapter::<AzureCredential>::new(provider));
                    if location.scheme() == "https" && crate::azure::is_onelake_url(location) {
                        with_multipart(OneLakeHttpsStore::new(location, move |url| {
                            build_vended_azure_store(url, Arc::clone(&azure_provider))
                        }))
                    } else {
                        let location = location.clone();
                        with_multipart(LazyObjectStore::new(move || {
                            let location = location.clone();
                            let azure_provider = Arc::clone(&azure_provider);
                            async move { build_vended_azure_store(&location, azure_provider) }
                        }))
                    }
                }
                StorageKind::GcsOauth => {
                    let gcp_provider: GcpCredentialProvider =
                        Arc::new(VendedCredentialAdapter::<GcpCredential>::new(provider));
                    let location = location.clone();
                    with_multipart(LazyObjectStore::new(move || {
                        let location = location.clone();
                        let gcp_provider = Arc::clone(&gcp_provider);
                        async move { build_vended_gcs_store(&location, gcp_provider) }
                    }))
                }
            };
            multipart = store_multipart;
            Ok(Arc::new(LoggingObjectStore::new(store)) as Arc<dyn ObjectStore>)
        },
        primary.clone(),
    )?;
    let multipart = multipart.map(|x| {
        Arc::new(RuntimeAwareMultipartStore::new(x, primary.clone())) as Arc<dyn MultipartStore>
    });
    Ok((Arc::new(store), multipart))
}

/// Stages routing-store creation while holding `(session, stores)` so that all fallible
/// default-store lookups finish before any mutation to `stores` or the bound registry.
pub(super) struct PendingRoutingStores {
    new_stores: HashMap<StoreKey, (Url, Arc<PrefixRoutingObjectStore>)>,
}

impl PendingRoutingStores {
    pub(super) fn new() -> Self {
        Self {
            new_stores: HashMap::new(),
        }
    }

    pub(super) fn resolve(
        &mut self,
        vended: &VendedObjectStores,
        stores: &StoreMap,
        target: &StorageRouteTarget,
    ) -> DataFusionResult<Arc<PrefixRoutingObjectStore>> {
        let key = canonical_storage_key(&target.store_url);
        if let Some(store) = stores.get(&key) {
            return Ok(Arc::clone(store));
        }
        if let Some((_, store)) = self.new_stores.get(&key) {
            return Ok(Arc::clone(store));
        }
        let (default_store, default_multipart) = vended.resolve_default_store(target)?;
        let store = Arc::new(PrefixRoutingObjectStore::with_multipart(
            default_store,
            default_multipart,
        ));
        self.new_stores
            .insert(key, (target.store_url.clone(), Arc::clone(&store)));
        Ok(store)
    }

    pub(super) fn commit(self, vended: &VendedObjectStores, stores: &mut StoreMap) {
        for (key, (store_root_url, store)) in self.new_stores {
            vended.register_routing_store(&store_root_url, &store);
            stores.insert(key, store);
        }
    }
}

impl VendedObjectStores {
    pub(super) fn resolve_default_store(
        &self,
        target: &StorageRouteTarget,
    ) -> DataFusionResult<StoreWithMultipart> {
        let store_location = target_store_location(target);
        match &self.registry {
            VendedRegistryTarget::Dynamic(registry) => {
                registry.get_store_with_multipart(&store_location)
            }
            VendedRegistryTarget::Generic(registry) => {
                let store = match registry.get_store(&store_location) {
                    Ok(store) => store,
                    Err(err) => {
                        let canonical = rewrite_url_scheme(
                            &store_location,
                            &canonical_storage_scheme(store_location.scheme()),
                        );
                        if let Some(canonical) = canonical.as_ref()
                            && let Ok(store) = registry.get_store(canonical)
                        {
                            store
                        } else if let Some(object_store_url) =
                            canonical_object_store_url(&store_location)
                            && canonical.as_ref() != Some(&object_store_url)
                        {
                            registry.get_store(&object_store_url)?
                        } else {
                            return Err(err);
                        }
                    }
                };
                Ok((store, None))
            }
        }
    }

    pub(super) fn register_routing_store(
        &self,
        store_root_url: &Url,
        store: &Arc<PrefixRoutingObjectStore>,
    ) {
        match &self.registry {
            VendedRegistryTarget::Dynamic(registry) => {
                registry.register_routing_store(store_root_url, Arc::clone(store));
            }
            VendedRegistryTarget::Generic(registry) => {
                registry.register_store(store_root_url, Arc::clone(store) as Arc<dyn ObjectStore>);
                let canonical = rewrite_url_scheme(
                    store_root_url,
                    &canonical_storage_scheme(store_root_url.scheme()),
                );
                if let Some(canonical) = canonical.as_ref() {
                    registry.register_store(canonical, Arc::clone(store) as Arc<dyn ObjectStore>);
                }
            }
        }
    }
}
