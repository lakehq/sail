// SPDX-License-Identifier: Apache-2.0

use std::fmt;
use std::sync::Arc;

use dashmap::DashMap;
use datafusion::execution::object_store::ObjectStoreRegistry;
use datafusion_common::{Result, plan_datafusion_err};
#[cfg(feature = "hdfs")]
use hdfs_native_object_store::HdfsObjectStoreBuilder;
use log::debug;
use object_store::gcp::{GoogleCloudStorage, GoogleCloudStorageBuilder};
use object_store::http::{HttpBuilder, HttpStore};
use object_store::local::LocalFileSystem;
use object_store::memory::InMemory;
use object_store::multipart::MultipartStore;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreScheme};
use sail_common::runtime::RuntimeHandle;
use sail_common_datafusion::catalog::{
    canonical_storage_key, canonical_storage_scheme, is_onelake_storage_host,
};
use sail_common_datafusion::session::multipart::MultipartStoreProvider;
use tokio::runtime::Handle;
use url::Url;

use crate::azure::get_azure_object_store;
use crate::hugging_face::HuggingFaceObjectStore;
use crate::layers::lazy::LazyObjectStore;
use crate::layers::logging::LoggingObjectStore;
use crate::layers::multipart::RuntimeAwareMultipartStore;
use crate::layers::runtime::RuntimeAwareObjectStore;
use crate::onelake_https::OneLakeHttpsStore;
use crate::s3::get_s3_object_store;
use crate::vended::{PrefixRoutingObjectStore, VendedObjectStores};

/// An object store and its multipart upload interface if it has one.
pub type StoreWithMultipart = (Arc<dyn ObjectStore>, Option<Arc<dyn MultipartStore>>);

#[derive(Debug, Eq, PartialEq, Hash)]
struct ObjectStoreKey {
    scheme: String,
    authority: String,
}

impl ObjectStoreKey {
    fn new(url: &Url) -> Self {
        let (scheme, authority) = canonical_storage_key(url);
        let key = Self { scheme, authority };
        debug!("ObjectStoreKey::new({url}) = {key:?}");
        key
    }

    fn is_local_file(&self) -> bool {
        self.scheme == "file" && self.authority.is_empty()
    }
}

/// How the multipart upload interface of a registered store is resolved.
#[derive(Clone)]
enum StoreMultipart {
    None,
    Fixed(Arc<dyn MultipartStore>),
    Routing(Arc<PrefixRoutingObjectStore>),
}

impl StoreMultipart {
    fn fixed(multipart: Option<Arc<dyn MultipartStore>>) -> Self {
        match multipart {
            Some(multipart) => Self::Fixed(multipart),
            None => Self::None,
        }
    }

    fn is_present(&self) -> bool {
        !matches!(self, Self::None)
    }

    fn resolve(&self, path: &Path) -> Option<Arc<dyn MultipartStore>> {
        match self {
            Self::None => None,
            Self::Fixed(multipart) => Some(Arc::clone(multipart)),
            Self::Routing(routing) => routing.multipart_for_path(path),
        }
    }
}

/// An object store of the registry.
#[derive(Clone)]
struct StoreEntry {
    store: Arc<dyn ObjectStore>,
    /// The multipart upload interface of the same object store, if the object
    /// store has one and the registry created it or it was registered via
    /// [`DynamicObjectStoreRegistry::register_store_with_multipart`] or
    /// [`DynamicObjectStoreRegistry::register_routing_store`].
    multipart: StoreMultipart,
}

impl StoreEntry {
    /// An object store without a multipart upload interface.
    fn new(store: Arc<dyn ObjectStore>) -> Self {
        Self {
            store,
            multipart: StoreMultipart::None,
        }
    }
}

impl fmt::Debug for StoreEntry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StoreEntry")
            .field("store", &self.store)
            .field("multipart", &self.multipart.is_present())
            .finish()
    }
}

/// Ambient object-store fallback used by [`DynamicObjectStoreRegistry::with_fallback`]
/// to inherit pre-registered custom or ambient stores from a parent session without
/// mutating the parent registry or leaking vended credential routes.
#[derive(Clone)]
pub struct AmbientObjectStoreFallback {
    registry: Arc<dyn ObjectStoreRegistry>,
    multipart: Option<Arc<MultipartStoreProvider>>,
    vended: Option<Arc<VendedObjectStores>>,
}

impl AmbientObjectStoreFallback {
    /// Creates an ambient fallback backed by `registry`.
    ///
    /// Pass the parent session's `vended` whenever `registry` is a
    /// [`DynamicObjectStoreRegistry`] so fallback lookups stay read-only, unwrap
    /// vended routes, and avoid double-wrapping stores already bound to `primary`.
    pub fn new(
        registry: Arc<dyn ObjectStoreRegistry>,
        multipart: Option<Arc<MultipartStoreProvider>>,
        vended: Option<Arc<VendedObjectStores>>,
    ) -> Self {
        Self {
            registry,
            multipart,
            vended,
        }
    }
}

impl fmt::Debug for AmbientObjectStoreFallback {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AmbientObjectStoreFallback")
            .field("registry", &"<ObjectStoreRegistry>")
            .field("multipart", &self.multipart.is_some())
            .field("vended", &self.vended.is_some())
            .finish()
    }
}

fn local_file_entry() -> StoreEntry {
    // LocalFileSystem uses blocking file descriptors rather than async network sockets,
    // so it skips RuntimeAwareObjectStore and preserves GetResultPayload::File directly.
    StoreEntry::new(Arc::new(LoggingObjectStore::new(Arc::new(
        LocalFileSystem::new(),
    ))))
}

fn wrap_entry(
    is_local_file: bool,
    store: Arc<dyn ObjectStore>,
    multipart: Option<Arc<dyn MultipartStore>>,
    primary: &Handle,
) -> StoreEntry {
    if is_local_file {
        StoreEntry {
            store,
            multipart: StoreMultipart::fixed(multipart),
        }
    } else {
        StoreEntry {
            store: Arc::new(RuntimeAwareObjectStore::new(store, primary.clone())),
            multipart: StoreMultipart::fixed(multipart.map(|multipart| {
                Arc::new(RuntimeAwareMultipartStore::new(multipart, primary.clone()))
                    as Arc<dyn MultipartStore>
            })),
        }
    }
}

fn create_default_entry(
    url: &Url,
    is_local_file: bool,
    primary: &Handle,
) -> object_store::Result<StoreEntry> {
    if is_local_file {
        return Ok(local_file_entry());
    }
    let mut multipart = None;
    let store = RuntimeAwareObjectStore::try_new(
        || {
            let (store, store_multipart) = get_dynamic_object_store(url)?;
            multipart = store_multipart;
            Ok(store)
        },
        primary.clone(),
    )?;
    Ok(StoreEntry {
        store: Arc::new(store),
        multipart: StoreMultipart::fixed(multipart.map(|multipart| {
            Arc::new(RuntimeAwareMultipartStore::new(multipart, primary.clone()))
                as Arc<dyn MultipartStore>
        })),
    })
}

fn lookup_generic_fallback(
    registry: &dyn ObjectStoreRegistry,
    url: &Url,
) -> Option<(Url, Arc<dyn ObjectStore>)> {
    let try_url = |candidate: &Url| -> Option<(Url, Arc<dyn ObjectStore>)> {
        let store = registry.get_store(candidate).ok()?;
        Some((candidate.clone(), store))
    };

    if let Some(found) = try_url(url) {
        return Some(found);
    }
    let canonical = rewrite_url_scheme(url, &canonical_storage_scheme(url.scheme()));
    if let Some(canonical) = canonical.as_ref()
        && let Some(found) = try_url(canonical)
    {
        return Some(found);
    }
    if let Some(object_store_url) = canonical_object_store_url(url)
        && canonical.as_ref() != Some(&object_store_url)
    {
        return try_url(&object_store_url);
    }
    None
}

#[derive(Debug)]
pub struct DynamicObjectStoreRegistry {
    stores: DashMap<ObjectStoreKey, StoreEntry>,
    runtime: RuntimeHandle,
    fallback: Option<AmbientObjectStoreFallback>,
}

impl DynamicObjectStoreRegistry {
    pub fn new(runtime: RuntimeHandle) -> Self {
        let stores: DashMap<ObjectStoreKey, StoreEntry> = DashMap::new();
        stores.insert(
            ObjectStoreKey {
                scheme: "file".to_string(),
                authority: String::new(),
            },
            local_file_entry(),
        );
        Self {
            stores,
            runtime,
            fallback: None,
        }
    }

    /// Creates a dynamic object store registry that falls back to `fallback` on cache
    /// misses before constructing default dynamic stores.
    ///
    /// Unlike [`Self::new`], this intentionally does not pre-insert `file://` so a custom
    /// `file://` store registered on the fallback registry is preserved.
    pub fn with_fallback(runtime: RuntimeHandle, fallback: AmbientObjectStoreFallback) -> Self {
        Self {
            stores: DashMap::new(),
            runtime,
            fallback: Some(fallback),
        }
    }

    /// Returns the multipart upload interface of the object store for the URL,
    /// or [`None`] if the object store has no such interface.
    ///
    /// The interface is available for the object stores that the registry
    /// creates for Amazon S3 and the object stores with the same protocol,
    /// Google Cloud Storage, Azure Blob Storage, and the in-memory object store,
    /// as well as object stores registered via [`Self::register_store_with_multipart`]
    /// or [`Self::register_routing_store`].
    /// It is not available for an object store registered via
    /// [`ObjectStoreRegistry::register_store`].
    pub fn multipart_store(&self, url: &Url) -> Result<Option<Arc<dyn MultipartStore>>> {
        self.multipart_store_for_path(url, &Path::default())
    }

    /// Returns the multipart upload interface of the object store for the URL
    /// and object path, or [`None`] if no multipart upload interface applies to
    /// that path.
    pub fn multipart_store_for_path(
        &self,
        url: &Url,
        path: &Path,
    ) -> Result<Option<Arc<dyn MultipartStore>>> {
        // `self.entry(url)` clones the entry and drops the DashMap shard guard
        // before calling into `PrefixRoutingObjectStore::multipart_for_path`,
        // preventing any `DashMap <-> routes` lock inversion.
        let entry = self.entry(url)?;
        Ok(entry.multipart.resolve(path))
    }

    /// Returns the object store for `url` together with its multipart upload
    /// interface, if available.
    pub fn get_store_with_multipart(&self, url: &Url) -> Result<StoreWithMultipart> {
        let entry = self.entry(url)?;
        let multipart = entry.multipart.resolve(&Path::default());
        Ok((entry.store, multipart))
    }

    fn entry(&self, url: &Url) -> Result<StoreEntry> {
        let key = ObjectStoreKey::new(url);
        if let Some(entry) = self.stores.get(&key).map(|entry| entry.value().clone()) {
            return Ok(entry);
        }
        let is_local_file = key.is_local_file();

        // Use entry API for atomic get-or-insert, dropping the shard guard before returning.
        let entry = {
            self.stores
                .entry(key)
                .or_try_insert_with(|| -> object_store::Result<StoreEntry> {
                    let primary = self.runtime.primary();
                    if let Some(entry) = self.resolve_fallback(url, is_local_file, primary) {
                        return Ok(entry);
                    }
                    create_default_entry(url, is_local_file, primary)
                })?
                .clone()
        };

        Ok(entry)
    }

    fn ambient_store_if_registered(&self, url: &Url, primary: &Handle) -> Option<StoreEntry> {
        let key = ObjectStoreKey::new(url);
        let entry = self.stores.get(&key).map(|entry| entry.value().clone());
        match entry {
            Some(entry) => Some(match entry.multipart {
                StoreMultipart::Routing(routing) => {
                    let (store, multipart) = routing.default_store_with_multipart();
                    StoreEntry {
                        store,
                        multipart: StoreMultipart::fixed(multipart),
                    }
                }
                StoreMultipart::Fixed(_) | StoreMultipart::None => entry,
            }),
            None => self.resolve_fallback(url, key.is_local_file(), primary),
        }
    }

    fn resolve_fallback(
        &self,
        url: &Url,
        is_local_file: bool,
        primary: &Handle,
    ) -> Option<StoreEntry> {
        let fallback = self.fallback.as_ref()?;
        if std::ptr::addr_eq(std::ptr::from_ref(self), Arc::as_ptr(&fallback.registry)) {
            return None;
        }
        if let Some(parent) = fallback
            .vended
            .as_ref()
            .and_then(|vended| vended.dynamic_registry())
            .filter(|parent| {
                std::ptr::addr_eq(Arc::as_ptr(*parent), Arc::as_ptr(&fallback.registry))
            })
        {
            return parent.ambient_store_if_registered(url, primary);
        }
        let (matched_url, store) = lookup_generic_fallback(fallback.registry.as_ref(), url)?;
        let (store, multipart) = if let Some(default) =
            fallback.vended.as_ref().and_then(|vended| {
                vended.unwrap_routing_store(fallback.registry.as_ref(), &matched_url, &store)
            }) {
            default
        } else {
            let multipart = fallback
                .multipart
                .as_ref()
                .and_then(|provider| provider.multipart_store(&matched_url).ok().flatten());
            (store, multipart)
        };
        Some(wrap_entry(is_local_file, store, multipart, primary))
    }

    /// Registers an object store together with an optional multipart upload interface.
    pub fn register_store_with_multipart(
        &self,
        url: &Url,
        store: Arc<dyn ObjectStore>,
        multipart: Option<Arc<dyn MultipartStore>>,
    ) -> Option<Arc<dyn ObjectStore>> {
        let key = ObjectStoreKey::new(url);
        let entry = wrap_entry(
            key.is_local_file(),
            store,
            multipart,
            self.runtime.primary(),
        );
        self.stores.insert(key, entry).map(|x| x.store)
    }

    /// Registers a prefix-routing object store so both object operations and
    /// per-path multipart upload resolution dispatch through it.
    ///
    /// Intentionally skips [`RuntimeAwareObjectStore`] because its default store
    /// and every vended route store are already wrapped on `primary`.
    pub(crate) fn register_routing_store(
        &self,
        url: &Url,
        store: Arc<PrefixRoutingObjectStore>,
    ) -> Option<Arc<dyn ObjectStore>> {
        let key = ObjectStoreKey::new(url);
        let entry = StoreEntry {
            store: Arc::clone(&store) as Arc<dyn ObjectStore>,
            multipart: StoreMultipart::Routing(store),
        };
        self.stores.insert(key, entry).map(|x| x.store)
    }
}

impl ObjectStoreRegistry for DynamicObjectStoreRegistry {
    fn register_store(
        &self,
        url: &Url,
        store: Arc<dyn ObjectStore>,
    ) -> Option<Arc<dyn ObjectStore>> {
        self.register_store_with_multipart(url, store, None)
    }

    fn get_store(&self, url: &Url) -> Result<Arc<dyn ObjectStore>> {
        Ok(self.entry(url)?.store)
    }
}

pub(crate) fn rewrite_url_scheme(url: &Url, target_scheme: &str) -> Option<Url> {
    if url.scheme() == target_scheme {
        return None;
    }
    let rest = url.as_str().strip_prefix(url.scheme())?;
    Url::parse(&format!("{target_scheme}{rest}")).ok()
}

/// Rewrites storage URL scheme aliases into a scheme understood by `object_store`
/// builders (`s3a`/`s3n` -> `s3`, `gcs` -> `gs`, `abfss` -> `abfs`,
/// `wasb`/`wasbs` -> `abfs`). Returns `None` when the URL scheme already matches.
pub(crate) fn canonical_object_store_url(url: &Url) -> Option<Url> {
    let canonical = canonical_storage_scheme(url.scheme());
    let target = match canonical.as_ref() {
        "wasb" => "abfs",
        other => other,
    };
    rewrite_url_scheme(url, target)
}

fn without_multipart(store: impl ObjectStore) -> StoreWithMultipart {
    (Arc::new(store), None)
}

pub(crate) fn with_multipart(store: impl ObjectStore + MultipartStore) -> StoreWithMultipart {
    let store = Arc::new(store);
    (store.clone(), Some(store))
}

fn lazy_s3_store(url: Url) -> StoreWithMultipart {
    let store = LazyObjectStore::new(move || {
        let url = url.clone();
        async move { get_s3_object_store(&url).await }
    });
    with_multipart(store)
}

fn lazy_azure_store(url: Url) -> StoreWithMultipart {
    let store = LazyObjectStore::new(move || {
        let url = url.clone();
        async move { get_azure_object_store(&url) }
    });
    with_multipart(store)
}

fn lazy_gcs_store(url: Url) -> StoreWithMultipart {
    let store = LazyObjectStore::new(move || {
        let url = url.clone();
        async move { get_gcs_object_store(&url).await }
    });
    with_multipart(store)
}

pub(crate) fn is_path_style_https_cloud_host(host: &str) -> bool {
    let host = host.to_ascii_lowercase();
    host.ends_with("dfs.core.windows.net")
        || host.ends_with("blob.core.windows.net")
        || is_onelake_storage_host(&host)
        || host.ends_with("r2.cloudflarestorage.com")
        || (host.ends_with("amazonaws.com")
            && matches!(
                host.split('.').collect::<Vec<_>>().as_slice(),
                ["s3", "amazonaws", "com"] | ["s3", _, "amazonaws", "com"]
            ))
        || (host.ends_with("aliyuncs.com")
            && matches!(
                host.split('.').collect::<Vec<_>>().as_slice(),
                ["s3", region, "aliyuncs", "com"] if region.starts_with("oss-")
            ))
}

/// Strips query, fragment, and object-key path segments before calling
/// [`ObjectStoreScheme::parse`], keeping only `scheme://authority` (or
/// `scheme://authority/<bucket-or-container>` for HTTPS path-style cloud URLs).
/// This prevents `ObjectStoreScheme::parse` from rejecting valid Iceberg or
/// storage paths containing raw `%` or `//`.
pub fn store_base_url(url: &Url) -> Url {
    let mut base = url.clone();
    base.set_query(None);
    base.set_fragment(None);
    let keep_first_segment = matches!(url.scheme(), "http" | "https")
        && url.host_str().is_some_and(is_path_style_https_cloud_host);
    if keep_first_segment
        && let Some(bucket) = url
            .path_segments()
            .into_iter()
            .flatten()
            .next()
            .filter(|s| !s.is_empty())
    {
        base.set_path(&format!("/{bucket}"));
    } else {
        base.set_path("");
    }
    base
}

fn get_dynamic_object_store(url: &Url) -> object_store::Result<StoreWithMultipart> {
    let key = ObjectStoreKey::new(url);
    let (store, multipart) = match key.scheme.as_str() {
        #[cfg(feature = "hdfs")]
        "hdfs" => without_multipart(
            HdfsObjectStoreBuilder::new()
                .with_url(url.as_str())
                .build()?,
        ),
        "hf" => {
            if key.authority != "datasets" {
                return Err(object_store::Error::Generic {
                    store: "Hugging Face",
                    source: Box::new(plan_datafusion_err!(
                        "unsupported repository type: {}",
                        key.authority
                    )),
                });
            }
            without_multipart(HuggingFaceObjectStore::try_new()?)
        }
        "oss" => lazy_s3_store(url.clone()),
        _ if is_aliyun_oss_url(url) => lazy_s3_store(url.clone()),
        _ if url.scheme() == "https" && crate::azure::is_onelake_url(url) => {
            with_multipart(OneLakeHttpsStore::new(url, get_azure_object_store))
        }
        _ => {
            let normalized = canonical_object_store_url(url).unwrap_or_else(|| url.clone());
            let base_url = store_base_url(&normalized);
            let (scheme, _path) = ObjectStoreScheme::parse(&base_url)?;
            match scheme {
                ObjectStoreScheme::Local => without_multipart(LocalFileSystem::new()),
                ObjectStoreScheme::Memory => with_multipart(InMemory::new()),
                ObjectStoreScheme::AmazonS3 => lazy_s3_store(base_url),
                ObjectStoreScheme::MicrosoftAzure => lazy_azure_store(base_url),
                ObjectStoreScheme::GoogleCloudStorage => lazy_gcs_store(base_url),
                ObjectStoreScheme::Http => {
                    let base = base_url[..url::Position::BeforePath].to_string();
                    let store = LazyObjectStore::new(move || {
                        let base = base.clone();
                        async move { get_http_object_store(base).await }
                    });
                    without_multipart(store)
                }
                other => {
                    return Err(object_store::Error::Generic {
                        store: "unknown",
                        source: Box::new(plan_datafusion_err!(
                            "unsupported object store URL: {url} for {other:?}"
                        )),
                    });
                }
            }
        }
    };
    Ok((Arc::new(LoggingObjectStore::new(store)), multipart))
}

fn is_aliyun_oss_url(url: &Url) -> bool {
    if !matches!(url.scheme(), "http" | "https") {
        return false;
    }
    let Some(host) = url.host_str() else {
        return false;
    };
    let labels = host.split('.').collect::<Vec<_>>();
    matches!(
        labels.as_slice(),
        [_, "s3", region, "aliyuncs", "com"] | ["s3", region, "aliyuncs", "com"]
            if region.starts_with("oss-")
    )
}

pub async fn get_gcs_object_store(url: &Url) -> object_store::Result<GoogleCloudStorage> {
    GoogleCloudStorageBuilder::from_env()
        .with_url(url.to_string())
        .build()
}

pub async fn get_http_object_store(url: String) -> object_store::Result<HttpStore> {
    let options: Vec<(String, String)> = std::env::vars().collect();
    let builder = options.into_iter().fold(
        HttpBuilder::new().with_url(url),
        |builder, (key, value)| match key.parse() {
            Ok(k) => builder.with_config(k, value),
            Err(_) => builder,
        },
    );
    builder.build()
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::sync::Arc;

    use datafusion::execution::object_store::{DefaultObjectStoreRegistry, ObjectStoreRegistry};
    use object_store::memory::InMemory;
    use object_store::multipart::MultipartStore;
    use object_store::path::Path;
    use object_store::{GetResultPayload, ObjectStore, ObjectStoreExt};
    use sail_common::runtime::RuntimeHandle;
    use sail_common_datafusion::catalog::{
        StorageAccess, StorageCredential, TableStorageCredentials,
    };
    use url::Url;

    use super::{
        AmbientObjectStoreFallback, DynamicObjectStoreRegistry, ObjectStoreKey, is_aliyun_oss_url,
        store_base_url,
    };
    use crate::vended::{
        ScopedRouteInstall, StorageCredentialFetch, StorageRouteTarget, TableOwnerKey,
        VendedObjectStores, VendedRegistryTarget, VendedStoreFactory,
    };

    fn test_registry() -> DynamicObjectStoreRegistry {
        DynamicObjectStoreRegistry::new(RuntimeHandle::current())
    }

    async fn get_bytes(store: &dyn ObjectStore, path: &str) -> Vec<u8> {
        store
            .get(&Path::from(path))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap()
            .to_vec()
    }

    #[tokio::test]
    async fn registry_handles_scheme_aliases_and_special_path_characters() {
        let registry = test_registry();
        for (raw, expect_multipart) in [
            ("s3://bucket/dir//100%25/raw%ZZ", true),
            ("s3a://bucket/dir//file%ZZ", true),
            ("s3n://bucket/dir//file%ZZ", true),
            ("gcs://bucket/dir//file%ZZ", true),
            ("gs://bucket/dir//file%ZZ", true),
            (
                "wasb://container@account.blob.core.windows.net/dir//file%ZZ",
                true,
            ),
            (
                "wasbs://container@account.blob.core.windows.net/dir//file%ZZ",
                true,
            ),
            (
                "abfss://container@account.dfs.core.windows.net/dir//file%ZZ",
                true,
            ),
            (
                "https://s3.us-east-1.amazonaws.com/bucket/dir//file%ZZ",
                true,
            ),
            (
                "https://account.r2.cloudflarestorage.com/bucket/dir//file%ZZ",
                true,
            ),
            (
                "https://account.blob.core.windows.net/container/dir//file%ZZ",
                true,
            ),
            ("memory:///dir//file%ZZ", true),
            ("file:///tmp/dir//100%ZZ", false),
            ("https://example.com/dir//file%ZZ", false),
        ] {
            let url = Url::parse(raw).unwrap();
            assert_eq!(
                registry.multipart_store(&url).unwrap().is_some(),
                expect_multipart,
                "{raw}"
            );
            assert!(registry.get_store(&url).is_ok(), "{raw}");
        }
    }

    #[tokio::test]
    async fn registry_has_multipart_interface_of_created_stores() {
        let registry = test_registry();
        let multipart = |url: &str| {
            registry
                .multipart_store(&Url::parse(url).unwrap())
                .unwrap()
                .is_some()
        };

        assert!(multipart("memory:///table"));
        assert!(multipart("s3://bucket/table"));
        assert!(multipart("gs://bucket/table"));
        assert!(multipart("az://container/table"));
        assert!(multipart("oss://bucket/table"));
        assert!(!multipart("file:///table"));
        assert!(!multipart("https://example.com/table"));

        // An object store that was registered has no multipart upload interface,
        // also when the registry would create one with such an interface.
        let url = Url::parse("memory://registered/table").unwrap();
        registry.register_store(&url, Arc::new(InMemory::new()));
        assert!(registry.multipart_store(&url).unwrap().is_none());
    }

    #[tokio::test]
    async fn multipart_interface_writes_to_the_object_store_of_the_registry() {
        let registry = test_registry();
        let url = Url::parse("memory:///").unwrap();
        let store = registry.get_store(&url).unwrap();
        let multipart = registry.multipart_store(&url).unwrap().unwrap();
        let path = Path::from("table/file");

        let id = multipart.create_multipart(&path).await.unwrap();
        let mut parts = vec![];
        for (i, data) in ["ab", "cd"].into_iter().enumerate() {
            let part = multipart.put_part(&path, &id, i, data.into()).await;
            parts.push(part.unwrap());
        }
        // The object does not exist before the upload is completed.
        assert!(store.head(&path).await.is_err());
        multipart
            .complete_multipart(&path, &id, parts)
            .await
            .unwrap();
        assert_eq!(get_bytes(store.as_ref(), "table/file").await, b"abcd");

        let id = multipart.create_multipart(&path).await.unwrap();
        multipart.abort_multipart(&path, &id).await.unwrap();
        // An upload that was aborted cannot be completed.
        assert!(
            multipart
                .complete_multipart(&path, &id, vec![])
                .await
                .is_err()
        );
    }

    #[test]
    fn onelake_keys_match_route_targets_and_distinguish_abfss_workspaces() {
        let ws1 =
            Url::parse("abfss://ws-1@onelake.dfs.fabric.microsoft.com/lh.Lakehouse/Tables/dbo/t")
                .unwrap();
        let ws2 =
            Url::parse("abfss://ws-2@onelake.dfs.fabric.microsoft.com/lh.Lakehouse/Tables/dbo/t")
                .unwrap();
        assert_ne!(ObjectStoreKey::new(&ws1), ObjectStoreKey::new(&ws2));

        // Path-style HTTPS URLs must share the host-scoped ObjectStoreKey with
        // StorageRouteTarget::store_root_url so VendedObjectStores and DataFusion
        // ObjectStoreUrl lookups hit the same registry entry.
        for full in [
            "https://s3.us-east-1.amazonaws.com/my-bucket/table",
            "https://account.blob.core.windows.net/my-container/table",
            "https://onelake.dfs.fabric.microsoft.com/ws-1/lh.Lakehouse/Tables/dbo/t",
            "https://ws1.z28.onelake.fabric.microsoft.com/ws-1/lh.Lakehouse/Tables/dbo/t",
        ] {
            let full_url = Url::parse(full).unwrap();
            let root_url = StorageRouteTarget::store_root_url(&full_url).unwrap();
            assert_eq!(
                ObjectStoreKey::new(&full_url),
                ObjectStoreKey::new(&root_url)
            );
        }

        let wspl = Url::parse(
            "https://ws1.z28.onelake.fabric.microsoft.com/ws-1/lh.Lakehouse/Tables/dbo/t",
        )
        .unwrap();
        assert_eq!(
            store_base_url(&wspl).as_str(),
            "https://ws1.z28.onelake.fabric.microsoft.com/ws-1"
        );

        // Non-storage Fabric URLs must not be treated as path-style OneLake storage endpoints.
        for non_storage in [
            "https://fabric.microsoft.com/docs/page",
            "https://api.fabric.microsoft.com/v1/workspaces",
            "https://onelake.table.fabric.microsoft.com/iceberg/v1/config",
        ] {
            let url = Url::parse(non_storage).unwrap();
            assert_eq!(store_base_url(&url).path(), "/");
            assert!(!crate::azure::is_onelake_url(&url));
        }
    }

    #[tokio::test]
    async fn vended_path_style_https_full_url_hits_routing_store() {
        let registry = Arc::new(test_registry());
        let vended_store = Arc::new(InMemory::new());
        let vended_obj: Arc<dyn ObjectStore> = Arc::clone(&vended_store) as Arc<dyn ObjectStore>;
        let vended = VendedObjectStores::with_factory(
            VendedRegistryTarget::Dynamic(Arc::clone(&registry)),
            Arc::new(move |_| Ok(Arc::clone(&vended_obj))),
        );

        let full_url = Url::parse("https://s3.us-east-1.amazonaws.com/my-bucket/table").unwrap();
        let target = StorageRouteTarget::from_url(&full_url).unwrap();
        let install = test_s3_install(full_url.as_str());
        let owner = TableOwnerKey::new("cat", vec!["db".to_string()], "tbl", false);
        vended.install_all(&owner, vec![install]).unwrap();

        let by_root = registry.get_store(&target.store_url).unwrap();
        let by_full = registry.get_store(&full_url).unwrap();
        assert!(Arc::ptr_eq(&by_root, &by_full));
    }

    #[test]
    fn aliyun_oss_url_detection_matches_s3_compatible_endpoints() {
        assert!(is_aliyun_oss_url(
            &Url::parse("https://bucket.s3.oss-cn-hangzhou.aliyuncs.com/path").unwrap()
        ));
        assert!(is_aliyun_oss_url(
            &Url::parse("https://s3.oss-cn-hangzhou.aliyuncs.com/bucket/path").unwrap()
        ));
        assert!(!is_aliyun_oss_url(
            &Url::parse("https://bucket.oss-cn-hangzhou.aliyuncs.com/path").unwrap()
        ));
    }

    fn test_install(prefix_url: &str, credential: StorageCredential) -> ScopedRouteInstall {
        let target = StorageRouteTarget::from_url(&Url::parse(prefix_url).unwrap()).unwrap();
        let initial = TableStorageCredentials {
            credential,
            expires_at_ms: None,
            access: StorageAccess::Read,
        };
        let fetch: StorageCredentialFetch =
            Arc::new(|_| Box::pin(async { Err("unused".to_string()) }));
        ScopedRouteInstall::new(target, initial, fetch)
    }

    fn test_s3_install(prefix_url: &str) -> ScopedRouteInstall {
        test_install(
            prefix_url,
            StorageCredential::S3 {
                access_key_id: "key".to_string(),
                secret_access_key: "secret".to_string(),
                session_token: None,
                endpoint: None,
            },
        )
    }

    #[tokio::test]
    async fn fallback_dynamic_parent_inherits_ambient_without_vended_leak_or_mutation() {
        let runtime = RuntimeHandle::current();
        let parent = Arc::new(DynamicObjectStoreRegistry::new(runtime.clone()));

        let ambient_s3 = Arc::new(InMemory::new());
        ambient_s3
            .put(&Path::from("ambient/ok"), "ambient-s3".into())
            .await
            .unwrap();
        let s3_url = Url::parse("s3://bucket/").unwrap();
        parent.register_store_with_multipart(
            &s3_url,
            Arc::clone(&ambient_s3) as Arc<dyn ObjectStore>,
            Some(Arc::clone(&ambient_s3) as Arc<dyn MultipartStore>),
        );

        let custom_file = Arc::new(InMemory::new());
        custom_file
            .put(&Path::from("local/file"), "custom-file".into())
            .await
            .unwrap();
        parent.register_store(
            &Url::parse("file:///").unwrap(),
            Arc::clone(&custom_file) as Arc<dyn ObjectStore>,
        );

        let vended_store = Arc::new(InMemory::new());
        vended_store
            .put(&Path::from("vended/secret"), "secret".into())
            .await
            .unwrap();
        let factory: VendedStoreFactory = {
            let vended_store = Arc::clone(&vended_store);
            Arc::new(move |_| Ok(Arc::clone(&vended_store) as Arc<dyn ObjectStore>))
        };
        let parent_vended = Arc::new(VendedObjectStores::with_factory(
            VendedRegistryTarget::Dynamic(Arc::clone(&parent)),
            factory,
        ));
        let owner = TableOwnerKey::new("catalog", ["db"], "tbl", false);
        parent_vended
            .install_all(&owner, vec![test_s3_install("s3://bucket/vended/")])
            .unwrap();

        // Parent sees the vended route.
        let parent_s3 = parent.get_store(&s3_url).unwrap();
        assert_eq!(
            get_bytes(parent_s3.as_ref(), "vended/secret").await,
            b"secret"
        );

        let child = DynamicObjectStoreRegistry::with_fallback(
            runtime,
            AmbientObjectStoreFallback::new(
                Arc::clone(&parent) as Arc<dyn ObjectStoreRegistry>,
                None,
                Some(Arc::clone(&parent_vended)),
            ),
        );

        // Child inherits the ambient S3 store and its multipart interface, without leaking
        // the parent's vended prefix route.
        let child_s3 = child.get_store(&s3_url).unwrap();
        assert_eq!(
            get_bytes(child_s3.as_ref(), "ambient/ok").await,
            b"ambient-s3"
        );
        assert!(child_s3.get(&Path::from("vended/secret")).await.is_err());
        assert!(child.multipart_store(&s3_url).unwrap().is_some());

        // Child preserves parent's custom `file://` store.
        let child_file = child
            .get_store(&Url::parse("file:///local/file").unwrap())
            .unwrap();
        assert_eq!(
            get_bytes(child_file.as_ref(), "local/file").await,
            b"custom-file"
        );

        // Cache misses on child do not mutate the parent registry.
        let child_only = Url::parse("https://child-only.example.com/data").unwrap();
        assert!(child.get_store(&child_only).is_ok());
        assert!(
            !parent
                .stores
                .contains_key(&ObjectStoreKey::new(&child_only))
        );
    }

    #[tokio::test]
    async fn fallback_generic_parent_unwraps_vended_and_preserves_local_file_payload() {
        let runtime = RuntimeHandle::current();
        let parent = Arc::new(DefaultObjectStoreRegistry::new());

        let ambient_s3 = Arc::new(InMemory::new());
        ambient_s3
            .put(&Path::from("ambient/ok"), "ambient-generic".into())
            .await
            .unwrap();
        parent.register_store(
            &Url::parse("s3://gen-bucket/").unwrap(),
            Arc::clone(&ambient_s3) as Arc<dyn ObjectStore>,
        );

        let ambient_azure = Arc::new(InMemory::new());
        ambient_azure
            .put(&Path::from("ambient/ok"), "ambient-azure".into())
            .await
            .unwrap();
        parent.register_store(
            &Url::parse("abfs://container@acct/").unwrap(),
            Arc::clone(&ambient_azure) as Arc<dyn ObjectStore>,
        );

        let vended_store = Arc::new(InMemory::new());
        vended_store
            .put(&Path::from("vended/secret"), "secret".into())
            .await
            .unwrap();
        let factory: VendedStoreFactory = {
            let vended_store = Arc::clone(&vended_store);
            Arc::new(move |_| Ok(Arc::clone(&vended_store) as Arc<dyn ObjectStore>))
        };
        let parent_vended = Arc::new(VendedObjectStores::with_factory(
            VendedRegistryTarget::Generic(Arc::clone(&parent) as Arc<dyn ObjectStoreRegistry>),
            factory,
        ));
        let owner = TableOwnerKey::new("catalog", ["db"], "tbl", false);
        parent_vended
            .install_all(&owner, vec![test_s3_install("s3://gen-bucket/vended/")])
            .unwrap();
        let azure_owner = TableOwnerKey::new("catalog", ["db"], "azure_tbl", false);
        parent_vended
            .install_all(
                &azure_owner,
                vec![test_install(
                    "abfss://container@acct/vended/",
                    StorageCredential::AzureSas {
                        token: "sas".to_string(),
                    },
                )],
            )
            .unwrap();

        let child = DynamicObjectStoreRegistry::with_fallback(
            runtime,
            AmbientObjectStoreFallback::new(
                Arc::clone(&parent) as Arc<dyn ObjectStoreRegistry>,
                None,
                Some(parent_vended),
            ),
        );

        // Generic parent routing store is unwrapped via `unwrap_routing_store` even through
        // scheme aliases (`s3a://`, `wasbs://` -> `abfs://`), without leaking vended routes
        // or wrapping `PrefixRoutingObjectStore`.
        let child_s3 = child
            .get_store(&Url::parse("s3a://gen-bucket/ambient/ok").unwrap())
            .unwrap();
        assert_eq!(
            get_bytes(child_s3.as_ref(), "ambient/ok").await,
            b"ambient-generic"
        );
        assert!(child_s3.get(&Path::from("vended/secret")).await.is_err());

        let child_wasbs = child
            .get_store(&Url::parse("wasbs://container@acct/vended/secret").unwrap())
            .unwrap();
        assert_eq!(
            get_bytes(child_wasbs.as_ref(), "ambient/ok").await,
            b"ambient-azure"
        );
        assert!(child_wasbs.get(&Path::from("vended/secret")).await.is_err());
        assert!(!child_wasbs.to_string().contains("PrefixRoutingObjectStore"));

        // Default `file://` stays unwrapped so `GetResultPayload::File` is preserved.
        let cargo_toml = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("Cargo.toml");
        let file_url = Url::from_file_path(&cargo_toml).unwrap();
        let file_path = Path::from_url_path(file_url.path()).unwrap();
        let file_store = child.get_store(&file_url).unwrap();
        let result = file_store.get(&file_path).await.unwrap();
        assert!(matches!(result.payload, GetResultPayload::File(_, _)));
    }
}
