// SPDX-License-Identifier: Apache-2.0

use std::fmt;
use std::sync::Arc;

use dashmap::DashMap;
use datafusion::execution::object_store::ObjectStoreRegistry;
use datafusion_common::{Result, plan_datafusion_err};
#[cfg(feature = "hdfs")]
use hdfs_native_object_store::HdfsObjectStoreBuilder;
use log::debug;
use object_store::azure::{MicrosoftAzure, MicrosoftAzureBuilder};
use object_store::gcp::{GoogleCloudStorage, GoogleCloudStorageBuilder};
use object_store::http::{HttpBuilder, HttpStore};
use object_store::local::LocalFileSystem;
use object_store::memory::InMemory;
use object_store::multipart::MultipartStore;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreScheme};
use sail_common::runtime::RuntimeHandle;
use sail_common_datafusion::catalog::{canonical_storage_key, canonical_storage_scheme};
use url::Url;

use crate::hugging_face::HuggingFaceObjectStore;
use crate::layers::lazy::LazyObjectStore;
use crate::layers::logging::LoggingObjectStore;
use crate::layers::multipart::RuntimeAwareMultipartStore;
use crate::layers::runtime::RuntimeAwareObjectStore;
use crate::s3::get_s3_object_store;
use crate::vended::PrefixRoutingObjectStore;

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

#[derive(Debug)]
pub struct DynamicObjectStoreRegistry {
    stores: DashMap<ObjectStoreKey, StoreEntry>,
    runtime: RuntimeHandle,
}

impl DynamicObjectStoreRegistry {
    pub fn new(runtime: RuntimeHandle) -> Self {
        let stores: DashMap<ObjectStoreKey, StoreEntry> = DashMap::new();
        // LocalFileSystem uses blocking file descriptors rather than async network sockets,
        // so it skips RuntimeAwareObjectStore and preserves GetResultPayload::File directly.
        stores.insert(
            ObjectStoreKey {
                scheme: "file".to_string(),
                authority: String::new(),
            },
            StoreEntry::new(Arc::new(LoggingObjectStore::new(Arc::new(
                LocalFileSystem::new(),
            )))),
        );
        Self { stores, runtime }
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

        // Use entry API for atomic get-or-insert, dropping the shard guard before returning.
        let entry = {
            self.stores
                .entry(key)
                .or_try_insert_with(|| -> object_store::Result<StoreEntry> {
                    let primary = self.runtime.primary();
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
                        multipart: match multipart {
                            Some(x) => StoreMultipart::Fixed(Arc::new(
                                RuntimeAwareMultipartStore::new(x, primary.clone()),
                            )),
                            None => StoreMultipart::None,
                        },
                    })
                })?
                .clone()
        };

        Ok(entry)
    }

    /// Registers an object store together with an optional multipart upload interface.
    pub fn register_store_with_multipart(
        &self,
        url: &Url,
        store: Arc<dyn ObjectStore>,
        multipart: Option<Arc<dyn MultipartStore>>,
    ) -> Option<Arc<dyn ObjectStore>> {
        let key = ObjectStoreKey::new(url);
        let entry = if key.is_local_file() {
            StoreEntry {
                store,
                multipart: match multipart {
                    Some(multipart) => StoreMultipart::Fixed(multipart),
                    None => StoreMultipart::None,
                },
            }
        } else {
            let primary = self.runtime.primary();
            StoreEntry {
                store: Arc::new(RuntimeAwareObjectStore::new(store, primary.clone())),
                multipart: match multipart {
                    Some(multipart) => StoreMultipart::Fixed(Arc::new(
                        RuntimeAwareMultipartStore::new(multipart, primary.clone()),
                    )),
                    None => StoreMultipart::None,
                },
            }
        };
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
        async move { get_azure_object_store(&url).await }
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
    host.ends_with("dfs.core.windows.net")
        || host.ends_with("blob.core.windows.net")
        || host.ends_with("dfs.fabric.microsoft.com")
        || host.ends_with("blob.fabric.microsoft.com")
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
fn store_base_url(url: &Url) -> Url {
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

// The following implementations are basic for now just to get preliminary functionality.
pub async fn get_azure_object_store(url: &Url) -> object_store::Result<MicrosoftAzure> {
    MicrosoftAzureBuilder::from_env()
        .with_url(url.to_string())
        .build()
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

    use datafusion::execution::object_store::ObjectStoreRegistry;
    use object_store::ObjectStoreExt;
    use object_store::memory::InMemory;
    use object_store::path::Path;
    use sail_common::runtime::RuntimeHandle;
    use url::Url;

    use super::{DynamicObjectStoreRegistry, is_aliyun_oss_url};

    fn test_registry() -> DynamicObjectStoreRegistry {
        DynamicObjectStoreRegistry::new(RuntimeHandle::current())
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
        let data = store.get(&path).await.unwrap().bytes().await.unwrap();
        assert_eq!(data.as_ref(), b"abcd");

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
}
