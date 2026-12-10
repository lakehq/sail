// SPDX-License-Identifier: Apache-2.0

use std::fmt;
use std::ops::Range;
use std::sync::Arc;

use dashmap::DashMap;
use futures::StreamExt;
use futures::stream::BoxStream;
use object_store::multipart::{MultipartStore, PartId};
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartId, MultipartUpload, ObjectMeta,
    ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions, Result,
};
use sail_common_datafusion::catalog::{CloudBackendKind, classify_cloud_storage_url};
use tonic::codegen::Bytes;
use url::Url;

use crate::StoreWithMultipart;
use crate::registry::{lazy_azure_store, lazy_gcs_store, lazy_s3_store};

const DELETE_GROUP_SIZE: usize = 1000;

/// Wraps a bucket-scoped [`ObjectStore`] (and optional [`MultipartStore`]) so it can be
/// addressed through a host-root path-style HTTP(S) [`ObjectStore`] whose paths start with
/// `<bucket>/...`.
#[derive(Clone)]
pub(crate) struct BucketPrefixObjectStore {
    bucket: String,
    bucket_path: Path,
    inner: Arc<dyn ObjectStore>,
    multipart: Option<Arc<dyn MultipartStore>>,
}

impl BucketPrefixObjectStore {
    pub(crate) fn new(
        bucket: impl Into<String>,
        inner: Arc<dyn ObjectStore>,
        multipart: Option<Arc<dyn MultipartStore>>,
    ) -> Self {
        let bucket = bucket.into();
        let bucket_path = Path::parse(&bucket).unwrap_or_else(|_| Path::from(bucket.as_str()));
        Self {
            bucket,
            bucket_path,
            inner,
            multipart,
        }
    }

    pub(crate) fn with_store_pair(
        bucket: impl Into<String>,
        pair: StoreWithMultipart,
    ) -> StoreWithMultipart {
        let has_multipart = pair.1.is_some();
        let wrapped = Arc::new(Self::new(bucket, pair.0, pair.1));
        let multipart = has_multipart.then(|| Arc::clone(&wrapped) as Arc<dyn MultipartStore>);
        (wrapped, multipart)
    }

    fn strip_bucket_str(expected_bucket: &str, location: &Path) -> Result<Path> {
        let mut parts = location.parts();
        let Some(first) = parts.next() else {
            return Err(object_store::Error::NotFound {
                path: location.to_string(),
                source: "missing bucket or container segment in path-style location".into(),
            });
        };
        if first.as_ref() != expected_bucket {
            return Err(object_store::Error::NotFound {
                path: location.to_string(),
                source: format!(
                    "path '{}' does not begin with expected bucket '{}'",
                    location, expected_bucket
                )
                .into(),
            });
        }
        Ok(Path::from_iter(parts))
    }

    fn strip_bucket(&self, location: &Path) -> Result<Path> {
        Self::strip_bucket_str(&self.bucket, location)
    }

    fn strip_optional_prefix(&self, prefix: Option<&Path>) -> Result<Option<Path>> {
        match prefix {
            None => Ok(None),
            Some(p) if p.as_ref().is_empty() => Ok(None),
            Some(p) => {
                let rest = self.strip_bucket(p)?;
                Ok((!rest.as_ref().is_empty()).then_some(rest))
            }
        }
    }

    fn prepend_bucket_path(bucket_path: &Path, inner: &Path) -> Path {
        bucket_path.parts().chain(inner.parts()).collect()
    }

    fn prepend_bucket(&self, inner: &Path) -> Path {
        Self::prepend_bucket_path(&self.bucket_path, inner)
    }

    fn prepend_meta_path(bucket_path: &Path, mut meta: ObjectMeta) -> ObjectMeta {
        meta.location = Self::prepend_bucket_path(bucket_path, &meta.location);
        meta
    }

    fn prepend_meta(&self, meta: ObjectMeta) -> ObjectMeta {
        Self::prepend_meta_path(&self.bucket_path, meta)
    }

    fn require_multipart(&self) -> Result<&Arc<dyn MultipartStore>> {
        self.multipart
            .as_ref()
            .ok_or_else(|| object_store::Error::NotSupported {
                source: "multipart upload is not supported for this object store".into(),
            })
    }
}

impl fmt::Display for BucketPrefixObjectStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "BucketPrefixObjectStore({}: {})",
            self.bucket, self.inner
        )
    }
}

impl fmt::Debug for BucketPrefixObjectStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BucketPrefixObjectStore")
            .field("bucket", &self.bucket)
            .field("inner", &self.inner)
            .field("multipart", &self.multipart.is_some())
            .finish()
    }
}

#[async_trait::async_trait]
#[warn(clippy::missing_trait_methods)]
impl ObjectStore for BucketPrefixObjectStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        let stripped = self.strip_bucket(location)?;
        self.inner.put_opts(&stripped, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        let stripped = self.strip_bucket(location)?;
        self.inner.put_multipart_opts(&stripped, opts).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        let stripped = self.strip_bucket(location)?;
        let mut result = self.inner.get_opts(&stripped, options).await?;
        result.meta = self.prepend_meta(result.meta);
        Ok(result)
    }

    async fn get_ranges(&self, location: &Path, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        let stripped = self.strip_bucket(location)?;
        self.inner.get_ranges(&stripped, ranges).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        let bucket = self.bucket.clone();
        let bucket_path = self.bucket_path.clone();
        let inner = Arc::clone(&self.inner);
        let stripped_locations = locations
            .map(move |res| res.and_then(|loc| Self::strip_bucket_str(&bucket, &loc)))
            .boxed();
        inner
            .delete_stream(stripped_locations)
            .map(move |res| res.map(|loc| Self::prepend_bucket_path(&bucket_path, &loc)))
            .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        let stripped_prefix = match self.strip_optional_prefix(prefix) {
            Ok(stripped) => stripped,
            Err(err) => return futures::stream::once(async move { Err(err) }).boxed(),
        };
        let bucket_path = self.bucket_path.clone();
        self.inner
            .list(stripped_prefix.as_ref())
            .map(move |res| res.map(|meta| Self::prepend_meta_path(&bucket_path, meta)))
            .boxed()
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        let offset_str = offset.as_ref();
        let bucket_slash = format!("{}/", self.bucket);
        if let Some(inner_offset) = offset_str.strip_prefix(bucket_slash.as_str()) {
            if inner_offset.is_empty() {
                return self.list(prefix);
            }
            let stripped_prefix = match self.strip_optional_prefix(prefix) {
                Ok(stripped) => stripped,
                Err(err) => return futures::stream::once(async move { Err(err) }).boxed(),
            };
            let stripped_offset = Path::from(inner_offset);
            let bucket_path = self.bucket_path.clone();
            self.inner
                .list_with_offset(stripped_prefix.as_ref(), &stripped_offset)
                .map(move |res| res.map(|meta| Self::prepend_meta_path(&bucket_path, meta)))
                .boxed()
        } else if offset_str < bucket_slash.as_str() {
            self.list(prefix)
        } else {
            if let Err(err) = self.strip_optional_prefix(prefix) {
                return futures::stream::once(async move { Err(err) }).boxed();
            }
            futures::stream::empty().boxed()
        }
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        let stripped_prefix = self.strip_optional_prefix(prefix)?;
        let mut result = self
            .inner
            .list_with_delimiter(stripped_prefix.as_ref())
            .await?;
        result.objects = result
            .objects
            .into_iter()
            .map(|meta| self.prepend_meta(meta))
            .collect();
        result.common_prefixes = result
            .common_prefixes
            .into_iter()
            .map(|p| self.prepend_bucket(&p))
            .collect();
        Ok(result)
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        let stripped_from = self.strip_bucket(from)?;
        let stripped_to = self.strip_bucket(to)?;
        self.inner
            .copy_opts(&stripped_from, &stripped_to, options)
            .await
    }

    async fn rename_opts(&self, from: &Path, to: &Path, options: RenameOptions) -> Result<()> {
        let stripped_from = self.strip_bucket(from)?;
        let stripped_to = self.strip_bucket(to)?;
        self.inner
            .rename_opts(&stripped_from, &stripped_to, options)
            .await
    }
}

#[async_trait::async_trait]
#[warn(clippy::missing_trait_methods)]
impl MultipartStore for BucketPrefixObjectStore {
    async fn create_multipart(&self, path: &Path) -> Result<MultipartId> {
        let stripped = self.strip_bucket(path)?;
        self.require_multipart()?.create_multipart(&stripped).await
    }

    async fn create_multipart_opts(
        &self,
        path: &Path,
        opts: PutMultipartOptions,
    ) -> Result<MultipartId> {
        let stripped = self.strip_bucket(path)?;
        self.require_multipart()?
            .create_multipart_opts(&stripped, opts)
            .await
    }

    async fn put_part(
        &self,
        path: &Path,
        id: &MultipartId,
        part_idx: usize,
        data: PutPayload,
    ) -> Result<PartId> {
        let stripped = self.strip_bucket(path)?;
        self.require_multipart()?
            .put_part(&stripped, id, part_idx, data)
            .await
    }

    async fn complete_multipart(
        &self,
        path: &Path,
        id: &MultipartId,
        parts: Vec<PartId>,
    ) -> Result<PutResult> {
        let stripped = self.strip_bucket(path)?;
        self.require_multipart()?
            .complete_multipart(&stripped, id, parts)
            .await
    }

    async fn abort_multipart(&self, path: &Path, id: &MultipartId) -> Result<()> {
        let stripped = self.strip_bucket(path)?;
        self.require_multipart()?
            .abort_multipart(&stripped, id)
            .await
    }
}

/// Host-level path-style cloud HTTP(S) [`ObjectStore`] (`https://<host>[:<port>]/`) that
/// lazily builds and caches per-bucket/container inner cloud stores wrapped in
/// [`BucketPrefixObjectStore`].
#[derive(Clone)]
pub(crate) struct PathStyleCloudObjectStore {
    base_url: Url,
    stores: Arc<DashMap<String, StoreWithMultipart>>,
}

impl fmt::Debug for PathStyleCloudObjectStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PathStyleCloudObjectStore")
            .field("base_url", &self.base_url)
            .field("stores", &self.stores.len())
            .finish()
    }
}

impl PathStyleCloudObjectStore {
    pub(crate) fn new(mut base_url: Url) -> Self {
        base_url.set_query(None);
        base_url.set_fragment(None);
        base_url.set_path("/");
        Self {
            base_url,
            stores: Arc::new(DashMap::new()),
        }
    }

    fn extract_bucket(location: &Path) -> Result<&str> {
        location
            .as_ref()
            .split('/')
            .next()
            .filter(|bucket| !bucket.is_empty())
            .ok_or_else(|| object_store::Error::NotFound {
                path: location.to_string(),
                source: "path-style cloud HTTP(S) path must begin with a bucket or container"
                    .into(),
            })
    }

    fn build_bucket_store(&self, bucket: &str) -> Result<StoreWithMultipart> {
        let mut bucket_url = self.base_url.clone();
        bucket_url.set_path(&format!("/{bucket}"));
        let pair = match classify_cloud_storage_url(&bucket_url) {
            Some(CloudBackendKind::S3) => lazy_s3_store(bucket_url),
            Some(CloudBackendKind::Azure) => lazy_azure_store(bucket_url),
            Some(CloudBackendKind::Gcs) => lazy_gcs_store(bucket_url),
            None => {
                return Err(object_store::Error::NotSupported {
                    source: format!(
                        "unrecognized path-style cloud HTTP(S) host: {}",
                        self.base_url
                    )
                    .into(),
                });
            }
        };
        Ok(BucketPrefixObjectStore::with_store_pair(
            bucket.to_string(),
            pair,
        ))
    }

    fn resolve_bucket_pair(&self, bucket: &str) -> Result<StoreWithMultipart> {
        if let Some(entry) = self.stores.get(bucket) {
            return Ok(entry.value().clone());
        }
        let pair = self.stores.entry(bucket.to_string()).or_try_insert_with(
            || -> Result<StoreWithMultipart> { self.build_bucket_store(bucket) },
        )?;
        Ok(pair.value().clone())
    }

    fn store_for_path(&self, location: &Path) -> Result<Arc<dyn ObjectStore>> {
        let bucket = Self::extract_bucket(location)?;
        Ok(self.resolve_bucket_pair(bucket)?.0)
    }

    fn multipart_for_path(&self, location: &Path) -> Result<Arc<dyn MultipartStore>> {
        let bucket = Self::extract_bucket(location)?;
        self.resolve_bucket_pair(bucket)?
            .1
            .ok_or_else(|| object_store::Error::NotSupported {
                source: "multipart upload is not supported for this object store".into(),
            })
    }
}

impl fmt::Display for PathStyleCloudObjectStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "PathStyleCloudObjectStore({})", self.base_url)
    }
}

#[async_trait::async_trait]
#[warn(clippy::missing_trait_methods)]
impl ObjectStore for PathStyleCloudObjectStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        self.store_for_path(location)?
            .put_opts(location, payload, opts)
            .await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.store_for_path(location)?
            .put_multipart_opts(location, opts)
            .await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        self.store_for_path(location)?
            .get_opts(location, options)
            .await
    }

    async fn get_ranges(&self, location: &Path, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        self.store_for_path(location)?
            .get_ranges(location, ranges)
            .await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        let this = self.clone();
        locations
            .chunks(DELETE_GROUP_SIZE)
            .flat_map(move |batch| {
                let this = this.clone();
                let mut errors: Vec<Result<Path>> = Vec::new();
                let mut groups: Vec<(String, Arc<dyn ObjectStore>, Vec<Path>)> = Vec::new();
                for item in batch {
                    let loc = match item {
                        Ok(loc) => loc,
                        Err(err) => {
                            errors.push(Err(err));
                            continue;
                        }
                    };
                    let bucket = match Self::extract_bucket(&loc) {
                        Ok(b) => b,
                        Err(err) => {
                            errors.push(Err(err));
                            continue;
                        }
                    };
                    if let Some((_, _, paths)) = groups.iter_mut().find(|(b, _, _)| b == bucket) {
                        paths.push(loc);
                        continue;
                    }
                    let store = match this.resolve_bucket_pair(bucket) {
                        Ok((s, _)) => s,
                        Err(err) => {
                            errors.push(Err(err));
                            continue;
                        }
                    };
                    groups.push((bucket.to_string(), store, vec![loc]));
                }
                let deleted = groups.into_iter().map(|(_, store, group)| {
                    store.delete_stream(futures::stream::iter(group.into_iter().map(Ok)).boxed())
                });
                futures::stream::iter(errors).chain(futures::stream::iter(deleted).flatten())
            })
            .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        let Some(p) = prefix.filter(|p| !p.as_ref().is_empty()) else {
            return futures::stream::once(async {
                Err(object_store::Error::NotSupported {
                    source:
                        "listing a path-style cloud HTTP(S) host requires a bucket or container prefix"
                            .into(),
                })
            })
            .boxed();
        };
        let store = match self.store_for_path(p) {
            Ok(store) => store,
            Err(err) => return futures::stream::once(async move { Err(err) }).boxed(),
        };
        store.list(Some(p))
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        let Some(p) = prefix.filter(|p| !p.as_ref().is_empty()) else {
            return futures::stream::once(async {
                Err(object_store::Error::NotSupported {
                    source:
                        "listing a path-style cloud HTTP(S) host requires a bucket or container prefix"
                            .into(),
                })
            })
            .boxed();
        };
        let store = match self.store_for_path(p) {
            Ok(store) => store,
            Err(err) => return futures::stream::once(async move { Err(err) }).boxed(),
        };
        store.list_with_offset(Some(p), offset)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        let Some(p) = prefix.filter(|p| !p.as_ref().is_empty()) else {
            return Err(object_store::Error::NotSupported {
                source:
                    "listing a path-style cloud HTTP(S) host requires a bucket or container prefix"
                        .into(),
            });
        };
        self.store_for_path(p)?.list_with_delimiter(Some(p)).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        let from_bucket = Self::extract_bucket(from)?;
        let to_bucket = Self::extract_bucket(to)?;
        if from_bucket != to_bucket {
            return Err(object_store::Error::NotSupported {
                source: "cross-bucket copy on path-style cloud HTTP(S) store is not supported"
                    .into(),
            });
        }
        self.resolve_bucket_pair(from_bucket)?
            .0
            .copy_opts(from, to, options)
            .await
    }

    async fn rename_opts(&self, from: &Path, to: &Path, options: RenameOptions) -> Result<()> {
        let from_bucket = Self::extract_bucket(from)?;
        let to_bucket = Self::extract_bucket(to)?;
        if from_bucket != to_bucket {
            return Err(object_store::Error::NotSupported {
                source: "cross-bucket rename on path-style cloud HTTP(S) store is not supported"
                    .into(),
            });
        }
        self.resolve_bucket_pair(from_bucket)?
            .0
            .rename_opts(from, to, options)
            .await
    }
}

#[async_trait::async_trait]
#[warn(clippy::missing_trait_methods)]
impl MultipartStore for PathStyleCloudObjectStore {
    async fn create_multipart(&self, path: &Path) -> Result<MultipartId> {
        self.multipart_for_path(path)?.create_multipart(path).await
    }

    async fn create_multipart_opts(
        &self,
        path: &Path,
        opts: PutMultipartOptions,
    ) -> Result<MultipartId> {
        self.multipart_for_path(path)?
            .create_multipart_opts(path, opts)
            .await
    }

    async fn put_part(
        &self,
        path: &Path,
        id: &MultipartId,
        part_idx: usize,
        data: PutPayload,
    ) -> Result<PartId> {
        self.multipart_for_path(path)?
            .put_part(path, id, part_idx, data)
            .await
    }

    async fn complete_multipart(
        &self,
        path: &Path,
        id: &MultipartId,
        parts: Vec<PartId>,
    ) -> Result<PutResult> {
        self.multipart_for_path(path)?
            .complete_multipart(path, id, parts)
            .await
    }

    async fn abort_multipart(&self, path: &Path, id: &MultipartId) -> Result<()> {
        self.multipart_for_path(path)?
            .abort_multipart(path, id)
            .await
    }
}
