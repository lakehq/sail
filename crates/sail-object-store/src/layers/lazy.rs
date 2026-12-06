// SPDX-License-Identifier: Apache-2.0

use std::fmt;
use std::fmt::Debug;
use std::future::Future;
use std::ops::Range;
use std::sync::Arc;

use futures::StreamExt;
use futures::stream::BoxStream;
use object_store::multipart::{MultipartStore, PartId};
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartId, MultipartUpload, ObjectMeta,
    ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions, Result,
};
use tokio::sync::OnceCell;
use tonic::codegen::Bytes;

struct ObjectStoreCell<S, F> {
    cell: OnceCell<S>,
    initializer: F,
}

impl<S, F> ObjectStoreCell<S, F> {
    fn get(&self) -> Option<&S> {
        self.cell.get()
    }
}

impl<S, F, Fut> ObjectStoreCell<S, F>
where
    F: Fn() -> Fut,
    Fut: Future<Output = Result<S>>,
{
    async fn get_or_try_init(&self) -> Result<&S> {
        self.cell
            .get_or_try_init(async || (self.initializer)().await)
            .await
    }
}

pub struct LazyObjectStore<S, F> {
    inner: Arc<ObjectStoreCell<S, F>>,
}

impl<S, F> LazyObjectStore<S, F> {
    pub fn new(initializer: F) -> Self {
        Self {
            inner: Arc::new(ObjectStoreCell {
                cell: OnceCell::new(),
                initializer,
            }),
        }
    }
}

impl<S, F> fmt::Display for LazyObjectStore<S, F>
where
    S: fmt::Display,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "LazyObjectStore({})",
            self.inner
                .get()
                .map(|s| s.to_string())
                .unwrap_or("uninitialized".to_string())
        )
    }
}

impl<S, F> Debug for LazyObjectStore<S, F>
where
    S: Debug,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "LazyObjectStore({})",
            self.inner
                .get()
                .map(|s| format!("{s:?}"))
                .unwrap_or("uninitialized".to_string())
        )
    }
}

#[async_trait::async_trait]
impl<S, F, Fut> ObjectStore for LazyObjectStore<S, F>
where
    S: ObjectStore,
    F: Fn() -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<S>> + Send,
{
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        self.inner
            .get_or_try_init()
            .await?
            .put_opts(location, payload, opts)
            .await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.inner
            .get_or_try_init()
            .await?
            .put_multipart_opts(location, opts)
            .await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        self.inner
            .get_or_try_init()
            .await?
            .get_opts(location, options)
            .await
    }

    async fn get_ranges(&self, location: &Path, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        self.inner
            .get_or_try_init()
            .await?
            .get_ranges(location, ranges)
            .await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        let inner = self.inner.clone();
        futures::stream::once(async move {
            match inner.get_or_try_init().await {
                Ok(inner) => inner.delete_stream(locations),
                Err(e) => futures::stream::once(async { Err(e) }).boxed(),
            }
        })
        .flatten()
        .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        let prefix = prefix.cloned();
        let inner = self.inner.clone();
        futures::stream::once(async move {
            match inner.get_or_try_init().await {
                Ok(inner) => inner.list(prefix.as_ref()),
                Err(e) => futures::stream::once(async { Err(e) }).boxed(),
            }
        })
        .flatten()
        .boxed()
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        let prefix = prefix.cloned();
        let offset = offset.clone();
        let inner = self.inner.clone();
        futures::stream::once(async move {
            match inner.get_or_try_init().await {
                Ok(inner) => inner.list_with_offset(prefix.as_ref(), &offset),
                Err(e) => futures::stream::once(async { Err(e) }).boxed(),
            }
        })
        .flatten()
        .boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.inner
            .get_or_try_init()
            .await?
            .list_with_delimiter(prefix)
            .await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.inner
            .get_or_try_init()
            .await?
            .copy_opts(from, to, options)
            .await
    }

    async fn rename_opts(&self, from: &Path, to: &Path, options: RenameOptions) -> Result<()> {
        self.inner
            .get_or_try_init()
            .await?
            .rename_opts(from, to, options)
            .await
    }
}

#[async_trait::async_trait]
#[warn(clippy::missing_trait_methods)]
impl<S, F, Fut> MultipartStore for LazyObjectStore<S, F>
where
    S: MultipartStore,
    F: Fn() -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<S>> + Send,
{
    async fn create_multipart(&self, path: &Path) -> Result<MultipartId> {
        self.inner
            .get_or_try_init()
            .await?
            .create_multipart(path)
            .await
    }

    async fn create_multipart_opts(
        &self,
        path: &Path,
        opts: PutMultipartOptions,
    ) -> Result<MultipartId> {
        self.inner
            .get_or_try_init()
            .await?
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
        self.inner
            .get_or_try_init()
            .await?
            .put_part(path, id, part_idx, data)
            .await
    }

    async fn complete_multipart(
        &self,
        path: &Path,
        id: &MultipartId,
        parts: Vec<PartId>,
    ) -> Result<PutResult> {
        self.inner
            .get_or_try_init()
            .await?
            .complete_multipart(path, id, parts)
            .await
    }

    async fn abort_multipart(&self, path: &Path, id: &MultipartId) -> Result<()> {
        self.inner
            .get_or_try_init()
            .await?
            .abort_multipart(path, id)
            .await
    }
}

/// Wraps an [`ObjectStore`] together with an optional [`MultipartStore`] so the
/// pair can be lazily initialized through [`LazyObjectStore`] while implementing
/// both traits.
pub struct StorePairObjectStore {
    store: Arc<dyn ObjectStore>,
    multipart: Option<Arc<dyn MultipartStore>>,
}

impl StorePairObjectStore {
    pub fn new(store: Arc<dyn ObjectStore>, multipart: Option<Arc<dyn MultipartStore>>) -> Self {
        Self { store, multipart }
    }

    fn multipart(&self) -> Result<&Arc<dyn MultipartStore>> {
        self.multipart
            .as_ref()
            .ok_or_else(|| object_store::Error::NotSupported {
                source: "multipart upload is not supported for this object store".into(),
            })
    }
}

impl fmt::Display for StorePairObjectStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.store, f)
    }
}

impl Debug for StorePairObjectStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StorePairObjectStore")
            .field("store", &self.store)
            .field("multipart", &self.multipart.is_some())
            .finish()
    }
}

#[async_trait::async_trait]
#[warn(clippy::missing_trait_methods)]
impl ObjectStore for StorePairObjectStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        self.store.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.store.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        self.store.get_opts(location, options).await
    }

    async fn get_ranges(&self, location: &Path, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        self.store.get_ranges(location, ranges).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        self.store.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.store.list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        self.store.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.store.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.store.copy_opts(from, to, options).await
    }

    async fn rename_opts(&self, from: &Path, to: &Path, options: RenameOptions) -> Result<()> {
        self.store.rename_opts(from, to, options).await
    }
}

#[async_trait::async_trait]
#[warn(clippy::missing_trait_methods)]
impl MultipartStore for StorePairObjectStore {
    async fn create_multipart(&self, path: &Path) -> Result<MultipartId> {
        self.multipart()?.create_multipart(path).await
    }

    async fn create_multipart_opts(
        &self,
        path: &Path,
        opts: PutMultipartOptions,
    ) -> Result<MultipartId> {
        self.multipart()?.create_multipart_opts(path, opts).await
    }

    async fn put_part(
        &self,
        path: &Path,
        id: &MultipartId,
        part_idx: usize,
        data: PutPayload,
    ) -> Result<PartId> {
        self.multipart()?.put_part(path, id, part_idx, data).await
    }

    async fn complete_multipart(
        &self,
        path: &Path,
        id: &MultipartId,
        parts: Vec<PartId>,
    ) -> Result<PutResult> {
        self.multipart()?.complete_multipart(path, id, parts).await
    }

    async fn abort_multipart(&self, path: &Path, id: &MultipartId) -> Result<()> {
        self.multipart()?.abort_multipart(path, id).await
    }
}
