// SPDX-License-Identifier: Apache-2.0

use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use dashmap::DashMap;
use futures::stream::{self, BoxStream};
use futures::{StreamExt, TryStreamExt};
use object_store::multipart::{MultipartStore, PartId};
use object_store::path::Path;
use object_store::{
    CopyOptions, Error, GetOptions, GetResult, ListResult, MultipartId, MultipartUpload,
    ObjectMeta, ObjectStore, ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload,
    PutResult, Result,
};
use percent_encoding::{NON_ALPHANUMERIC, utf8_percent_encode};
use url::Url;

use crate::azure::validate_onelake_port;
use crate::layers::lazy::StorePairObjectStore;
use crate::registry::with_multipart;

type WorkspaceFactory = dyn Fn(&str) -> Result<StorePairObjectStore> + Send + Sync;

/// DataFusion retains the workspace in HTTPS object paths and registers one store per host.
/// Azure clients instead bind a workspace at construction and expect paths relative to it.
#[derive(Clone)]
pub(crate) struct OneLakeHttpsStore {
    stores: Arc<DashMap<String, Arc<StorePairObjectStore>>>,
    build: Arc<WorkspaceFactory>,
}

impl OneLakeHttpsStore {
    pub(crate) fn new<S: ObjectStore + MultipartStore>(
        url: &Url,
        build: impl Fn(&Url) -> Result<S> + Send + Sync + 'static,
    ) -> Self {
        let host = url.host_str().unwrap_or_default().to_string();
        let port = url.port();
        Self {
            stores: Arc::new(DashMap::new()),
            build: Arc::new(move |workspace| {
                validate_onelake_port(port)?;
                // Use the same workspace-scoped client, including SAS deletes, as ABFSS.
                let user = utf8_percent_encode(workspace, NON_ALPHANUMERIC);
                let url =
                    Url::parse(&format!("abfss://{user}@{host}/")).map_err(|e| Error::Generic {
                        store: "OneLake",
                        source: Box::new(e),
                    })?;
                let (store, multipart) = with_multipart(build(&url)?);
                Ok(StorePairObjectStore::new(store, multipart))
            }),
        }
    }

    fn resolve(&self, path: &Path) -> Result<(Arc<StorePairObjectStore>, Path)> {
        let mut parts = path.parts();
        let workspace = parts.next().ok_or_else(|| Error::NotSupported {
            source: "OneLake HTTPS paths must include a workspace".into(),
        })?;
        let name = workspace.as_ref();
        let store = self
            .stores
            .entry(name.to_string())
            .or_try_insert_with(|| (self.build)(name).map(Arc::new))?
            .clone();
        Ok((store, parts.collect()))
    }
}

impl fmt::Debug for OneLakeHttpsStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("OneLakeHttpsStore")
    }
}

impl fmt::Display for OneLakeHttpsStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self, f)
    }
}

fn restore_workspace(prefix: &Path, path: &Path) -> Path {
    prefix.parts().take(1).chain(path.parts()).collect()
}

#[async_trait]
impl ObjectStore for OneLakeHttpsStore {
    async fn put_opts(
        &self,
        path: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        let (store, key) = self.resolve(path)?;
        store.put_opts(&key, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        path: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        let (store, key) = self.resolve(path)?;
        store.put_multipart_opts(&key, opts).await
    }

    async fn get_opts(&self, path: &Path, opts: GetOptions) -> Result<GetResult> {
        let (store, key) = self.resolve(path)?;
        let mut result = store.get_opts(&key, opts).await?;
        result.meta.location = path.clone();
        Ok(result)
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        let this = self.clone();
        locations
            .map(move |item| {
                let resolved = item.and_then(|path| this.resolve(&path).map(|pair| (path, pair)));
                async move {
                    let (path, (store, key)) = resolved?;
                    store.delete(&key).await?;
                    Ok(path)
                }
            })
            .buffered(16)
            .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        let prefix = prefix.cloned().unwrap_or_default();
        match self.resolve(&prefix) {
            Ok((store, key)) => store
                .list((!key.is_root()).then_some(&key))
                .map_ok(move |mut meta| {
                    meta.location = restore_workspace(&prefix, &meta.location);
                    meta
                })
                .boxed(),
            Err(err) => stream::once(async { Err(err) }).boxed(),
        }
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        let root = Path::ROOT;
        let prefix = prefix.unwrap_or(&root);
        let (store, key) = self.resolve(prefix)?;
        let mut result = store
            .list_with_delimiter((!key.is_root()).then_some(&key))
            .await?;
        for meta in &mut result.objects {
            meta.location = restore_workspace(prefix, &meta.location);
        }
        for path in &mut result.common_prefixes {
            *path = restore_workspace(prefix, path);
        }
        Ok(result)
    }

    async fn copy_opts(&self, from: &Path, to: &Path, opts: CopyOptions) -> Result<()> {
        if from.parts().next() != to.parts().next() {
            return Err(Error::NotSupported {
                source: "OneLake cannot copy blobs across workspaces".into(),
            });
        }
        let (store, key) = self.resolve(from)?;
        store
            .copy_opts(&key, &to.parts().skip(1).collect(), opts)
            .await
    }
}

#[async_trait]
impl MultipartStore for OneLakeHttpsStore {
    async fn create_multipart(&self, path: &Path) -> Result<MultipartId> {
        let (store, key) = self.resolve(path)?;
        store.create_multipart(&key).await
    }

    async fn create_multipart_opts(
        &self,
        path: &Path,
        opts: PutMultipartOptions,
    ) -> Result<MultipartId> {
        let (store, key) = self.resolve(path)?;
        store.create_multipart_opts(&key, opts).await
    }

    async fn put_part(
        &self,
        path: &Path,
        id: &MultipartId,
        part_idx: usize,
        data: PutPayload,
    ) -> Result<PartId> {
        let (store, key) = self.resolve(path)?;
        store.put_part(&key, id, part_idx, data).await
    }

    async fn complete_multipart(
        &self,
        path: &Path,
        id: &MultipartId,
        parts: Vec<PartId>,
    ) -> Result<PutResult> {
        let (store, key) = self.resolve(path)?;
        store.complete_multipart(&key, id, parts).await
    }

    async fn abort_multipart(&self, path: &Path, id: &MultipartId) -> Result<()> {
        let (store, key) = self.resolve(path)?;
        store.abort_multipart(&key, id).await
    }
}

#[expect(clippy::unwrap_used)]
#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use object_store::memory::InMemory;

    use super::*;
    use crate::azure::parse_onelake_url;

    #[test]
    fn https_rejects_custom_port_before_building_workspace_store() {
        let host = Url::parse("https://onelake.dfs.fabric.microsoft.com:8443/").unwrap();
        let store = OneLakeHttpsStore::new(&host, |_| Ok(InMemory::new()));
        assert!(matches!(
            store.resolve(&Path::from("workspace/item")),
            Err(Error::NotSupported { .. })
        ));
        assert!(store.stores.is_empty());
    }

    #[tokio::test]
    async fn https_routes_workspaces_and_preserves_listing_paths()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let names = Arc::new(Mutex::new(Vec::new()));
        let created = Arc::clone(&names);
        let host = Url::parse("https://workspace.z28.onelake.fabric.microsoft.com/")?;
        let store = OneLakeHttpsStore::new(&host, move |url| {
            let workspace = parse_onelake_url(url)?.container_name;
            created.lock().unwrap().push(workspace);
            Ok(InMemory::new())
        });
        let path = Path::from_url_path("/A%20B/item/one%2520two")?;
        let other = Path::from_url_path("/C%2520D/item/one%2520two")?;
        store.put(&path, "first".into()).await?;
        let id = store.create_multipart(&other).await?;
        let part = store.put_part(&other, &id, 0, "second".into()).await?;
        store.complete_multipart(&other, &id, vec![part]).await?;
        assert_eq!(store.resolve(&path)?.1.as_ref(), "item/one%20two");
        for (key, expected) in [(&path, "first"), (&other, "second")] {
            let result = store.get(key).await?;
            assert_eq!(&result.meta.location, key);
            assert_eq!(result.bytes().await?, expected);
            let dir = key.parent().unwrap();
            let listed: Vec<_> = store
                .list(Some(&dir))
                .map_ok(|m| m.location)
                .try_collect()
                .await?;
            assert_eq!(listed, vec![key.clone()]);
            let children = store.list_with_delimiter(Some(&dir)).await?;
            assert_eq!(&children.objects[0].location, key);
            let root = dir.parent().unwrap();
            let at_root = store.list_with_delimiter(Some(&root)).await?;
            assert_eq!(at_root.common_prefixes, vec![dir]);
        }
        assert_eq!(*names.lock().unwrap(), ["A B", "C%20D"]);
        assert!(matches!(
            store.copy(&path, &other).await,
            Err(Error::NotSupported { .. })
        ));
        store.delete(&path).await?;
        assert!(matches!(
            store.head(&path).await,
            Err(Error::NotFound { .. })
        ));
        assert_eq!(store.head(&other).await?.location, other);
        Ok(())
    }
}
