// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, HashSet, VecDeque};
use std::sync::Arc;

use datafusion::datasource::listing::ListingTableUrl;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion_common::{DataFusionError, Result};
use futures::{StreamExt, stream};
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};

#[derive(Clone)]
pub struct ResolvedObjectStorePath {
    object_store_url: ObjectStoreUrl,
    prefix: Path,
    store: Arc<dyn ObjectStore>,
}

impl ResolvedObjectStorePath {
    pub fn object_store_url(&self) -> &ObjectStoreUrl {
        &self.object_store_url
    }

    pub fn prefix(&self) -> &Path {
        &self.prefix
    }

    pub fn store(&self) -> &Arc<dyn ObjectStore> {
        &self.store
    }
}

pub async fn delete_object_store_prefix_objects(
    store: &dyn ObjectStore,
    prefix: &Path,
) -> Result<()> {
    let locations = store
        .list(Some(prefix))
        .map(|result| result.map(|object| object.location));
    let mut deleted = store.delete_stream(Box::pin(locations));
    while let Some(result) = deleted.next().await {
        match result {
            Ok(_) | Err(object_store::Error::NotFound { .. }) => {}
            Err(error) => return Err(DataFusionError::ObjectStore(Box::new(error))),
        }
    }
    Ok(())
}

/// Deletes all files and directories under `prefix`, then removes `prefix` itself.
///
/// Files are deleted per directory as they are listed so only directory paths are retained in
/// memory for deepest-first removal on hierarchical-namespace stores (e.g. ADLS Gen2 / OneLake).
pub async fn delete_object_store_directory(store: &dyn ObjectStore, prefix: &Path) -> Result<()> {
    let prefix_depth = prefix.parts().count();
    let mut dirs_by_depth: BTreeMap<usize, HashSet<Path>> = BTreeMap::new();
    let mut seen_dirs: HashSet<Path> = HashSet::from([prefix.clone()]);
    let mut queue: VecDeque<Path> = VecDeque::from([prefix.clone()]);

    while let Some(dir) = queue.pop_front() {
        let listed = match store.list_with_delimiter(Some(&dir)).await {
            Ok(listed) => listed,
            Err(object_store::Error::NotFound { .. }) => continue,
            Err(error) => return Err(DataFusionError::ObjectStore(Box::new(error))),
        };
        let mut files = Vec::with_capacity(listed.objects.len());
        for meta in listed.objects {
            let mut path = meta.location;
            files.push(Ok(path.clone()));
            while let Some(parent) = path.parent() {
                let parent_depth = parent.parts().count();
                if parent_depth <= prefix_depth {
                    break;
                }
                let inserted = dirs_by_depth
                    .entry(parent_depth)
                    .or_default()
                    .insert(parent.clone());
                if !inserted {
                    break;
                }
                path = parent;
            }
        }
        if !files.is_empty() {
            let mut deleted = store.delete_stream(Box::pin(stream::iter(files)));
            while let Some(result) = deleted.next().await {
                match result {
                    Ok(_) | Err(object_store::Error::NotFound { .. }) => {}
                    Err(error) => return Err(DataFusionError::ObjectStore(Box::new(error))),
                }
            }
        }
        for sub_dir in listed.common_prefixes {
            let sub_depth = sub_dir.parts().count();
            if sub_depth > prefix_depth && seen_dirs.insert(sub_dir.clone()) {
                dirs_by_depth
                    .entry(sub_depth)
                    .or_default()
                    .insert(sub_dir.clone());
                queue.push_back(sub_dir);
            }
        }
    }

    for (_, dirs) in dirs_by_depth.into_iter().rev() {
        let mut deleted = store.delete_stream(Box::pin(stream::iter(dirs.into_iter().map(Ok))));
        while let Some(result) = deleted.next().await {
            match result {
                Ok(_) | Err(object_store::Error::NotFound { .. }) => {}
                Err(error) => return Err(DataFusionError::ObjectStore(Box::new(error))),
            }
        }
    }
    if !prefix.as_ref().is_empty() {
        match store.delete(prefix).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
            Err(error) => return Err(DataFusionError::ObjectStore(Box::new(error))),
        }
    }
    Ok(())
}

pub fn resolve_object_store_path(
    runtime_env: &RuntimeEnv,
    path: &str,
) -> Result<ResolvedObjectStorePath> {
    let directory = format!("{}/", path.trim_end_matches('/'));
    let url = ListingTableUrl::parse(&directory)?;
    let object_store_url = url.object_store();
    let store = runtime_env.object_store(&object_store_url)?;
    Ok(ResolvedObjectStorePath {
        object_store_url,
        prefix: url.prefix().clone(),
        store,
    })
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::execution::runtime_env::RuntimeEnv;
    use object_store::memory::InMemory;
    use object_store::{ObjectStoreExt, PutPayload};
    use url::Url;

    use super::*;

    #[tokio::test]
    async fn resolved_path_puts_and_deletes_only_its_prefix() -> Result<()> {
        let runtime_env = RuntimeEnv::default();
        runtime_env.register_object_store(
            &Url::parse("memory:///")
                .map_err(|error| DataFusionError::External(Box::new(error)))?,
            Arc::new(InMemory::new()),
        );
        let resolved = resolve_object_store_path(&runtime_env, "memory:///checkpoint")?;
        let first = resolved.prefix().clone().join("part-00000.parquet");
        let nested = resolved
            .prefix()
            .clone()
            .join("nested")
            .join("part-00001.parquet");
        let outside = Path::from("outside.parquet");

        for (location, bytes) in [
            (&first, b"first".as_slice()),
            (&nested, b"nested".as_slice()),
            (&outside, b"outside".as_slice()),
        ] {
            resolved
                .store()
                .put(location, PutPayload::from(bytes.to_vec()))
                .await
                .map_err(|error| DataFusionError::ObjectStore(Box::new(error)))?;
        }
        delete_object_store_prefix_objects(resolved.store().as_ref(), resolved.prefix()).await?;

        assert!(matches!(
            resolved.store().head(&first).await,
            Err(object_store::Error::NotFound { .. })
        ));
        assert!(matches!(
            resolved.store().head(&nested).await,
            Err(object_store::Error::NotFound { .. })
        ));
        assert!(resolved.store().head(&outside).await.is_ok());
        Ok(())
    }

    #[tokio::test]
    async fn delete_prefix_removes_hns_directories_deepest_first() -> Result<()> {
        use std::fmt;
        use std::sync::Mutex;

        use async_trait::async_trait;
        use futures::stream::BoxStream;
        use object_store::{
            CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
            PutMultipartOptions, PutOptions, PutResult,
        };

        #[derive(Debug)]
        struct HnsStore {
            files: Mutex<HashSet<Path>>,
            dirs: Mutex<HashSet<Path>>,
        }

        impl fmt::Display for HnsStore {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "HnsStore")
            }
        }

        #[async_trait]
        impl ObjectStore for HnsStore {
            async fn put_opts(
                &self,
                _location: &Path,
                _payload: PutPayload,
                _opts: PutOptions,
            ) -> object_store::Result<PutResult> {
                unimplemented!()
            }

            async fn put_multipart_opts(
                &self,
                _location: &Path,
                _opts: PutMultipartOptions,
            ) -> object_store::Result<Box<dyn MultipartUpload>> {
                unimplemented!()
            }

            async fn get_opts(
                &self,
                _location: &Path,
                _options: GetOptions,
            ) -> object_store::Result<GetResult> {
                unimplemented!()
            }

            fn delete_stream(
                &self,
                locations: BoxStream<'static, object_store::Result<Path>>,
            ) -> BoxStream<'static, object_store::Result<Path>> {
                let mut results = Vec::new();
                let paths = futures::executor::block_on(locations.collect::<Vec<_>>());
                let mut files = self.files.lock().unwrap();
                let mut dirs = self.dirs.lock().unwrap();
                for path in paths {
                    match path {
                        Ok(p) => {
                            if files.remove(&p) {
                                results.push(Ok(p));
                            } else if dirs.contains(&p) {
                                let has_child = files
                                    .iter()
                                    .chain(dirs.iter())
                                    .any(|entry| *entry != p && entry.prefix_matches(&p));
                                if has_child {
                                    results.push(Err(object_store::Error::Generic {
                                        store: "HnsStore",
                                        source: format!("directory not empty: {p}").into(),
                                    }));
                                } else {
                                    dirs.remove(&p);
                                    results.push(Ok(p));
                                }
                            } else {
                                results.push(Err(object_store::Error::NotFound {
                                    path: p.to_string(),
                                    source: "not found".into(),
                                }));
                            }
                        }
                        Err(e) => results.push(Err(e)),
                    }
                }
                Box::pin(stream::iter(results))
            }

            fn list(
                &self,
                prefix: Option<&Path>,
            ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
                // Mirror Azure HNS `object_store` behavior: omit directory entries from `list`.
                let files = self.files.lock().unwrap();
                let items = files
                    .iter()
                    .filter(|p| prefix.is_none_or(|pref| p.prefix_matches(pref)))
                    .cloned()
                    .map(|location| {
                        Ok(ObjectMeta {
                            location,
                            last_modified: chrono::Utc::now(),
                            size: 1,
                            e_tag: None,
                            version: None,
                        })
                    })
                    .collect::<Vec<_>>();
                Box::pin(stream::iter(items))
            }

            async fn list_with_delimiter(
                &self,
                prefix: Option<&Path>,
            ) -> object_store::Result<ListResult> {
                let base_depth = prefix.map_or(0, |p| p.parts().count());
                let files = self.files.lock().unwrap();
                let dirs = self.dirs.lock().unwrap();
                let objects = files
                    .iter()
                    .filter(|p| {
                        prefix.is_none_or(|pref| p.prefix_matches(pref))
                            && p.parts().count() == base_depth + 1
                    })
                    .cloned()
                    .map(|location| ObjectMeta {
                        location,
                        last_modified: chrono::Utc::now(),
                        size: 1,
                        e_tag: None,
                        version: None,
                    })
                    .collect();
                let common_prefixes = dirs
                    .iter()
                    .filter(|p| {
                        prefix.is_none_or(|pref| p.prefix_matches(pref))
                            && p.parts().count() == base_depth + 1
                    })
                    .cloned()
                    .collect();
                Ok(ListResult {
                    common_prefixes,
                    objects,
                    extensions: Default::default(),
                })
            }

            async fn copy_opts(
                &self,
                _from: &Path,
                _to: &Path,
                _options: CopyOptions,
            ) -> object_store::Result<()> {
                unimplemented!()
            }
        }

        let store = HnsStore {
            files: Mutex::new(HashSet::from([
                Path::from("Tables/dbo/t/_delta_log/00000000000000000000.json"),
                Path::from("Tables/dbo/t/p=a/part-00000.parquet"),
                Path::from("Tables/dbo/other/part-00000.parquet"),
            ])),
            dirs: Mutex::new(HashSet::from([
                Path::from("Tables/dbo"),
                Path::from("Tables/dbo/t"),
                Path::from("Tables/dbo/t/_delta_log"),
                Path::from("Tables/dbo/t/p=a"),
                Path::from("Tables/dbo/t/empty_dir"),
                Path::from("Tables/dbo/t/nested"),
                Path::from("Tables/dbo/t/nested/empty_leaf"),
                Path::from("Tables/dbo/other"),
            ])),
        };

        delete_object_store_directory(&store, &Path::from("Tables/dbo/t")).await?;

        let files = store.files.lock().unwrap();
        let dirs = store.dirs.lock().unwrap();
        assert_eq!(
            *files,
            HashSet::from([Path::from("Tables/dbo/other/part-00000.parquet")])
        );
        assert_eq!(
            *dirs,
            HashSet::from([Path::from("Tables/dbo"), Path::from("Tables/dbo/other")])
        );
        Ok(())
    }
}
