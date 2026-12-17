// SPDX-License-Identifier: Apache-2.0

use std::borrow::Cow;
use std::collections::{BTreeMap, HashSet, VecDeque};
use std::sync::Arc;

use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion_common::{DataFusionError, Result};
use futures::{StreamExt, stream};
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use url::{Position, Url};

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

/// Deletes all files and subdirectories under `prefix`, then removes `prefix` itself.
///
/// Traverses directories level-by-level via `list_with_delimiter` and deletes files per directory
/// so only directory paths are retained in memory for deepest-first removal on hierarchical
/// namespace object stores, including pre-existing empty subdirectories.
pub async fn delete_object_store_directory(store: &dyn ObjectStore, prefix: &Path) -> Result<()> {
    if prefix.as_ref().is_empty() {
        return Err(DataFusionError::Plan(
            "Refusing to delete object store root".to_string(),
        ));
    }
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
            if !meta.location.prefix_matches(prefix) {
                continue;
            }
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
            if !sub_dir.prefix_matches(prefix) {
                continue;
            }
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
                Ok(_)
                | Err(object_store::Error::NotFound { .. })
                | Err(object_store::Error::NotSupported { .. }) => {}
                Err(error) => return Err(DataFusionError::ObjectStore(Box::new(error))),
            }
        }
    }
    match store.delete(prefix).await {
        Ok(())
        | Err(object_store::Error::NotFound { .. })
        | Err(object_store::Error::NotSupported { .. }) => {}
        Err(error) => return Err(DataFusionError::ObjectStore(Box::new(error))),
    }
    Ok(())
}

fn file_url_from_local_path(path: &std::path::Path, original: &str) -> Result<Url> {
    let url = Url::from_file_path(path).map_err(|()| {
        DataFusionError::Plan(format!("Invalid local object store location: {original}"))
    })?;
    // Re-parse so dot segments (`.` / `..`) are normalized consistently with URL inputs.
    Url::parse(url.as_str()).map_err(|error| {
        DataFusionError::Plan(format!(
            "Invalid object store location '{original}': {error}"
        ))
    })
}

fn collapse_consecutive_slashes(path: &str) -> Cow<'_, str> {
    if !path.contains("//") {
        return Cow::Borrowed(path);
    }
    let mut collapsed = String::with_capacity(path.len());
    for ch in path.chars() {
        if ch != '/' || !collapsed.ends_with('/') {
            collapsed.push(ch);
        }
    }
    Cow::Owned(collapsed)
}

fn url_to_object_store_path(url: &Url) -> Result<(ObjectStoreUrl, Path)> {
    let object_store_url =
        ObjectStoreUrl::parse(&url[Position::BeforeScheme..Position::BeforePath])?;
    let path = collapse_consecutive_slashes(url.path());
    let prefix = Path::from_url_path(path.as_ref())
        .map_err(|error| DataFusionError::ObjectStore(Box::new(error.into())))?;
    Ok((object_store_url, prefix))
}

/// Resolves a local filesystem path into the `(ObjectStoreUrl, Path)` pair used by listing reads.
pub fn parse_local_object_store_path(path: &std::path::Path) -> Result<(ObjectStoreUrl, Path)> {
    if path.as_os_str().is_empty() {
        return Err(DataFusionError::Plan(
            "Object store location cannot be empty".to_string(),
        ));
    }
    let abs = if path.is_absolute() {
        Cow::Borrowed(path)
    } else {
        Cow::Owned(std::env::current_dir()?.join(path))
    };
    let url = file_url_from_local_path(&abs, &path.to_string_lossy())?;
    url_to_object_store_path(&url)
}

/// Resolves a catalog or table location string (URL or local path) into the
/// `(ObjectStoreUrl, Path)` pair used by listing reads.
pub fn parse_object_store_location(location: &str) -> Result<(ObjectStoreUrl, Path)> {
    if location.is_empty() {
        return Err(DataFusionError::Plan(
            "Object store location cannot be empty".to_string(),
        ));
    }
    let local = std::path::Path::new(location);
    if local.is_absolute() {
        return parse_local_object_store_path(local);
    }
    match Url::parse(location) {
        Ok(url) if url.scheme().len() > 1 => {
            if url.cannot_be_a_base() {
                return Err(DataFusionError::Plan(format!(
                    "Object store location cannot be a base URL: {location}"
                )));
            }
            url_to_object_store_path(&url)
        }
        Ok(_) | Err(url::ParseError::RelativeUrlWithoutBase) => {
            parse_local_object_store_path(local)
        }
        Err(error) => Err(DataFusionError::Plan(format!(
            "Invalid object store location '{location}': {error}"
        ))),
    }
}

pub fn resolve_object_store_path(
    runtime_env: &RuntimeEnv,
    path: &str,
) -> Result<ResolvedObjectStorePath> {
    let (object_store_url, prefix) = parse_object_store_location(path)?;
    let store = runtime_env.object_store(&object_store_url)?;
    Ok(ResolvedObjectStorePath {
        object_store_url,
        prefix,
        store,
    })
}

#[cfg(test)]
mod tests {
    use datafusion::datasource::listing::ListingTableUrl;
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

        let root = resolve_object_store_path(&runtime_env, "memory:///")?;
        assert_eq!(
            root.object_store_url(),
            &ObjectStoreUrl::parse("memory://")?
        );
        assert_eq!(root.prefix(), &Path::default());

        let dup = resolve_object_store_path(&runtime_env, "memory:///checkpoint//")?;
        assert_eq!(dup.prefix(), &Path::from("checkpoint"));
        Ok(())
    }

    #[test]
    fn parse_object_store_location_and_local_paths() -> Result<()> {
        let file = ObjectStoreUrl::local_filesystem();
        let s3 = ObjectStoreUrl::parse("s3://bucket")?;
        let mem = ObjectStoreUrl::parse("memory://")?;

        let cases = [
            ("file:///tmp/my%20dir/table", &file, "tmp/my dir/table"),
            ("file://localhost/tmp/t/", &file, "tmp/t"),
            ("FILE:///tmp/wh//table//", &file, "tmp/wh/table"),
            ("s3://bucket", &s3, ""),
            ("s3://bucket/wh//table", &s3, "wh/table"),
            ("memory:///", &mem, ""),
            ("memory:///warehouse//t", &mem, "warehouse/t"),
        ];
        for (location, expected_store, expected_prefix) in cases {
            let (store, prefix) = parse_object_store_location(location)?;
            assert_eq!(store, *expected_store, "location={location}");
            assert_eq!(prefix, Path::from(expected_prefix), "location={location}");
        }

        // Percent-encoded slashes (`%2F`, `%252F`) match `ListingTableUrl`.
        for (dup, canonical) in [
            ("s3://bucket/wh//p=a%2Fb", "s3://bucket/wh/p=a%2Fb/"),
            ("s3://bucket/wh//p=a%252Fb", "s3://bucket/wh/p=a%252Fb/"),
        ] {
            let (store, prefix) = parse_object_store_location(dup)?;
            assert_eq!(store, s3);
            assert_eq!(prefix, *ListingTableUrl::parse(canonical)?.prefix());
        }

        // Platform-native absolute local paths (spaces, dot segments, literal `%20`, glob chars).
        let base = std::env::temp_dir();
        let expected_local_prefix = |p: &std::path::Path| -> Result<Path> {
            let url = Url::from_file_path(p)
                .map_err(|()| DataFusionError::Plan(format!("invalid path: {}", p.display())))?;
            Ok(ListingTableUrl::try_new(url, None)?.prefix().clone())
        };

        let spaced = base.join("my dir").join("table");
        let (spaced_store, spaced_prefix) = parse_object_store_location(&spaced.to_string_lossy())?;
        assert_eq!(spaced_store, file);
        assert_eq!(spaced_prefix, expected_local_prefix(&spaced)?);

        let lit_raw = base
            .join("a")
            .join("..")
            .join("my%20dir")
            .join("[x]")
            .join("table");
        let lit_clean = base.join("my%20dir").join("[x]").join("table");
        let (lit_store, lit_prefix) = parse_object_store_location(&lit_raw.to_string_lossy())?;
        assert_eq!(lit_store, file);
        assert_eq!(lit_prefix, expected_local_prefix(&lit_clean)?);

        // Relative paths and `parse_local_object_store_path` normalize dot segments.
        let rel = parse_object_store_location("spark-warehouse/sub/../t")?;
        let expected_rel =
            parse_local_object_store_path(&std::env::current_dir()?.join("spark-warehouse/t"))?;
        assert_eq!(rel, expected_rel);

        let dot_raw = base.join("wh").join("sub").join("..").join("t");
        let dot_clean = base.join("wh").join("t");
        assert_eq!(
            parse_local_object_store_path(&dot_raw)?,
            (file.clone(), expected_local_prefix(&dot_clean)?)
        );

        #[cfg(unix)]
        {
            assert_eq!(
                parse_object_store_location("/tmp/my dir/table")?,
                (file.clone(), Path::from("tmp/my dir/table"))
            );
            let (unix_lit_store, unix_lit_prefix) =
                parse_object_store_location("/tmp/a/../my%20dir/[x]?*/table")?;
            let unix_lit_expected = ListingTableUrl::try_new(
                Url::from_file_path("/tmp/my%20dir/[x]?*/table")
                    .map_err(|()| DataFusionError::Plan("invalid path".to_string()))?,
                None,
            )?;
            assert_eq!(unix_lit_store, file);
            assert_eq!(unix_lit_prefix, *unix_lit_expected.prefix());
            assert_eq!(
                parse_local_object_store_path(std::path::Path::new("/tmp/wh//sub/..//t"))?,
                (file, Path::from("tmp/wh/t"))
            );
        }

        assert!(parse_local_object_store_path(std::path::Path::new("")).is_err());

        for bad in ["", "urn:foo", "s3://[bad/path", "file://[bad/path"] {
            assert!(parse_object_store_location(bad).is_err(), "bad={bad}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn delete_object_store_directory_removes_hns_directories_deepest_first() -> Result<()> {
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
                mut locations: BoxStream<'static, object_store::Result<Path>>,
            ) -> BoxStream<'static, object_store::Result<Path>> {
                let mut results = Vec::new();
                while let Some(res) = futures::executor::block_on(locations.next()) {
                    results.push(res.and_then(|path| {
                        let mut files =
                            self.files
                                .lock()
                                .map_err(|_| object_store::Error::Generic {
                                    store: "HnsStore",
                                    source: "lock poisoned".into(),
                                })?;
                        if files.remove(&path) {
                            return Ok(path);
                        }
                        let mut dirs =
                            self.dirs.lock().map_err(|_| object_store::Error::Generic {
                                store: "HnsStore",
                                source: "lock poisoned".into(),
                            })?;
                        if !dirs.contains(&path) {
                            return Err(object_store::Error::NotFound {
                                path: path.to_string(),
                                source: "not found".into(),
                            });
                        }
                        let has_child_file =
                            files.iter().any(|f| f != &path && f.prefix_matches(&path));
                        let has_child_dir =
                            dirs.iter().any(|d| d != &path && d.prefix_matches(&path));
                        if has_child_file || has_child_dir {
                            return Err(object_store::Error::Generic {
                                store: "HnsStore",
                                source: format!("409 DirectoryIsNotEmpty: {path}").into(),
                            });
                        }
                        dirs.remove(&path);
                        Ok(path)
                    }));
                }
                Box::pin(stream::iter(results))
            }

            fn list(
                &self,
                _prefix: Option<&Path>,
            ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
                unimplemented!()
            }

            async fn list_with_delimiter(
                &self,
                prefix: Option<&Path>,
            ) -> object_store::Result<ListResult> {
                let files = self
                    .files
                    .lock()
                    .map_err(|_| object_store::Error::Generic {
                        store: "HnsStore",
                        source: "lock poisoned".into(),
                    })?;
                let dirs = self.dirs.lock().map_err(|_| object_store::Error::Generic {
                    store: "HnsStore",
                    source: "lock poisoned".into(),
                })?;
                let base = prefix.cloned().unwrap_or_default();
                let base_depth = base.parts().count();
                let mut objects = Vec::new();
                let mut common_prefixes: HashSet<Path> = HashSet::new();
                for f in files.iter() {
                    if !f.prefix_matches(&base) || f == &base {
                        continue;
                    }
                    let parts: Vec<_> = f.parts().collect();
                    if parts.len() == base_depth + 1 {
                        objects.push(ObjectMeta {
                            location: f.clone(),
                            last_modified: Default::default(),
                            size: 1,
                            e_tag: None,
                            version: None,
                        });
                    } else if parts.len() > base_depth + 1 {
                        common_prefixes
                            .insert(Path::from_iter(parts[..=base_depth].iter().cloned()));
                    }
                }
                for d in dirs.iter() {
                    if !d.prefix_matches(&base) || d == &base {
                        continue;
                    }
                    let parts: Vec<_> = d.parts().collect();
                    if parts.len() > base_depth {
                        common_prefixes
                            .insert(Path::from_iter(parts[..=base_depth].iter().cloned()));
                    }
                }
                Ok(ListResult {
                    common_prefixes: common_prefixes.into_iter().collect(),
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
                Path::from("wh/tbl/_delta_log/00000000000000000000.json"),
                Path::from("wh/tbl/p=1/part-0.parquet"),
                Path::from("wh/other/keep.parquet"),
            ])),
            dirs: Mutex::new(HashSet::from([
                Path::from("wh"),
                Path::from("wh/tbl"),
                Path::from("wh/tbl/_delta_log"),
                Path::from("wh/tbl/p=1"),
                Path::from("wh/tbl/empty_sub/deep_empty"),
                Path::from("wh/tbl/empty_sub"),
                Path::from("wh/other"),
            ])),
        };

        assert!(
            delete_object_store_directory(&store, &Path::default())
                .await
                .is_err()
        );

        delete_object_store_directory(&store, &Path::from("wh/tbl")).await?;

        let remaining_files = store
            .files
            .lock()
            .map_err(|_| DataFusionError::Internal("lock".into()))?;
        let remaining_dirs = store
            .dirs
            .lock()
            .map_err(|_| DataFusionError::Internal("lock".into()))?;
        assert_eq!(
            *remaining_files,
            HashSet::from([Path::from("wh/other/keep.parquet")])
        );
        assert_eq!(
            *remaining_dirs,
            HashSet::from([Path::from("wh"), Path::from("wh/other")])
        );
        Ok(())
    }
}
