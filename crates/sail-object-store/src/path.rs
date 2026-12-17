// SPDX-License-Identifier: Apache-2.0

use std::borrow::Cow;
use std::sync::Arc;

use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion_common::{DataFusionError, Result};
use futures::{StreamExt, stream};
use object_store::ObjectStore;
use object_store::path::Path;
use url::{Position, Url};

use crate::registry::is_path_style_https_cloud_host;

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

/// A failed listing can leave a table usable if no deletion has been attempted.
#[derive(Debug, thiserror::Error)]
pub enum DeleteDirectoryError {
    #[error(transparent)]
    BeforeDelete(DataFusionError),
    #[error(transparent)]
    AfterDeleteAttempt(DataFusionError),
}

/// Remove files as we list each directory. Hierarchical stores also require
/// removing directories (including empty ones) from the bottom up.
pub async fn delete_object_store_directory(
    store: &dyn ObjectStore,
    prefix: &Path,
) -> Result<(), DeleteDirectoryError> {
    if prefix.is_root() {
        return Err(DeleteDirectoryError::BeforeDelete(DataFusionError::Plan(
            "Refusing to delete object store root".to_string(),
        )));
    }

    let mut started = false;
    let mut levels = Vec::new();
    let mut level = vec![prefix.clone()];
    while !level.is_empty() {
        let mut children = Vec::new();
        for dir in &level {
            let listed = match store.list_with_delimiter(Some(dir)).await {
                Ok(listed) => listed,
                Err(object_store::Error::NotFound { .. }) => continue,
                Err(error) if !started => {
                    return Err(DeleteDirectoryError::BeforeDelete(error.into()));
                }
                Err(error) => return Err(DeleteDirectoryError::AfterDeleteAttempt(error.into())),
            };
            let is_child = |path: &Path| path != dir && path.prefix_matches(dir);
            children.extend(listed.common_prefixes.into_iter().filter(is_child));
            let files: Vec<_> = listed
                .objects
                .into_iter()
                .map(|object| object.location)
                .filter(is_child)
                .map(Ok)
                .collect();
            if !files.is_empty() {
                started = true;
                let mut deleted = store.delete_stream(Box::pin(stream::iter(files)));
                while let Some(result) = deleted.next().await {
                    match result {
                        Ok(_) | Err(object_store::Error::NotFound { .. }) => {}
                        Err(error) => {
                            return Err(DeleteDirectoryError::AfterDeleteAttempt(error.into()));
                        }
                    }
                }
            }
        }
        levels.push(level);
        level = children;
    }

    for dirs in levels.into_iter().rev() {
        let mut deleted = store.delete_stream(Box::pin(stream::iter(dirs.into_iter().map(Ok))));
        while let Some(result) = deleted.next().await {
            match result {
                Ok(_)
                | Err(object_store::Error::NotFound { .. })
                | Err(object_store::Error::NotSupported { .. }) => {}
                Err(error) => return Err(DeleteDirectoryError::AfterDeleteAttempt(error.into())),
            }
        }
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

/// Resolve a managed table location for existence checks, metadata reads and deletion.
pub fn resolve_managed_table_path(
    runtime_env: &RuntimeEnv,
    location: &str,
) -> Result<ResolvedObjectStorePath> {
    validate_managed_table_path(location)?;
    resolve_object_store_path(runtime_env, location)
}

pub fn validate_managed_table_path(location: &str) -> Result<()> {
    // Writers include the entire URL path in the object key, while path-style
    // clients consume the first segment as the bucket or container. An
    // authority-only registry key cannot distinguish these stores.
    if let Ok(url) = Url::parse(location)
        && matches!(url.scheme(), "http" | "https")
        && url.host_str().is_some_and(is_path_style_https_cloud_host)
    {
        return Err(DataFusionError::NotImplemented(
            "Managed tables require a storage URI with the bucket or container in the authority"
                .to_string(),
        ));
    }
    Ok(())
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
    fn managed_paths_reject_ambiguous_path_style_stores() -> Result<()> {
        let runtime = RuntimeEnv::default();
        for location in [
            "https://s3.amazonaws.com/bucket/wh/table",
            "https://s3.us-east-1.amazonaws.com/bucket/wh/table/metadata",
            "https://account.blob.core.windows.net/container",
            "https://account.dfs.core.windows.net/container/wh/table",
            "https://account.r2.cloudflarestorage.com/bucket/wh/table",
            "http://s3.oss-cn-hangzhou.aliyuncs.com/bucket/wh/table",
        ] {
            assert!(
                matches!(
                    resolve_managed_table_path(&runtime, location),
                    Err(DataFusionError::NotImplemented(_))
                ),
                "{location}"
            );
        }
        for location in [
            "https://bucket.s3.us-east-1.amazonaws.com/wh/table",
            "s3://bucket/wh/table",
            "abfss://container@account.dfs.core.windows.net/wh/table",
        ] {
            let writer = ListingTableUrl::parse(location)?;
            let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            runtime.register_object_store(writer.as_ref(), Arc::clone(&store));
            let resolved = resolve_managed_table_path(&runtime, location)?;
            assert!(Arc::ptr_eq(resolved.store(), &store));
            assert_eq!(resolved.prefix(), writer.prefix());
        }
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
    async fn delete_object_store_directory_removes_hns_directories_deepest_first()
    -> Result<(), DeleteDirectoryError> {
        use std::collections::BTreeMap;
        use std::fmt;

        use async_trait::async_trait;
        use futures::stream::BoxStream;
        use object_store::{
            CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
            PutMultipartOptions, PutOptions, PutResult,
        };
        use tokio::sync::Mutex;

        #[derive(Debug, PartialEq)]
        enum Entry {
            File,
            Dir,
        }

        #[derive(Debug)]
        struct HnsStore {
            entries: Arc<Mutex<BTreeMap<Path, Entry>>>,
            denied: Option<Path>,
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
                let entries = Arc::clone(&self.entries);
                locations
                    .then(move |result| {
                        let entries = Arc::clone(&entries);
                        async move {
                            let path = result?;
                            let mut entries = entries.lock().await;
                            if entries
                                .keys()
                                .any(|p| p != &path && p.prefix_matches(&path))
                            {
                                return Err(object_store::Error::Generic {
                                    store: "HnsStore",
                                    source: format!("Directory is not empty: {path}").into(),
                                });
                            }
                            if entries.remove(&path).is_none() {
                                return Err(object_store::Error::NotFound {
                                    path: path.to_string(),
                                    source: "not found".into(),
                                });
                            }
                            Ok(path)
                        }
                    })
                    .boxed()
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
                if prefix == self.denied.as_ref() {
                    return Err(object_store::Error::Generic {
                        store: "HnsStore",
                        source: "list denied".into(),
                    });
                }
                let mut objects = Vec::new();
                let mut common_prefixes = Vec::new();
                for (path, entry) in self.entries.lock().await.iter() {
                    if path.parent().as_ref() != prefix {
                        continue;
                    }
                    match entry {
                        Entry::Dir => common_prefixes.push(path.clone()),
                        Entry::File => objects.push(ObjectMeta {
                            location: path.clone(),
                            last_modified: Default::default(),
                            size: 1,
                            e_tag: None,
                            version: None,
                        }),
                    }
                }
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

        let entries = Arc::new(Mutex::new(BTreeMap::from([
            (Path::from("wh"), Entry::Dir),
            (Path::from("wh/tbl"), Entry::Dir),
            (Path::from("wh/tbl/log"), Entry::Dir),
            (Path::from("wh/tbl/log/commit.json"), Entry::File),
            (Path::from("wh/tbl/empty"), Entry::Dir),
            (Path::from("wh/tbl/empty/nested"), Entry::Dir),
            (Path::from("wh/tbl/part.parquet"), Entry::File),
            (Path::from("wh/tbl_other"), Entry::Dir),
            (Path::from("wh/tbl_other/keep.parquet"), Entry::File),
        ])));
        let prefix = Path::from("wh/tbl");
        let mut store = HnsStore {
            entries,
            denied: Some(prefix.clone()),
        };
        let file = Path::from("wh/tbl/part.parquet");
        assert!(matches!(
            delete_object_store_directory(&store, &prefix).await,
            Err(DeleteDirectoryError::BeforeDelete(_))
        ));
        assert!(store.entries.lock().await.contains_key(&file));
        store.denied = Some(Path::from("wh/tbl/log"));
        assert!(matches!(
            delete_object_store_directory(&store, &prefix).await,
            Err(DeleteDirectoryError::AfterDeleteAttempt(_))
        ));
        assert!(!store.entries.lock().await.contains_key(&file));
        store.denied = None;
        assert!(matches!(
            delete_object_store_directory(&store, &Path::ROOT).await,
            Err(DeleteDirectoryError::BeforeDelete(DataFusionError::Plan(_)))
        ));
        delete_object_store_directory(&store, &prefix).await?;
        delete_object_store_directory(&store, &prefix).await?;
        assert_eq!(
            *store.entries.lock().await,
            BTreeMap::from([
                (Path::from("wh"), Entry::Dir),
                (Path::from("wh/tbl_other"), Entry::Dir),
                (Path::from("wh/tbl_other/keep.parquet"), Entry::File),
            ])
        );
        Ok(())
    }
}
