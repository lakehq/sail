// SPDX-License-Identifier: Apache-2.0

use std::borrow::Cow;
use std::sync::Arc;

use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion_common::{DataFusionError, Result};
use futures::StreamExt;
use object_store::ObjectStore;
use object_store::path::Path;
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

// FIXME: Rewriting Azure/OneLake HTTPS URLs to `abfss://` here is a temporary workaround for
// `ObjectStoreUrl` stripping the container/workspace path segment. Look for a cleaner solution.
fn normalize_azure_https_url(url: &Url) -> Option<Url> {
    if url.scheme() != "https"
        || !url.username().is_empty()
        || url.password().is_some()
        || url.port().is_some()
    {
        return None;
    }
    let host = url.host_str()?;
    let target_host = if let Some(account) = host.strip_suffix(".blob.fabric.microsoft.com") {
        if account.is_empty() || account.contains('.') {
            return None;
        }
        format!("{account}.dfs.fabric.microsoft.com")
    } else if host.ends_with(".dfs.fabric.microsoft.com")
        || host.ends_with(".dfs.core.windows.net")
        || host.ends_with(".blob.core.windows.net")
    {
        host.to_string()
    } else {
        return None;
    };

    let trimmed = url.path().trim_start_matches('/');
    let (container, rest) = match trimmed.split_once('/') {
        Some((container, rest)) => (container, rest),
        None => (trimmed, ""),
    };
    if container.is_empty() {
        return None;
    }

    let mut rewritten = format!("abfss://{container}@{target_host}/{rest}");
    if let Some(query) = url.query() {
        rewritten.push('?');
        rewritten.push_str(query);
    }
    if let Some(fragment) = url.fragment() {
        rewritten.push('#');
        rewritten.push_str(fragment);
    }
    Url::parse(&rewritten).ok()
}

fn url_to_object_store_path(url: &Url) -> Result<(ObjectStoreUrl, Path)> {
    let normalized = normalize_azure_https_url(url);
    let url = normalized.as_ref().unwrap_or(url);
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

    #[test]
    fn parse_object_store_location_normalizes_azure_and_onelake_https_urls() -> Result<()> {
        let (store, prefix) = parse_object_store_location(
            "https://onelake.dfs.fabric.microsoft.com/ws-id/lh-id/Files/parquet_https",
        )?;
        assert_eq!(
            store.as_str(),
            "abfss://ws-id@onelake.dfs.fabric.microsoft.com/"
        );
        assert_eq!(prefix, Path::from("lh-id/Files/parquet_https"));

        let (blob_store, blob_prefix) = parse_object_store_location(
            "https://onelake.blob.fabric.microsoft.com/ws-id/lh-id/Files/data",
        )?;
        assert_eq!(
            blob_store.as_str(),
            "abfss://ws-id@onelake.dfs.fabric.microsoft.com/"
        );
        assert_eq!(blob_prefix, Path::from("lh-id/Files/data"));

        let (adls_store, adls_prefix) =
            parse_object_store_location("https://acct.dfs.core.windows.net/mycontainer/a/b")?;
        assert_eq!(
            adls_store.as_str(),
            "abfss://mycontainer@acct.dfs.core.windows.net/"
        );
        assert_eq!(adls_prefix, Path::from("a/b"));

        let (http_store, http_prefix) =
            parse_object_store_location("https://example.com/bucket/file.parquet")?;
        assert_eq!(http_store.as_str(), "https://example.com/");
        assert_eq!(http_prefix, Path::from("bucket/file.parquet"));

        let (pw_store, pw_prefix) = parse_object_store_location(
            "https://:secret@acct.dfs.core.windows.net/container/table/file",
        )?;
        assert_eq!(
            pw_store.as_str(),
            "https://:secret@acct.dfs.core.windows.net/"
        );
        assert_eq!(pw_prefix, Path::from("container/table/file"));
        Ok(())
    }
}
