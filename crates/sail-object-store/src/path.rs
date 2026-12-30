// SPDX-License-Identifier: Apache-2.0

use std::borrow::Cow;
use std::sync::Arc;

use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion_common::{DataFusionError, Result};
use futures::StreamExt;
use object_store::ObjectStore;
use object_store::path::{Path, PathPart};
use percent_encoding::percent_decode_str;
use sail_common_datafusion::catalog::is_onelake_storage_host;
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

fn url_to_object_store_path(url: &Url) -> Result<(ObjectStoreUrl, Path)> {
    let object_store_url =
        ObjectStoreUrl::parse(&url[Position::BeforeScheme..Position::BeforePath])?;
    let path = collapse_consecutive_slashes(url.path());
    let prefix = Path::from_url_path(path.as_ref())
        .map_err(|error| DataFusionError::ObjectStore(Box::new(error.into())))?;
    Ok((object_store_url, prefix))
}

/// Returns the other DFS or Blob hostname for the same OneLake account and zone.
/// Private Link hosts using the dedicated `.onelake.` service have no pair.
pub fn onelake_paired_host(host: &str) -> Option<String> {
    if !is_onelake_storage_host(host) {
        return None;
    }
    let host = host.to_ascii_lowercase();
    let (account, service) = host
        .strip_suffix(".fabric.microsoft.com")?
        .rsplit_once('.')?;
    let paired = match service {
        "dfs" => "blob",
        "blob" => "dfs",
        _ => return None,
    };
    Some(format!("{account}.{paired}.fabric.microsoft.com"))
}

fn valid_onelake_workspace(workspace: &str) -> bool {
    !workspace.is_empty() && !workspace.contains('\\') && PathPart::parse(workspace).is_ok()
}

/// Returns the decoded workspace of a OneLake URL as a single object path segment.
pub fn onelake_workspace(url: &Url) -> object_store::Result<String> {
    let workspace = crate::azure::parse_onelake_url(url)?.container_name;
    if !valid_onelake_workspace(&workspace) {
        return Err(object_store::Error::Generic {
            store: "OneLake",
            source: "OneLake workspace must be a single path segment".into(),
        });
    }
    Ok(workspace)
}

/// Iceberg table roots and credential routes use literal object keys, including Hive escapes.
pub fn iceberg_url_to_object_path(url: &Url) -> Result<Path> {
    let raw_path = if url.scheme() == "file" && cfg!(windows) {
        // Normalize Windows drive/UNC paths without decoding literal partition escapes.
        let mut escaped = url.clone();
        escaped.set_path(&url.path().replace('%', "%25"));
        escaped
            .to_file_path()
            .map(|path| path.to_string_lossy().into_owned())
            .unwrap_or_else(|_| url.path().to_string())
    } else {
        url.path().to_string()
    };
    let normalized = raw_path.replace('\\', "/");
    parse_iceberg_object_path(url, normalized.trim_prefix('/'))
}

/// Parse a literal Iceberg path after the authority and its separating slash.
/// OneLake HTTPS puts the workspace in the first segment. Only that segment is URL-encoded.
pub fn parse_iceberg_object_path(url: &Url, path: &str) -> Result<Path> {
    if url.scheme() == "https" && crate::azure::is_onelake_url(url) && !path.is_empty() {
        let (workspace, key) = path.split_once('/').unwrap_or((path, ""));
        let workspace = percent_decode_str(workspace)
            .decode_utf8()
            .map_err(|e| DataFusionError::Plan(format!("Invalid OneLake workspace: {e}")))?;
        if !valid_onelake_workspace(&workspace) {
            return Err(DataFusionError::Plan(
                "OneLake workspace must be a single path segment".into(),
            ));
        }
        return Ok(Path::parse(format!("{workspace}/{key}"))?);
    }
    Ok(Path::parse(path)?)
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

    #[test]
    fn onelake_host_pairs_preserve_the_account_and_private_link_zone() {
        for account in ["onelake", "westus-onelake", "workspace.z28"] {
            let dfs = format!("{account}.dfs.fabric.microsoft.com");
            let blob = format!("{account}.blob.fabric.microsoft.com");
            assert_eq!(
                onelake_paired_host(&dfs.to_ascii_uppercase()),
                Some(blob.clone())
            );
            assert_eq!(onelake_paired_host(&blob), Some(dfs));
        }
        for host in [
            "workspace.z28.onelake.fabric.microsoft.com",
            "workspace.invalid.dfs.fabric.microsoft.com",
            "onelake.dfs.fabric.microsoft.com.example.org",
            "account.blob.core.windows.net",
        ] {
            assert_eq!(onelake_paired_host(host), None);
        }
    }

    #[test]
    fn iceberg_paths_decode_one_onelake_workspace_segment()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let base = "https://ws.z28.onelake.fabric.microsoft.com";
        for (workspace, decoded) in [("A%20B", "A B"), ("A%2520B", "A%20B")] {
            let url = Url::parse(&format!("{base}/{workspace}/lake/t%20name/key=a%2Fb/"))?;
            assert_eq!(onelake_workspace(&url)?, decoded);
            assert_eq!(
                iceberg_url_to_object_path(&url)?.as_ref(),
                format!("{decoded}/lake/t%20name/key=a%2Fb")
            );
        }
        for workspace in ["a%2Fb", "%2Fa", "a%5C", "%FF"] {
            let url = Url::parse(&format!("{base}/{workspace}/lake/t"))?;
            assert!(onelake_workspace(&url).is_err());
            assert!(iceberg_url_to_object_path(&url).is_err());
        }
        let url = Url::parse("https://example.org/A%20B/lake/t")?;
        assert_eq!(iceberg_url_to_object_path(&url)?.as_ref(), "A%20B/lake/t");
        Ok(())
    }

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
}
