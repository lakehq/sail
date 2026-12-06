// SPDX-License-Identifier: Apache-2.0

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

fn windows_drive_path_to_file_url(path: &str) -> Option<Url> {
    let [drive, b':', sep, ..] = path.as_bytes() else {
        return None;
    };
    if !drive.is_ascii_alphabetic() || !matches!(sep, b'/' | b'\\') {
        return None;
    }
    let normalized = path.replace('\\', "/");
    Url::parse(&format!("file:///{normalized}")).ok()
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

/// Resolves a catalog or table location string (URL, bare absolute path, Windows drive path,
/// or relative local path) into the `(ObjectStoreUrl, Path)` pair used by listing reads.
pub fn parse_object_store_location(location: &str) -> Result<(ObjectStoreUrl, Path)> {
    if location.is_empty() {
        return Err(DataFusionError::Plan(
            "Object store location cannot be empty".to_string(),
        ));
    }

    let url = if std::path::Path::new(location).is_absolute() {
        file_url_from_local_path(std::path::Path::new(location), location)?
    } else if let Some(url) = windows_drive_path_to_file_url(location) {
        url
    } else if let Some(url) = Url::parse(location)
        .ok()
        .filter(|url| url.scheme().len() > 1)
    {
        if url.cannot_be_a_base() {
            return Err(DataFusionError::Plan(format!(
                "Object store location cannot be a base URL: {location}"
            )));
        }
        url
    } else {
        let joined = std::env::current_dir()?.join(location);
        file_url_from_local_path(&joined, location)?
    };

    let object_store_url =
        ObjectStoreUrl::parse(&url[Position::BeforeScheme..Position::BeforePath])?;
    let prefix = Path::from_url_path(url.path())
        .map_err(|error| DataFusionError::ObjectStore(Box::new(error.into())))?;
    Ok((object_store_url, prefix))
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
        Ok(())
    }

    #[test]
    fn resolve_object_store_path_handles_memory_root() -> Result<()> {
        let runtime_env = RuntimeEnv::default();
        runtime_env.register_object_store(
            &Url::parse("memory:///")
                .map_err(|error| DataFusionError::External(Box::new(error)))?,
            Arc::new(InMemory::new()),
        );
        let resolved = resolve_object_store_path(&runtime_env, "memory:///")?;
        assert_eq!(
            resolved.object_store_url(),
            &ObjectStoreUrl::parse("memory://")?
        );
        assert_eq!(resolved.prefix(), &Path::default());
        Ok(())
    }

    #[test]
    fn parse_object_store_location_handles_all_spellings() -> Result<()> {
        let file_store = ObjectStoreUrl::local_filesystem();

        // Bare absolute path with spaces matches percent-encoded `file:///` URL.
        let (bare_spaces_url, bare_spaces_prefix) =
            parse_object_store_location("/tmp/my dir/table")?;
        let (encoded_url, encoded_prefix) =
            parse_object_store_location("file:///tmp/my%20dir/table")?;
        assert_eq!(bare_spaces_url, file_store);
        assert_eq!(encoded_url, file_store);
        assert_eq!(bare_spaces_prefix, encoded_prefix);
        assert_eq!(
            bare_spaces_prefix,
            Path::from_iter(["tmp", "my dir", "table"])
        );

        // Bare absolute path with literal `%20`, glob chars, and dot segments matches
        // `ListingTableUrl::try_new` without glob splitting or double decoding.
        let (lit_url, lit_prefix) = parse_object_store_location("/tmp/a/../my%20dir/[x]?*/table")?;
        let expected_lit_listing = ListingTableUrl::try_new(
            Url::from_file_path("/tmp/my%20dir/[x]?*/table")
                .map_err(|()| DataFusionError::Plan("invalid path".to_string()))?,
            None,
        )?;
        assert_eq!(lit_url, file_store);
        assert_eq!(lit_prefix, *expected_lit_listing.prefix());
        assert_eq!(lit_prefix.as_ref(), "tmp/my%20dir/[x]?*/table");
        assert_ne!(lit_prefix, encoded_prefix);

        // Bare relative path resolves against the current working directory.
        let (rel_url, rel_prefix) = parse_object_store_location("spark-warehouse/sub/../t")?;
        let expected_abs = std::env::current_dir()?.join("spark-warehouse/t");
        let expected_abs_str = expected_abs.to_string_lossy();
        let (expected_url, expected_prefix) = parse_object_store_location(&expected_abs_str)?;
        assert_eq!(rel_url, file_store);
        assert_eq!(rel_url, expected_url);
        assert_eq!(rel_prefix, expected_prefix);

        // Equivalent `file:` URL spellings normalize identically.
        for spelling in [
            "file:///tmp/t",
            "file:///tmp/t/",
            "file://localhost/tmp/t",
            "FILE:///tmp/t",
            "file:/tmp/t",
        ] {
            let (store_url, prefix) = parse_object_store_location(spelling)?;
            assert_eq!(store_url, file_store, "spelling={spelling}");
            assert_eq!(prefix, Path::from("tmp/t"), "spelling={spelling}");
        }

        // Windows drive-letter paths match `file:///C:/...` URLs.
        let (win_url_form, win_url_prefix) = parse_object_store_location("file:///C:/tmp/t")?;
        let (win_path_form, win_path_prefix) = parse_object_store_location(r"C:\tmp\t")?;
        assert_eq!(win_url_form, file_store);
        assert_eq!(win_path_form, file_store);
        assert_eq!(win_url_prefix, win_path_prefix);

        // S3 bucket with prefix and bare bucket root match `ListingTableUrl::parse`.
        let (s3_url, s3_prefix) = parse_object_store_location("s3://bucket/prefix")?;
        let s3_listing = ListingTableUrl::parse("s3://bucket/prefix/")?;
        assert_eq!(s3_url, s3_listing.object_store());
        assert_eq!(s3_prefix, *s3_listing.prefix());

        let (s3_root_url, s3_root_prefix) = parse_object_store_location("s3://bucket")?;
        let s3_root_listing = ListingTableUrl::parse("s3://bucket/")?;
        assert_eq!(s3_root_url, s3_root_listing.object_store());
        assert_eq!(s3_root_prefix, Path::default());

        // Memory store with prefix and root `memory:///`.
        let (mem_url, mem_prefix) = parse_object_store_location("memory:///warehouse/t")?;
        let mem_listing = ListingTableUrl::parse("memory:///warehouse/t/")?;
        assert_eq!(mem_url, mem_listing.object_store());
        assert_eq!(mem_prefix, *mem_listing.prefix());

        let (mem_root_url, mem_root_prefix) = parse_object_store_location("memory:///")?;
        assert_eq!(mem_root_url, ObjectStoreUrl::parse("memory://")?);
        assert_eq!(mem_root_prefix, Path::default());

        // Invalid inputs return errors cleanly without panicking.
        assert!(parse_object_store_location("").is_err());
        assert!(parse_object_store_location("urn:foo").is_err());
        Ok(())
    }
}
