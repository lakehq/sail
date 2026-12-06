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

fn windows_drive_path_to_file_url(path: &str) -> Option<Result<Url>> {
    let &[drive, b':', sep, ..] = path.as_bytes() else {
        return None;
    };
    if !drive.is_ascii_alphabetic() || !matches!(sep, b'/' | b'\\') {
        return None;
    }
    let rest = path.get(3..)?;
    let mut normalized = Vec::new();
    for segment in rest.split(['/', '\\']) {
        match segment {
            "" | "." => {}
            ".." => {
                normalized.pop();
            }
            segment => normalized.push(segment),
        }
    }
    let mut url = match Url::parse(&format!("file:///{}:/", drive as char)) {
        Ok(url) => url,
        Err(error) => {
            return Some(Err(DataFusionError::Plan(format!(
                "Invalid object store location '{path}': {error}"
            ))));
        }
    };
    {
        let Ok(mut segments) = url.path_segments_mut() else {
            return Some(Err(DataFusionError::Plan(format!(
                "Object store location cannot be a base URL: {path}"
            ))));
        };
        segments.pop_if_empty();
        segments.extend(normalized);
    }
    Some(Url::parse(url.as_str()).map_err(|error| {
        DataFusionError::Plan(format!("Invalid object store location '{path}': {error}"))
    }))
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
///
/// Duplicate separators (such as `//`) and dot segments (`.` / `..`) are normalized via
/// `Url::from_file_path` and URL re-parsing so the resulting prefix matches listing cache keys.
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
    let display = path.to_string_lossy();
    let url = file_url_from_local_path(&abs, &display)?;
    url_to_object_store_path(&url)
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
    } else if let Some(result) = windows_drive_path_to_file_url(location) {
        result?
    } else {
        match Url::parse(location) {
            Ok(url) if url.scheme().len() > 1 => {
                if url.cannot_be_a_base() {
                    return Err(DataFusionError::Plan(format!(
                        "Object store location cannot be a base URL: {location}"
                    )));
                }
                url
            }
            Ok(_) | Err(url::ParseError::RelativeUrlWithoutBase) => {
                let joined = std::env::current_dir()?.join(location);
                file_url_from_local_path(&joined, location)?
            }
            Err(error) => {
                return Err(DataFusionError::Plan(format!(
                    "Invalid object store location '{location}': {error}"
                )));
            }
        }
    };

    url_to_object_store_path(&url)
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

        // Windows drive-letter paths match `file:///C:/...` URLs, including special characters
        // (`#`, `?`, `%`, spaces) and dot segments.
        let (win_url_form, win_url_prefix) = parse_object_store_location("file:///C:/tmp/t")?;
        let (win_path_form, win_path_prefix) = parse_object_store_location(r"C:\tmp\t")?;
        assert_eq!(win_url_form, file_store);
        assert_eq!(win_path_form, file_store);
        assert_eq!(win_url_prefix, win_path_prefix);

        let (win_special_url, win_special_prefix) =
            parse_object_store_location(r"C:\tmp\a\..\my dir\a#b?c%20d")?;
        let (win_special_file_url, win_special_file_prefix) =
            parse_object_store_location("file:///C:/tmp/my%20dir/a%23b%3Fc%2520d")?;
        let expected_win_listing = ListingTableUrl::try_new(
            Url::parse("file:///C:/tmp/my%20dir/a%23b%3Fc%2520d")
                .map_err(|error| DataFusionError::Plan(error.to_string()))?,
            None,
        )?;
        assert_eq!(win_special_url, file_store);
        assert_eq!(win_special_file_url, file_store);
        assert_eq!(win_special_prefix, win_special_file_prefix);
        assert_eq!(win_special_prefix, *expected_win_listing.prefix());
        assert_eq!(win_special_prefix.as_ref(), "C:/tmp/my dir/a#b?c%20d");

        // Local filesystem paths with duplicate slashes and dot segments normalize cleanly.
        let (dup_url, dup_prefix) =
            parse_local_object_store_path(std::path::Path::new("/tmp/warehouse//sub/..//table"))?;
        assert_eq!(dup_url, file_store);
        assert_eq!(dup_prefix, Path::from("tmp/warehouse/table"));
        assert!(parse_local_object_store_path(std::path::Path::new("")).is_err());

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

        // Invalid and malformed URLs return errors cleanly instead of falling back to local paths.
        for bad in [
            "",
            "urn:foo",
            "s3://[bad/path",
            "http://:bad/path",
            "file://[bad/path",
        ] {
            assert!(
                parse_object_store_location(bad).is_err(),
                "expected error for malformed location: {bad}"
            );
        }
        Ok(())
    }

    #[test]
    fn duplicate_slashes_in_urls_normalize_for_parse_and_resolve() -> Result<()> {
        let runtime_env = RuntimeEnv::default();
        let memory_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        runtime_env.register_object_store(
            &Url::parse("memory:///")
                .map_err(|error| DataFusionError::External(Box::new(error)))?,
            Arc::clone(&memory_store),
        );
        runtime_env.register_object_store(
            &Url::parse("s3://bucket")
                .map_err(|error| DataFusionError::External(Box::new(error)))?,
            memory_store,
        );

        let file_store = ObjectStoreUrl::local_filesystem();
        let s3_store = ObjectStoreUrl::parse("s3://bucket")?;
        let mem_store = ObjectStoreUrl::parse("memory://")?;

        let cases = [
            ("file:///tmp/wh//table", &file_store, "tmp/wh/table"),
            ("file:///tmp/wh/table//", &file_store, "tmp/wh/table"),
            ("s3://bucket/wh//table", &s3_store, "wh/table"),
            ("s3://bucket/checkpoint//", &s3_store, "checkpoint"),
            ("memory:///checkpoint//", &mem_store, "checkpoint"),
        ];

        for (location, expected_store, expected_prefix) in cases {
            let expected = Path::from(expected_prefix);

            let (parsed_store, parsed_prefix) = parse_object_store_location(location)?;
            assert_eq!(parsed_store, *expected_store, "parse store: {location}");
            assert_eq!(parsed_prefix, expected, "parse prefix: {location}");

            let resolved = resolve_object_store_path(&runtime_env, location)?;
            assert_eq!(
                resolved.object_store_url(),
                expected_store,
                "resolve store: {location}"
            );
            assert_eq!(resolved.prefix(), &expected, "resolve prefix: {location}");
        }

        // Percent-encoded slashes (`%2F`, `%252F`) are not collapsed as literal slashes and
        // match `ListingTableUrl::parse` identically.
        assert_eq!(
            collapse_consecutive_slashes("/wh/p=a%2Fb/p=c%252Fd"),
            Cow::Borrowed("/wh/p=a%2Fb/p=c%252Fd")
        );
        for (dup, canonical) in [
            ("s3://bucket/wh//p=a%2Fb", "s3://bucket/wh/p=a%2Fb/"),
            ("s3://bucket/wh//p=a%252Fb", "s3://bucket/wh/p=a%252Fb/"),
        ] {
            let (encoded_store, encoded_prefix) = parse_object_store_location(dup)?;
            let expected_listing = ListingTableUrl::parse(canonical)?;
            assert_eq!(encoded_store, s3_store, "dup={dup}");
            assert_eq!(encoded_prefix, *expected_listing.prefix(), "dup={dup}");
        }
        Ok(())
    }
}
