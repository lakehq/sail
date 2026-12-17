// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;

use lazy_static::lazy_static;
use regex::Regex;

use crate::error::{CatalogError, CatalogResult};
use crate::provider::Namespace;

lazy_static! {
    static ref VALID_IDENTIFIER_REGEX: Regex = {
        #[expect(clippy::unwrap_used)]
        Regex::new(r"^[a-zA-Z_][a-zA-Z0-9_]*$").unwrap()
    };
}

// Translation of Spark's `filterPattern` function.
// Only '*' and '|' are allowed as wildcards, others will follow regular expression convention.
// Will do a case-insensitive match, and white spaces on both ends will be ignored.
pub fn filter_pattern(names: Vec<&str>, pattern: Option<&str>) -> Vec<String> {
    let pattern = match pattern {
        Some(pattern) => pattern.to_string(),
        None => return names.iter().map(|&s| s.to_string()).collect(),
    };

    let mut func_names: Vec<String> = Vec::new();
    let patterns: Vec<&str> = pattern.trim().split('|').collect();

    for sub_pattern in patterns {
        let regex_pattern = format!("(?i)^{}$", sub_pattern.replace('*', ".*"));
        match Regex::new(&regex_pattern) {
            Ok(regex) => {
                for &name in &names {
                    let name = name.to_string();
                    if regex.is_match(&name) && !func_names.contains(&name) {
                        func_names.push(name);
                    }
                }
            }
            Err(_) => {
                // The Spark implementation ignores pattern syntax errors, so we do the same.
            }
        }
    }

    func_names
}

pub fn match_pattern(name: &str, pattern: Option<&str>) -> bool {
    !filter_pattern(vec![name], pattern).is_empty()
}

pub fn quote_name_if_needed(name: &str) -> String {
    if VALID_IDENTIFIER_REGEX.is_match(name) {
        name.to_string()
    } else {
        format!("`{}`", name.replace('`', "``"))
    }
}

pub fn quote_names_if_needed<T: AsRef<str>>(names: &[T]) -> String {
    names
        .iter()
        .map(|name| quote_name_if_needed(name.as_ref()))
        .collect::<Vec<_>>()
        .join(".")
}

pub fn quote_namespace_if_needed(namespace: &Namespace) -> String {
    let mut quoted = quote_name_if_needed(&namespace.head);
    for part in &namespace.tail {
        quoted.push('.');
        quoted.push_str(&quote_name_if_needed(part));
    }
    quoted
}

/// Splits a fully qualified table name (`[catalog, database..., table]`) into its
/// `(catalog, database, table)` components.
pub fn split_fqn_table(table: &[String]) -> CatalogResult<(&str, Namespace, &str)> {
    let [catalog, db @ .., name] = table else {
        return Err(CatalogError::Internal(format!(
            "expected fully qualified table name [catalog, database..., table], got: {table:?}"
        )));
    };
    if db.is_empty() {
        return Err(CatalogError::Internal(format!(
            "expected fully qualified table name [catalog, database..., table], got: {table:?}"
        )));
    }
    let database = Namespace::try_from(db.to_vec())?;
    Ok((catalog.as_str(), database, name.as_str()))
}

/// Resolve a second registration for the PURGE overlap check only. Never use
/// this fallback to choose a deletion target.
pub fn resolve_purge_reference(location: &str) -> CatalogResult<Option<std::path::PathBuf>> {
    // An empty file source scans the current working directory.
    let location = if location.is_empty() { "." } else { location };
    resolve_local_table_dir(location, "DROP TABLE PURGE").or_else(|error| {
        // A non-local file authority may be unsupported on this platform.
        // Protect the corresponding local path if it could alias the target.
        if let Ok(mut url) = url::Url::parse(location)
            && url.scheme() == "file"
            && url.host_str().is_some()
            && url.set_host(Some("localhost")).is_ok()
            && let Ok(path) = url.to_file_path()
        {
            return Ok(Some(path));
        }
        Err(error)
    })
}

pub fn get_property(properties: &HashMap<String, String>, key: &str) -> Option<String> {
    properties
        .iter()
        .find(|(k, _)| k.trim().to_lowercase() == key.trim().to_lowercase())
        .map(|(_, v)| v.clone())
}

/// Resolves a table location URI or filesystem path to a local directory path.
/// Returns `Ok(None)` for remote URI schemes (such as `s3://`, `gs://`, `abfs://`).
pub fn resolve_local_table_dir(
    location: &str,
    operation: &str,
) -> CatalogResult<Option<std::path::PathBuf>> {
    if location
        .get(..5)
        .is_some_and(|scheme| scheme.eq_ignore_ascii_case("file:"))
    {
        let path = url::Url::parse(location)
            .ok()
            .and_then(|url| url.to_file_path().ok());
        return match path {
            Some(path) => Ok(Some(path)),
            None => Err(CatalogError::External(format!(
                "{operation} cannot resolve the table location {location} to a local path"
            ))),
        };
    }
    if location.split_once(':').is_some_and(|(scheme, _)| {
        scheme.len() > 1
            && scheme.starts_with(|c: char| c.is_ascii_alphabetic())
            && scheme
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.'))
    }) {
        return Ok(None);
    }
    if location.is_empty() {
        return Err(CatalogError::External(format!(
            "{operation} requires a non-empty table location"
        )));
    }
    let path = std::path::PathBuf::from(location);
    if path.is_absolute() {
        return Ok(Some(path));
    }
    let cwd = std::env::current_dir().map_err(|e| {
        CatalogError::External(format!("{operation} cannot resolve table location: {e}"))
    })?;
    Ok(Some(cwd.join(path)))
}

/// Collapse parent segments of an absolute local path before resolving symlinks,
/// matching the URL parsing used by file source reads and writes.
pub fn normalize_local_table_dir(path: std::path::PathBuf) -> std::path::PathBuf {
    use std::path::Component;

    if !path.components().any(|part| part == Component::ParentDir) {
        return path;
    }
    let mut normalized = std::path::PathBuf::new();
    for part in path.components() {
        if part == Component::ParentDir {
            normalized.pop();
        } else {
            normalized.push(part);
        }
    }
    normalized
}

/// Normalize a remote table or warehouse URL (decoding percent escapes,
/// collapsing `.` / `..` segments, repeated slashes, trailing slashes, and
/// storage scheme aliases) so equivalent remote prefixes compare equal.
/// Returns `None` for local paths or `file:` URLs.
pub fn normalize_remote_table_location(location: &str) -> Option<String> {
    let url = url::Url::parse(location).ok()?;
    if url.scheme().eq_ignore_ascii_case("file") {
        return None;
    }
    let (scheme, authority) = sail_object_store::canonical_object_store_key(&url);
    let mut segments: Vec<String> = Vec::new();
    for raw in url.path().split('/') {
        let decoded = percent_encoding::percent_decode_str(raw)
            .decode_utf8()
            .ok()?;
        for segment in decoded.split('/') {
            if segment.is_empty() || segment == "." {
                continue;
            }
            if segment == ".." {
                segments.pop();
            } else {
                segments.push(segment.to_string());
            }
        }
    }
    let mut normalized = format!("{scheme}://{authority}");
    if !segments.is_empty() {
        normalized.push('/');
        normalized.push_str(&segments.join("/"));
    }
    if let Some(query) = url.query() {
        normalized.push('?');
        normalized.push_str(query);
    }
    Some(normalized)
}

#[derive(Debug)]
pub struct LocalIcebergMetadata {
    pub location: Option<String>,
    pub properties: std::collections::HashMap<String, String>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum IcebergMetadataCodec {
    None,
    Gzip,
}

fn parse_iceberg_metadata_file_name(file_name: &str) -> Option<(i32, IcebergMetadataCodec)> {
    let (stem, codec) = if let Some(stem) = file_name.strip_suffix(".metadata.json.gz") {
        (stem, IcebergMetadataCodec::Gzip)
    } else {
        let stem = file_name.strip_suffix(".metadata.json")?;
        if let Some(stem) = stem.strip_suffix(".gz") {
            (stem, IcebergMetadataCodec::Gzip)
        } else {
            (stem, IcebergMetadataCodec::None)
        }
    };
    let version = if let Some(version) = stem.strip_prefix('v') {
        version.parse::<i32>().ok()?
    } else {
        stem.split_once('-')?.0.parse::<i32>().ok()?
    };
    Some((version, codec))
}

fn decode_iceberg_metadata_bytes(
    raw: Vec<u8>,
    codec: IcebergMetadataCodec,
    label: &str,
) -> CatalogResult<Vec<u8>> {
    match codec {
        IcebergMetadataCodec::None => Ok(raw),
        IcebergMetadataCodec::Gzip => {
            use std::io::Read;

            let mut decoder = flate2::read::GzDecoder::new(raw.as_slice());
            let mut out = Vec::new();
            decoder.read_to_end(&mut out).map_err(|e| {
                CatalogError::External(format!(
                    "failed to decompress Iceberg metadata {label}: {e}"
                ))
            })?;
            Ok(out)
        }
    }
}

fn parse_iceberg_metadata_json(bytes: &[u8], label: &str) -> CatalogResult<LocalIcebergMetadata> {
    let json: serde_json::Value = serde_json::from_slice(bytes).map_err(|e| {
        CatalogError::External(format!("failed to parse Iceberg metadata {label}: {e}"))
    })?;
    let location = json
        .get("location")
        .and_then(|v| v.as_str())
        .map(str::to_owned);
    let mut properties = std::collections::HashMap::new();
    if let Some(obj) = json.get("properties").and_then(|v| v.as_object()) {
        for (k, v) in obj {
            if let Some(s) = v.as_str() {
                properties.insert(k.clone(), s.to_owned());
            }
        }
    }
    Ok(LocalIcebergMetadata {
        location,
        properties,
    })
}

fn decode_iceberg_metadata_file(
    path: &std::path::Path,
    codec: IcebergMetadataCodec,
) -> CatalogResult<Vec<u8>> {
    let label = path.display().to_string();
    let raw = std::fs::read(path).map_err(|e| {
        CatalogError::External(format!("failed to read Iceberg metadata {label}: {e}"))
    })?;
    decode_iceberg_metadata_bytes(raw, codec, &label)
}

/// Discover and read the current Iceberg table metadata JSON's `properties` and
/// `location` from a storage-discovered local table directory.
///
/// Mirrors `sail-iceberg/src/table/metadata_loader.rs`: scans `metadata/` for
/// the highest-version metadata file (supporting `.metadata.json`,
/// `.gz.metadata.json`, and `.metadata.json.gz`) without trusting stale
/// `version-hint.text` or stale catalog pointers.
pub fn read_local_iceberg_metadata_properties(
    table_dir: &std::path::Path,
) -> CatalogResult<Option<LocalIcebergMetadata>> {
    let mut best: Option<(i32, String, std::path::PathBuf, IcebergMetadataCodec)> = None;
    let meta_dir = table_dir.join("metadata");
    if let Ok(entries) = std::fs::read_dir(&meta_dir) {
        for entry in entries.flatten() {
            let path = entry.path();
            if !path.is_file() {
                continue;
            }
            let Some(file_name) = path.file_name().and_then(|n| n.to_str()) else {
                continue;
            };
            let Some((version, codec)) = parse_iceberg_metadata_file_name(file_name) else {
                continue;
            };
            let replace = match &best {
                None => true,
                Some((best_ver, best_name, _, _)) => {
                    version > *best_ver || (version == *best_ver && file_name > best_name.as_str())
                }
            };
            if replace {
                best = Some((version, file_name.to_owned(), path, codec));
            }
        }
    }

    let Some((_, _, path, codec)) = best else {
        return Ok(None);
    };
    let bytes = decode_iceberg_metadata_file(&path, codec)?;
    let label = path.display().to_string();
    Ok(Some(parse_iceberg_metadata_json(&bytes, &label)?))
}

/// Discover and read the current Iceberg table metadata JSON's `properties` and
/// `location` from a remote object-store table prefix.
pub async fn read_remote_iceberg_metadata_properties(
    store: &std::sync::Arc<dyn object_store::ObjectStore>,
    table_prefix: &object_store::path::Path,
) -> CatalogResult<Option<LocalIcebergMetadata>> {
    use futures::TryStreamExt;
    use object_store::ObjectStoreExt;

    let meta_prefix = table_prefix.clone().join("metadata");
    let meta_depth = meta_prefix.parts().count();
    for attempt in 0..2 {
        let mut saw_metadata_entries = false;
        let mut best: Option<(i32, String, object_store::path::Path, IcebergMetadataCodec)> = None;
        let mut stream = store.list(Some(&meta_prefix));
        loop {
            match stream.try_next().await {
                Ok(Some(meta)) => {
                    if !meta.location.prefix_matches(&meta_prefix) {
                        continue;
                    }
                    saw_metadata_entries = true;
                    if meta.location.parts().count() != meta_depth + 1 {
                        continue;
                    }
                    let Some(file_name) = meta.location.filename() else {
                        continue;
                    };
                    let Some((version, codec)) = parse_iceberg_metadata_file_name(file_name) else {
                        continue;
                    };
                    let replace = match &best {
                        None => true,
                        Some((best_ver, best_name, _, _)) => {
                            version > *best_ver
                                || (version == *best_ver && file_name > best_name.as_str())
                        }
                    };
                    if replace {
                        best = Some((version, file_name.to_owned(), meta.location, codec));
                    }
                }
                Ok(None) => break,
                Err(object_store::Error::NotFound { .. }) => {
                    return if attempt == 0 {
                        Ok(None)
                    } else {
                        Err(CatalogError::InvalidArgument(
                            "Cannot verify Iceberg GC policy".into(),
                        ))
                    };
                }
                Err(e) => {
                    return Err(CatalogError::External(format!(
                        "failed to list Iceberg metadata under {meta_prefix}: {e}"
                    )));
                }
            }
        }

        let Some((_, _, path, codec)) = best else {
            return if saw_metadata_entries || attempt > 0 {
                Err(CatalogError::InvalidArgument(
                    "Cannot verify Iceberg GC policy".into(),
                ))
            } else {
                Ok(None)
            };
        };
        let label = path.to_string();
        let raw = match store.get(&path).await {
            Ok(result) => result
                .bytes()
                .await
                .map_err(|e| {
                    CatalogError::External(format!("failed to read Iceberg metadata {label}: {e}"))
                })?
                .to_vec(),
            Err(object_store::Error::NotFound { .. }) if attempt == 0 => continue,
            Err(e) => {
                return Err(CatalogError::External(format!(
                    "failed to read Iceberg metadata {label}: {e}"
                )));
            }
        };
        let bytes = decode_iceberg_metadata_bytes(raw, codec, &label)?;
        return Ok(Some(parse_iceberg_metadata_json(&bytes, &label)?));
    }
    Err(CatalogError::InvalidArgument(
        "Cannot verify Iceberg GC policy".into(),
    ))
}

/// Returns the canonical `scheme://authority` prefix of a normalized remote location
/// produced by [`normalize_remote_table_location`].
pub fn remote_location_store_root(normalized: &str) -> Option<&str> {
    let scheme_end = normalized.find("://")?;
    let rest = &normalized[scheme_end + 3..];
    let auth_end = rest.find(['/', '?']).unwrap_or(rest.len());
    Some(&normalized[..scheme_end + 3 + auth_end])
}

/// Checks whether normalized remote location `candidate` equals `prefix` or is
/// nested underneath `prefix` on a path-segment boundary.
pub fn remote_location_prefix_matches(prefix: &str, candidate: &str) -> bool {
    let prefix = prefix.split_once('?').map_or(prefix, |(base, _)| base);
    let candidate = candidate
        .split_once('?')
        .map_or(candidate, |(base, _)| base);
    candidate == prefix
        || candidate
            .strip_prefix(prefix)
            .is_some_and(|rest| rest.starts_with('/'))
}

fn has_url_scheme(value: &str) -> bool {
    value.split_once(':').is_some_and(|(scheme, _)| {
        scheme.len() > 1
            && scheme.starts_with(|c: char| c.is_ascii_alphabetic())
            && scheme
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.'))
    })
}

/// Extract out-of-root Iceberg data/metadata paths referenced by table properties,
/// resolving relative paths against `table_dir` using the writer's rules.
pub fn iceberg_protected_paths_from_properties<'a, I>(
    properties: I,
    table_dir: Option<&std::path::Path>,
) -> Vec<String>
where
    I: IntoIterator<Item = (&'a str, &'a str)>,
{
    let mut paths = Vec::new();
    for (key, value) in properties {
        let trimmed = value.trim();
        if trimmed.is_empty() {
            continue;
        }
        if key.eq_ignore_ascii_case("write.data.path")
            || key.eq_ignore_ascii_case("write.folder-storage.path")
            || key.eq_ignore_ascii_case("write.metadata.path")
            || key.eq_ignore_ascii_case("metadata_location")
            || key.eq_ignore_ascii_case("previous_metadata_location")
        {
            if has_url_scheme(trimmed) || std::path::Path::new(trimmed).is_absolute() {
                paths.push(trimmed.to_owned());
            } else if let Some(base) = table_dir {
                let normalized = normalize_local_table_dir(base.join(trimmed.replace('\\', "/")));
                paths.push(normalized.to_string_lossy().into_owned());
            } else {
                paths.push(trimmed.to_owned());
            }
        }
    }
    paths
}

/// Extract out-of-root Iceberg data/metadata paths referenced by remote table properties,
/// resolving relative paths against `table_location` using the Iceberg writer's URL rules.
pub fn iceberg_protected_paths_from_remote_properties<'a, I>(
    properties: I,
    table_location: Option<&str>,
) -> Vec<String>
where
    I: IntoIterator<Item = (&'a str, &'a str)>,
{
    let base_url = table_location
        .and_then(|loc| url::Url::parse(loc).ok())
        .map(|mut url| {
            if !url.path().ends_with('/') {
                url.set_path(&format!("{}/", url.path()));
            }
            url
        });
    let mut paths = Vec::new();
    for (key, value) in properties {
        let trimmed = value.trim();
        if trimmed.is_empty() {
            continue;
        }
        if key.eq_ignore_ascii_case("write.data.path")
            || key.eq_ignore_ascii_case("write.folder-storage.path")
            || key.eq_ignore_ascii_case("write.metadata.path")
            || key.eq_ignore_ascii_case("metadata_location")
            || key.eq_ignore_ascii_case("previous_metadata_location")
        {
            if has_url_scheme(trimmed) {
                paths.push(trimmed.to_owned());
            } else if let Some(base) = &base_url {
                let normalized = trimmed.replace('\\', "/");
                if let Ok(joined) = base.join(&normalized) {
                    paths.push(joined.to_string());
                } else {
                    paths.push(trimmed.to_owned());
                }
            } else {
                paths.push(trimmed.to_owned());
            }
        }
    }
    paths
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;

    #[test]
    fn normalize_remote_table_location_unifies_store_scheme_aliases() {
        assert_eq!(
            normalize_remote_table_location("wasbs://container@acct/wh/table/"),
            normalize_remote_table_location("abfss://container@acct/wh/table")
        );
        assert_eq!(
            normalize_remote_table_location("wasb://container@acct/wh/table"),
            normalize_remote_table_location("abfs://container@acct/wh/table")
        );
        assert_eq!(
            normalize_remote_table_location("s3a://bucket/wh/table"),
            normalize_remote_table_location("s3://bucket/wh/table")
        );
        assert_eq!(
            normalize_remote_table_location("gcs://bucket/wh/table"),
            normalize_remote_table_location("gs://bucket/wh/table")
        );
    }

    #[test]
    fn iceberg_protected_paths_from_remote_properties_resolves_relative_paths() {
        let props = [
            ("write.data.path", "../shared"),
            ("write.metadata.path", "custom_meta"),
            ("write.folder-storage.path", "s3://bucket/elsewhere"),
        ];
        let paths = iceberg_protected_paths_from_remote_properties(
            props,
            Some("s3://bucket/wh/iceberg_tbl"),
        );
        assert_eq!(
            paths,
            vec![
                "s3://bucket/wh/shared".to_string(),
                "s3://bucket/wh/iceberg_tbl/custom_meta".to_string(),
                "s3://bucket/elsewhere".to_string(),
            ]
        );
    }

    #[tokio::test]
    async fn read_remote_iceberg_metadata_does_not_treat_missing_get_as_absent()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::fmt;

        use async_trait::async_trait;
        use futures::stream::{self, BoxStream};
        use object_store::path::Path as ObjectPath;
        use object_store::{
            CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
            ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult,
        };

        #[derive(Debug)]
        struct VanishingMetadataStore;

        impl fmt::Display for VanishingMetadataStore {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "VanishingMetadataStore")
            }
        }

        #[async_trait]
        impl ObjectStore for VanishingMetadataStore {
            async fn put_opts(
                &self,
                _location: &ObjectPath,
                _payload: PutPayload,
                _opts: PutOptions,
            ) -> object_store::Result<PutResult> {
                unimplemented!()
            }

            async fn put_multipart_opts(
                &self,
                _location: &ObjectPath,
                _opts: PutMultipartOptions,
            ) -> object_store::Result<Box<dyn MultipartUpload>> {
                unimplemented!()
            }

            async fn get_opts(
                &self,
                location: &ObjectPath,
                _options: GetOptions,
            ) -> object_store::Result<GetResult> {
                Err(object_store::Error::NotFound {
                    path: location.to_string(),
                    source: "vanished".into(),
                })
            }

            fn delete_stream(
                &self,
                _locations: BoxStream<'static, object_store::Result<ObjectPath>>,
            ) -> BoxStream<'static, object_store::Result<ObjectPath>> {
                unimplemented!()
            }

            fn list(
                &self,
                _prefix: Option<&ObjectPath>,
            ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
                Box::pin(stream::iter(vec![Ok(ObjectMeta {
                    location: ObjectPath::from("wh/tbl/metadata/v1.metadata.json"),
                    last_modified: Default::default(),
                    size: 10,
                    e_tag: None,
                    version: None,
                })]))
            }

            async fn list_with_delimiter(
                &self,
                _prefix: Option<&ObjectPath>,
            ) -> object_store::Result<ListResult> {
                unimplemented!()
            }

            async fn copy_opts(
                &self,
                _from: &ObjectPath,
                _to: &ObjectPath,
                _options: CopyOptions,
            ) -> object_store::Result<()> {
                unimplemented!()
            }
        }

        let store: Arc<dyn ObjectStore> = Arc::new(VanishingMetadataStore);
        let result =
            read_remote_iceberg_metadata_properties(&store, &ObjectPath::from("wh/tbl")).await;
        assert!(
            result.is_err(),
            "expected error when listed Iceberg metadata disappears before GET, got: {result:?}"
        );
        Ok(())
    }
}
