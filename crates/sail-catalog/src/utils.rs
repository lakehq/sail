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

/// Match the catalog writer's URL literal syntax. Only HTTP(S) locations
/// interpret question marks and hashes as query and fragment delimiters.
pub fn catalog_literal_url(location: &str) -> std::borrow::Cow<'_, str> {
    use percent_encoding::{CONTROLS, utf8_percent_encode};

    let location = if has_url_scheme(location) {
        location.trim_start_matches(|c: char| c <= ' ')
    } else {
        location
    };
    if let Some((scheme, _)) = location.split_once(':')
        && (scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https"))
    {
        return location.into();
    }
    // Url::set_path keeps spaces but strips tabs and newlines.
    const LITERAL: &percent_encoding::AsciiSet = &CONTROLS.add(b' ').add(b'?').add(b'#');
    if location.contains(['\t', '\r', '\n']) {
        return utf8_percent_encode(&location.replace(['\t', '\r', '\n'], ""), LITERAL)
            .to_string()
            .into();
    }
    utf8_percent_encode(location, LITERAL).into()
}

/// Resolve a second registration for the PURGE overlap check only. Never use
/// this fallback to choose a deletion target.
pub fn resolve_purge_reference(location: &str) -> CatalogResult<Option<std::path::PathBuf>> {
    // An empty file source scans the current working directory.
    let location = if location.is_empty() { "." } else { location };
    resolve_local_table_dir(location, "DROP TABLE PURGE").or_else(|error| {
        // A non-local file authority may be unsupported on this platform.
        // Protect the corresponding local path if it could alias the target.
        if let Ok(mut url) = url::Url::parse(&catalog_literal_url(location))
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
    if let Some(scheme) = catalog_url_scheme(location) {
        if !scheme.eq_ignore_ascii_case("file") {
            return Ok(None);
        }
        let path = url::Url::parse(&catalog_literal_url(location))
            .ok()
            .and_then(|url| url.to_file_path().ok());
        return match path {
            Some(path) => Ok(Some(path)),
            None => Err(CatalogError::External(format!(
                "{operation} cannot resolve the table location {location} to a local path"
            ))),
        };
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

/// Check both a standalone object and its descendants before assigning a
/// managed location. A prefix listing alone can omit the exact object.
pub async fn occupied_remote_table_location(
    runtime: &datafusion::execution::runtime_env::RuntimeEnv,
    location: &str,
) -> datafusion_common::Result<bool> {
    use futures::TryStreamExt;
    use object_store::ObjectStoreExt;
    let resolved =
        sail_object_store::resolve_object_store_path(runtime, &catalog_literal_url(location))?;
    let store = resolved.store();
    let prefix = resolved.prefix();
    match store.head(prefix).await {
        Ok(_) => return Ok(true),
        Err(object_store::Error::NotFound { .. }) => {}
        Err(e) => return Err(e.into()),
    }
    match store.list(Some(prefix)).try_next().await {
        Ok(entry) => Ok(entry.is_some()),
        Err(object_store::Error::NotFound { .. }) => Ok(false),
        Err(e) => Err(e.into()),
    }
}

/// Normalize a remote table or warehouse URL (decoding percent escapes,
/// collapsing `.` / `..` segments, repeated slashes, trailing slashes, and
/// storage scheme aliases) so equivalent remote prefixes compare equal.
/// Returns `None` for local paths or `file:` URLs.
pub fn normalize_remote_table_location(location: &str) -> Option<String> {
    let url = url::Url::parse(&catalog_literal_url(location)).ok()?;
    if url.scheme().eq_ignore_ascii_case("file") {
        return None;
    }
    let (mut normalized, path) = sail_object_store::canonical_object_store_location(&url);
    let mut segments: Vec<String> = Vec::new();
    for raw in path.split('/') {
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
                segments.push(segment.replace('%', "%25").replace('?', "%3F"));
            }
        }
    }
    if !segments.is_empty() {
        normalized.push('/');
        normalized.push_str(&segments.join("/"));
    }
    Some(normalized)
}

#[derive(Debug)]
pub struct LocalIcebergMetadata {
    pub snapshot_metadata: Option<Vec<u8>>,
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
    let snapshot_metadata = json
        .get("snapshots")
        .and_then(|v| v.as_array())
        .filter(|snapshots| !snapshots.is_empty())
        .map(|_| bytes.to_vec());
    Ok(LocalIcebergMetadata {
        snapshot_metadata,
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

/// Normalize local dot segments without interpreting Hadoop filename characters as URL syntax.
pub fn iceberg_literal_file_url(raw_path: &str) -> Result<url::Url, url::ParseError> {
    let escaped = raw_path
        .replace('%', "%25")
        .replace('#', "%23")
        .replace('?', "%3F");
    #[cfg(unix)]
    let escaped = escaped.replace('\\', "%5C");
    url::Url::parse(&escaped)
}

/// Iceberg converts a table URL to an object key without decoding its
/// percent escapes. Protect that physical prefix when using catalog helpers.
pub fn iceberg_storage_location(location: &str) -> CatalogResult<String> {
    let mut url = if has_url_scheme(location) {
        url::Url::parse(&catalog_literal_url(location)).map_err(|_| metadata_error())?
    } else {
        let path = resolve_local_table_dir(location, "DROP TABLE")?.ok_or_else(metadata_error)?;
        url::Url::from_file_path(path).map_err(|_| metadata_error())?
    };
    url.set_path(&url.path().replace('%', "%25"));
    Ok(url.to_string())
}

/// A managed table may reuse its directory across formats only when both
/// writers address the same physical files.
pub fn same_iceberg_storage_location(
    file_location: &str,
    iceberg_location: &str,
) -> CatalogResult<bool> {
    let physical = iceberg_storage_location(iceberg_location)?;
    Ok(
        match resolve_local_table_dir(file_location, "REPLACE TABLE")? {
            Some(path) => {
                resolve_local_table_dir(&physical, "REPLACE TABLE")?.is_some_and(|other| {
                    normalize_local_table_dir(other) == normalize_local_table_dir(path)
                })
            }
            None => normalize_remote_table_location(file_location)
                .is_some_and(|path| normalize_remote_table_location(&physical) == Some(path)),
        },
    )
}

/// Catalog pointers identify a single committed file. Without a pointer,
/// discover versions in the configured directory or the default metadata path.
#[derive(Clone, Debug, Default)]
pub enum IcebergMetadataSource {
    #[default]
    Default,
    File {
        path: String,
        authoritative: bool,
    },
    Directory {
        path: String,
        required: bool,
    },
}

impl IcebergMetadataSource {
    pub fn from_properties(properties: &[(String, String)]) -> Self {
        use sail_common_datafusion::catalog::managed::{metadata_location_value, property_value};
        let props = properties.iter().map(|(k, v)| (k.as_str(), v.as_str()));
        if let Some(file) = metadata_location_value(props.clone()) {
            Self::File {
                path: file.trim().to_owned(),
                authoritative: sail_common_datafusion::catalog::iceberg::catalog_managed_iceberg_from_properties(properties),
            }
        } else if let Some(dir) =
            property_value(props, "write.metadata.path").filter(|v| !v.trim().is_empty())
        {
            Self::Directory {
                path: dir.trim().to_owned(),
                required: true,
            }
        } else {
            Self::Default
        }
    }

    // A registered table can store only manifests in metadata/. In that
    // case the explicit file or custom directory must supply the JSON.
    pub fn default_directory(&self) -> Self {
        match self {
            Self::Default => Self::Default,
            _ => Self::Directory {
                path: "metadata".into(),
                required: false,
            },
        }
    }

    // A second registration can advance the default metadata independently.
    // Snapshot imports may put only Avro manifests in write.metadata.path.
    // Always check explicit pointers and any JSON present in either directory.
    pub fn additional(self, found_default: bool) -> Option<Self> {
        match self {
            Self::Default => None,
            Self::Directory { path, .. } => Some(Self::Directory {
                path,
                required: !found_default,
            }),
            // LOCATION aliases follow the current storage metadata. Cached
            // pointers may refer to manifest lists removed by expire_snapshots.
            Self::File {
                authoritative: false,
                ..
            } if found_default => None,
            file => Some(file),
        }
    }

    fn optional_directory(&self) -> bool {
        matches!(
            self,
            Self::Directory {
                required: false,
                ..
            }
        )
    }

    pub fn remote_path(&self, location: &str) -> CatalogResult<Option<String>> {
        let path = match self {
            Self::Default => "metadata",
            Self::File { path, .. } | Self::Directory { path, .. } => path,
        };
        let mut base = url::Url::parse(&catalog_literal_url(location))
            .map_err(|e| CatalogError::External(e.to_string()))?;
        if !base.path().ends_with('/') {
            base.set_path(&format!("{}/", base.path()));
        }
        let url = base
            .join(&path.replace('%', "%25"))
            .map_err(|e| CatalogError::External(e.to_string()))?;
        // Iceberg uses a metadata directory on another store only for
        // statistics. It keeps the table JSON and manifests on the table store.
        if self.optional_directory()
            && sail_object_store::store_base_url(&url) != sail_object_store::store_base_url(&base)
        {
            return Ok(None);
        }
        if url.scheme() != base.scheme() || url.authority() != base.authority() {
            return Err(CatalogError::InvalidArgument(
                "Iceberg metadata must use the table store".into(),
            ));
        }
        Ok(Some(url.to_string()))
    }
}

fn metadata_error() -> CatalogError {
    CatalogError::InvalidArgument("Cannot verify Iceberg GC policy".into())
}

fn metadata_codec(name: &str) -> IcebergMetadataCodec {
    if name.ends_with(".gz.metadata.json") || name.ends_with(".metadata.json.gz") {
        IcebergMetadataCodec::Gzip
    } else {
        IcebergMetadataCodec::None
    }
}

fn register_version<T>(
    versions: &mut std::collections::BTreeMap<i32, (T, IcebergMetadataCodec)>,
    version: i32,
    path: T,
    codec: IcebergMetadataCodec,
) -> CatalogResult<()> {
    if versions.insert(version, (path, codec)).is_some() {
        return Err(CatalogError::InvalidArgument(format!(
            "Ambiguous Iceberg metadata version {version}"
        )));
    }
    Ok(())
}

pub fn read_local_iceberg_metadata_properties(
    table_dir: &std::path::Path,
    source: &IcebergMetadataSource,
) -> CatalogResult<Option<LocalIcebergMetadata>> {
    let path = match source {
        IcebergMetadataSource::Default => table_dir.join("metadata"),
        // register_table stores local metadata pointers as literal Hadoop
        // keys, unlike table roots which are already encoded as URLs.
        IcebergMetadataSource::File { path: value, .. } if has_url_scheme(value) => {
            iceberg_literal_file_url(value)
                .map_err(|_| metadata_error())?
                .to_file_path()
                .map_err(|_| metadata_error())?
        }
        IcebergMetadataSource::File { path: value, .. }
        | IcebergMetadataSource::Directory { path: value, .. } => {
            if has_url_scheme(value) {
                match resolve_local_table_dir(&iceberg_storage_location(value)?, "DROP TABLE")? {
                    Some(path) => path,
                    None if source.optional_directory() => return Ok(None),
                    None => return Err(metadata_error()),
                }
            } else {
                normalize_local_table_dir(table_dir.join(value))
            }
        }
    };
    let (path, codec) = if matches!(source, IcebergMetadataSource::File { .. }) {
        let codec = metadata_codec(&path.to_string_lossy());
        (path, codec)
    } else {
        let entries = match std::fs::read_dir(&path) {
            Ok(entries) => entries,
            Err(e)
                if e.kind() == std::io::ErrorKind::NotFound
                    && (matches!(source, IcebergMetadataSource::Default)
                        || source.optional_directory()) =>
            {
                return Ok(None);
            }
            Err(e) => {
                return Err(CatalogError::External(format!(
                    "Cannot list Iceberg metadata {}: {e}",
                    path.display()
                )));
            }
        };
        let mut versions = std::collections::BTreeMap::new();
        for entry in entries {
            let entry = entry.map_err(|e| CatalogError::External(e.to_string()))?;
            if let Some((version, codec)) = entry
                .file_name()
                .to_str()
                .and_then(parse_iceberg_metadata_file_name)
            {
                register_version(&mut versions, version, entry.path(), codec)?;
            }
        }
        if versions.is_empty() && source.optional_directory() {
            return Ok(None);
        }
        versions.pop_last().ok_or_else(metadata_error)?.1
    };
    let bytes = decode_iceberg_metadata_file(&path, codec)?;
    Ok(Some(parse_iceberg_metadata_json(
        &bytes,
        &path.display().to_string(),
    )?))
}

pub async fn read_remote_iceberg_metadata_properties(
    store: &std::sync::Arc<dyn object_store::ObjectStore>,
    prefix: &object_store::path::Path,
    source: &IcebergMetadataSource,
) -> CatalogResult<Option<LocalIcebergMetadata>> {
    use futures::TryStreamExt;
    use object_store::ObjectStoreExt;

    let (path, codec) = if matches!(source, IcebergMetadataSource::File { .. }) {
        (prefix.clone(), metadata_codec(prefix.as_ref()))
    } else {
        let mut versions = std::collections::BTreeMap::new();
        let mut stream = store.list(Some(prefix));
        let mut saw_entries = false;
        while let Some(entry) = stream.try_next().await.map_err(|e| {
            CatalogError::External(format!(
                "failed to list Iceberg metadata under {prefix}: {e}"
            ))
        })? {
            saw_entries = true;
            if entry.location.parent().as_ref() == Some(prefix)
                && let Some((version, codec)) = entry
                    .location
                    .filename()
                    .and_then(parse_iceberg_metadata_file_name)
            {
                register_version(&mut versions, version, entry.location, codec)?;
            }
        }
        if !saw_entries && matches!(source, IcebergMetadataSource::Default) {
            return Ok(None);
        }
        if versions.is_empty() && source.optional_directory() {
            return Ok(None);
        }
        versions.pop_last().ok_or_else(metadata_error)?.1
    };
    let read_error =
        |e| CatalogError::External(format!("failed to read Iceberg metadata {path}: {e}"));
    let raw = store
        .get(&path)
        .await
        .map_err(read_error)?
        .bytes()
        .await
        .map_err(read_error)?;
    let bytes = decode_iceberg_metadata_bytes(raw.to_vec(), codec, path.as_ref())?;
    Ok(Some(parse_iceberg_metadata_json(&bytes, path.as_ref())?))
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
    // A short Azure URL such as az://c uses the account configured for its
    // runtime. Across sessions we cannot prove which account that is. Only
    // relax overlap checks, never the identity used for storage operations.
    fn azure_parts(location: &str) -> Option<(&str, Option<&str>, &str)> {
        let rest = location.strip_prefix("abfs://")?;
        let (authority, path) = rest.split_at(rest.find('/').unwrap_or(rest.len()));
        // The Azure builder reads host_str(), which omits the URL port.
        let authority = match authority.rsplit_once(':') {
            Some((host, port)) if port.parse::<u16>().is_ok() => host,
            _ => authority,
        };
        let (container, account) = match authority.split_once('@') {
            Some((container, account)) => (container, Some(account)),
            None => (authority, None),
        };
        Some((container, account, path))
    }
    let (prefix, candidate) = match (azure_parts(prefix), azure_parts(candidate)) {
        (Some((a, account_a, left)), Some((b, account_b, right))) => {
            // Short URLs put the container in the normalized host, while the
            // explicit form preserves the case of a Fabric workspace name.
            let same_container = match (account_a, account_b) {
                (Some(x), Some(y)) => x == y && a == b,
                _ => a.eq_ignore_ascii_case(b),
            };
            if !same_container {
                return false;
            }
            (left, right)
        }
        _ => (prefix, candidate),
    };
    candidate == prefix
        || candidate
            .strip_prefix(prefix)
            .is_some_and(|rest| rest.starts_with('/'))
}

pub fn has_url_scheme(value: &str) -> bool {
    catalog_url_scheme(value).is_some()
}

// Url::parse skips leading C0 controls and spaces and ignores tabs and
// newlines inside the scheme. Keep native paths and trailing spaces intact.
pub fn catalog_url_scheme(location: &str) -> Option<std::borrow::Cow<'_, str>> {
    let (scheme, _) = location.split_once(':')?;
    let scheme = scheme.trim_start_matches(|c: char| c <= ' ');
    let scheme: std::borrow::Cow<'_, str> = if scheme.contains(['\t', '\r', '\n']) {
        scheme.replace(['\t', '\r', '\n'], "").into()
    } else {
        scheme.into()
    };
    (scheme.len() > 1
        && scheme.starts_with(|c: char| c.is_ascii_alphabetic())
        && scheme
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.')))
    .then_some(scheme)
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
            || sail_common_datafusion::catalog::managed::is_metadata_location_key(key.trim())
            || key.eq_ignore_ascii_case("previous_metadata_location")
        {
            if (sail_common_datafusion::catalog::managed::is_metadata_location_key(key.trim())
                || key.eq_ignore_ascii_case("previous_metadata_location"))
                && let Ok(url) = iceberg_literal_file_url(trimmed)
                && url.scheme() == "file"
            {
                paths.push(url.to_string());
                continue;
            }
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
        .and_then(|loc| url::Url::parse(&catalog_literal_url(loc)).ok())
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
            || sail_common_datafusion::catalog::managed::is_metadata_location_key(key.trim())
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
    fn remote_overlap_distinguishes_path_question_marks_from_queries()
    -> Result<(), Box<dyn std::error::Error>> {
        let table = normalize_remote_table_location("memory:///wh/t").ok_or("table")?;
        for alias in [
            " memory:///wh/t",
            "\tmem\rory:///wh/t",
            "\x01memory:///wh/t",
        ] {
            assert_eq!(
                normalize_remote_table_location(alias).as_ref(),
                Some(&table)
            );
            assert_eq!(resolve_local_table_dir(alias, "DROP TABLE")?, None);
        }
        assert_eq!(
            normalize_remote_table_location("https://example.org/t?query"),
            normalize_remote_table_location("https://example.org/t")
        );
        for (literal, escaped) in [("?", "%3F"), ("#", "%23")] {
            let path = format!("memory:///wh/t{literal}x");
            assert_eq!(
                normalize_remote_table_location(&path),
                normalize_remote_table_location(&format!("memory:///wh/t{escaped}x"))
            );
            assert_eq!(
                sail_object_store::parse_object_store_location(&catalog_literal_url(&path))?
                    .1
                    .as_ref(),
                format!("wh/t{literal}x")
            );
        }
        let sibling = normalize_remote_table_location("memory:///wh/t%3Fx").ok_or("sibling")?;
        assert!(!remote_location_prefix_matches(&table, &sibling));
        assert!(remote_location_prefix_matches(
            &table,
            "memory:///wh/t/file"
        ));
        Ok(())
    }

    #[tokio::test]
    async fn custom_iceberg_metadata_is_required() -> Result<(), Box<dyn std::error::Error>> {
        use object_store::ObjectStoreExt;
        use object_store::path::Path;
        let local = tempfile::tempdir()?;
        let remote: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::memory::InMemory::new());
        std::fs::create_dir(local.path().join("custom"))?;
        let body = r#"{"properties":{"gc.enabled":"false"}}"#;
        for (key, value) in [
            ("metadata-location", "custom/v1.metadata.json"),
            ("metadata_location", "custom/v1.metadata.json"),
            ("write.metadata.path", "custom"),
        ] {
            let source = IcebergMetadataSource::from_properties(&[(key.into(), value.into())]);
            let url = source
                .remote_path("memory:///wh/t")?
                .ok_or("missing path")?;
            let (_, prefix) = sail_object_store::parse_object_store_location(&url)?;
            let file = Path::from("wh/t/custom/v1.metadata.json");
            assert!(read_local_iceberg_metadata_properties(local.path(), &source).is_err());
            assert!(
                read_remote_iceberg_metadata_properties(&remote, &prefix, &source)
                    .await
                    .is_err()
            );
            std::fs::write(local.path().join("custom/v1.metadata.json"), body)?;
            remote.put(&file, body.into()).await?;
            for meta in [
                read_local_iceberg_metadata_properties(local.path(), &source)?,
                read_remote_iceberg_metadata_properties(&remote, &prefix, &source).await?,
            ] {
                assert_eq!(
                    meta.ok_or("missing metadata")?.properties["gc.enabled"],
                    "false"
                );
            }
            std::fs::remove_file(local.path().join("custom/v1.metadata.json"))?;
            remote.delete(&file).await?;
        }
        Ok(())
    }

    #[test]
    fn remote_overlap_recognizes_http_bucket_aliases() -> Result<(), Box<dyn std::error::Error>> {
        for (native, alias) in [
            ("s3://bucket", "https://bucket.s3.amazonaws.com"),
            ("s3://bucket", "https://bucket.s3.us-east-1.amazonaws.com"),
            ("s3://bucket", "https://bucket.s3-accelerate.amazonaws.com"),
            ("s3://bucket", "https://s3.amazonaws.com/bucket"),
            ("s3://bucket", "https://s3.amazonaws.com//bucket"),
            ("s3://bucket", "https://s3.amazonaws.com/%62ucket"),
            ("s3://bucket", "https://s3.us-east-1.amazonaws.com/bucket"),
            (
                "oss://bucket",
                "https://bucket.s3.oss-cn-hangzhou.aliyuncs.com",
            ),
            (
                "oss://bucket",
                "https://s3.oss-cn-hangzhou.aliyuncs.com/bucket",
            ),
        ] {
            let table = format!("{native}/wh/t");
            let normalized = |path: &str| {
                normalize_remote_table_location(&format!("{alias}{path}")).ok_or("invalid alias")
            };
            assert_eq!(normalized("")?, native);
            assert_eq!(normalized("/wh/t")?, table);
            assert!(remote_location_prefix_matches(
                &table,
                &normalized("/wh//%74/file?query")?
            ));
            assert!(!remote_location_prefix_matches(
                &table,
                &normalized("/wh/t2")?
            ));
        }
        for unrelated in [
            "https://other.s3.amazonaws.com/wh/t",
            "https://s3.amazonaws.com/other/wh/t",
            "https://bucket.s3.amazonaws.com.example.org/wh/t",
            "https://account.r2.cloudflarestorage.com/bucket/wh/t",
        ] {
            assert_ne!(
                normalize_remote_table_location(unrelated).as_deref(),
                Some("s3://bucket/wh/t")
            );
        }
        Ok(())
    }

    #[test]
    fn azure_overlap_with_an_implicit_account() -> Result<(), Box<dyn std::error::Error>> {
        let normalize = |s: &str| normalize_remote_table_location(s).ok_or("invalid URL");
        let table = normalize("abfss://c@acct.dfs.core.windows.net/wh/t")?;
        for alias in ["az://c", "az://c:443", "abfs://c", "azure://c", "adl://c"] {
            let implicit = normalize(&format!("{alias}/wh/t"))?;
            assert!(remote_location_prefix_matches(&table, &implicit));
            assert!(remote_location_prefix_matches(
                &implicit,
                &format!("{table}/data")
            ));
            assert!(!remote_location_prefix_matches(
                &table,
                &format!("{implicit}2")
            ));
            assert!(!remote_location_prefix_matches(
                &format!("{table}/data"),
                &implicit
            ));
        }
        assert!(remote_location_prefix_matches(
            &normalize("az://MyWorkspace:443/wh/t")?,
            &normalize("abfss://MyWorkspace@onelake.dfs.fabric.microsoft.com/wh/t")?,
        ));
        for other in [
            "az://other/wh/t",
            "abfs://c@another.dfs.core.windows.net/wh/t",
            "s3://c/wh/t",
        ] {
            assert!(!remote_location_prefix_matches(&table, &normalize(other)?));
        }
        Ok(())
    }

    #[test]
    fn azure_endpoint_aliases_share_storage() {
        for suffix in ["core.windows.net", "fabric.microsoft.com"] {
            let dfs = format!("abfss://c@acct.dfs.{suffix}/wh/t");
            for endpoint in ["blob", "dfs"] {
                let https = format!("https://acct.{endpoint}.{suffix}/c/wh/t");
                assert_eq!(
                    normalize_remote_table_location(&https),
                    normalize_remote_table_location(&dfs)
                );
                assert_eq!(
                    normalize_remote_table_location(&https.replace("/c/", "//%63/")),
                    normalize_remote_table_location(&dfs)
                );
                for other in [
                    https.replace("/c/", "/other/"),
                    https.replace("acct.", "other."),
                ] {
                    assert_ne!(
                        normalize_remote_table_location(&other),
                        normalize_remote_table_location(&dfs)
                    );
                }
            }
            for scheme in ["wasbs", "az", "abfs"] {
                let blob = format!("{scheme}://c@acct.blob.{suffix}/wh/t");
                assert_eq!(
                    normalize_remote_table_location(&dfs),
                    normalize_remote_table_location(&blob)
                );
            }
        }
    }

    #[tokio::test]
    async fn ambiguous_iceberg_metadata_blocks_deletion() -> Result<(), Box<dyn std::error::Error>>
    {
        use object_store::ObjectStoreExt;
        use object_store::path::Path;
        let local = tempfile::tempdir()?;
        let remote: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::memory::InMemory::new());
        std::fs::create_dir(local.path().join("metadata"))?;
        for name in [
            "v1.metadata.json",
            "00001-other.metadata.json",
            "v2.metadata.json",
        ] {
            std::fs::write(local.path().join("metadata").join(name), b"{}")?;
            remote
                .put(&Path::from(format!("t/metadata/{name}")), "{}".into())
                .await?;
        }
        assert!(
            read_local_iceberg_metadata_properties(local.path(), &IcebergMetadataSource::Default)
                .is_err()
        );
        assert!(
            read_remote_iceberg_metadata_properties(
                &remote,
                &Path::from("t/metadata"),
                &IcebergMetadataSource::Default
            )
            .await
            .is_err()
        );
        Ok(())
    }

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
            ("metadata-location", "../shared/v1.metadata.json"),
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
                "s3://bucket/wh/shared/v1.metadata.json".to_string(),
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
        let result = read_remote_iceberg_metadata_properties(
            &store,
            &ObjectPath::from("wh/tbl/metadata"),
            &IcebergMetadataSource::Default,
        )
        .await;
        assert!(
            result.is_err(),
            "expected error when listed Iceberg metadata disappears before GET, got: {result:?}"
        );
        Ok(())
    }
}
