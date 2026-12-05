// SPDX-License-Identifier: Apache-2.0

pub mod conversions;
pub(crate) mod literal_serde;
pub mod metadata;
pub mod partition_transform;
pub mod snapshot_id;
pub mod timestamp;
pub mod transform;

use std::sync::Arc;

use datafusion::catalog::Session;
use datafusion::execution::context::TaskContext;
use datafusion_common::{DataFusionError, Result};
pub use sail_data_source::{file_url_from_absolute_path, parse_absolute_url};
use url::Url;

pub const WRITE_RELATIVE_PROP: &str = "sail.iceberg.write_relative_paths";

pub enum WritePathMode {
    Absolute,
    Relative,
}

impl WritePathMode {
    pub fn from_properties(props: Option<&std::collections::HashMap<String, String>>) -> Self {
        if let Some(p) = props
            && let Some(v) = p.get(WRITE_RELATIVE_PROP)
            && (v.eq_ignore_ascii_case("true") || v == "1")
        {
            return WritePathMode::Relative;
        }
        WritePathMode::Absolute
    }
}

pub fn join_table_uri(table_uri: &str, rel: &str, mode: &WritePathMode) -> String {
    match mode {
        WritePathMode::Absolute => format!("{}{}", table_uri, rel),
        WritePathMode::Relative => rel.to_string(),
    }
}

pub fn url_to_object_path(url: &Url) -> Result<object_store::path::Path> {
    let is_file = url.scheme() == "file";
    let p = if is_file {
        if cfg!(windows) {
            // Normalize Windows drive/UNC paths without decoding literal partition escapes.
            let mut escaped = url.clone();
            escaped.set_path(&url.path().replace('%', "%25"));
            escaped
                .to_file_path()
                .map(|path| path.to_string_lossy().into_owned())
                .unwrap_or_else(|_| url.path().to_string())
        } else {
            // On Unix, keep raw URL path to avoid decoding partition literals like `%3A`.
            url.path().to_string()
        }
    } else {
        url.path().to_string()
    };
    // object_store::path::Path requires slash-delimited paths.
    let p = p.replace('\\', "/");
    let path_no_leading = p.strip_prefix('/').unwrap_or(&p);
    object_store::path::Path::parse(path_no_leading)
        .map_err(|e| DataFusionError::External(Box::new(e)))
}

/// Converts a raw Iceberg location string (absolute URI or relative/local path) to an
/// [`object_store::path::Path`] without URL-encoding literal spaces/UTF-8 and without
/// percent-decoding literal `%` escapes, matching Apache Iceberg's `S3URI` / Hadoop `Path`
/// key semantics.
pub fn raw_url_to_object_path(raw: &str) -> Result<object_store::path::Path> {
    if let Some(url) = parse_absolute_url(raw) {
        if let Some((_, rest)) = raw.split_once(':') {
            let path = match rest.strip_prefix("//") {
                Some(authority_path) => authority_path.split_once('/').map(|(_, path)| path),
                None => rest.strip_prefix('/'),
            };
            if let Some(path) = path {
                #[cfg(windows)]
                if url.scheme() == "file" {
                    let path = Url::parse(&raw.replace('%', "%25"))
                        .map_err(|e| DataFusionError::Plan(e.to_string()))?
                        .to_file_path()
                        .map_err(|_| DataFusionError::Plan(format!("Invalid file path: {raw}")))?;
                    return Ok(object_store::path::Path::from_absolute_path(path)?);
                }
                if url.scheme() == "file" && path.contains("//") {
                    let collapsed = path
                        .split('/')
                        .filter(|segment| !segment.is_empty())
                        .collect::<Vec<_>>()
                        .join("/");
                    return object_store::path::Path::parse(collapsed)
                        .map_err(|e| DataFusionError::External(Box::new(e)));
                }
                let path = if url.scheme() == "file" {
                    path
                } else {
                    path.split(['?', '#']).next().unwrap_or(path)
                };
                return object_store::path::Path::parse(path)
                    .map_err(|e| DataFusionError::External(Box::new(e)));
            }
        }
        return url_to_object_path(&url);
    }
    object_store::path::Path::parse(raw.trim_start_matches('/'))
        .map_err(|e| DataFusionError::External(Box::new(e)))
}

/// Returns the raw directory URI (with trailing `/`) from `metadata_location` when it
/// parses to the same store and path as `table_url`, preserving literal spaces, UTF-8,
/// and `%`-escapes that `Url::parse` would otherwise re-encode.
pub(crate) fn raw_table_directory_uri(table_url: &Url, metadata_location: &str) -> String {
    let trimmed = metadata_location.trim();
    if let Some(parsed) = parse_absolute_url(trimmed) {
        let schemes_compatible =
            sail_common_datafusion::catalog::canonical_storage_scheme(parsed.scheme())
                == sail_common_datafusion::catalog::canonical_storage_scheme(table_url.scheme());
        if schemes_compatible
            && parsed.authority() == table_url.authority()
            && parsed.path().trim_end_matches('/') == table_url.path().trim_end_matches('/')
        {
            return if trimmed.ends_with('/') {
                trimmed.to_string()
            } else {
                format!("{trimmed}/")
            };
        }
    }
    table_url.to_string()
}

fn decode_hex_nibble(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

fn percent_decode_segment(segment: &str) -> Option<String> {
    let bytes = segment.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while let Some(&byte) = bytes.get(i) {
        if byte == b'%' {
            let hi = bytes.get(i + 1).copied().and_then(decode_hex_nibble);
            let lo = bytes.get(i + 2).copied().and_then(decode_hex_nibble);
            if let (Some(hi), Some(lo)) = (hi, lo) {
                decoded.push((hi << 4) | lo);
                i += 3;
                continue;
            }
        }
        decoded.push(byte);
        i += 1;
    }
    String::from_utf8(decoded).ok()
}

/// If `table_url`'s path contains percent-encoded characters (such as `%20` for spaces or
/// `%C3%A9` for UTF-8) that safely decode to a distinct object path without introducing
/// slashes, dot-traversal, empty segments, or control characters, returns that decoded path.
pub(crate) fn decoded_url_to_object_path(
    table_url: &Url,
) -> Result<Option<object_store::path::Path>> {
    let encoded = url_to_object_path(table_url)?;
    let encoded_str = encoded.as_ref();
    if !encoded_str.contains('%') {
        return Ok(None);
    }
    let mut changed = false;
    let mut decoded_segments = Vec::new();
    for segment in encoded_str.split('/') {
        if segment.contains('%') {
            let Some(decoded) = percent_decode_segment(segment) else {
                return Ok(None);
            };
            if sail_common_datafusion::catalog::is_unsafe_decoded_path_segment(&decoded) {
                return Ok(None);
            }
            if decoded != segment {
                changed = true;
            }
            decoded_segments.push(decoded);
        } else {
            decoded_segments.push(segment.to_string());
        }
    }
    if !changed {
        return Ok(None);
    }
    let joined = decoded_segments.join("/");
    object_store::path::Path::parse(&joined)
        .map(Some)
        .map_err(|e| DataFusionError::External(Box::new(e)))
}

pub(crate) fn join_raw_directory_uri(base_uri: &str, relative_path: &str) -> String {
    let base = base_uri.trim_end_matches('/');
    let rel = relative_path
        .trim_start_matches("./")
        .trim_start_matches('/');
    format!("{base}/{rel}")
}

pub fn get_object_store_from_context(
    context: &Arc<TaskContext>,
    table_url: &Url,
) -> Result<Arc<dyn object_store::ObjectStore>> {
    context
        .runtime_env()
        .object_store_registry
        .get_store(table_url)
        .map_err(|e| DataFusionError::External(Box::new(e)))
}

pub fn get_object_store_from_session(
    session: &dyn Session,
    table_url: &Url,
) -> Result<Arc<dyn object_store::ObjectStore>> {
    session
        .runtime_env()
        .object_store_registry
        .get_store(table_url)
        .map_err(|e| DataFusionError::External(Box::new(e)))
}

#[cfg(test)]
mod tests {
    use datafusion_common::Result;
    use url::Url;

    use super::url_to_object_path;

    #[test]
    fn object_paths_preserve_partition_escapes() -> Result<()> {
        for (root, prefix) in [
            ("file:///C:/warehouse/", "C:/warehouse/"),
            ("file:///warehouse/", "warehouse/"),
            ("s3://bucket/warehouse/", "warehouse/"),
        ] {
            for partition in [
                "key=AQI%3D",
                "key=%2Fw%3D%3D",
                "key=a%2Fb",
                "key=a%253Ab",
                "key=a+b",
            ] {
                let url = Url::parse(&format!("{root}{partition}/data.parquet"))
                    .map_err(|e| datafusion_common::DataFusionError::External(Box::new(e)))?;
                let expected = format!("{prefix}{partition}/data.parquet");
                assert_eq!(url_to_object_path(&url)?.as_ref(), expected);
            }
        }
        Ok(())
    }
}
