// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::io::{self, Read, Write};
use std::sync::Arc;

use bytes::Bytes;
use datafusion::common::{DataFusionError, Result, plan_err};
use flate2::Compression;
use flate2::read::GzDecoder;
use flate2::write::GzEncoder;
use object_store::ObjectStoreExt;
use object_store::path::Path as ObjectPath;
use sail_common_datafusion::error::ReadPathError;
use url::Url;

use crate::table::cache::FileFingerprint;

const METADATA_COMPRESSION_PROPERTY: &str = "write.metadata.compression-codec";
const METADATA_COMPRESSION_NONE: &str = "none";
const METADATA_COMPRESSION_GZIP: &str = "gzip";
const VERSION_HINT_PATH: &str = "metadata/version-hint.text";
const PENDING_HINT_PREFIX: &str = ".pending-hint-";

#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub(crate) enum MetadataFileCodec {
    None,
    Gzip,
}

impl MetadataFileCodec {
    pub(crate) fn from_properties(properties: &HashMap<String, String>) -> Result<Self> {
        Self::from_property_value(
            properties
                .get(METADATA_COMPRESSION_PROPERTY)
                .map(String::as_str)
                .unwrap_or(METADATA_COMPRESSION_NONE),
        )
    }

    fn from_property_value(value: &str) -> Result<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            METADATA_COMPRESSION_NONE => Ok(Self::None),
            METADATA_COMPRESSION_GZIP => Ok(Self::Gzip),
            other => plan_err!("Unsupported Iceberg metadata compression codec: {other}"),
        }
    }

    pub(crate) fn file_extension(self) -> &'static str {
        match self {
            Self::None => ".metadata.json",
            Self::Gzip => ".gz.metadata.json",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct MetadataFileName {
    pub version: i32,
    pub codec: MetadataFileCodec,
}

fn metadata_file_stem(file_name: &str) -> Option<(&str, MetadataFileCodec)> {
    if let Some(stem) = file_name.strip_suffix(".metadata.json.gz") {
        return Some((stem, MetadataFileCodec::Gzip));
    }

    let stem = file_name.strip_suffix(".metadata.json")?;
    if let Some(stem) = stem.strip_suffix(".gz") {
        Some((stem, MetadataFileCodec::Gzip))
    } else {
        Some((stem, MetadataFileCodec::None))
    }
}

pub(crate) fn parse_metadata_file_name(file_name: &str) -> Option<MetadataFileName> {
    let (stem, codec) = metadata_file_stem(file_name)?;
    let version = if let Some(version) = stem.strip_prefix('v') {
        version.parse::<i32>().ok()?
    } else {
        stem.split_once('-')?.0.parse::<i32>().ok()?
    };

    Some(MetadataFileName { version, codec })
}

pub(crate) fn metadata_file_version_from_path(path: &str) -> Option<i32> {
    path.rsplit('/')
        .next()
        .and_then(parse_metadata_file_name)
        .map(|file| file.version)
}

pub(crate) fn metadata_location_to_object_path(metadata_location: &str) -> Result<ObjectPath> {
    match crate::utils::parse_absolute_url(metadata_location) {
        Some(url) if url.scheme() == "file" => crate::io::literal_uri_path(&url, metadata_location),
        Some(url) => crate::utils::url_to_object_path(&url),
        None => ObjectPath::parse(metadata_location.trim_start_matches('/'))
            .map_err(|e| DataFusionError::External(Box::new(e))),
    }
}

pub(crate) fn metadata_location_to_object_path_string(metadata_location: &str) -> Result<String> {
    Ok(metadata_location_to_object_path(metadata_location)?.to_string())
}

pub(crate) fn table_metadata_location(table_url: &Url, metadata_file: &str) -> Result<String> {
    if crate::utils::parse_absolute_url(metadata_file).is_some() {
        return Ok(metadata_file.to_string());
    }

    let relative_metadata_file = relative_metadata_file(table_url, metadata_file)?;
    relative_metadata_location(table_url, &relative_metadata_file)
}

/// Generated filenames are always table-relative, even if the table is named `metadata`.
pub(crate) fn relative_metadata_location(table_url: &Url, relative: &str) -> Result<String> {
    Ok(table_url
        .join(relative)
        .map_err(|e| DataFusionError::External(Box::new(e)))?
        .to_string())
}

fn relative_metadata_file(table_url: &Url, metadata_file: &str) -> Result<String> {
    let base_path = crate::utils::url_to_object_path(table_url)?.to_string();
    let metadata_file = metadata_file.trim_start_matches('/');

    if let Some(relative) = strip_path_prefix(metadata_file, &base_path) {
        return Ok(relative.to_string());
    }
    if table_url.scheme() == "file"
        && let Some(base_without_drive) = strip_windows_drive_prefix(&base_path)
        && let Some(relative) = strip_path_prefix(metadata_file, base_without_drive)
    {
        return Ok(relative.to_string());
    }
    Ok(metadata_file.to_string())
}

fn strip_path_prefix<'a>(path: &'a str, prefix: &str) -> Option<&'a str> {
    let prefix = prefix.trim_matches('/');
    if prefix.is_empty() {
        return None;
    }
    path.strip_prefix(prefix)?.strip_prefix('/')
}

fn strip_windows_drive_prefix(path: &str) -> Option<&str> {
    let bytes = path.as_bytes();
    if bytes.len() >= 3 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':' && bytes[2] == b'/' {
        Some(&path[3..])
    } else {
        None
    }
}

fn metadata_file_codec_from_path(path: &str) -> Option<MetadataFileCodec> {
    path.rsplit('/')
        .next()
        .and_then(metadata_file_stem)
        .map(|(_, codec)| codec)
}

pub(crate) fn decode_metadata_file(path: &str, data: &[u8]) -> io::Result<Vec<u8>> {
    match metadata_file_codec_from_path(path) {
        Some(MetadataFileCodec::Gzip) => {
            let mut decoder = GzDecoder::new(data);
            let mut decoded = Vec::new();
            decoder.read_to_end(&mut decoded)?;
            Ok(decoded)
        }
        Some(MetadataFileCodec::None) | None => Ok(data.to_vec()),
    }
}

pub(crate) fn encode_metadata_file(path: &str, data: &[u8]) -> io::Result<Vec<u8>> {
    match metadata_file_codec_from_path(path) {
        Some(MetadataFileCodec::Gzip) => {
            let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
            encoder.write_all(data)?;
            encoder.finish()
        }
        Some(MetadataFileCodec::None) | None => Ok(data.to_vec()),
    }
}

pub(crate) fn is_pending_hint(path: &ObjectPath, metadata_dir: &ObjectPath) -> bool {
    path.filename()
        .and_then(|name| name.strip_prefix(PENDING_HINT_PREFIX))
        .is_some_and(|id| uuid::Uuid::parse_str(id).is_ok())
        && path.parent().as_ref() == Some(metadata_dir)
}

/// The hint is optional, but Hadoop readers require the indicated file to exist.
pub(crate) async fn write_version_hint(store: &crate::io::StoreContext, hint: &str) -> bool {
    match try_write_version_hint(store, hint).await {
        Ok(updated) => updated,
        Err(error) => {
            log::warn!("Failed to update Iceberg version hint: {error}");
            false
        }
    }
}

async fn try_write_version_hint(store: &crate::io::StoreContext, hint: &str) -> Result<bool> {
    use object_store::{Error, PutMode, UpdateVersion};

    let target = &store.prefixed;
    let path = ObjectPath::from(VERSION_HINT_PATH);
    let payload = Bytes::copy_from_slice(hint.as_bytes());
    let Ok(version) = hint.parse::<i32>() else {
        // Catalog-managed files use a filename rather than a Hadoop version.
        target.put(&path, payload.into()).await?;
        return Ok(true);
    };

    // A writer can stall after confirming publication, even inside the hint PUT.
    // Never replace a successor's hint with the now-evicted older version.
    let latest_version = || async {
        crate::utils::metadata::metadata_files_from_version(store, version)
            .await
            .map(|files| files.into_iter().map(|(v, _)| v).max())
    };
    let replace = match target.get(&path).await {
        Ok(current) => {
            let observed = UpdateVersion {
                e_tag: current.meta.e_tag.clone(),
                version: current.meta.version.clone(),
            };
            if std::str::from_utf8(&current.bytes().await?)
                .ok()
                .and_then(|s| s.trim().parse::<i32>().ok())
                .is_some_and(|v| v > version)
                && latest_version().await? != Some(version)
            {
                return Ok(false);
            }
            let mode = PutMode::Update(observed);
            match target.put_opts(&path, payload.into(), mode.into()).await {
                Ok(_) => return Ok(true),
                Err(Error::NotImplemented { .. } | Error::NotSupported { .. }) => true,
                Err(error) => return Err(error.into()),
            }
        }
        Err(Error::NotFound { .. }) => false,
        Err(error) => return Err(error.into()),
    };

    // A delayed Create can fill a later gap after retention evicts its target.
    // Reserve the gap before deleting the hint or choosing a version, including
    // when the hint was already absent. Contenders commit but skip cleanup.
    use futures::TryStreamExt;
    let metadata = ObjectPath::from("metadata");
    let marker = metadata
        .clone()
        .join(format!("{PENDING_HINT_PREFIX}{}", uuid::Uuid::new_v4()));
    target
        .put_opts(&marker, Bytes::new().into(), PutMode::Create.into())
        .await?;
    let mut unresolved = false;
    let result = async {
        let mut objects = target.list(Some(&metadata));
        let mut reserved = false;
        while let Some(object) = objects.try_next().await? {
            if object.location == marker {
                reserved = true;
            } else if is_pending_hint(&object.location, &metadata) {
                return Ok(false);
            }
        }
        if !reserved {
            return Ok(false);
        }
        if replace {
            target.delete(&path).await?;
        }
        let Some(latest) = latest_version().await? else {
            return Ok(false);
        };
        let value = Bytes::from(latest.to_string());
        match target
            .put_opts(&path, value.clone().into(), PutMode::Create.into())
            .await
        {
            Ok(_) => Ok(true),
            Err(Error::AlreadyExists { .. }) => Ok(false),
            Err(error) => {
                // An unconfirmed request could still complete after a timeout.
                unresolved = true;
                if target.get(&path).await?.bytes().await? == value {
                    unresolved = false;
                }
                Err(error.into())
            }
        }
    }
    .await;
    if !unresolved {
        // A delayed delete cannot release a different writer's reservation.
        target.delete(&marker).await?;
    }
    result
}

/// A metastore's metadata pointer may live on a different object store than the table data.
pub(crate) async fn load_registered_metadata(
    runtime: &datafusion::execution::runtime_env::RuntimeEnv,
    table_store: &Arc<dyn object_store::ObjectStore>,
    location: Option<&str>,
    object_path: &str,
) -> Result<Vec<u8>> {
    load_registered_metadata_with_meta(runtime, table_store, location, object_path)
        .await
        .map(|(bytes, _)| bytes)
}

pub(crate) async fn load_registered_metadata_with_meta(
    runtime: &datafusion::execution::runtime_env::RuntimeEnv,
    table_store: &Arc<dyn object_store::ObjectStore>,
    location: Option<&str>,
    object_path: &str,
) -> Result<(Vec<u8>, object_store::ObjectMeta)> {
    let store = match location.and_then(crate::utils::parse_absolute_url) {
        Some(url) => runtime.object_store_registry.get_store(&url)?,
        None => table_store.clone(),
    };
    // This is already an object key. A colon in its first segment does not
    // introduce another URL scheme.
    load_metadata_file_bytes_with_meta(&store, &ObjectPath::parse(object_path)?).await
}

pub(crate) async fn load_metadata_file_bytes(
    object_store: &Arc<dyn object_store::ObjectStore>,
    metadata_location: &str,
) -> Result<Vec<u8>> {
    let path = metadata_location_to_object_path(metadata_location)?;
    load_metadata_file_bytes_with_meta(object_store, &path)
        .await
        .map(|(bytes, _)| bytes)
}

async fn load_metadata_file_bytes_with_meta(
    object_store: &Arc<dyn object_store::ObjectStore>,
    metadata_path: &ObjectPath,
) -> Result<(Vec<u8>, object_store::ObjectMeta)> {
    let result = object_store
        .get(metadata_path)
        .await
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let meta = result.meta.clone();
    let metadata_data = result
        .bytes()
        .await
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let decoded = decode_metadata_file(metadata_path.as_ref(), &metadata_data)
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    Ok((decoded, meta))
}

pub(crate) fn is_missing_table_metadata(error: &DataFusionError) -> bool {
    matches!(error, DataFusionError::External(cause)
        if matches!(cause.downcast_ref::<ReadPathError>(), Some(ReadPathError::IcebergTableNotFound(_))))
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct LatestMetadataFile {
    pub path: String,
    pub fingerprint: FileFingerprint,
}

pub async fn find_latest_metadata_file(
    object_store: &Arc<dyn object_store::ObjectStore>,
    table_url: &Url,
) -> Result<String> {
    find_latest_metadata_file_with_fingerprint(object_store, table_url)
        .await
        .map(|latest| latest.path)
}

pub(crate) async fn find_latest_metadata_file_with_fingerprint(
    object_store: &Arc<dyn object_store::ObjectStore>,
    table_url: &Url,
) -> Result<LatestMetadataFile> {
    latest_metadata_file_with_fingerprint(object_store, table_url)
        .await?
        .ok_or_else(|| ReadPathError::IcebergTableNotFound(table_url.to_string()).into())
}

pub(crate) async fn latest_metadata_file(
    object_store: &Arc<dyn object_store::ObjectStore>,
    table_url: &Url,
) -> Result<Option<String>> {
    Ok(
        latest_metadata_file_with_fingerprint(object_store, table_url)
            .await?
            .map(|latest| latest.path),
    )
}

// TODO: Account for tables with a custom write.metadata.path during location checks.
// Listing only the default directory can miss an occupied location or allow path-based
// adoption of stale metadata after the catalog pointer moves to a different directory.
pub(crate) async fn ensure_new_table_location(
    store: &Arc<dyn object_store::ObjectStore>,
    table_url: &Url,
) -> Result<()> {
    if latest_metadata_file(store, table_url).await?.is_some() {
        return plan_err!("Iceberg metadata already exists at {table_url}");
    }
    Ok(())
}

async fn latest_metadata_file_with_fingerprint(
    object_store: &Arc<dyn object_store::ObjectStore>,
    table_url: &Url,
) -> Result<Option<LatestMetadataFile>> {
    use futures::TryStreamExt;

    log::trace!("Finding latest metadata file");
    let base_path = crate::utils::url_to_object_path(table_url)?;

    log::trace!("Listing metadata directory");
    let metadata_prefix = base_path.join("metadata");

    let objects = object_store.list(Some(&metadata_prefix));
    let metadata_prefix_ref = &metadata_prefix;

    let metadata_files: Result<Vec<_>, _> = objects
        .try_filter_map(|obj| async move {
            let Some(mut parts) = obj.location.prefix_match(metadata_prefix_ref) else {
                return Ok(None);
            };
            let (Some(part), None) = (parts.next(), parts.next()) else {
                return Ok(None);
            };
            if let Some(metadata_file) = parse_metadata_file_name(part.as_ref()) {
                return Ok(Some((
                    metadata_file.version,
                    obj.location.to_string(),
                    FileFingerprint::from_meta(&obj),
                )));
            }
            Ok(None)
        })
        .try_collect()
        .await;

    match metadata_files {
        Ok(mut files) => {
            log::trace!("find_latest_metadata_file: found files: {:?}", files);
            files.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
            // Neither modification time nor the advisory hint establishes commit authority.
            // Leave ambiguous publications intact for explicit recovery, including old versions.
            if let Some(pair) = files.windows(2).find(|pair| pair[0].0 == pair[1].0) {
                return plan_err!(
                    "Ambiguous Iceberg metadata version {}: {} and {}; explicit recovery required",
                    pair[0].0,
                    pair[0].1,
                    pair[1].1
                );
            }

            if let Some((version, latest_file, fingerprint)) = files.pop() {
                log::trace!(
                    "find_latest_metadata_file: selected version {} path={}",
                    version,
                    latest_file
                );
                Ok(Some(LatestMetadataFile {
                    path: latest_file,
                    fingerprint,
                }))
            } else {
                Ok(None)
            }
        }
        Err(e) => {
            plan_err!("Failed to list metadata directory: {}", e)
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::io::{self, Write};
    use std::sync::Arc;

    use bytes::Bytes;
    use datafusion::common::{DataFusionError, Result};
    use flate2::Compression;
    use flate2::write::GzEncoder;
    use object_store::memory::InMemory;
    use object_store::path::Path as ObjectPath;
    use object_store::{ObjectStore, ObjectStoreExt};
    use url::Url;

    use super::{
        MetadataFileCodec, MetadataFileName, decode_metadata_file, encode_metadata_file,
        find_latest_metadata_file, metadata_location_to_object_path, parse_metadata_file_name,
        table_metadata_location,
    };

    #[test]
    fn parses_metadata_file_names() {
        assert_eq!(
            parse_metadata_file_name("v1.metadata.json"),
            Some(MetadataFileName {
                version: 1,
                codec: MetadataFileCodec::None,
            })
        );
        assert_eq!(
            parse_metadata_file_name("v2.metadata.json.gz"),
            Some(MetadataFileName {
                version: 2,
                codec: MetadataFileCodec::Gzip,
            })
        );
        assert_eq!(
            parse_metadata_file_name("v3.gz.metadata.json"),
            Some(MetadataFileName {
                version: 3,
                codec: MetadataFileCodec::Gzip,
            })
        );
        assert_eq!(
            parse_metadata_file_name("00004-9441e604-b3c2-498a-a45a-6320e8ab9006.metadata.json"),
            Some(MetadataFileName {
                version: 4,
                codec: MetadataFileCodec::None,
            })
        );
        assert_eq!(
            parse_metadata_file_name("00005-9441e604-b3c2-498a-a45a-6320e8ab9006.metadata.json.gz"),
            Some(MetadataFileName {
                version: 5,
                codec: MetadataFileCodec::Gzip,
            })
        );
        assert_eq!(
            parse_metadata_file_name("00006-9441e604-b3c2-498a-a45a-6320e8ab9006.gz.metadata.json"),
            Some(MetadataFileName {
                version: 6,
                codec: MetadataFileCodec::Gzip,
            })
        );
        assert_eq!(parse_metadata_file_name("1.metadata.json"), None);
    }

    #[test]
    fn parses_windows_drive_metadata_locations_as_object_paths() -> Result<()> {
        assert_eq!(
            metadata_location_to_object_path(
                "C:/Users/runneradmin/AppData/Local/Temp/iceberg_table/metadata/v1.metadata.json",
            )?
            .as_ref(),
            "C:/Users/runneradmin/AppData/Local/Temp/iceberg_table/metadata/v1.metadata.json"
        );
        assert_eq!(
            metadata_location_to_object_path(
                "file:///C:/Users/runneradmin/AppData/Local/Temp/iceberg_table/metadata/v1.metadata.json",
            )?
            .as_ref(),
            "C:/Users/runneradmin/AppData/Local/Temp/iceberg_table/metadata/v1.metadata.json"
        );
        Ok(())
    }

    #[test]
    fn table_metadata_location_preserves_file_uri_drive() -> Result<()> {
        let table_url =
            Url::parse("file:///C:/Users/runneradmin/AppData/Local/Temp/iceberg_table/")
                .map_err(|e| DataFusionError::External(Box::new(e)))?;

        assert_eq!(
            table_metadata_location(&table_url, "metadata/v1.metadata.json")?,
            "file:///C:/Users/runneradmin/AppData/Local/Temp/iceberg_table/metadata/v1.metadata.json"
        );
        assert_eq!(
            table_metadata_location(
                &table_url,
                "C:/Users/runneradmin/AppData/Local/Temp/iceberg_table/metadata/v1.metadata.json",
            )?,
            "file:///C:/Users/runneradmin/AppData/Local/Temp/iceberg_table/metadata/v1.metadata.json"
        );
        assert_eq!(
            table_metadata_location(
                &table_url,
                "Users/runneradmin/AppData/Local/Temp/iceberg_table/metadata/v1.metadata.json",
            )?,
            "file:///C:/Users/runneradmin/AppData/Local/Temp/iceberg_table/metadata/v1.metadata.json"
        );
        Ok(())
    }

    #[test]
    fn decodes_gzip_metadata_files() -> io::Result<()> {
        let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
        encoder.write_all(br#"{"format-version":2}"#)?;
        let encoded = encoder.finish()?;

        assert_eq!(
            decode_metadata_file("metadata/v1.metadata.json.gz", &encoded)?,
            br#"{"format-version":2}"#.to_vec()
        );
        assert_eq!(
            decode_metadata_file("metadata/v1.metadata.json", br#"{"format-version":2}"#)?,
            br#"{"format-version":2}"#.to_vec()
        );

        Ok(())
    }

    #[test]
    fn encodes_gzip_metadata_files() -> io::Result<()> {
        let encoded =
            encode_metadata_file("metadata/v1.gz.metadata.json", br#"{"format-version":2}"#)?;
        assert_ne!(encoded, br#"{"format-version":2}"#);
        assert_eq!(
            decode_metadata_file("metadata/v1.gz.metadata.json", &encoded)?,
            br#"{"format-version":2}"#.to_vec()
        );
        assert_eq!(
            encode_metadata_file("metadata/v1.metadata.json", br#"{"format-version":2}"#)?,
            br#"{"format-version":2}"#.to_vec()
        );

        Ok(())
    }

    #[test]
    #[expect(clippy::unwrap_used)]
    fn chooses_metadata_file_extension_from_properties() {
        assert_eq!(
            MetadataFileCodec::from_properties(&HashMap::new())
                .unwrap()
                .file_extension(),
            ".metadata.json"
        );

        let mut properties = HashMap::new();
        properties.insert(
            "write.metadata.compression-codec".to_string(),
            "gzip".to_string(),
        );
        assert_eq!(
            MetadataFileCodec::from_properties(&properties)
                .unwrap()
                .file_extension(),
            ".gz.metadata.json"
        );

        properties.insert(
            "write.metadata.compression-codec".to_string(),
            "zstd".to_string(),
        );
        assert!(MetadataFileCodec::from_properties(&properties).is_err());
    }

    #[tokio::test]
    async fn ambiguous_versions_require_explicit_recovery() -> Result<()> {
        for alternate in [
            "v1.gz.metadata.json",
            "v1.metadata.json.gz",
            "00001-other.metadata.json",
        ] {
            let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            for file in [
                "v1.metadata.json",
                alternate,
                "v2.metadata.json",
                "version-hint.text",
            ] {
                store
                    .put(
                        &ObjectPath::from(format!("table/metadata/{file}")),
                        Bytes::from_static(b"unchanged").into(),
                    )
                    .await?;
            }
            let url = Url::parse("memory:///table/")
                .map_err(|error| DataFusionError::External(Box::new(error)))?;
            let error = find_latest_metadata_file(&store, &url)
                .await
                .err()
                .ok_or_else(|| DataFusionError::Internal("ambiguous metadata accepted".into()))?;
            assert!(
                error.to_string().contains("explicit recovery required"),
                "{error}"
            );
            assert_eq!(
                store
                    .get(&ObjectPath::from(format!("table/metadata/{alternate}")))
                    .await?
                    .bytes()
                    .await?,
                Bytes::from_static(b"unchanged")
            );
        }
        Ok(())
    }

    #[test]
    fn stale_version_hint_does_not_select_stale_metadata() -> Result<()> {
        futures::executor::block_on(async {
            let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            for (path, value) in [
                ("table/metadata/v1.metadata.json", b"v1".as_slice()),
                ("table/metadata/v2.metadata.json", b"v2".as_slice()),
                ("table/metadata/version-hint.text", b"1".as_slice()),
            ] {
                store
                    .put(
                        &ObjectPath::from(path),
                        object_store::PutPayload::from(Bytes::copy_from_slice(value)),
                    )
                    .await
                    .map_err(|error| DataFusionError::External(Box::new(error)))?;
            }
            let table_url = Url::parse("memory:///table/")
                .map_err(|error| DataFusionError::External(Box::new(error)))?;

            assert_eq!(
                find_latest_metadata_file(&store, &table_url).await?,
                "table/metadata/v2.metadata.json"
            );
            Ok(())
        })
    }

    #[test]
    fn roundtrips_gzip_metadata_without_version_prefix() -> io::Result<()> {
        for path in [
            "file:///tmp/custom.gz.metadata.json",
            "s3://bucket/path/backup.metadata.json.gz",
        ] {
            let encoded = encode_metadata_file(path, b"{\"format-version\":2}")?;
            assert_ne!(encoded, b"{\"format-version\":2}");
            assert_eq!(
                decode_metadata_file(path, &encoded)?,
                b"{\"format-version\":2}"
            );
        }
        Ok(())
    }
}
