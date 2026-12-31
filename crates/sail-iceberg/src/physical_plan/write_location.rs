// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;

use datafusion_common::{DataFusionError, Result};
use url::Url;

use crate::operations::write::file_writer::location_generator::object_storage_enabled;

pub(crate) fn resolve_data_location_from_options_and_properties(
    write_data_path: Option<&str>,
    write_folder_storage_path: Option<&str>,
    properties: &HashMap<String, String>,
    table_url: &Url,
) -> Result<Url> {
    // Catalog options can already include the legacy folder property. In object
    // storage mode it must come after both the data path and object storage path.
    let write_data_path = write_data_path.filter(|v| !v.trim().is_empty());
    let write_folder_storage_path = write_folder_storage_path.filter(|v| !v.trim().is_empty());
    let property = |name: &str| properties.get(name).map(String::as_str);
    let path = if object_storage_enabled(properties) {
        write_data_path
            .or_else(|| property("write.data.path"))
            .or_else(|| property("write.object-storage.path"))
            .or(write_folder_storage_path)
    } else {
        write_data_path
            .or(write_folder_storage_path)
            .or_else(|| property("write.data.path"))
    };
    resolve_data_location_from_property_value(
        path.or_else(|| property("write.folder-storage.path")),
        table_url,
    )?
    .map_or_else(
        || {
            table_url.join("data/").map_err(|error| {
                DataFusionError::Plan(format!("Invalid default Iceberg data path: {error}"))
            })
        },
        Ok,
    )
}

pub(crate) fn resolve_data_location_from_property_value(
    value: Option<&str>,
    table_url: &Url,
) -> Result<Option<Url>> {
    let Some(url) = resolve_storage_directory("data", value, table_url)? else {
        return Ok(None);
    };
    if sail_common_datafusion::catalog::canonical_storage_scheme(url.scheme())
        != sail_common_datafusion::catalog::canonical_storage_scheme(table_url.scheme())
        || url.authority() != table_url.authority()
    {
        return Err(DataFusionError::Plan(format!(
            "Iceberg data path {url} must use the same object store as table location {table_url}"
        )));
    }
    Ok(Some(url))
}

fn resolve_storage_directory(
    kind: &str,
    value: Option<&str>,
    table_url: &Url,
) -> Result<Option<Url>> {
    let Some(raw) = value.map(str::trim) else {
        return Ok(None);
    };
    if raw.is_empty() {
        return Ok(None);
    }

    // A backslash can be part of a Unix metadata directory name. Preserve it
    // when converting filesystem paths to URLs, including relative paths.
    let normalized_path = if kind == "metadata" && cfg!(unix) {
        raw.to_owned()
    } else {
        raw.replace('\\', "/")
    };
    let mut resolved_url = match (
        crate::utils::parse_absolute_url(raw),
        crate::utils::file_url_from_absolute_path(&normalized_path),
    ) {
        (Some(property_url), _) => property_url,
        (None, Some(file_url)) => file_url,
        (None, None) if kind == "metadata" && table_url.scheme() == "file" => {
            // Relative paths refer to literal names under the Hadoop table root.
            let mut root = table_url.clone();
            root.set_path(&table_url.path().replace('%', "%25"));
            root.join(&normalized_path.replace('%', "%25").replace('\\', "%5C"))
                .map_err(|error| {
                    DataFusionError::Plan(format!("Invalid Iceberg metadata path: {error}"))
                })?
        }
        (None, None) => table_url.join(&normalized_path).map_err(|error| {
            DataFusionError::Plan(format!("Invalid Iceberg {kind} path: {error}"))
        })?,
    };

    if !resolved_url.path().ends_with('/')
        || (kind == "metadata" && resolved_url.path().ends_with("//"))
    {
        resolved_url.set_path(&format!("{}/", resolved_url.path().trim_end_matches('/')));
    }
    Ok(Some(resolved_url))
}

/// Statistics can use a different store. Resolve the directory before applying
/// the store restrictions for metadata JSON and manifest files.
pub(crate) fn resolve_metadata_directory(
    properties: &HashMap<String, String>,
    table_url: &Url,
) -> Result<Option<Url>> {
    let Some(raw) = properties.get("write.metadata.path") else {
        return Ok(None);
    };
    let Some(directory) = resolve_storage_directory("metadata", Some(raw), table_url)? else {
        return Ok(None);
    };
    if directory.scheme() != "file" && (raw.contains('\\') || directory.as_str().contains('\\')) {
        return Err(DataFusionError::Plan(
            "Iceberg write.metadata.path cannot contain backslashes in remote URLs".into(),
        ));
    }
    // Joining a filename would discard a query or fragment. Local paths must
    // also remain unambiguous after conversion to literal Iceberg paths.
    if directory.query().is_some()
        || directory.fragment().is_some()
        || (directory.scheme() == "file"
            && local_metadata_location(&directory)?.contains(['?', '#']))
    {
        return Err(DataFusionError::Plan(
            "Iceberg write.metadata.path cannot contain a query or fragment".into(),
        ));
    }
    // Joining the first manifest must yield a valid key even when the table
    // itself is published in the default filesystem metadata directory.
    if directory.scheme() != "file" {
        // URL parsing silently collapses encoded dot segments and strips tabs
        // and newlines. Inspect the original key before using the resolved URL.
        if raw.trim().bytes().any(|byte| byte.is_ascii_control())
            || raw.trim().split('/').any(|segment| {
                segment.contains('%')
                    && matches!(
                        segment.to_ascii_lowercase().as_str(),
                        "%2e" | "%2e%2e" | ".%2e" | "%2e."
                    )
            })
        {
            return Err(DataFusionError::Plan(
                "Remote Iceberg write.metadata.path cannot contain control characters or encoded dot segments".into(),
            ));
        }
        let file = directory.join("manifest.avro").map_err(|error| {
            DataFusionError::Plan(format!("Invalid Iceberg metadata directory: {error}"))
        })?;
        object_store::path::Path::parse(file.path())?;
    }
    Ok(Some(directory))
}

pub(crate) fn same_store(directory: &Url, table_url: &Url) -> bool {
    // Path-style HTTPS endpoints include the bucket or container in the path.
    // TODO: Resolve Iceberg object keys relative to this store root for path-style
    // HTTPS URLs. Including the bucket again can publish a pointer to the wrong key.
    sail_object_store::store_base_url(directory) == sail_object_store::store_base_url(table_url)
}

pub(crate) fn resolve_metadata_location_from_properties(
    properties: &HashMap<String, String>,
    table_url: &Url,
) -> Result<Option<Url>> {
    let directory = resolve_metadata_directory(properties, table_url)?;
    if let Some(url) = &directory
        && !same_store(url, table_url)
    {
        return Err(DataFusionError::Plan(format!(
            "Iceberg metadata path {url} must use the same object store as table location {table_url}"
        )));
    }
    Ok(directory)
}

/// Resolves `write.metadata.path` when it resides in the same object store as `table_url`.
///
/// Returns `Ok(None)` when the property is unset or points to a different store (for example,
/// an external bucket used only for statistics files).
pub(crate) fn resolve_same_store_metadata_location_from_properties(
    properties: &HashMap<String, String>,
    table_url: &Url,
) -> Result<Option<Url>> {
    Ok(resolve_metadata_directory(properties, table_url)?.filter(|url| same_store(url, table_url)))
}

/// Convert a configured local URI to a Hadoop path once, when generating a new
/// file. Published Iceberg paths contain literal object keys, including spaces
/// and percent signs. Readers must not reinterpret them when a table moves.
pub(crate) fn metadata_file_location(directory: &Url, filename: &str) -> Result<String> {
    let url = directory.join(filename).map_err(|error| {
        DataFusionError::Plan(format!(
            "Invalid Iceberg metadata file URL under {directory}: {error}"
        ))
    })?;
    if url.scheme() == "file" {
        local_metadata_location(&url)
    } else {
        Ok(url.to_string())
    }
}

pub(crate) fn local_metadata_location(url: &Url) -> Result<String> {
    let path = object_store::path::Path::from_url_path(url.path())?;
    Ok(format!("file://{}/{path}", url.authority()))
}

/// Resolves `(staging_path, metadata_uri)` for a metadata artifact such as a manifest
/// or manifest list.
///
/// When `write.metadata.path` points to the same object store as `table_url`, both
/// values are the full URI under that metadata directory (which `StoreContext::resolve`
/// maps to `store.base`). Otherwise returns `("metadata/<filename>", <table_url>/metadata/<filename>)`.
pub(crate) fn resolve_same_store_metadata_artifact(
    properties: &HashMap<String, String>,
    table_url: &Url,
    filename: &str,
) -> Result<(String, String)> {
    if let Some(metadata_dir) =
        resolve_same_store_metadata_location_from_properties(properties, table_url)?
    {
        let uri = metadata_file_location(&metadata_dir, filename)?;
        Ok((uri.clone(), uri))
    } else {
        let rel = format!("metadata/{filename}");
        let uri = crate::table::metadata_loader::relative_metadata_location(table_url, &rel)?;
        Ok((rel, uri))
    }
}

pub(crate) fn resolve_data_location_from_properties(
    properties: &HashMap<String, String>,
    table_url: &Url,
) -> Result<Url> {
    resolve_data_location_from_options_and_properties(None, None, properties, table_url)
}

pub(crate) fn parquet_file_name(file_prefix: &str) -> String {
    format!("{file_prefix}-{}.parquet", uuid::Uuid::new_v4())
}

pub(crate) fn manifest_file_path(data_url: &Url, relative_path: &str) -> String {
    data_url.join(&format!("./{relative_path}")).map_or_else(
        |_| format!("{}{relative_path}", data_url.as_str()),
        |url| url.to_string(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn table_url() -> std::result::Result<Url, url::ParseError> {
        Url::parse("file:///tmp/iceberg/table/")
    }

    #[test]
    fn data_location_prefers_write_data_path_option()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let properties =
            HashMap::from([("write.data.path".to_string(), "property-data".to_string())]);
        let table_url = table_url()?;

        let actual = resolve_data_location_from_options_and_properties(
            Some("option-data"),
            Some("folder-data"),
            &properties,
            &table_url,
        )?;

        assert_eq!(
            actual,
            Url::parse("file:///tmp/iceberg/table/option-data/")?
        );
        Ok(())
    }

    #[test]
    fn data_location_uses_folder_storage_path_option_before_table_properties()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let properties =
            HashMap::from([("write.data.path".to_string(), "property-data".to_string())]);
        let table_url = table_url()?;

        let actual = resolve_data_location_from_options_and_properties(
            None,
            Some("folder-data"),
            &properties,
            &table_url,
        )?;

        assert_eq!(
            actual,
            Url::parse("file:///tmp/iceberg/table/folder-data/")?
        );
        Ok(())
    }

    #[test]
    fn data_location_falls_back_to_table_properties_then_default()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let table_url = table_url()?;
        let properties = HashMap::from([(
            "write.folder-storage.path".to_string(),
            "property-folder".to_string(),
        )]);

        let actual =
            resolve_data_location_from_options_and_properties(None, None, &properties, &table_url)?;
        assert_eq!(
            actual,
            Url::parse("file:///tmp/iceberg/table/property-folder/")?
        );

        let actual = resolve_data_location_from_options_and_properties(
            None,
            None,
            &HashMap::new(),
            &table_url,
        )?;
        assert_eq!(actual, Url::parse("file:///tmp/iceberg/table/data/")?);
        Ok(())
    }

    #[test]
    fn data_location_accepts_absolute_paths_outside_table_root()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let table_url = table_url()?;
        let actual = resolve_data_location_from_property_value(
            Some("file:///tmp/iceberg/external-data/"),
            &table_url,
        )?;

        assert_eq!(
            actual,
            Some(Url::parse("file:///tmp/iceberg/external-data/")?)
        );
        Ok(())
    }

    #[test]
    fn data_location_accepts_s3_scheme_aliases() -> std::result::Result<(), url::ParseError> {
        let table_url = Url::parse("s3://bucket/table/")?;
        let result =
            resolve_data_location_from_property_value(Some("s3a://bucket/data/"), &table_url);
        let expected = Url::parse("s3a://bucket/data/")?;

        assert!(matches!(result, Ok(Some(actual)) if actual == expected));
        Ok(())
    }

    #[test]
    fn data_location_rejects_different_object_store() -> std::result::Result<(), url::ParseError> {
        let table_url = Url::parse("s3://table-bucket/table/")?;
        let result =
            resolve_data_location_from_property_value(Some("s3://data-bucket/data/"), &table_url);

        assert!(
            matches!(result, Err(DataFusionError::Plan(message)) if message.contains("must use the same object store"))
        );
        Ok(())
    }

    #[test]
    fn metadata_location_resolves_relative_external_and_local_paths()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let table_url = Url::parse("file:///tmp/iceberg/table/")?;

        let relative = HashMap::from([("write.metadata.path".to_string(), "custom_meta".into())]);
        assert_eq!(
            resolve_metadata_location_from_properties(&relative, &table_url)?,
            Some(Url::parse("file:///tmp/iceberg/table/custom_meta/")?)
        );

        let local_abs = HashMap::from([(
            "write.metadata.path".to_string(),
            "/tmp/iceberg/external-meta".into(),
        )]);
        assert_eq!(
            resolve_metadata_location_from_properties(&local_abs, &table_url)?,
            Some(Url::parse("file:///tmp/iceberg/external-meta/")?)
        );

        let s3_table = Url::parse("s3://bucket/warehouse/table/")?;
        let external_prefix = HashMap::from([(
            "write.metadata.path".to_string(),
            "s3://bucket/shared-meta".into(),
        )]);
        let (staging, uri) =
            resolve_same_store_metadata_artifact(&external_prefix, &s3_table, "manifest-1.avro")?;
        assert_eq!(staging, "s3://bucket/shared-meta/manifest-1.avro");
        assert_eq!(uri, "s3://bucket/shared-meta/manifest-1.avro");
        Ok(())
    }

    #[test]
    fn metadata_directory_normalizes_trailing_slashes()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let table = table_url()?;
        for (input, expected) in [
            ("custom//", "file:///tmp/iceberg/table/custom/"),
            ("file:///tmp/stats///", "file:///tmp/stats/"),
            ("s3://bucket/stats//", "s3://bucket/stats/"),
            ("s3://bucket///", "s3://bucket/"),
            ("file:///", "file:///"),
        ] {
            let properties = HashMap::from([("write.metadata.path".into(), input.into())]);
            assert_eq!(
                resolve_metadata_directory(&properties, &table)?,
                Some(Url::parse(expected)?)
            );
        }
        Ok(())
    }

    #[test]
    fn remote_metadata_directory_rejects_empty_internal_segments()
    -> std::result::Result<(), url::ParseError> {
        let table = Url::parse("s3://bucket/table/")?;
        for raw in [
            "custom//meta",
            "s3://bucket/custom//meta/",
            "s3://bucket//meta/",
        ] {
            let properties = HashMap::from([("write.metadata.path".into(), raw.into())]);
            assert!(
                resolve_metadata_directory(&properties, &table).is_err(),
                "{raw}"
            );
        }
        Ok(())
    }

    #[test]
    fn remote_metadata_directory_rejects_encoded_dot_segments()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let table = Url::parse("s3://bucket/db/table/")?;
        for raw in [
            "%2E%2e/meta",
            "s3://bucket/safe/%2e%2e/meta",
            "dir/%2e/meta",
            "dir/%2E./meta",
            "dir/.%2e/meta",
            "dir/.%2\ne/meta",
        ] {
            let properties = HashMap::from([("write.metadata.path".into(), raw.into())]);
            assert!(
                resolve_metadata_directory(&properties, &table).is_err(),
                "{raw}"
            );
        }
        let properties = HashMap::from([("write.metadata.path".into(), "../meta%2Edata".into())]);
        assert_eq!(
            resolve_metadata_directory(&properties, &table)?,
            Some(Url::parse("s3://bucket/db/meta%2Edata/")?)
        );
        Ok(())
    }

    #[test]
    fn metadata_directory_rejects_remote_backslashes() -> std::result::Result<(), url::ParseError> {
        let table = Url::parse("s3://bucket/table/")?;
        for raw in [
            r"s3://bucket/meta\archive",
            r"..\archive",
            r"https://example.com/meta\archive",
        ] {
            let properties = HashMap::from([("write.metadata.path".into(), raw.into())]);
            assert!(matches!(
                resolve_same_store_metadata_artifact(&properties, &table, "snap-1.avro"),
                Err(DataFusionError::Plan(message)) if message.contains("backslashes")
            ));
        }
        Ok(())
    }

    #[test]
    fn metadata_directory_checks_path_style_cloud_roots()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        for host in [
            "s3.us-east-1.amazonaws.com",
            "account.blob.core.windows.net",
        ] {
            let table = Url::parse(&format!("https://{host}/data-bucket/table/"))?;
            let same = table.join("/data-bucket/meta/")?;
            let other = table.join("/other-bucket/meta/")?;
            assert!(same_store(&same, &table));
            assert!(!same_store(&other, &table));
            let properties = HashMap::from([("write.metadata.path".into(), other.to_string())]);
            assert!(resolve_metadata_location_from_properties(&properties, &table).is_err());
            assert!(
                resolve_same_store_metadata_location_from_properties(&properties, &table)?
                    .is_none()
            );
        }
        Ok(())
    }

    #[test]
    fn metadata_location_rejects_ambiguous_delimiters()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let table = Url::parse("file:///warehouse/items/")?;
        for value in [
            "archive#2026/meta",
            "archive?2026/meta",
            "file:///archive%232026/meta",
            "file:///archive%3F2026/meta",
            "/archive#2026/meta",
            "file:///archive/meta?version=2",
        ] {
            let properties = HashMap::from([("write.metadata.path".into(), value.to_string())]);
            assert!(
                matches!(
                    resolve_metadata_directory(&properties, &table),
                    Err(DataFusionError::Plan(message)) if message.contains("query or fragment")
                ),
                "{value}"
            );
        }
        Ok(())
    }

    #[test]
    fn metadata_location_rejects_mixed_scheme_aliases_and_falls_back_for_cross_bucket_artifacts()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let table_url = Url::parse("s3://bucket/table/")?;
        let mixed_scheme = HashMap::from([(
            "write.metadata.path".to_string(),
            "s3a://bucket/meta/".into(),
        )]);
        assert!(matches!(
            resolve_metadata_location_from_properties(&mixed_scheme, &table_url),
            Err(DataFusionError::Plan(message)) if message.contains("must use the same object store")
        ));

        let other_bucket = HashMap::from([(
            "write.metadata.path".to_string(),
            "s3://other-bucket/meta".into(),
        )]);
        assert!(resolve_metadata_location_from_properties(&other_bucket, &table_url).is_err());
        let (staging, uri) =
            resolve_same_store_metadata_artifact(&other_bucket, &table_url, "snap-1.avro")?;
        assert_eq!(staging, "metadata/snap-1.avro");
        assert_eq!(uri, "s3://bucket/table/metadata/snap-1.avro");
        Ok(())
    }
}
