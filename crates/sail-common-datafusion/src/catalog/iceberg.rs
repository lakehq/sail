// SPDX-License-Identifier: Apache-2.0

use serde::{Deserialize, Serialize};

use super::managed;

/// Ignore trailing directory separators while preserving filesystem and URI roots.
pub fn strip_trailing_slashes(mut location: &str) -> &str {
    while location.len() > 1
        && let Some(prefix) = location.strip_suffix('/')
        && !prefix.ends_with("://")
    {
        location = prefix;
    }
    location
}

/// Iceberg metadata displayed in an external catalog.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Hash, Serialize, Deserialize)]
pub struct IcebergTableDisplay {
    pub location: String,
    pub description: Option<String>,
    pub additional_locations: Vec<String>,
    pub columns: Vec<IcebergDisplayColumn>,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Hash, Serialize, Deserialize)]
pub struct IcebergDisplayColumn {
    pub name: String,
    pub type_name: String,
    pub field_id: i32,
    pub optional: bool,
    pub current: bool,
    pub doc: Option<String>,
}

/// File-table backups share a root with Iceberg metadata and newly written data.
pub const MIGRATION_BACKUP_PROPERTY: &str = "__sail.iceberg.migration-backup";

pub const ICEBERG_TABLE_TYPE_KEY: &str = managed::TABLE_TYPE_KEY;
pub const ICEBERG_CLASSIFICATION_KEY: &str = managed::CLASSIFICATION_KEY;
pub const ICEBERG_TABLE_TYPE_VALUE: &str = "iceberg";
pub const ICEBERG_METADATA_LOCATION_KEY: &str = managed::METADATA_LOCATION_KEY;
pub const ICEBERG_METADATA_LOCATION_UNDERSCORE_KEY: &str =
    managed::METADATA_LOCATION_UNDERSCORE_KEY;
pub const ICEBERG_METADATA_LOCATION_KEYS: &[&str] = managed::METADATA_LOCATION_KEYS;
pub const ICEBERG_PREVIOUS_METADATA_LOCATION_KEY: &str = managed::PREVIOUS_METADATA_LOCATION_KEY;

/// Iceberg location properties mirrored in a Glue storage descriptor.
pub const WRITE_LOCATION_PROPERTIES: &[&str] = &[
    "write.data.path",
    "write.metadata.path",
    "write.object-storage.path",
    "write.folder-storage.path",
];

pub fn is_iceberg_table_marker(key: &str, value: &str) -> bool {
    managed::is_lake_source_marker(key, value, ICEBERG_TABLE_TYPE_VALUE)
}

/// A storage-discovered alias may cache metadata_location without
/// making the pointer authoritative for reads.
pub fn catalog_managed_iceberg_from_properties(properties: &[(String, String)]) -> bool {
    properties.iter().any(|(key, value)| {
        let key = key.trim();
        is_iceberg_table_marker(key, value.trim()) || key.starts_with("metadata.")
    })
}

pub fn is_iceberg_table_properties<'a, I>(properties: I) -> bool
where
    I: IntoIterator<Item = (&'a str, &'a str)>,
{
    properties.into_iter().any(|(key, value)| {
        managed::is_lake_source_marker(key.trim(), value.trim(), ICEBERG_TABLE_TYPE_VALUE)
            || managed::is_metadata_location_key(key.trim())
    })
}
