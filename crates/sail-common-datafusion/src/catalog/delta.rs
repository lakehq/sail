// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, Fields, Schema, SchemaRef, TimeUnit};
use parquet_variant_compute::VariantType;
use serde::{Deserialize, Serialize};

use super::managed;
use crate::column_features::SAIL_WRITE_TARGET_NULLABLE_METADATA_KEY;
use crate::variant::{is_variant_storage_field, variant_metadata_field};

pub const DELTA_TABLE_TYPE_VALUE: &str = "delta";
pub const DELTA_UNITY_TABLE_ID_KEY: &str = "io.unitycatalog.tableId";
pub const DELTA_UNITY_TABLE_ID_LEGACY_KEY: &str = "table_id";
pub const DELTA_UNITY_TABLE_ID_OLD_KEY: &str = "ucTableId";

/// A Delta protocol, with the fields of the `protocol` action of the Delta log.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeltaProtocolInfo {
    pub min_reader_version: i32,
    pub min_writer_version: i32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reader_features: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub writer_features: Option<Vec<String>>,
}

/// The Delta table metadata that a catalog keeps for a table, with the fields of the
/// `metaData` action of the Delta log.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeltaMetadataInfo {
    pub schema_string: String,
    pub partition_columns: Vec<String>,
    pub configuration: BTreeMap<String, String>,
    pub description: Option<String>,
}

/// The protocol, the metadata, and the in-commit timestamp of the first version of a
/// Delta table, which a catalog registers the table with.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeltaCreatedVersion {
    pub protocol: DeltaProtocolInfo,
    pub metadata: DeltaMetadataInfo,
    pub in_commit_timestamp: i64,
    /// The row ID high-water mark of the row tracking domain, for a first version that
    /// assigns row IDs to the data that it adds.
    #[serde(default)]
    pub row_id_high_water_mark: Option<i64>,
    /// The paths of the clustering columns of the clustering domain, for a first version
    /// of a clustered table. A clustered table can have no clustering columns.
    #[serde(default)]
    pub clustering_columns: Option<Vec<Vec<String>>>,
}

/// A domain metadata action of the Delta log.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeltaDomainMetadataInfo {
    pub domain: String,
    #[serde(default)]
    pub configuration: String,
    #[serde(default)]
    pub removed: bool,
}

/// A staged commit of a catalog-managed Delta table that a catalog ratifies.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct DeltaCatalogCommit {
    pub table_id: String,
    pub table_uri: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commit_info: Option<DeltaCatalogCommitInfo>,
    /// The latest version of the table that is published.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latest_backfilled_version: Option<i64>,
    /// The actions of the commit that the catalog derives the table metadata from.
    #[serde(default)]
    pub delta_log: DeltaCommitActions,
}

/// Log access for external catalog reconciliation. The catalog can lazily inspect
/// the definition at its last published version, which may precede the DDL's base.
#[async_trait::async_trait]
pub trait DeltaMetadataHistory: Send + Sync {
    /// An old definition may no longer be available after log cleanup.
    async fn definition(
        &self,
        version: i64,
    ) -> datafusion_common::Result<Option<DeltaCommitActions>>;

    /// Last definition-changing version and its original timestamp in the inclusive range.
    async fn latest_metadata_commit(
        &self,
        start: i64,
        end: i64,
    ) -> datafusion_common::Result<Option<(i64, i64)>>;
}

/// Driver-local synchronization of filesystem-committed Delta metadata.
#[derive(Clone, Default)]
pub struct DeltaCatalogMetadataSync {
    pub table_id: Option<String>,
    pub table_uri: Option<String>,
    pub is_external: bool,
    pub version: i64,
    pub timestamp: i64,
    /// A no-op retry supplies only the base snapshot, without new actions.
    pub delta_log: DeltaCommitActions,
    pub history: Option<Arc<dyn DeltaMetadataHistory>>,
}

/// The staged commit file of a Delta commit.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct DeltaCatalogCommitInfo {
    pub version: i64,
    /// The in-commit timestamp of the commit.
    pub timestamp: i64,
    pub file_name: String,
    pub file_size: i64,
    pub file_modification_timestamp: i64,
}

/// The metadata action, the protocol action, and the domain metadata actions of a Delta
/// commit, in the form of the Delta log. The metadata action and the protocol action come
/// with the metadata and the protocol of the snapshot that the commit is based on, so that
/// the catalog can tell what the commit changes.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeltaCommitActions {
    #[serde(rename = "metaData", default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<DeltaMetadataInfo>,
    /// The metadata of the base snapshot when the commit changes the table definition.
    #[serde(
        rename = "baseMetaData",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub base_metadata: Option<DeltaMetadataInfo>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub protocol: Option<DeltaProtocolInfo>,
    /// The protocol of the base snapshot when the commit changes the table definition.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_protocol: Option<DeltaProtocolInfo>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub domain_metadata: Vec<DeltaDomainMetadataInfo>,
    /// Domains of the base snapshot used by catalogs that replace the entire property map.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub base_domain_metadata: Vec<DeltaDomainMetadataInfo>,
}

/// A commit of a catalog-managed Delta table that a catalog ratified.
#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct DeltaRatifiedCommit {
    pub version: i64,
    pub timestamp: i64,
    pub file_name: String,
    pub file_size: i64,
    pub file_modification_timestamp: i64,
}

/// The latest version of a catalog-managed Delta table that a catalog ratified, and the
/// ratified commits that the catalog returns, which are the ones that are not reported to
/// it as published.
#[derive(Debug, Clone, Default, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct DeltaRatifiedCommits {
    pub latest_table_version: i64,
    pub commits: Vec<DeltaRatifiedCommit>,
}

/// Whether a Delta table is catalog-managed, as the catalog told when it resolved the table.
#[derive(Debug, Clone, Copy, Default, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub enum DeltaCatalogManaged {
    /// The catalog ratifies the commits of the table.
    Yes,
    /// The table is committed to the file system.
    No,
    /// The catalog did not tell, so the protocol of the published Delta log decides.
    #[default]
    Undetermined,
}

/// What a catalog told about a Delta table whose commits it may ratify, when it resolved
/// the table. A statement reads and commits the table from this state, so that the catalog
/// is asked once.
#[derive(Debug, Clone, Default, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct DeltaCatalogState {
    pub catalog_managed: DeltaCatalogManaged,
    /// Whether the catalog explicitly permits data file layout changes.
    #[serde(default)]
    pub data_reorganization_allowed: bool,
    /// Whether the catalog explicitly permits cleanup of obsolete data files.
    #[serde(default)]
    pub data_cleanup_allowed: bool,
    /// All the ratified commits of the table when it was resolved, for a catalog that
    /// returned them with the table. They are requested from the catalog otherwise.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commits: Option<DeltaRatifiedCommits>,
    /// Whether the catalog registers a table before version 0 of the table is written, in
    /// which case the first reader or writer of a table without a Delta log writes it.
    #[serde(default)]
    pub registered_before_log: bool,
}

/// Properties that carry the Unity Catalog table UUID in Delta table metadata.
pub fn is_unity_table_id_key(key: &str) -> bool {
    key.eq_ignore_ascii_case(DELTA_UNITY_TABLE_ID_KEY)
        || key.eq_ignore_ascii_case(DELTA_UNITY_TABLE_ID_LEGACY_KEY)
        || key.eq_ignore_ascii_case(DELTA_UNITY_TABLE_ID_OLD_KEY)
}

/// Properties that bind a Delta log to a catalog or commit coordinator.
pub fn is_delta_coordinated_property(key: &str) -> bool {
    is_unity_table_id_key(key)
        || key
            .to_ascii_lowercase()
            .starts_with("delta.coordinatedcommits.")
        || key.eq_ignore_ascii_case("delta.feature.catalogManaged")
        || key.eq_ignore_ascii_case("delta.feature.catalogOwned")
        || key.eq_ignore_ascii_case("delta.feature.catalogOwned-preview")
}

pub fn is_delta_table_properties<'a, I>(properties: I) -> bool
where
    I: IntoIterator<Item = (&'a str, &'a str)>,
{
    managed::is_lake_source_properties(properties, DELTA_TABLE_TYPE_VALUE)
}

pub fn unity_table_id_value<'a, I>(properties: I) -> Option<&'a str>
where
    I: IntoIterator<Item = (&'a str, &'a str)>,
    I::IntoIter: Clone,
{
    let properties = properties.into_iter();
    managed::property_value(properties.clone(), DELTA_UNITY_TABLE_ID_KEY)
        .or_else(|| managed::property_value(properties.clone(), DELTA_UNITY_TABLE_ID_LEGACY_KEY))
        .or_else(|| managed::property_value(properties, DELTA_UNITY_TABLE_ID_OLD_KEY))
}

/// Unity Catalog OSS `/delta/v1` required Delta table properties (`DeltaRestService.java:70-76`).
pub const UC_MANAGED_DELTA_REQUIRED_PROPERTIES: [(&str, &str); 5] = [
    ("delta.enableInCommitTimestamps", "true"),
    ("delta.enableDeletionVectors", "true"),
    ("delta.checkpointPolicy", "v2"),
    ("delta.checkpoint.writeStatsAsStruct", "true"),
    ("delta.checkpoint.writeStatsAsJson", "true"),
];

pub fn canonicalize_uc_contract_property_key(bare: &str) -> Option<&'static str> {
    match bare.trim().to_ascii_lowercase().as_str() {
        "delta.enableincommittimestamps"
        | "enable_in_commit_timestamps"
        | "enableincommittimestamps" => Some("delta.enableInCommitTimestamps"),
        "delta.enabledeletionvectors" | "enable_deletion_vectors" | "enabledeletionvectors" => {
            Some("delta.enableDeletionVectors")
        }
        "delta.checkpointpolicy" | "checkpoint_policy" | "checkpointpolicy" => {
            Some("delta.checkpointPolicy")
        }
        "delta.checkpoint.writestatsasstruct"
        | "checkpoint_write_stats_as_struct"
        | "checkpointwritestatsasstruct"
        | "write_stats_as_struct"
        | "writestatsasstruct" => Some("delta.checkpoint.writeStatsAsStruct"),
        "delta.checkpoint.writestatsasjson"
        | "checkpoint_write_stats_as_json"
        | "checkpointwritestatsasjson"
        | "write_stats_as_json"
        | "writestatsasjson" => Some("delta.checkpoint.writeStatsAsJson"),
        "delta.enableicebergcompatv2" | "enable_iceberg_compat_v2" | "enableicebergcompatv2" => {
            Some("delta.enableIcebergCompatV2")
        }
        _ => None,
    }
}

pub fn uc_managed_required_property_value(key: &str) -> Option<&'static str> {
    let bare = key.strip_prefix("option.").unwrap_or(key).trim();
    let lookup = canonicalize_uc_contract_property_key(bare).unwrap_or(bare);
    UC_MANAGED_DELTA_REQUIRED_PROPERTIES
        .iter()
        .find_map(|&(req_key, required)| req_key.eq_ignore_ascii_case(lookup).then_some(required))
}

pub fn is_user_forbidden_reserved_delta_property(key: &str) -> bool {
    let bare = key.strip_prefix("option.").unwrap_or(key).trim();
    bare.eq_ignore_ascii_case("is_managed_location")
}

fn unshredded_variant_arrow_type() -> DataType {
    DataType::Struct(
        vec![
            variant_metadata_field(DataType::Binary, false),
            Field::new("value", DataType::Binary, false),
        ]
        .into(),
    )
}

fn strip_sail_write_metadata(mut field: Field) -> Field {
    if field
        .metadata()
        .contains_key(SAIL_WRITE_TARGET_NULLABLE_METADATA_KEY)
    {
        let mut metadata = field.metadata().clone();
        metadata.remove(SAIL_WRITE_TARGET_NULLABLE_METADATA_KEY);
        field = field.with_metadata(metadata);
    }
    field
}

/// Shared Arrow-level Delta field normalization.
pub fn normalize_delta_arrow_field(field: &Field) -> Field {
    if is_variant_storage_field(field) {
        let normalized = field
            .clone()
            .with_data_type(unshredded_variant_arrow_type())
            .with_extension_type(VariantType);
        return strip_sail_write_metadata(normalized);
    }
    let normalized_type = match field.data_type() {
        DataType::Timestamp(_, Some(_)) => {
            DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::<str>::from("UTC")))
        }
        DataType::List(elem) => {
            DataType::List(Arc::new(normalize_delta_arrow_field(elem.as_ref())))
        }
        DataType::LargeList(elem) => {
            DataType::LargeList(Arc::new(normalize_delta_arrow_field(elem.as_ref())))
        }
        DataType::ListView(elem) => {
            DataType::ListView(Arc::new(normalize_delta_arrow_field(elem.as_ref())))
        }
        DataType::LargeListView(elem) => {
            DataType::LargeListView(Arc::new(normalize_delta_arrow_field(elem.as_ref())))
        }
        DataType::FixedSizeList(elem, size) => {
            DataType::FixedSizeList(Arc::new(normalize_delta_arrow_field(elem.as_ref())), *size)
        }
        DataType::Struct(fields) => DataType::Struct(
            fields
                .iter()
                .map(|f| Arc::new(normalize_delta_arrow_field(f.as_ref())))
                .collect::<Fields>(),
        ),
        DataType::Map(entries, sorted) => DataType::Map(
            Arc::new(normalize_delta_arrow_field(entries.as_ref())),
            *sorted,
        ),
        other => other.clone(),
    };
    let normalized_field = if &normalized_type != field.data_type() {
        field.clone().with_data_type(normalized_type)
    } else {
        field.clone()
    };
    strip_sail_write_metadata(normalized_field)
}

/// Shared Arrow-level Delta schema normalization.
pub fn normalize_delta_arrow_schema(schema: &SchemaRef) -> SchemaRef {
    let normalized_fields: Vec<Field> = schema
        .fields()
        .iter()
        .map(|field| normalize_delta_arrow_field(field.as_ref()))
        .collect();
    let differs = !schema
        .fields()
        .iter()
        .map(|field| field.as_ref())
        .eq(normalized_fields.iter());
    if differs {
        Arc::new(Schema::new(normalized_fields))
    } else {
        Arc::clone(schema)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn coordinated_properties_are_not_arbitrary_substrings() {
        for key in [
            DELTA_UNITY_TABLE_ID_KEY,
            DELTA_UNITY_TABLE_ID_LEGACY_KEY,
            DELTA_UNITY_TABLE_ID_OLD_KEY,
            "delta.coordinatedCommits.commitCoordinator-preview",
            "delta.coordinatedCommits.tableConf-preview",
            "delta.feature.catalogManaged",
            "delta.feature.catalogOwned",
        ] {
            assert!(is_delta_coordinated_property(key));
            assert!(is_delta_coordinated_property(&key.to_ascii_uppercase()));
        }
        for key in [
            "community.owner",
            "owner.unity",
            "catalogManaged.notes",
            "delta.coordinatedCommitsNotes",
        ] {
            assert!(!is_delta_coordinated_property(key));
        }
    }
}
