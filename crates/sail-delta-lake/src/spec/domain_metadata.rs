// SPDX-License-Identifier: Apache-2.0

//! Typed Delta Lake domain metadata models (`delta.rowTracking`, `delta.clustering`) and
//! spec-level helpers shared across schema, snapshot, checkpoint, inspection, writer, and
//! transaction modules.

use std::collections::HashMap;

use sail_common::utils::string::spark_case_insensitive_name_eq;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::spec::statistics::is_skipping_eligible_datatype;
use crate::spec::{
    ColumnMappingMode, ColumnName, DataType, DeltaError, DeltaOperation, DeltaResult,
    DomainMetadata, Protocol, StructType, TableFeature,
};

pub const ROW_TRACKING_DOMAIN_NAME: &str = "delta.rowTracking";
pub const CLUSTERING_DOMAIN_NAME: &str = "delta.clustering";

pub const ENABLE_ROW_TRACKING_KEY: &str = "delta.enableRowTracking";
pub const ROW_TRACKING_SUSPENDED_KEY: &str = "delta.rowTrackingSuspended";
pub const MATERIALIZED_ROW_ID_COLUMN_NAME_KEY: &str =
    "delta.rowTracking.materializedRowIdColumnName";
pub const MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME_KEY: &str =
    "delta.rowTracking.materializedRowCommitVersionColumnName";

pub const MATERIALIZED_ROW_ID_COLUMN_NAME_PREFIX: &str = "_row-id-col-";
pub const MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME_PREFIX: &str = "_row-commit-version-col-";
pub const ROW_TRACKING_PRESERVED_TAG: &str = "delta.rowTracking.preserved";

/// High-water mark value representing an empty table with no assigned row IDs.
pub const MISSING_ROW_ID_HIGH_WATER_MARK: i64 = -1;

/// The typed configuration of the `delta.rowTracking` metadata domain.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RowTrackingDomain {
    pub row_id_high_water_mark: i64,
}

impl RowTrackingDomain {
    /// Constructs a validated `RowTrackingDomain`, enforcing `row_id_high_water_mark >= -1`.
    pub fn try_new(row_id_high_water_mark: i64) -> DeltaResult<Self> {
        if row_id_high_water_mark < MISSING_ROW_ID_HIGH_WATER_MARK {
            return Err(DeltaError::generic(format!(
                "delta.rowTracking rowIdHighWaterMark must be >= {MISSING_ROW_ID_HIGH_WATER_MARK}, got {row_id_high_water_mark}"
            )));
        }
        Ok(Self {
            row_id_high_water_mark,
        })
    }

    /// Parses `RowTrackingDomain` from the configuration JSON of a `delta.rowTracking` domain
    /// metadata action, accepting both JSON numbers and integer strings and enforcing `>= -1`.
    pub fn from_configuration(configuration: &str) -> DeltaResult<Self> {
        let value: Value = serde_json::from_str(configuration)?;
        let high_water_mark = parse_row_id_high_water_mark_value(&value)?;
        Self::try_new(high_water_mark)
    }

    /// Parses `RowTrackingDomain` from a [`DomainMetadata`] action.
    ///
    /// Returns `Ok(None)` when the action marks the domain as `removed`, and `Err` if the domain
    /// name does not match `delta.rowTracking` or the configuration is invalid.
    pub fn from_domain_metadata(domain_metadata: &DomainMetadata) -> DeltaResult<Option<Self>> {
        if domain_metadata.domain != ROW_TRACKING_DOMAIN_NAME {
            return Err(DeltaError::generic(format!(
                "expected {ROW_TRACKING_DOMAIN_NAME} domain metadata, got `{}`",
                domain_metadata.domain
            )));
        }
        if domain_metadata.removed {
            return Ok(None);
        }
        Self::from_configuration(&domain_metadata.configuration).map(Some)
    }

    /// Serializes this `RowTrackingDomain` into a [`DomainMetadata`] action after validating the
    /// `row_id_high_water_mark >= -1` invariant.
    pub fn to_domain_metadata(&self) -> DeltaResult<DomainMetadata> {
        let validated = Self::try_new(self.row_id_high_water_mark)?;
        Ok(DomainMetadata {
            domain: ROW_TRACKING_DOMAIN_NAME.to_string(),
            configuration: serde_json::to_string(&validated)?,
            removed: false,
        })
    }
}

impl<'de> Deserialize<'de> for RowTrackingDomain {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let value = Value::deserialize(deserializer)?;
        let high_water_mark =
            parse_row_id_high_water_mark_value(&value).map_err(serde::de::Error::custom)?;
        Self::try_new(high_water_mark).map_err(serde::de::Error::custom)
    }
}

fn parse_row_id_high_water_mark_value(configuration: &Value) -> DeltaResult<i64> {
    let value = configuration
        .as_object()
        .and_then(|object| object.get("rowIdHighWaterMark"))
        .ok_or_else(|| {
            DeltaError::generic("delta.rowTracking domain metadata is missing rowIdHighWaterMark")
        })?;
    match value {
        Value::Number(number) => number.as_i64().ok_or_else(|| {
            DeltaError::generic("delta.rowTracking rowIdHighWaterMark must be representable as i64")
        }),
        Value::String(string) => string.parse::<i64>().map_err(|_| {
            DeltaError::generic("delta.rowTracking rowIdHighWaterMark must be an integer string")
        }),
        _ => Err(DeltaError::generic(
            "delta.rowTracking rowIdHighWaterMark must be a JSON number or string",
        )),
    }
}

/// Parses and validates `rowIdHighWaterMark` (`>= -1`) from an active `delta.rowTracking`
/// [`DomainMetadata`] action.
pub fn parse_row_id_high_water_mark(domain_metadata: &DomainMetadata) -> DeltaResult<i64> {
    let domain = RowTrackingDomain::from_domain_metadata(domain_metadata)?.ok_or_else(|| {
        DeltaError::generic("delta.rowTracking domain metadata is removed")
    })?;
    Ok(domain.row_id_high_water_mark)
}

/// Returns `true` if `delta.enableRowTracking` is set to `"true"` (case-insensitive) in
/// `configuration`.
pub fn row_tracking_enabled(configuration: &HashMap<String, String>) -> bool {
    configuration
        .get(ENABLE_ROW_TRACKING_KEY)
        .is_some_and(|value| value.eq_ignore_ascii_case("true"))
}

/// Returns `true` if `delta.rowTrackingSuspended` is set to `"true"` (case-insensitive) in
/// `configuration`.
pub fn row_tracking_suspended(configuration: &HashMap<String, String>) -> bool {
    configuration
        .get(ROW_TRACKING_SUSPENDED_KEY)
        .is_some_and(|value| value.eq_ignore_ascii_case("true"))
}

/// Returns `true` if `configuration` requests the Delta `rowTracking` table feature, either via
/// `delta.enableRowTracking = true` or via `delta.feature.rowTracking = supported|enabled`.
pub fn configuration_supports_row_tracking(configuration: &HashMap<String, String>) -> bool {
    const FEATURE_PREFIX: &str = "delta.feature.";
    row_tracking_enabled(configuration)
        || configuration.iter().any(|(key, value)| {
            key.len() > FEATURE_PREFIX.len()
                && key
                    .get(..FEATURE_PREFIX.len())
                    .is_some_and(|prefix| prefix.eq_ignore_ascii_case(FEATURE_PREFIX))
                && key
                    .get(FEATURE_PREFIX.len()..)
                    .is_some_and(|feature| {
                        feature.eq_ignore_ascii_case(TableFeature::RowTracking.as_str())
                    })
                && (value.eq_ignore_ascii_case("supported")
                    || value.eq_ignore_ascii_case("enabled"))
        })
}

/// Updates `delta.rowTracking.materializedRowIdColumnName` and
/// `delta.rowTracking.materializedRowCommitVersionColumnName` in `configuration` after
/// `final_protocol` has been resolved, matching Delta Spark's
/// `MaterializedRowTrackingColumn.updateMaterializedColumnName`.
///
/// - When `final_protocol` does not support `rowTracking`, both properties are removed.
/// - When `final_protocol` supports `rowTracking`, each property preserves its value from
///   `old_config` when present (e.g. across `REPLACE TABLE`) or receives a freshly generated
///   UUID-suffixed name otherwise.
pub fn update_materialized_row_tracking_column_names(
    final_protocol: &Protocol,
    old_config: Option<&HashMap<String, String>>,
    configuration: &mut HashMap<String, String>,
) {
    if !final_protocol.supports_writer_feature(&TableFeature::RowTracking) {
        configuration.retain(|key, _| {
            !key.eq_ignore_ascii_case(MATERIALIZED_ROW_ID_COLUMN_NAME_KEY)
                && !key.eq_ignore_ascii_case(MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME_KEY)
        });
        return;
    }

    for (key, prefix) in [
        (
            MATERIALIZED_ROW_ID_COLUMN_NAME_KEY,
            MATERIALIZED_ROW_ID_COLUMN_NAME_PREFIX,
        ),
        (
            MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME_KEY,
            MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME_PREFIX,
        ),
    ] {
        configuration.retain(|existing_key, _| !existing_key.eq_ignore_ascii_case(key));
        let value = old_config
            .and_then(|old| old.get(key))
            .cloned()
            .unwrap_or_else(|| format!("{prefix}{}", uuid::Uuid::new_v4()));
        configuration.insert(key.to_string(), value);
    }
}

/// The typed configuration of the `delta.clustering` metadata domain.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ClusteringDomain {
    /// The path of each clustering column, with physical column names.
    pub clustering_columns: Vec<Vec<String>>,
}

impl ClusteringDomain {
    pub fn empty() -> Self {
        Self {
            clustering_columns: Vec::new(),
        }
    }

    pub fn from_configuration(configuration: &str) -> DeltaResult<Self> {
        Ok(serde_json::from_str(configuration)?)
    }

    pub fn from_domain_metadata(domain_metadata: &DomainMetadata) -> DeltaResult<Option<Self>> {
        if domain_metadata.domain != CLUSTERING_DOMAIN_NAME {
            return Err(DeltaError::generic(format!(
                "expected {CLUSTERING_DOMAIN_NAME} domain metadata, got `{}`",
                domain_metadata.domain
            )));
        }
        if domain_metadata.removed {
            return Ok(None);
        }
        Self::from_configuration(&domain_metadata.configuration).map(Some)
    }

    pub fn to_domain_metadata(&self) -> DeltaResult<DomainMetadata> {
        Ok(DomainMetadata {
            domain: CLUSTERING_DOMAIN_NAME.to_string(),
            configuration: serde_json::to_string(self)?,
            removed: false,
        })
    }

    pub fn into_column_names(self) -> Vec<ColumnName> {
        self.clustering_columns
            .into_iter()
            .map(ColumnName::new)
            .collect()
    }
}

/// Returns `true` when two physical column paths refer to the same column.
///
/// Delta's `delta.clustering` domain metadata matches physical column paths
/// case-insensitively regardless of column mapping mode (e.g. tables upgraded
/// from `columnMapping.mode = 'none'` to `'name'` keep original column names as
/// physical names that may differ in case from `delta.clustering`).
pub fn physical_path_eq(a: &[String], b: &[String]) -> bool {
    a.len() == b.len()
        && a.iter()
            .zip(b)
            .all(|(left, right)| spark_case_insensitive_name_eq(left, right))
}

/// Resolves a physical column path back to its logical column path in `schema` without
/// allocating a full-schema lookup map.
pub fn resolve_logical_path(
    schema: &StructType,
    physical_path: &[String],
    mode: ColumnMappingMode,
) -> Option<Vec<String>> {
    if physical_path.is_empty() {
        return None;
    }
    let mut current = schema;
    let mut logical = Vec::with_capacity(physical_path.len());
    for (index, segment) in physical_path.iter().enumerate() {
        let field = current
            .fields()
            .find(|field| spark_case_insensitive_name_eq(field.physical_name(mode), segment))?;
        logical.push(field.name().clone());
        if index + 1 < physical_path.len() {
            let DataType::Struct(children) = field.data_type() else {
                return None;
            };
            current = children;
        }
    }
    Some(logical)
}

/// Returns `true` if `schema` contains a data-skipping-eligible leaf column at `physical_path`.
pub fn has_skipping_eligible_physical_column(
    schema: &StructType,
    mode: ColumnMappingMode,
    physical_path: &[String],
) -> bool {
    if physical_path.is_empty() {
        return false;
    }
    let mut current = schema;
    for (index, segment) in physical_path.iter().enumerate() {
        let Some(field) = current
            .fields()
            .find(|field| spark_case_insensitive_name_eq(field.physical_name(mode), segment))
        else {
            return false;
        };
        if index + 1 < physical_path.len() {
            let DataType::Struct(children) = field.data_type() else {
                return false;
            };
            current = children;
        } else {
            return is_skipping_eligible_datatype(field.data_type(), false);
        }
    }
    false
}

/// Returns the paths of the clustering columns of a table with the given protocol and
/// metadata domains, with physical column names. A table that is not clustered has none.
pub fn clustering_columns(
    protocol: &Protocol,
    domain_metadata: &HashMap<String, DomainMetadata>,
) -> DeltaResult<Vec<ColumnName>> {
    if !protocol.supports_writer_feature(&TableFeature::Clustering) {
        return Ok(vec![]);
    }
    match domain_metadata.get(CLUSTERING_DOMAIN_NAME) {
        Some(domain) if !domain.removed => {
            Ok(ClusteringDomain::from_configuration(&domain.configuration)?.into_column_names())
        }
        _ => Ok(vec![]),
    }
}

/// Existing table clustering state passed to [`effective_clustering_columns_for_write`].
pub struct ExistingClusteringContext<'a> {
    pub protocol: &'a Protocol,
    pub domain_metadata: &'a HashMap<String, DomainMetadata>,
    /// Optional existing logical schema and column mapping mode, used to format logical column
    /// names in error messages when a clustering column is removed.
    pub schema: Option<(&'a StructType, ColumnMappingMode)>,
}

/// Outcome of resolving effective clustering columns for a write or commit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EffectiveClusteringColumns {
    /// Keep the table's existing clustering columns unchanged.
    Keep(Vec<ColumnName>),
    /// Reset `delta.clustering` to empty clustering columns (e.g. newly clustered table,
    /// `REPLACE TABLE` without `CLUSTER BY`, or unconditional full-table overwrite whose new
    /// schema drops or invalidates a clustering column).
    ResetEmpty,
}

impl EffectiveClusteringColumns {
    pub fn into_columns(self) -> Vec<ColumnName> {
        match self {
            Self::Keep(columns) => columns,
            Self::ResetEmpty => Vec::new(),
        }
    }

    pub fn columns(&self) -> &[ColumnName] {
        match self {
            Self::Keep(columns) => columns,
            Self::ResetEmpty => &[],
        }
    }

    pub fn is_reset_empty(&self) -> bool {
        matches!(self, Self::ResetEmpty)
    }
}

fn format_clustering_column_path(
    physical_path: &[String],
    existing_schema: Option<(&StructType, ColumnMappingMode)>,
) -> String {
    existing_schema
        .and_then(|(schema, mode)| resolve_logical_path(schema, physical_path, mode))
        .unwrap_or_else(|| physical_path.to_vec())
        .join(".")
}

/// Resolves the effective clustering columns for a write or commit, shared between
/// `transaction::clustering::finalize_clustering` and `writer_exec`.
///
/// - When `target_protocol` does not support `clustering`, returns `Keep(vec![])`.
/// - When the table is newly becoming clustered or the operation is a `REPLACE TABLE`, returns
///   `ResetEmpty`.
/// - When `schema_updated` is `false`, preserves existing clustering columns (`Keep`).
/// - When `schema_updated` is `true` and any existing clustering column is missing or no longer
///   skipping-eligible in `(target_schema, target_mode)`:
///   - Returns `ResetEmpty` for unconditional full-table overwrites (clearing stale clustering
///     columns during `overwriteSchema = true`).
///   - Returns `Err(DeltaError::Unsupported(..))` for all other operations (formatting logical
///     names via [`resolve_logical_path`] when `existing.schema` is provided).
pub fn effective_clustering_columns_for_write(
    existing: Option<&ExistingClusteringContext<'_>>,
    target_protocol: &Protocol,
    target_schema: &StructType,
    target_mode: ColumnMappingMode,
    operation: &DeltaOperation,
    schema_updated: bool,
) -> DeltaResult<EffectiveClusteringColumns> {
    if !target_protocol.supports_writer_feature(&TableFeature::Clustering) {
        return Ok(EffectiveClusteringColumns::Keep(Vec::new()));
    }
    let Some(existing) =
        existing.filter(|ctx| ctx.protocol.supports_writer_feature(&TableFeature::Clustering))
    else {
        return Ok(EffectiveClusteringColumns::ResetEmpty);
    };
    if operation.is_table_replace() {
        return Ok(EffectiveClusteringColumns::ResetEmpty);
    }
    let existing_columns = clustering_columns(existing.protocol, existing.domain_metadata)?;
    if existing_columns.is_empty() || !schema_updated {
        return Ok(EffectiveClusteringColumns::Keep(existing_columns));
    }
    let missing = existing_columns
        .iter()
        .filter(|column| {
            !has_skipping_eligible_physical_column(target_schema, target_mode, column.path())
        })
        .map(|column| format_clustering_column_path(column.path(), existing.schema))
        .collect::<Vec<_>>();
    if !missing.is_empty() {
        if operation.is_unconditional_overwrite() {
            return Ok(EffectiveClusteringColumns::ResetEmpty);
        }
        return Err(DeltaError::Unsupported(format!(
            "Removing the clustering columns ({}) of a Delta table is not supported",
            missing.join(", ")
        )));
    }
    Ok(EffectiveClusteringColumns::Keep(existing_columns))
}
