// SPDX-License-Identifier: Apache-2.0
// SPDX-FileAttributionText: License: https://github.com/delta-io/delta-kernel-rs/blob/f105333a003232d7284f1a8f06cca3b6d6b232a9/LICENSE
// SPDX-FileCopyrightText: Copyright 2023-2024 The Delta Kernel Rust Authors
// SPDX-FileCopyrightText: Portions Copyright 2025-2026 LakeSail, Inc.
// SPDX-FileContributor: Ported and modified by LakeSail, Inc. in 2026

use std::collections::HashMap;
use std::num::NonZeroU64;
use std::str::FromStr;
use std::time::Duration;

use parquet::file::properties::WriterVersion;
use serde::{Deserialize, Serialize};

use crate::spec::domain_metadata::{
    ENABLE_ROW_TRACKING_KEY, MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME_KEY,
    MATERIALIZED_ROW_ID_COLUMN_NAME_KEY, ROW_TRACKING_SUSPENDED_KEY,
};
use crate::spec::schema::{ColumnMappingMode, ColumnName};
use crate::spec::{DeltaError as DeltaTableError, DeltaResult};

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/delta-io/delta-kernel-rs/blob/f105333a003232d7284f1a8f06cca3b6d6b232a9/kernel/src/table_properties.rs#L183-L204
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum DataSkippingNumIndexedCols {
    AllColumns,
    NumColumns(u64),
}

impl DataSkippingNumIndexedCols {
    pub const DEFAULT_NUM_COLUMNS: u64 = 32;

    /// Returns `None` for [`Self::AllColumns`], or `Some(n)` for a bounded column limit.
    pub fn limit(self) -> Option<u64> {
        match self {
            Self::AllColumns => None,
            Self::NumColumns(n) => Some(n),
        }
    }
}

impl FromStr for DataSkippingNumIndexedCols {
    type Err = DeltaTableError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let num: i64 = value.parse().map_err(|_| {
            DeltaTableError::generic("couldn't parse DataSkippingNumIndexedCols to an integer")
        })?;
        match num {
            -1 => Ok(Self::AllColumns),
            x if x >= 0 => Ok(Self::NumColumns(x as u64)),
            _ => Err(DeltaTableError::generic(
                "couldn't parse DataSkippingNumIndexedCols to positive integer",
            )),
        }
    }
}
// SPDX-SnippetEnd

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/delta-io/delta-kernel-rs/blob/f105333a003232d7284f1a8f06cca3b6d6b232a9/kernel/src/table_properties.rs#L206-L229
#[derive(Serialize, Deserialize, Debug, Copy, Clone, PartialEq, Eq, Default)]
pub enum IsolationLevel {
    #[default]
    Serializable,
    WriteSerializable,
    SnapshotIsolation,
}

impl AsRef<str> for IsolationLevel {
    fn as_ref(&self) -> &str {
        match self {
            Self::Serializable => "Serializable",
            Self::WriteSerializable => "WriteSerializable",
            Self::SnapshotIsolation => "SnapshotIsolation",
        }
    }
}

impl FromStr for IsolationLevel {
    type Err = DeltaTableError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_ascii_lowercase().as_str() {
            "serializable" => Ok(Self::Serializable),
            "writeserializable" | "write_serializable" => Ok(Self::WriteSerializable),
            "snapshotisolation" | "snapshot_isolation" => Ok(Self::SnapshotIsolation),
            _ => Err(DeltaTableError::generic(format!(
                "Invalid string for IsolationLevel: {s}"
            ))),
        }
    }
}
// SPDX-SnippetEnd

#[derive(Debug, Copy, Clone, PartialEq, Eq, Default)]
pub enum CheckpointPolicy {
    #[default]
    Classic,
    V2,
}

impl FromStr for CheckpointPolicy {
    type Err = DeltaTableError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "classic" => Ok(Self::Classic),
            "v2" => Ok(Self::V2),
            _ => Err(DeltaTableError::generic(format!(
                "invalid value for delta.checkpointPolicy: {value}; expected classic or v2"
            ))),
        }
    }
}

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/delta-io/delta-kernel-rs/blob/f105333a003232d7284f1a8f06cca3b6d6b232a9/kernel/src/table_properties.rs#L31-L180
#[derive(Debug, Clone, Eq, PartialEq, Default)]
pub struct TableProperties {
    pub append_only: Option<bool>,
    pub checkpoint_interval: Option<NonZeroU64>,
    pub checkpoint_policy: Option<CheckpointPolicy>,
    pub checkpoint_write_stats_as_json: Option<bool>,
    pub checkpoint_write_stats_as_struct: Option<bool>,
    pub write_checksum_file_enabled: Option<bool>,
    pub enable_in_commit_timestamps: Option<bool>,
    pub enable_type_widening: Option<bool>,
    pub enable_variant_shredding: Option<bool>,
    pub randomize_file_prefixes: Option<bool>,
    pub random_prefix_length: Option<u32>,
    pub write_partition_columns_to_parquet: Option<bool>,
    pub enable_materialize_partition_columns_feature: Option<bool>,
    pub enable_row_tracking: Option<bool>,
    pub row_tracking_suspended: Option<bool>,
    pub materialized_row_id_column_name: Option<String>,
    pub materialized_row_commit_version_column_name: Option<String>,
    pub in_commit_timestamp_enablement_version: Option<i64>,
    pub in_commit_timestamp_enablement_timestamp: Option<i64>,
    pub column_mapping_mode: Option<ColumnMappingMode>,
    pub data_skipping_num_indexed_cols: Option<DataSkippingNumIndexedCols>,
    pub data_skipping_stats_columns: Option<Vec<ColumnName>>,
    pub data_skipping_string_prefix_length: Option<usize>,
    pub parquet_format_version: Option<WriterVersion>,
    pub deleted_file_retention_duration: Option<Duration>,
    pub set_transaction_retention_duration: Option<Duration>,
    pub isolation_level: Option<IsolationLevel>,
    pub log_retention_duration: Option<Duration>,
    pub enable_expired_log_cleanup: Option<bool>,
    pub log_compaction_interval: Option<NonZeroU64>,
    pub unknown_properties: HashMap<String, String>,
}
// SPDX-SnippetEnd

impl<K, V, I> From<I> for TableProperties
where
    I: IntoIterator<Item = (K, V)>,
    K: AsRef<str> + Into<String>,
    V: AsRef<str> + Into<String>,
{
    // SPDX-SnippetBegin
    // SPDX-License-Identifier: Apache-2.0
    // SPDX-SnippetComment: Credit: https://github.com/delta-io/delta-kernel-rs/blob/f105333a003232d7284f1a8f06cca3b6d6b232a9/kernel/src/table_properties/deserialize.rs#L20-L35
    fn from(unparsed: I) -> Self {
        let mut props = TableProperties::default();
        let unparsed = unparsed.into_iter().filter(|(k, v)| {
            try_parse_table_property(&mut props, k.as_ref(), v.as_ref()).is_none()
        });
        props.unknown_properties = unparsed.map(|(k, v)| (k.into(), v.into())).collect();
        props
    }
    // SPDX-SnippetEnd
}

const DEFAULT_LOG_RETENTION_SECS: u64 = 30 * 24 * 60 * 60;
const DEFAULT_DELETED_FILE_RETENTION_SECS: u64 = 7 * 24 * 60 * 60;
// Sail aligns with Spark/Delta's default of checkpointing every 10 committed versions.
const DEFAULT_CHECKPOINT_INTERVAL: NonZeroU64 =
    NonZeroU64::new(10).expect("non-zero checkpoint interval");

impl TableProperties {
    pub fn append_only(&self) -> bool {
        self.append_only.unwrap_or(false)
    }

    pub fn log_retention_duration(&self) -> Duration {
        self.log_retention_duration
            .unwrap_or(Duration::from_secs(DEFAULT_LOG_RETENTION_SECS))
    }

    pub fn enable_expired_log_cleanup(&self) -> bool {
        self.enable_expired_log_cleanup.unwrap_or(true)
    }

    pub fn checkpoint_interval(&self) -> NonZeroU64 {
        self.checkpoint_interval
            .unwrap_or(DEFAULT_CHECKPOINT_INTERVAL)
    }

    pub fn checkpoint_policy(&self) -> CheckpointPolicy {
        self.checkpoint_policy.unwrap_or_default()
    }

    pub fn write_checksum_file_enabled(&self) -> bool {
        self.write_checksum_file_enabled.unwrap_or(true)
    }

    pub fn enable_in_commit_timestamps(&self) -> bool {
        self.enable_in_commit_timestamps.unwrap_or(false)
    }

    pub fn enable_type_widening(&self) -> bool {
        self.enable_type_widening.unwrap_or(false)
    }

    pub fn enable_variant_shredding(&self) -> bool {
        self.enable_variant_shredding.unwrap_or(false)
    }

    // Column mapping forces random directories for data and change files only.
    pub(crate) fn data_file_prefix_length(&self, mode: ColumnMappingMode) -> u32 {
        if mode != ColumnMappingMode::None || self.randomize_file_prefixes == Some(true) {
            self.random_prefix_length.unwrap_or(2)
        } else {
            0
        }
    }

    pub(crate) fn deletion_vector_prefix_length(&self) -> u32 {
        self.data_file_prefix_length(ColumnMappingMode::None)
    }

    pub fn enable_row_tracking(&self) -> bool {
        self.enable_row_tracking.unwrap_or(false)
    }

    pub fn row_tracking_suspended(&self) -> bool {
        self.row_tracking_suspended.unwrap_or(false)
    }

    pub fn materialized_row_id_column_name(&self) -> Option<&str> {
        self.materialized_row_id_column_name.as_deref()
    }

    pub fn materialized_row_commit_version_column_name(&self) -> Option<&str> {
        self.materialized_row_commit_version_column_name.as_deref()
    }

    pub fn data_skipping_num_indexed_cols(&self) -> DataSkippingNumIndexedCols {
        self.data_skipping_num_indexed_cols
            .unwrap_or(DataSkippingNumIndexedCols::NumColumns(
                DataSkippingNumIndexedCols::DEFAULT_NUM_COLUMNS,
            ))
    }

    pub fn in_commit_timestamp_enablement_version(&self) -> Option<i64> {
        self.in_commit_timestamp_enablement_version
    }

    pub fn in_commit_timestamp_enablement_timestamp(&self) -> Option<i64> {
        self.in_commit_timestamp_enablement_timestamp
    }

    pub fn in_commit_timestamp_enablement(&self) -> Option<(i64, i64)> {
        self.in_commit_timestamp_enablement_version
            .zip(self.in_commit_timestamp_enablement_timestamp)
    }

    pub fn deleted_file_retention_duration(&self) -> Duration {
        self.deleted_file_retention_duration
            .unwrap_or(Duration::from_secs(DEFAULT_DELETED_FILE_RETENTION_SECS))
    }

    pub fn log_compaction_interval(&self) -> Option<u64> {
        self.log_compaction_interval.map(|v| v.get())
    }

    pub fn isolation_level(&self) -> IsolationLevel {
        self.isolation_level.unwrap_or_default()
    }
}

pub(crate) const CHECKPOINT_PROTECTION_VERSION: &str =
    "delta.requireCheckpointProtectionBeforeVersion";

fn starts_with_ascii_ignore_case(s: &str, prefix: &str) -> bool {
    s.as_bytes()
        .get(..prefix.len())
        .is_some_and(|head| head.eq_ignore_ascii_case(prefix.as_bytes()))
}

pub fn canonicalize_and_validate_table_properties<K, V, I>(
    properties: I,
) -> DeltaResult<HashMap<String, String>>
where
    I: IntoIterator<Item = (K, V)>,
    K: AsRef<str>,
    V: AsRef<str>,
{
    let mut canonicalized = HashMap::new();
    for (key, value) in properties {
        let raw_key = key.as_ref();
        let key = if let Some(canonical) = canonicalize_table_property_key(raw_key) {
            canonical.to_string()
        } else if starts_with_ascii_ignore_case(raw_key, "delta.feature.") {
            raw_key.to_ascii_lowercase()
        } else {
            raw_key.to_string()
        };
        let value = canonicalize_and_validate_table_property_value(&key, value.as_ref())?;
        canonicalized.insert(key, value);
    }
    Ok(canonicalized)
}

fn is_canonical_materialized_row_tracking_property(canonical: &str) -> bool {
    matches!(
        canonical,
        MATERIALIZED_ROW_ID_COLUMN_NAME_KEY | MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME_KEY
    )
}

pub(crate) fn is_materialized_row_tracking_property(key: &str) -> bool {
    canonicalize_table_property_key(key)
        .is_some_and(is_canonical_materialized_row_tracking_property)
}

pub(crate) fn canonicalize_and_validate_alter_table_properties(
    properties: &[(&str, &str)],
    allow_arbitrary_properties: bool,
) -> DeltaResult<HashMap<String, String>> {
    let mut canonicalized = HashMap::new();
    for &(key, value) in properties {
        let canonical = canonicalize_table_property_key(key);
        if let Some(canonical) = canonical
            && is_canonical_materialized_row_tracking_property(canonical)
        {
            return Err(DeltaTableError::generic(format!(
                "Cannot modify table property '{canonical}'"
            )));
        }
        let lower = key.to_ascii_lowercase();
        let is_delta_key = lower.starts_with("delta.");
        if is_delta_key
            && canonical.is_none()
            && !lower.starts_with("delta.feature.")
            && !allow_arbitrary_properties
        {
            return Err(DeltaTableError::generic(format!(
                "[DELTA_UNKNOWN_CONFIGURATION] Unknown configuration was specified: {key}"
            )));
        }
        let key = if lower.starts_with("delta.feature.") {
            lower
        } else if is_delta_key {
            canonical.unwrap_or(key).to_string()
        } else {
            key.to_string()
        };
        let value = canonicalize_and_validate_table_property_value(&key, value)?;
        canonicalized.insert(key, value);
    }
    Ok(canonicalized)
}

pub(crate) fn canonicalize_alter_table_property_key(key: &str) -> String {
    let lower = key.to_ascii_lowercase();
    if lower.starts_with("delta.feature.") {
        lower
    } else if lower.starts_with("delta.") {
        canonicalize_table_property_key(key)
            .unwrap_or(key)
            .to_string()
    } else {
        key.to_string()
    }
}

/// Map supported property aliases to their canonical Delta table property key.
///
/// Returns `Some(canonical_key)` for recognized modeled properties and aliases, and `None`
/// for unrecognized keys that should be preserved as-is.
pub(crate) fn canonicalize_table_property_key(key: &str) -> Option<&'static str> {
    match key.to_ascii_lowercase().as_str() {
        "delta.appendonly" | "append_only" | "appendonly" => Some("delta.appendOnly"),
        "delta.minreaderversion" => Some("delta.minReaderVersion"),
        "delta.minwriterversion" => Some("delta.minWriterVersion"),
        "delta.randomprefixlength" => Some("delta.randomPrefixLength"),
        "delta.randomizefileprefixes" => Some("delta.randomizeFilePrefixes"),
        "delta.enabledeletionvectors" | "enable_deletion_vectors" | "enabledeletionvectors" => {
            Some("delta.enableDeletionVectors")
        }
        "delta.enableicebergcompatv1" | "enable_iceberg_compat_v1" | "enableicebergcompatv1" => {
            Some("delta.enableIcebergCompatV1")
        }
        "delta.enableicebergcompatv2" | "enable_iceberg_compat_v2" | "enableicebergcompatv2" => {
            Some("delta.enableIcebergCompatV2")
        }
        "delta.universalformat.enabledformats" => Some("delta.universalFormat.enabledFormats"),
        "delta.enablechangedatafeed" => Some("delta.enableChangeDataFeed"),
        "delta.writepartitioncolumnstoparquet" => Some("delta.writePartitionColumnsToParquet"),
        "delta.enablematerializepartitioncolumnsfeature" => {
            Some("delta.enableMaterializePartitionColumnsFeature")
        }
        "delta.enablerowtracking" => Some(ENABLE_ROW_TRACKING_KEY),
        "delta.rowtrackingsuspended" => Some(ROW_TRACKING_SUSPENDED_KEY),
        "delta.rowtracking.materializedrowidcolumnname" => {
            Some(MATERIALIZED_ROW_ID_COLUMN_NAME_KEY)
        }
        "delta.rowtracking.materializedrowcommitversioncolumnname" => {
            Some(MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME_KEY)
        }
        "delta.checkpointinterval" | "checkpoint_interval" | "checkpointinterval" => {
            Some("delta.checkpointInterval")
        }
        "delta.checkpointpolicy" | "checkpoint_policy" | "checkpointpolicy" => {
            Some("delta.checkpointPolicy")
        }
        "delta.checkpoint.writestatsasjson"
        | "checkpoint_write_stats_as_json"
        | "checkpointwritestatsasjson"
        | "write_stats_as_json" => Some("delta.checkpoint.writeStatsAsJson"),
        "delta.checkpoint.writestatsasstruct"
        | "checkpoint_write_stats_as_struct"
        | "checkpointwritestatsasstruct"
        | "write_stats_as_struct" => Some("delta.checkpoint.writeStatsAsStruct"),
        "delta.writechecksumfile.enabled"
        | "write_checksum_file_enabled"
        | "writechecksumfileenabled" => Some("delta.writeChecksumFile.enabled"),
        "delta.enableincommittimestamps"
        | "enable_in_commit_timestamps"
        | "enableincommittimestamps" => Some("delta.enableInCommitTimestamps"),
        "delta.enabletypewidening" | "enable_type_widening" | "enabletypewidening" => {
            Some("delta.enableTypeWidening")
        }
        "delta.enablevariantshredding" | "enable_variant_shredding" | "enablevariantshredding" => {
            Some("delta.enableVariantShredding")
        }
        "delta.incommittimestampenablementversion"
        | "in_commit_timestamp_enablement_version"
        | "incommittimestampenablementversion" => Some("delta.inCommitTimestampEnablementVersion"),
        "delta.incommittimestampenablementtimestamp"
        | "in_commit_timestamp_enablement_timestamp"
        | "incommittimestampenablementtimestamp" => {
            Some("delta.inCommitTimestampEnablementTimestamp")
        }
        "delta.columnmapping.mode"
        | "column_mapping_mode"
        | "columnmappingmode"
        | "column_mapping" => Some("delta.columnMapping.mode"),
        "delta.parquet.format.version" => Some("delta.parquet.format.version"),
        "delta.dataskippingstringprefixlength" => Some("delta.dataSkippingStringPrefixLength"),
        "delta.dataskippingnumindexedcols"
        | "data_skipping_num_indexed_cols"
        | "dataskippingnumindexedcols" => Some("delta.dataSkippingNumIndexedCols"),
        "delta.dataskippingstatscolumns"
        | "data_skipping_stats_columns"
        | "dataskippingstatscolumns" => Some("delta.dataSkippingStatsColumns"),
        "delta.settransactionretentionduration" => Some("delta.setTransactionRetentionDuration"),
        "delta.deletedfileretentionduration"
        | "deleted_file_retention_duration"
        | "deletedfileretentionduration" => Some("delta.deletedFileRetentionDuration"),
        "delta.isolationlevel" | "isolation_level" | "isolationlevel" => {
            Some("delta.isolationLevel")
        }
        "delta.dropfeaturetruncatehistory.retentionduration" => {
            Some("delta.dropFeatureTruncateHistory.retentionDuration")
        }
        "delta.logretentionduration" | "log_retention_duration" | "logretentionduration" => {
            Some("delta.logRetentionDuration")
        }
        "delta.enableexpiredlogcleanup"
        | "enable_expired_log_cleanup"
        | "enableexpiredlogcleanup" => Some("delta.enableExpiredLogCleanup"),
        "delta.logcompactioninterval" | "log_compaction_interval" | "logcompactioninterval" => {
            Some("delta.logCompactionInterval")
        }
        _ => None,
    }
}

/// Resolve whether an external option key should be routed into Delta table properties.
///
/// Known modeled aliases are canonicalized to the exact Delta table property name. Any other key
/// with a `delta.` prefix is treated as a pass-through table property so newer protocol features
/// can still be persisted without first teaching Sail about them.
pub fn route_table_property_key(key: &str) -> Option<String> {
    if let Some(canonical) = canonicalize_table_property_key(key) {
        return Some(canonical.to_string());
    }

    if starts_with_ascii_ignore_case(key, "delta.feature.") {
        return Some(key.to_ascii_lowercase());
    }

    if starts_with_ascii_ignore_case(key, "delta.") {
        if key.starts_with("delta.") {
            return Some(key.to_string());
        }
        return key
            .get("delta.".len()..)
            .map(|rest| format!("delta.{rest}"));
    }

    None
}

/// Produce the value to persist for a modeled Delta property, preserving unknown values verbatim.
///
/// Known properties are parsed using the same type-specific rules Delta snapshots rely on
/// (boolean, positive integer, interval, column mapping mode, etc.). Unknown properties are
/// accepted so they can still be persisted in `metaData.configuration`.
fn canonicalize_and_validate_table_property_value(key: &str, value: &str) -> DeltaResult<String> {
    match key {
        "delta.appendOnly"
        | "delta.checkpoint.writeStatsAsJson"
        | "delta.checkpoint.writeStatsAsStruct"
        | "delta.writeChecksumFile.enabled"
        | "delta.enableInCommitTimestamps"
        | "delta.enableTypeWidening"
        | "delta.enableVariantShredding"
        | "delta.enableExpiredLogCleanup"
        | "delta.enableDeletionVectors"
        | "delta.enableChangeDataFeed"
        | "delta.writePartitionColumnsToParquet"
        | "delta.enableMaterializePartitionColumnsFeature"
        | ENABLE_ROW_TRACKING_KEY
        | ROW_TRACKING_SUSPENDED_KEY
        | "delta.randomizeFilePrefixes" => parse_bool(value).map(|_| ()).ok_or_else(|| {
            DeltaTableError::generic(format!("invalid boolean value for {key}: {value}"))
        }),
        "delta.enableIcebergCompatV1" | "delta.enableIcebergCompatV2" => match parse_bool(value) {
            Some(true) => Err(DeltaTableError::generic(format!(
                "Enabling '{key}' is not supported"
            ))),
            Some(false) => Ok(()),
            None => Err(DeltaTableError::generic(format!(
                "invalid boolean value for {key}: {value}"
            ))),
        },
        // SPDX-SnippetBegin
        // SPDX-License-Identifier: Apache-2.0
        // SPDX-SnippetComment: Credit: https://github.com/delta-io/delta/blob/v4.4.0/spark/src/main/scala/org/apache/spark/sql/delta/DeltaConfig.scala#L859-L870
        // Java's String.split drops trailing empty fields. Preserve the original property value.
        "delta.universalFormat.enabledFormats" => match value.trim_end_matches(',') {
            "" | "hudi" | "iceberg" | "hudi,iceberg" | "iceberg,hudi" => Ok(()),
            _ => Err(DeltaTableError::generic(format!(
                "{key} Must be a comma-separated list of formats from the list: {{hudi,iceberg}}."
            ))),
        },
        // SPDX-SnippetEnd
        // Delta Spark parses these settings as signed 32-bit integers, including
        // during post-commit checkpointing. Keep snapshot parsing permissive for
        // existing tables, but do not publish values that Spark cannot consume.
        "delta.checkpointInterval"
        | "delta.dataSkippingNumIndexedCols"
        | "delta.dataSkippingStringPrefixLength" => {
            let minimum = match key {
                "delta.checkpointInterval" => 1,
                "delta.dataSkippingNumIndexedCols" => -1,
                _ => 0,
            };
            if value.parse::<i32>().is_ok_and(|n| n >= minimum) {
                Ok(())
            } else {
                Err(DeltaTableError::generic(format!(
                    "invalid value for {key}: expected integer from {minimum} to {}",
                    i32::MAX
                )))
            }
        }
        "delta.logCompactionInterval" => parse_positive_int(value).map(|_| ()).ok_or_else(|| {
            DeltaTableError::generic(format!(
                "invalid value for {key}: expected positive integer"
            ))
        }),
        "delta.minReaderVersion" | "delta.minWriterVersion" => {
            let maximum = if key == "delta.minReaderVersion" {
                3
            } else {
                7
            };
            value
                .parse::<i32>()
                .ok()
                .filter(|version| (1..=maximum).contains(version))
                .map(|_| ())
                .ok_or_else(|| {
                    DeltaTableError::generic(format!(
                        "invalid value for {key}: expected integer from 1 to {maximum}"
                    ))
                })
        }
        "delta.randomPrefixLength" => {
            parse_random_prefix_length(value)
                .map(|_| ())
                .ok_or_else(|| {
                    DeltaTableError::generic("delta.randomPrefixLength needs to be greater than 0")
                })
        }
        "delta.checkpointPolicy" => CheckpointPolicy::from_str(value).map(|_| ()),
        "delta.inCommitTimestampEnablementVersion" => {
            parse_non_negative_i64(value).map(|_| ()).ok_or_else(|| {
                DeltaTableError::generic(format!(
                    "invalid value for {key}: expected non-negative integer"
                ))
            })
        }
        "delta.inCommitTimestampEnablementTimestamp" => {
            parse_i64(value).map(|_| ()).ok_or_else(|| {
                DeltaTableError::generic(format!("invalid value for {key}: expected integer"))
            })
        }
        "delta.parquet.format.version" => parquet_format_version(value).map(|_| ()),
        "delta.columnMapping.mode" => ColumnMappingMode::try_from(value).map(|_| ()),
        "delta.dataSkippingStatsColumns" => ColumnName::parse_column_name_list(value).map(|_| ()),
        "delta.deletedFileRetentionDuration"
        | "delta.dropFeatureTruncateHistory.retentionDuration"
        | "delta.logRetentionDuration"
        | "delta.setTransactionRetentionDuration" => {
            parse_interval(value).map(|_| ()).ok_or_else(|| {
                DeltaTableError::generic(format!(
                    "invalid value for {key}: expected Delta interval literal"
                ))
            })
        }
        // Spark reads this value when writing and does not recognize Sail's snake_case aliases.
        "delta.isolationLevel" => return Ok(IsolationLevel::from_str(value)?.as_ref().to_string()),
        _ => Ok(()),
    }?;
    Ok(value.to_string())
}

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/delta-io/delta-kernel-rs/blob/f105333a003232d7284f1a8f06cca3b6d6b232a9/kernel/src/table_properties/deserialize.rs#L37-L104
fn try_parse_table_property(props: &mut TableProperties, key: &str, value: &str) -> Option<()> {
    match key {
        "delta.appendOnly" => props.append_only = Some(parse_bool(value)?),
        "delta.checkpointInterval" => props.checkpoint_interval = Some(parse_positive_int(value)?),
        "delta.checkpointPolicy" => {
            props.checkpoint_policy = CheckpointPolicy::from_str(value).ok()
        }
        "delta.checkpoint.writeStatsAsJson" => {
            props.checkpoint_write_stats_as_json = Some(parse_bool(value)?)
        }
        "delta.checkpoint.writeStatsAsStruct" => {
            props.checkpoint_write_stats_as_struct = Some(parse_bool(value)?)
        }
        "delta.writeChecksumFile.enabled" => {
            props.write_checksum_file_enabled = Some(parse_bool(value)?)
        }
        "delta.enableInCommitTimestamps" => {
            props.enable_in_commit_timestamps = Some(parse_bool(value)?)
        }
        "delta.enableTypeWidening" => props.enable_type_widening = Some(parse_bool(value)?),
        "delta.enableVariantShredding" => props.enable_variant_shredding = Some(parse_bool(value)?),
        "delta.randomizeFilePrefixes" => props.randomize_file_prefixes = Some(parse_bool(value)?),
        "delta.randomPrefixLength" => {
            props.random_prefix_length = Some(parse_random_prefix_length(value)?)
        }
        "delta.writePartitionColumnsToParquet" => {
            props.write_partition_columns_to_parquet = Some(parse_bool(value)?)
        }
        "delta.enableMaterializePartitionColumnsFeature" => {
            props.enable_materialize_partition_columns_feature = Some(parse_bool(value)?)
        }
        ENABLE_ROW_TRACKING_KEY => props.enable_row_tracking = Some(parse_bool(value)?),
        ROW_TRACKING_SUSPENDED_KEY => props.row_tracking_suspended = Some(parse_bool(value)?),
        MATERIALIZED_ROW_ID_COLUMN_NAME_KEY => {
            props.materialized_row_id_column_name = Some(value.to_string())
        }
        MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME_KEY => {
            props.materialized_row_commit_version_column_name = Some(value.to_string())
        }
        "delta.inCommitTimestampEnablementVersion" => {
            props.in_commit_timestamp_enablement_version = Some(parse_non_negative_i64(value)?)
        }
        "delta.inCommitTimestampEnablementTimestamp" => {
            props.in_commit_timestamp_enablement_timestamp = Some(parse_i64(value)?)
        }
        "delta.columnMapping.mode" => {
            props.column_mapping_mode = ColumnMappingMode::try_from(value).ok()
        }
        "delta.parquet.format.version" => {
            props.parquet_format_version = Some(parquet_format_version(value).ok()?)
        }
        "delta.dataSkippingStringPrefixLength" => {
            props.data_skipping_string_prefix_length =
                Some(usize::try_from(value.parse::<i32>().ok()?).ok()?)
        }
        "delta.dataSkippingNumIndexedCols" => {
            props.data_skipping_num_indexed_cols = DataSkippingNumIndexedCols::from_str(value).ok()
        }
        "delta.dataSkippingStatsColumns" => {
            props.data_skipping_stats_columns = ColumnName::parse_column_name_list(value).ok()
        }
        "delta.deletedFileRetentionDuration" => {
            props.deleted_file_retention_duration = parse_interval(value)
        }
        "delta.isolationLevel" => {
            props.isolation_level = IsolationLevel::from_str(value).ok();
        }
        "delta.setTransactionRetentionDuration" => {
            props.set_transaction_retention_duration = parse_interval(value)
        }
        "delta.logRetentionDuration" => props.log_retention_duration = parse_interval(value),
        "delta.enableExpiredLogCleanup" => {
            props.enable_expired_log_cleanup = Some(parse_bool(value)?)
        }
        "delta.logCompactionInterval" => {
            props.log_compaction_interval = Some(parse_positive_int(value)?)
        }
        _ => return None,
    }
    Some(())
}
// SPDX-SnippetEnd

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/delta-io/delta-kernel-rs/blob/f105333a003232d7284f1a8f06cca3b6d6b232a9/kernel/src/table_properties/deserialize.rs#L106-L122
fn parse_positive_int(s: &str) -> Option<NonZeroU64> {
    let n: i64 = s.parse().ok()?;
    if n <= 0 {
        return None;
    }
    NonZeroU64::new(n as u64)
}
// SPDX-SnippetEnd

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/delta-io/delta-kernel-rs/blob/f105333a003232d7284f1a8f06cca3b6d6b232a9/kernel/src/table_properties/deserialize.rs#L124-L132
fn parse_bool(s: &str) -> Option<bool> {
    match s.to_ascii_lowercase().as_str() {
        "true" => Some(true),
        "false" => Some(false),
        _ => None,
    }
}
// SPDX-SnippetEnd

fn parse_random_prefix_length(value: &str) -> Option<u32> {
    value
        .parse::<i32>()
        .ok()
        .filter(|length| *length > 0)
        .map(|length| length as u32)
}

fn parse_i64(s: &str) -> Option<i64> {
    s.parse().ok()
}

fn parse_non_negative_i64(s: &str) -> Option<i64> {
    let value = parse_i64(s)?;
    (value >= 0).then_some(value)
}

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/delta-io/delta-kernel-rs/blob/f105333a003232d7284f1a8f06cca3b6d6b232a9/kernel/src/table_properties/deserialize.rs#L142-L146
pub(crate) fn parse_interval(s: &str) -> Option<Duration> {
    let lower = s.trim().to_ascii_lowercase();
    let mut parts = lower.split_whitespace().peekable();
    if parts.peek() == Some(&"interval") {
        parts.next();
    }
    parts.peek()?;
    let mut micros = 0i128;
    while let Some(number) = parts.next() {
        let unit = parts.next()?;
        let scale = match unit {
            "microsecond" | "microseconds" => 1,
            "millisecond" | "milliseconds" => 1_000,
            "second" | "seconds" => 1_000_000,
            "minute" | "minutes" => 60_000_000,
            "hour" | "hours" => 3_600_000_000,
            "day" | "days" => 86_400_000_000,
            "week" | "weeks" => 604_800_000_000,
            _ => return None,
        };
        let value = if matches!(unit, "second" | "seconds") && number.contains('.') {
            let (whole, fraction) = number.split_once('.')?;
            if !number.bytes().any(|c| c.is_ascii_digit())
                || fraction.len() > 9
                || !fraction.bytes().all(|c| c.is_ascii_digit())
            {
                return None;
            }
            let negative = number.starts_with('-');
            let whole = match whole {
                "" | "+" | "-" => 0,
                _ => whole.parse::<i64>().ok()?,
            };
            let fraction = format!("{fraction:0<6}");
            let fraction = fraction.get(..6)?.parse::<i128>().ok()?;
            i128::from(whole) * scale + if negative { -fraction } else { fraction }
        } else {
            i128::from(number.parse::<i64>().ok()?) * scale
        };
        micros = micros.checked_add(value)?;
    }
    let micros = i64::try_from(micros).ok()?;
    u64::try_from(micros).ok().map(Duration::from_micros)
}
// SPDX-SnippetEnd

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/delta-io/delta/blob/v4.5.0/spark/src/main/java/org/apache/spark/sql/delta/util/ParquetFormatVersion.java#L51-L75
fn parquet_format_version(value: &str) -> DeltaResult<WriterVersion> {
    let invalid = || {
        DeltaTableError::generic(format!(
            "invalid delta.parquet.format.version: {value}; expected a three-part version >= 1.0.0"
        ))
    };
    let mut parts = value.splitn(3, '.');
    let number = |part: &str| {
        if !part.bytes().all(|b| b.is_ascii_digit()) {
            return Err(invalid());
        }
        part.parse::<i32>().map_err(|_| invalid())
    };
    let major = number(parts.next().ok_or_else(invalid)?)?;
    let minor = number(parts.next().ok_or_else(invalid)?)?;
    let rest = parts.next().ok_or_else(invalid)?;
    let (patch, suffix) = rest.split_at(
        rest.find(|c: char| !c.is_ascii_digit())
            .unwrap_or(rest.len()),
    );
    // Parquet's build metadata matches Java regex .* and has no version precedence.
    let suffix = if let Some((suffix, build)) = suffix.split_once('+') {
        if build.contains(['\n', '\r', '\u{85}', '\u{2028}', '\u{2029}']) {
            return Err(invalid());
        }
        suffix
    } else {
        suffix
    };
    // parquet-java parses every numeric prerelease identifier as a signed Int,
    // even when the major/minor/patch alone determine the writer version.
    if let Some((_, prerelease)) = suffix.split_once('-') {
        for id in prerelease.split('.') {
            if !id.is_empty() && id.bytes().all(|b| b.is_ascii_digit()) {
                id.parse::<i32>().map_err(|_| invalid())?;
            }
        }
    }
    let version = (major, minor, number(patch)?, suffix.is_empty());
    if version >= (2, 12, 0, true) {
        Ok(WriterVersion::PARQUET_2_0)
    } else if version >= (1, 0, 0, true) {
        Ok(WriterVersion::PARQUET_1_0)
    } else {
        Err(invalid())
    }
}
// SPDX-SnippetEnd

/// Resolve the effective `DataSkippingNumIndexedCols` for a given table configuration.
pub fn resolve_data_skipping_num_indexed_cols(
    props: &TableProperties,
) -> DeltaResult<DataSkippingNumIndexedCols> {
    Ok(props
        .data_skipping_num_indexed_cols
        .unwrap_or(DataSkippingNumIndexedCols::NumColumns(32)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parquet_prerelease_identifiers_follow_java_integer_limits() -> DeltaResult<()> {
        for invalid in [
            "2.12.0-2147483648",
            "2.12.1-rc.2147483648+build",
            "2.12.0rc-1.2147483648",
            "2.12.0+build\n",
        ] {
            assert!(parquet_format_version(invalid).is_err(), "{invalid:?}");
        }
        for prerelease in [
            "2.12.0-2147483647",
            "2.12.0-a2147483648",
            "2.12.0-1+build.2147483648",
        ] {
            assert_eq!(
                parquet_format_version(prerelease)?,
                WriterVersion::PARQUET_1_0
            );
        }
        assert_eq!(
            parquet_format_version("2.12.0+build-2147483648")?,
            WriterVersion::PARQUET_2_0
        );
        Ok(())
    }

    #[test]
    fn test_checkpoint_interval_default_is_ten() {
        let properties = TableProperties::default();
        assert_eq!(properties.checkpoint_interval().get(), 10);
        assert_eq!(properties.checkpoint_policy(), CheckpointPolicy::Classic);
    }

    #[test]
    fn test_write_checksum_file_enabled_default_is_true() {
        assert!(TableProperties::default().write_checksum_file_enabled());
    }

    #[test]
    fn test_canonicalize_table_property_aliases() -> DeltaResult<()> {
        let props = canonicalize_and_validate_table_properties([
            ("column_mapping_mode", "name"),
            ("checkpoint_interval", "7"),
            ("checkpoint_policy", "v2"),
            ("write_checksum_file_enabled", "false"),
            ("enable_in_commit_timestamps", "true"),
            ("enable_type_widening", "true"),
            ("enable_variant_shredding", "true"),
            ("custom.key", "value"),
        ])?;

        assert_eq!(
            props.get("delta.columnMapping.mode"),
            Some(&"name".to_string())
        );
        assert_eq!(
            props.get("delta.checkpointInterval"),
            Some(&"7".to_string())
        );
        assert_eq!(props.get("delta.checkpointPolicy"), Some(&"v2".to_string()));
        assert_eq!(
            TableProperties::from([("delta.checkpointPolicy", "v2")]).checkpoint_policy(),
            CheckpointPolicy::V2
        );
        assert_eq!(
            props.get("delta.writeChecksumFile.enabled"),
            Some(&"false".to_string())
        );
        assert_eq!(
            props.get("delta.enableInCommitTimestamps"),
            Some(&"true".to_string())
        );
        assert_eq!(
            props.get("delta.enableTypeWidening"),
            Some(&"true".to_string())
        );
        assert_eq!(
            props.get("delta.enableVariantShredding"),
            Some(&"true".to_string())
        );
        assert_eq!(props.get("custom.key"), Some(&"value".to_string()));
        Ok(())
    }

    #[test]
    fn isolation_aliases_are_readable_and_written_canonically() -> DeltaResult<()> {
        let key = "delta.isolationLevel";
        for (value, expected) in [
            ("serialIZABLE", IsolationLevel::Serializable),
            ("WriteSerializable", IsolationLevel::WriteSerializable),
            ("WRITE_SERIALIZABLE", IsolationLevel::WriteSerializable),
            ("snapshotisolation", IsolationLevel::SnapshotIsolation),
            ("snapshot_isolation", IsolationLevel::SnapshotIsolation),
        ] {
            let existing = TableProperties::from([(key, value)]);
            assert_eq!(existing.isolation_level(), expected);
            let create = canonicalize_and_validate_table_properties([("isolation_level", value)])?;
            let alter = canonicalize_and_validate_alter_table_properties(
                &[("DELTA.ISOLATIONLEVEL", value), ("isolation_level", value)],
                false,
            )?;
            assert_eq!(create.get(key).map(String::as_str), Some(expected.as_ref()));
            assert_eq!(alter.get(key).map(String::as_str), Some(expected.as_ref()));
            assert_eq!(
                alter.get("isolation_level").map(String::as_str),
                Some(value)
            );
        }
        Ok(())
    }

    // SPDX-SnippetBegin
    // SPDX-License-Identifier: Apache-2.0
    // SPDX-SnippetComment: Credit: https://github.com/delta-io/delta/blob/v4.4.0/spark/src/test/scala/org/apache/spark/sql/delta/UniversalFormatSuiteBase.scala#L545-L560
    #[test]
    fn uniform_formats_are_distinct_case_sensitive_names() -> DeltaResult<()> {
        let key = "delta.universalFormat.enabledFormats";
        for valid in [
            "",
            ",",
            "iceberg",
            "hudi",
            "iceberg,hudi",
            "hudi,iceberg",
            "iceberg,,",
        ] {
            let create = canonicalize_and_validate_table_properties([(key, valid)])?;
            let alter = canonicalize_and_validate_alter_table_properties(&[(key, valid)], false)?;
            assert_eq!(create.get(key).map(String::as_str), Some(valid));
            assert_eq!(alter, create);
        }
        for invalid in [
            "ICEBERG",
            "iceberg,iceberg",
            "iceber",
            "paimon",
            "hudi,hudi",
            "hudi,,iceberg",
            ",iceberg",
            " ",
            " hudi",
            "iceberg ",
            "iceberg, hudi",
        ] {
            assert!(
                canonicalize_and_validate_table_properties([(key, invalid)]).is_err(),
                "{invalid:?}"
            );
            assert!(
                canonicalize_and_validate_alter_table_properties(&[(key, invalid)], true).is_err(),
                "{invalid:?}"
            );
        }
        Ok(())
    }
    // SPDX-SnippetEnd

    #[test]
    fn delta_integer_bounds_apply_to_new_properties_only() -> DeltaResult<()> {
        let checkpoint = "delta.checkpointInterval";
        let indexed = "delta.dataSkippingNumIndexedCols";
        for (key, lower) in [(checkpoint, "1"), (indexed, "-1")] {
            for valid in [lower, "2147483647"] {
                canonicalize_and_validate_table_properties([(key, valid)])?;
                canonicalize_and_validate_alter_table_properties(&[(key, valid)], false)?;
            }
            for invalid in ["-2", "2147483648"] {
                assert!(canonicalize_and_validate_table_properties([(key, invalid)]).is_err());
                assert!(
                    canonicalize_and_validate_alter_table_properties(&[(key, invalid)], true)
                        .is_err()
                );
            }
        }
        let existing = TableProperties::from([(checkpoint, "2147483648"), (indexed, "2147483648")]);
        assert_eq!(existing.checkpoint_interval().get(), 2_147_483_648);
        assert_eq!(
            existing.data_skipping_num_indexed_cols(),
            DataSkippingNumIndexedCols::NumColumns(2_147_483_648)
        );
        Ok(())
    }

    #[test]
    fn test_invalid_modeled_property_is_rejected() {
        let result =
            canonicalize_and_validate_table_properties([("delta.checkpointInterval", "0")]);
        assert!(
            matches!(&result, Err(err) if err.to_string().contains(
                "invalid value for delta.checkpointInterval"
            )),
            "unexpected checkpoint interval result: {result:?}"
        );

        for invalid in ["V2", "Classic", " v2", "v2 ", "invalid"] {
            let result =
                canonicalize_and_validate_table_properties([("checkpoint_policy", invalid)]);
            assert!(
                matches!(&result, Err(err) if err.to_string().contains(
                    "invalid value for delta.checkpointPolicy"
                )),
                "unexpected checkpoint policy result for {invalid}: {result:?}"
            );
        }
    }

    #[test]
    fn test_route_table_property_key() {
        assert_eq!(
            route_table_property_key("column_mapping_mode"),
            Some("delta.columnMapping.mode".to_string())
        );
        assert_eq!(
            route_table_property_key("enable_in_commit_timestamps"),
            Some("delta.enableInCommitTimestamps".to_string())
        );
        assert_eq!(
            route_table_property_key("enable_type_widening"),
            Some("delta.enableTypeWidening".to_string())
        );
        assert_eq!(
            route_table_property_key("enable_variant_shredding"),
            Some("delta.enableVariantShredding".to_string())
        );
        assert_eq!(
            route_table_property_key("write_checksum_file_enabled"),
            Some("delta.writeChecksumFile.enabled".to_string())
        );
        assert_eq!(
            route_table_property_key("append_only"),
            Some("delta.appendOnly".to_string())
        );
        assert_eq!(
            route_table_property_key("Delta.featureFlag"),
            Some("delta.featureFlag".to_string())
        );
        assert_eq!(route_table_property_key("mergeSchema"), None);
    }

    #[test]
    fn test_in_commit_timestamp_properties_are_typed() {
        let props = TableProperties::from([
            ("delta.enableInCommitTimestamps", "true"),
            ("delta.inCommitTimestampEnablementVersion", "3"),
            ("delta.inCommitTimestampEnablementTimestamp", "123"),
        ]);

        assert!(props.enable_in_commit_timestamps());
        assert_eq!(props.in_commit_timestamp_enablement_version(), Some(3));
        assert_eq!(props.in_commit_timestamp_enablement_timestamp(), Some(123));
        assert_eq!(props.in_commit_timestamp_enablement(), Some((3, 123)));
    }
}
