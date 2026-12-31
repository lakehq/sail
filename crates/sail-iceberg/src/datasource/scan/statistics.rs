// SPDX-License-Identifier: Apache-2.0

//! Planner statistics loading from Iceberg table (Puffin) and partition statistics files.

use std::borrow::Cow;
use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::Read;
use std::sync::Arc;

use datafusion::arrow::array::{Array, StructArray};
use datafusion::arrow::datatypes::{DataType, Schema as ArrowSchema};
use datafusion::catalog::Session;
use datafusion::common::stats::{ColumnStatistics, Precision, Statistics};
use datafusion::common::{DataFusionError, ScalarValue};
use datafusion::logical_expr::Expr;
use object_store::ObjectStoreExt;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use sail_common::config::{IcebergFallbackOperation, IcebergStatisticsConfig};
use sail_common_datafusion::session::config::SessionConfigService;
use sail_common_datafusion::session::iceberg::IcebergStatisticsSessionConfig;
use serde::Deserialize;

use super::IcebergScan;
use crate::datasource::predicate::Predicate;
use crate::datasource::type_converter::{
    iceberg_field_id, iceberg_struct_to_arrow, iceberg_type_to_arrow,
};
use crate::io::StoreContext;
use crate::io::puffin::{MAX_PUFFIN_STATS_BYTES, PUFFIN_MAGIC, is_replace_ancestor};
use crate::metadata_relation::files::unified_partition_type_from_parts;
use crate::procedure::stats::avro as partition_stats_avro;
use crate::procedure::stats::partition::stats_schema;
use crate::spec::snapshots::summary as summary_props;
use crate::spec::{
    FormatVersion, Operation, PartitionSpec, PartitionStatisticsFile, PrimitiveType, Snapshot,
    StatisticsFile, Transform, Type,
};
use crate::utils::conversions::{array_value_to_literal, to_scalar};

/// Spark SQL configuration key matching Apache Iceberg `SparkSQLProperties.REPORT_COLUMN_STATS`.
pub(crate) const SPARK_REPORT_COLUMN_STATS: &str = "spark.sql.iceberg.report-column-stats";

const THETA_SKETCH_BLOB_TYPE: &str = "apache-datasketches-theta-v1";
const NDV_PROPERTY_KEY: &str = "ndv";
const MAX_DECOMPRESSED_SKETCH_BYTES: usize = 8 * 1024 * 1024;
const MAX_TOTAL_DECODED_SKETCH_BYTES: usize = MAX_PUFFIN_STATS_BYTES as usize;
const MAX_LIVE_BOUND_PEEK_STEPS: usize = 64;
const MAX_PARTITION_STATS_INPUT_BYTES: u64 = 64 * 1024 * 1024;
const MAX_PARTITION_STATS_GROUPS: usize = 100_000;
const MAX_PARTITION_STATS_MATERIALIZED_BYTES: usize = 64 * 1024 * 1024;

/// Aggregated statistics for a single identity-partitioned source column derived from
/// a snapshot's partition statistics file.
#[derive(Debug, Clone)]
pub(crate) struct PartitionColumnStats {
    pub distinct_count: usize,
    pub null_count: u64,
    pub min_value: Option<ScalarValue>,
    pub max_value: Option<ScalarValue>,
}

/// Partition tuple value preserving exact IEEE-754 float/double bit patterns so distinct
/// physical partition rows such as `-0.0` vs `+0.0` or distinct `NaN` payloads do not collide.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) enum PartitionRatioValue {
    FloatBits(u32),
    DoubleBits(u64),
    Literal(crate::spec::Literal),
}

impl PartitionRatioValue {
    fn from_literal(literal: &crate::spec::Literal) -> Self {
        match literal {
            crate::spec::Literal::Primitive(crate::spec::PrimitiveLiteral::Float(v)) => {
                Self::FloatBits(v.into_inner().to_bits())
            }
            crate::spec::Literal::Primitive(crate::spec::PrimitiveLiteral::Double(v)) => {
                Self::DoubleBits(v.into_inner().to_bits())
            }
            other => Self::Literal(other.clone()),
        }
    }
}

pub(crate) type ExactPartitionKey = (i32, Vec<Option<PartitionRatioValue>>);
pub(crate) type CanonicalPartitionKey = (i32, Vec<Option<crate::spec::Literal>>);

fn exact_partition_key(spec_id: i32, values: &[Option<crate::spec::Literal>]) -> ExactPartitionKey {
    (
        spec_id,
        values
            .iter()
            .map(|v| v.as_ref().map(PartitionRatioValue::from_literal))
            .collect(),
    )
}

fn contains_float_literal(values: &[Option<crate::spec::Literal>]) -> bool {
    values.iter().any(|v| {
        matches!(
            v,
            Some(crate::spec::Literal::Primitive(
                crate::spec::PrimitiveLiteral::Float(_) | crate::spec::PrimitiveLiteral::Double(_)
            ))
        )
    })
}

fn primitive_literal_bytes(lit: &crate::spec::PrimitiveLiteral) -> usize {
    use crate::spec::PrimitiveLiteral;
    std::mem::size_of::<PrimitiveLiteral>()
        + match lit {
            PrimitiveLiteral::String(s) => s.len(),
            PrimitiveLiteral::Binary(b) => b.len(),
            _ => 0,
        }
}

fn literal_bytes(lit: &crate::spec::Literal) -> usize {
    use crate::spec::Literal;
    std::mem::size_of::<Literal>()
        + match lit {
            Literal::Primitive(p) => primitive_literal_bytes(p),
            Literal::Struct(fields) => fields
                .iter()
                .map(|(k, v)| {
                    std::mem::size_of::<(String, Option<Literal>)>()
                        + k.len()
                        + v.as_ref().map_or(0, literal_bytes)
                })
                .sum(),
            Literal::List(items) => items
                .iter()
                .map(|v| {
                    std::mem::size_of::<Option<Literal>>() + v.as_ref().map_or(0, literal_bytes)
                })
                .sum(),
            Literal::Map(entries) => entries
                .iter()
                .map(|(k, v)| {
                    std::mem::size_of::<(Literal, Option<Literal>)>()
                        + literal_bytes(k)
                        + v.as_ref().map_or(0, literal_bytes)
                })
                .sum(),
            Literal::Null => 0,
        }
}

fn partition_ratio_value_bytes(val: &PartitionRatioValue) -> usize {
    std::mem::size_of::<PartitionRatioValue>()
        + match val {
            PartitionRatioValue::FloatBits(_) | PartitionRatioValue::DoubleBits(_) => 0,
            PartitionRatioValue::Literal(lit) => literal_bytes(lit),
        }
}

fn exact_partition_key_bytes(key: &ExactPartitionKey) -> usize {
    std::mem::size_of::<ExactPartitionKey>()
        + key
            .1
            .iter()
            .map(|v| {
                std::mem::size_of::<Option<PartitionRatioValue>>()
                    + v.as_ref().map_or(0, partition_ratio_value_bytes)
            })
            .sum::<usize>()
}

fn canonical_partition_key_bytes(key: &CanonicalPartitionKey) -> usize {
    std::mem::size_of::<CanonicalPartitionKey>()
        + key
            .1
            .iter()
            .map(|v| {
                std::mem::size_of::<Option<crate::spec::Literal>>()
                    + v.as_ref().map_or(0, literal_bytes)
            })
            .sum::<usize>()
}

fn charge_retained_budget(retained_bytes: &mut usize, added: usize, budget: usize) -> Option<()> {
    let next = retained_bytes.checked_add(added)?;
    if next > budget {
        return None;
    }
    *retained_bytes = next;
    Some(())
}

fn accumulate_ratio_counts<K: Eq + std::hash::Hash>(
    map: &mut HashMap<K, (u64, u64)>,
    key: K,
    live_records: u64,
    data_records: u64,
    key_bytes: impl FnOnce(&K) -> usize,
    retained_bytes: &mut usize,
    budget: usize,
) -> Option<()> {
    use std::collections::hash_map::Entry;
    match map.entry(key) {
        Entry::Occupied(mut entry) => {
            let counts = entry.get_mut();
            counts.0 = counts.0.saturating_add(live_records);
            counts.1 = counts.1.saturating_add(data_records);
        }
        Entry::Vacant(slot) => {
            let added = key_bytes(slot.key()).checked_add(std::mem::size_of::<(u64, u64)>())?;
            charge_retained_budget(retained_bytes, added, budget)?;
            slot.insert((live_records, data_records));
        }
    }
    Some(())
}

fn parquet_partition_stats_batch_size(
    metadata: &parquet::file::metadata::ParquetMetaData,
    max_materialized_bytes: usize,
) -> Option<usize> {
    if metadata.file_metadata().num_rows() > MAX_PARTITION_STATS_GROUPS as i64 {
        return None;
    }
    let mut batch_size = 1024usize;
    for group in metadata.row_groups() {
        let size = usize::try_from(group.total_byte_size()).ok()?;
        if size > max_materialized_bytes {
            return None;
        }
        // A dictionary value can expand to its full size in every decoded row.
        batch_size = batch_size.min(max_materialized_bytes / size.max(1));
    }
    Some(batch_size.max(1))
}

/// Aggregated statistics over live partitions matching a scan's filters, loaded from
/// an Iceberg `PartitionStatisticsFile`.
#[derive(Debug, Clone)]
pub(crate) struct PartitionStatsSummary {
    #[cfg(test)]
    pub matching_partitions: usize,
    pub total_data_records: u64,
    pub estimated_live_records: u64,
    pub estimated_live_bytes: u64,
    pub has_deletes: bool,
    /// Per-column stats keyed by source Iceberg field ID, populated only for columns that
    /// are `Transform::Identity` in every matching partition's spec.
    pub identity_column_stats: HashMap<i32, PartitionColumnStats>,
    /// Per-partition `(estimated_live_records, data_records)` keyed by bit-exact
    /// `(spec_id, partition_values)` for nonempty partitions with deletes
    /// or an explicit live count.
    pub partition_live_ratios: HashMap<ExactPartitionKey, (u64, u64)>,
    /// Canonical `OrderedFloat` fallback `(estimated_live_records, data_records)` populated
    /// only for floating-point partition tuples so normalized stats rows (e.g. `-0.0` -> `+0.0`)
    /// still match manifests storing the opposite sign bit or a different `NaN` payload.
    pub canonical_partition_live_ratios: HashMap<CanonicalPartitionKey, (u64, u64)>,
}

impl PartitionStatsSummary {
    /// Returns the estimated live-row ratio (`0.0..=1.0`) for a data file with active V2
    /// position or equality deletes, preferring the file's exact normalized partition entry,
    /// then canonical floating-point match, and finally the aggregate matching-partition ratio.
    pub(crate) fn live_ratio_for_key(&self, key: Option<&CanonicalPartitionKey>) -> Option<f64> {
        let ratio_from_counts = |live: u64, data: u64| -> Option<f64> {
            if data == 0 {
                return None;
            }
            let ratio = ((live as f64) / (data as f64)).clamp(0.0, 1.0);
            (ratio < 1.0).then_some(ratio)
        };
        if let Some(canonical_key) = key {
            let exact_key = exact_partition_key(canonical_key.0, &canonical_key.1);
            if let Some(&(live, data)) = self.partition_live_ratios.get(&exact_key) {
                return ratio_from_counts(live, data);
            }
            if let Some(&(live, data)) = self.canonical_partition_live_ratios.get(canonical_key) {
                return ratio_from_counts(live, data);
            }
        }
        (self.has_deletes
            && self.total_data_records > 0
            && self.estimated_live_records < self.total_data_records)
            .then_some((self.estimated_live_records as f64) / (self.total_data_records as f64))
    }
}

/// Combined Iceberg table and partition statistics loaded for query planning.
#[derive(Debug, Clone, Default)]
pub(crate) struct IcebergPlannerStats {
    pub table_ndv: HashMap<i32, u64>,
    pub partition_stats: Option<PartitionStatsSummary>,
}

impl IcebergPlannerStats {
    pub(crate) fn is_empty(&self) -> bool {
        self.table_ndv.is_empty() && self.partition_stats.is_none()
    }

    pub(crate) fn has_distinct_counts(&self) -> bool {
        !self.table_ndv.is_empty()
            || self
                .partition_stats
                .as_ref()
                .is_some_and(|ps| !ps.identity_column_stats.is_empty())
    }
}

#[derive(Debug, Deserialize)]
struct PuffinFooter {
    #[serde(default)]
    blobs: Vec<PuffinFooterBlob>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
struct PuffinFooterBlob {
    r#type: String,
    #[serde(default)]
    snapshot_id: Option<i64>,
    #[serde(default)]
    fields: Vec<i32>,
    #[serde(default)]
    offset: Option<i64>,
    #[serde(default)]
    length: Option<i64>,
    #[serde(default)]
    compression_codec: Option<String>,
    #[serde(default)]
    properties: HashMap<String, String>,
}

pub(crate) fn report_column_stats_enabled(session: &dyn Session) -> bool {
    let Some(service) = session.config().get_extension::<SessionConfigService>() else {
        return true;
    };
    match service.get_options(&[SPARK_REPORT_COLUMN_STATS]) {
        Ok(values) => !values
            .first()
            .and_then(|v| v.as_deref())
            .is_some_and(|v| v.eq_ignore_ascii_case("false")),
        Err(error) => {
            log::debug!("Failed to read {SPARK_REPORT_COLUMN_STATS}, defaulting to true: {error}");
            true
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct PuffinFallbackOperations {
    append: bool,
    replace: bool,
    delete: bool,
    overwrite: bool,
}

impl Default for PuffinFallbackOperations {
    fn default() -> Self {
        Self {
            append: true,
            replace: true,
            delete: true,
            overwrite: false,
        }
    }
}

impl PuffinFallbackOperations {
    fn allows(self, operation: &Operation) -> bool {
        match operation {
            Operation::Append => self.append,
            Operation::Replace => self.replace,
            Operation::Delete => self.delete,
            Operation::Overwrite => self.overwrite,
        }
    }

    fn from_app_operations(operations: &[IcebergFallbackOperation]) -> Self {
        let mut ops = Self {
            append: false,
            replace: false,
            delete: false,
            overwrite: false,
        };
        for operation in operations {
            match operation {
                IcebergFallbackOperation::Append => ops.append = true,
                IcebergFallbackOperation::Replace => ops.replace = true,
                IcebergFallbackOperation::Delete => ops.delete = true,
                IcebergFallbackOperation::Overwrite => ops.overwrite = true,
            }
        }
        ops
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
struct PuffinFallbackConfig {
    max_row_drift: f64,
    allowed_operations: PuffinFallbackOperations,
}

impl From<&IcebergStatisticsConfig> for PuffinFallbackConfig {
    fn from(config: &IcebergStatisticsConfig) -> Self {
        let max_row_drift = if config.puffin_ndv_max_row_drift.is_finite()
            && config.puffin_ndv_max_row_drift >= 0.0
        {
            config.puffin_ndv_max_row_drift
        } else {
            IcebergStatisticsConfig::default().puffin_ndv_max_row_drift
        };
        Self {
            max_row_drift,
            allowed_operations: PuffinFallbackOperations::from_app_operations(
                &config.puffin_ndv_fallback_operations,
            ),
        }
    }
}

impl PuffinFallbackConfig {
    fn within_drift(&self, churn: u64, live: i128) -> bool {
        // Compare ratios directly so an inclusive limit such as 29/100 is
        // not rounded down by multiplying 0.29 by 100.
        live > 0 && churn as f64 / live as f64 <= self.max_row_drift
    }

    fn resolve(session: &dyn Session) -> Self {
        session
            .config()
            .get_extension::<IcebergStatisticsSessionConfig>()
            .map(|ext| Self::from(ext.config()))
            .unwrap_or_else(|| Self::from(&IcebergStatisticsConfig::default()))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct SnapshotRowCounts {
    total_records: u64,
    position_deletes: u64,
    equality_deletes: u64,
}

pub(crate) fn snapshot_has_live_rows(snapshot: &Snapshot, format_version: FormatVersion) -> bool {
    SnapshotRowCounts::extract(snapshot, format_version)
        .is_some_and(|counts| counts.live_row_bounds().0 > 0)
}

impl SnapshotRowCounts {
    /// Signed difference `total_records - position_deletes`, which equals
    /// `logical_live_rows - dangling_position_deletes - duplicate_position_deletes`
    /// when `equality_deletes == 0`.
    fn raw_live_signed(self) -> i128 {
        i128::from(self.total_records) - i128::from(self.position_deletes)
    }

    /// Lower and upper bounds on logical live rows derivable from this snapshot's summary.
    /// Equality deletes have unknown row cardinality, so their lower bound is `0`.
    fn live_row_bounds(self) -> (i128, i128) {
        let lower = if self.equality_deletes > 0 {
            0
        } else {
            self.raw_live_signed().max(0)
        };
        (lower, i128::from(self.total_records))
    }

    fn parse_optional_prop(snapshot: &Snapshot, key: &str) -> Result<Option<u64>, ()> {
        match snapshot.summary().additional_properties.get(key) {
            None => Ok(None),
            Some(raw) => raw.parse::<u64>().map(Some).map_err(|_| ()),
        }
    }

    fn extract(snapshot: &Snapshot, format_version: FormatVersion) -> Option<Self> {
        let total_records =
            Self::parse_optional_prop(snapshot, summary_props::TOTAL_RECORDS).ok()??;
        let total_pos =
            Self::parse_optional_prop(snapshot, summary_props::TOTAL_POSITION_DELETES).ok()?;
        let total_eq =
            Self::parse_optional_prop(snapshot, summary_props::TOTAL_EQUALITY_DELETES).ok()?;
        let total_del_files =
            Self::parse_optional_prop(snapshot, summary_props::TOTAL_DELETE_FILES).ok()?;
        if total_del_files == Some(0) {
            if total_pos.is_some_and(|n| n > 0) || total_eq.is_some_and(|n| n > 0) {
                return None;
            }
            return Some(Self {
                total_records,
                position_deletes: 0,
                equality_deletes: 0,
            });
        }
        if total_del_files.is_none() && format_version == FormatVersion::V1 {
            return Some(Self {
                total_records,
                position_deletes: total_pos.unwrap_or(0),
                equality_deletes: total_eq.unwrap_or(0),
            });
        }
        Some(Self {
            total_records,
            position_deletes: total_pos?,
            equality_deletes: total_eq?,
        })
    }

    /// Infer the immediate parent snapshot's row counts from a child snapshot's delta properties
    /// when the parent has already been expired from `TableMetadata.snapshots`.
    fn infer_parent(child: &Snapshot, child_counts: Self) -> Option<Self> {
        let added_eq =
            Self::parse_optional_prop(child, summary_props::ADDED_EQUALITY_DELETES).ok()?;
        let removed_eq =
            Self::parse_optional_prop(child, summary_props::REMOVED_EQUALITY_DELETES).ok()?;
        if child_counts.equality_deletes > 0
            || added_eq.unwrap_or(0) > 0
            || removed_eq.unwrap_or(0) > 0
        {
            return None;
        }
        let added_records = Self::parse_optional_prop(child, summary_props::ADDED_RECORDS).ok()?;
        let deleted_records =
            Self::parse_optional_prop(child, summary_props::DELETED_RECORDS).ok()?;
        let added_pos =
            Self::parse_optional_prop(child, summary_props::ADDED_POSITION_DELETES).ok()?;
        let removed_pos =
            Self::parse_optional_prop(child, summary_props::REMOVED_POSITION_DELETES).ok()?;
        let has_expected_delta = match child.summary().operation {
            Operation::Append => added_records.is_some(),
            Operation::Delete => deleted_records.is_some() || added_pos.is_some(),
            Operation::Overwrite => {
                added_records.is_some() && (deleted_records.is_some() || added_pos.is_some())
            }
            Operation::Replace => {
                added_records.is_some()
                    || deleted_records.is_some()
                    || added_pos.is_some()
                    || removed_pos.is_some()
            }
        };
        if !has_expected_delta {
            return None;
        }
        let parent_total = child_counts
            .total_records
            .checked_add(deleted_records.unwrap_or(0))?
            .checked_sub(added_records.unwrap_or(0))?;
        let parent_pos = child_counts
            .position_deletes
            .checked_add(removed_pos.unwrap_or(0))?
            .checked_sub(added_pos.unwrap_or(0))?;
        Some(Self {
            total_records: parent_total,
            position_deletes: parent_pos,
            equality_deletes: 0,
        })
    }
}

fn resolve_non_replace_added_records(
    snapshot: &Snapshot,
    cur_counts: SnapshotRowCounts,
    parent_counts: SnapshotRowCounts,
) -> Option<u64> {
    match SnapshotRowCounts::parse_optional_prop(snapshot, summary_props::ADDED_RECORDS) {
        Ok(Some(added)) => Some(added),
        Ok(None) => match snapshot.summary().operation {
            Operation::Append => cur_counts
                .total_records
                .checked_sub(parent_counts.total_records),
            Operation::Delete => {
                (cur_counts.total_records <= parent_counts.total_records).then_some(0)
            }
            Operation::Overwrite | Operation::Replace => None,
        },
        Err(()) => None,
    }
}

/// Returns true when a non-`Replace` step drops or rewrites data records while position deletes
/// remain present on both sides, which can leave shared V2 position deletes newly dangling.
fn non_replace_may_create_dangling_pos_deletes(
    snapshot: &Snapshot,
    cur_counts: SnapshotRowCounts,
    parent_counts: SnapshotRowCounts,
    added_records: u64,
) -> bool {
    if parent_counts.position_deletes == 0 || cur_counts.position_deletes == 0 {
        return false;
    }
    let removed_data_records = i128::from(parent_counts.total_records) + i128::from(added_records)
        > i128::from(cur_counts.total_records);
    let explicit_deleted_records =
        match SnapshotRowCounts::parse_optional_prop(snapshot, summary_props::DELETED_RECORDS) {
            Ok(Some(deleted)) => deleted > 0,
            Ok(None) => false,
            Err(()) => true,
        };
    removed_data_records || explicit_deleted_records
}

/// Returns true when a V3 `Delete` snapshot purely merges/replaces Deletion Vectors on live data
/// files without removing any data files or V2 position delete files.
fn is_pure_v3_dv_merge(
    snapshot: &Snapshot,
    cur_counts: SnapshotRowCounts,
    parent_counts: SnapshotRowCounts,
) -> bool {
    if snapshot.summary().operation != Operation::Delete
        || cur_counts.total_records != parent_counts.total_records
        || cur_counts.position_deletes < parent_counts.position_deletes
    {
        return false;
    }
    let is_zero_or_absent = |key: &str| {
        matches!(
            SnapshotRowCounts::parse_optional_prop(snapshot, key),
            Ok(None | Some(0))
        )
    };
    if !is_zero_or_absent(summary_props::ADDED_RECORDS)
        || !is_zero_or_absent(summary_props::DELETED_RECORDS)
        || !is_zero_or_absent(summary_props::ADDED_DATA_FILES)
        || !is_zero_or_absent(summary_props::DELETED_DATA_FILES)
        || !is_zero_or_absent(summary_props::REMOVED_POSITION_DELETE_FILES)
    {
        return false;
    }
    let Ok(Some(removed_dvs)) =
        SnapshotRowCounts::parse_optional_prop(snapshot, summary_props::REMOVED_DVS)
    else {
        return false;
    };
    if removed_dvs == 0 {
        return false;
    }
    let Ok(Some(removed_delete_files)) =
        SnapshotRowCounts::parse_optional_prop(snapshot, summary_props::REMOVED_DELETE_FILES)
    else {
        return false;
    };
    let Ok(Some(added_dvs)) =
        SnapshotRowCounts::parse_optional_prop(snapshot, summary_props::ADDED_DVS)
    else {
        return false;
    };
    removed_delete_files == removed_dvs && added_dvs >= removed_dvs
}

/// Returns true when a non-`Replace` step removes position delete records, which may drop
/// dangling V2 position deletes whose count cannot be distinguished from active deletes using
/// snapshot summaries alone.
fn non_replace_may_remove_dangling_pos_deletes(
    snapshot: &Snapshot,
    cur_counts: SnapshotRowCounts,
    parent_counts: SnapshotRowCounts,
) -> bool {
    if parent_counts.position_deletes == 0 {
        return false;
    }
    let net_decrease = cur_counts.position_deletes < parent_counts.position_deletes;
    let explicit_removed = match SnapshotRowCounts::parse_optional_prop(
        snapshot,
        summary_props::REMOVED_POSITION_DELETES,
    ) {
        Ok(Some(removed)) => removed > 0,
        Ok(None) => false,
        Err(()) => return true,
    };
    if !net_decrease && !explicit_removed {
        return false;
    }
    !is_pure_v3_dv_merge(snapshot, cur_counts, parent_counts)
}

/// Returns true when a non-`Replace` step adds position delete records.
fn non_replace_adds_pos_deletes(
    snapshot: &Snapshot,
    cur_counts: SnapshotRowCounts,
    parent_counts: SnapshotRowCounts,
) -> bool {
    if cur_counts.position_deletes > parent_counts.position_deletes {
        return true;
    }
    match SnapshotRowCounts::parse_optional_prop(snapshot, summary_props::ADDED_POSITION_DELETES) {
        Ok(Some(added)) => added > 0,
        Ok(None) => false,
        Err(()) => true,
    }
}

/// Returns true when every delete file added by `snapshot` is a V3 Deletion Vector.
/// Per the Iceberg V3 specification, at most one DV bitmap may exist per data file in a
/// snapshot, so added DV position deletes are strictly unique.
fn is_pure_v3_dv_addition(snapshot: &Snapshot, format_version: FormatVersion) -> bool {
    if format_version < FormatVersion::V3 {
        return false;
    }
    let is_zero_or_absent = |key: &str| {
        matches!(
            SnapshotRowCounts::parse_optional_prop(snapshot, key),
            Ok(None | Some(0))
        )
    };
    if !is_zero_or_absent(summary_props::ADDED_POSITION_DELETE_FILES)
        || !is_zero_or_absent(summary_props::ADDED_EQUALITY_DELETE_FILES)
    {
        return false;
    }
    let Ok(Some(added_dvs)) =
        SnapshotRowCounts::parse_optional_prop(snapshot, summary_props::ADDED_DVS)
    else {
        return false;
    };
    if added_dvs == 0 {
        return false;
    }
    let Ok(Some(added_delete_files)) =
        SnapshotRowCounts::parse_optional_prop(snapshot, summary_props::ADDED_DELETE_FILES)
    else {
        return false;
    };
    added_delete_files == added_dvs
}

/// Returns true when `snapshot` explicitly reports that every live delete file in the snapshot
/// was added as a V3 Deletion Vector in this step (`total-delete-files == added-dvs > 0`).
fn all_live_delete_files_are_added_dvs(snapshot: &Snapshot) -> bool {
    let Ok(Some(added_dvs)) =
        SnapshotRowCounts::parse_optional_prop(snapshot, summary_props::ADDED_DVS)
    else {
        return false;
    };
    if added_dvs == 0 {
        return false;
    }
    matches!(
        SnapshotRowCounts::parse_optional_prop(snapshot, summary_props::TOTAL_DELETE_FILES),
        Ok(Some(total)) if total == added_dvs
    )
}

/// Returns `(delta_min, delta_max, added_records)` bounding `L(cur) - L(parent)` across a
/// non-`Replace` step, or `None` when live-row changes cannot be bounded safely from summaries.
///
/// When position deletes are added without proving both that every added delete file is a V3
/// Deletion Vector and that no legacy V2 position-delete files remain in the snapshot, duplicate
/// positions cannot be ruled out, so `delta_min` assumes all added position deletes are distinct
/// while `delta_max` assumes full overlap (`T_c - T_p`).
fn non_replace_step_delta_bounds(
    snapshot: &Snapshot,
    cur_counts: SnapshotRowCounts,
    parent_counts: SnapshotRowCounts,
    format_version: FormatVersion,
    parent_has_no_legacy_v2_pos_deletes: impl FnOnce() -> bool,
) -> Option<(i128, i128, u64)> {
    if cur_counts.equality_deletes > 0 || parent_counts.equality_deletes > 0 {
        return None;
    }
    let added_records = resolve_non_replace_added_records(snapshot, cur_counts, parent_counts)?;
    if non_replace_may_create_dangling_pos_deletes(
        snapshot,
        cur_counts,
        parent_counts,
        added_records,
    ) || non_replace_may_remove_dangling_pos_deletes(snapshot, cur_counts, parent_counts)
    {
        return None;
    }
    let delta_min = cur_counts.raw_live_signed() - parent_counts.raw_live_signed();
    let proven_unique_pos_deletes =
        !non_replace_adds_pos_deletes(snapshot, cur_counts, parent_counts)
            || (is_pure_v3_dv_addition(snapshot, format_version)
                && (parent_counts.position_deletes == 0
                    || all_live_delete_files_are_added_dvs(snapshot)
                    || parent_has_no_legacy_v2_pos_deletes()));
    let delta_max = if proven_unique_pos_deletes {
        delta_min
    } else {
        i128::from(cur_counts.total_records) - i128::from(parent_counts.total_records)
    };
    if delta_min > delta_max || delta_max > i128::from(added_records) {
        return None;
    }
    Some((delta_min, delta_max, added_records))
}

#[derive(Debug, Clone, Copy)]
struct FreshAncestorEntry {
    live_rows: Option<u64>,
    removed_rows_since: u64,
    has_additions: bool,
}

#[derive(Debug, Clone)]
struct FreshPuffinAncestors {
    ordered_ids: Vec<i64>,
    by_id: HashMap<i64, FreshAncestorEntry>,
    queried_snapshot_id: i64,
    queried_live_rows: Option<u64>,
}

/// Lanczos approximation of `ln(Gamma(x))` for `x > 0` (accurate to ~15 digits).
fn ln_gamma(x: f64) -> f64 {
    const COEFFS: [f64; 9] = [
        0.999_999_999_999_809_9,
        676.520_368_121_885_1,
        -1_259.139_216_722_402_8,
        771.323_428_777_653_1,
        -176.615_029_162_140_6,
        12.507_343_278_686_905,
        -0.138_571_095_265_720_12,
        9.984_369_578_019_572e-6,
        1.505_632_735_149_311_6e-7,
    ];
    let z = x - 1.0;
    let mut sum = COEFFS[0];
    for (idx, &coeff) in COEFFS[1..].iter().enumerate() {
        sum += coeff / (z + (idx as f64) + 1.0);
    }
    let t = z + 7.5;
    0.5 * (2.0 * std::f64::consts::PI).ln() + (z + 0.5) * t.ln() - t + sum.ln()
}

/// Evaluates `x + (1 - x) * ln(1 - x)` without catastrophic cancellation for small `x`.
fn entropy_residual(x: f64) -> f64 {
    if x.abs() < 1e-4 {
        x * x * (0.5 + x * (1.0 / 6.0 + x * (1.0 / 12.0 + x * (1.0 / 20.0 + x / 30.0))))
    } else {
        x + (1.0 - x) * (-x).ln_1p()
    }
}

/// Computes `ln(P0)` for Yao's hypergeometric survival probability where `n = base_rows`,
/// `k = live_rows < n`, `d = ndv` (`2 <= d < n`), and `c = n - n / d - k > 0`.
fn yao_ln_p0(n: f64, k: f64, d: f64) -> f64 {
    let m = n / d; // > 1.0 since d < n; <= n / 2 since d >= 2
    let a = n - m;
    let b = n - k;
    let c = n - m - k;
    if n <= 1_000_000.0 {
        ln_gamma(a + 1.0) + ln_gamma(b + 1.0) - ln_gamma(n + 1.0) - ln_gamma(c + 1.0)
    } else if c >= 10.0 {
        let u = 1.0 / d;
        let p = k / n;
        let r = u / (1.0 - p);
        let main_term =
            n * (u * (-p).ln_1p() + entropy_residual(u) - (1.0 - p) * entropy_residual(r));
        let half_term = 0.5 * ((-u).ln_1p() - (-r).ln_1p());
        let corr_term = (1.0 / 12.0) * (1.0 / a + 1.0 / b - 1.0 / n - 1.0 / c);
        main_term + half_term + corr_term
    } else if b < 20.0 {
        let u = 1.0 / d;
        let stirling_ratio = -m * n.ln()
            + n * entropy_residual(u)
            + 0.5 * (-u).ln_1p()
            + (1.0 / 12.0) * (1.0 / a - 1.0 / n);
        stirling_ratio + ln_gamma(b + 1.0) - ln_gamma(c + 1.0)
    } else {
        // Since d >= 2 and n > 1e6, a = n - n/d >= n/2 > 500_000; combined with b >= 20
        // and c < 10, P0 is astronomically small.
        f64::NEG_INFINITY
    }
}

/// Scales an ancestor Puffin NDV estimate `ndv` from `base_rows` down to `live_rows`
/// surviving rows (e.g. after MoR or CoW deletes) using Yao's hypergeometric formula
/// (which generalizes Cardenas's formula for sampling without replacement).
pub(crate) fn scale_ndv_for_survival(ndv: u64, base_rows: u64, live_rows: u64) -> u64 {
    if ndv == 0 || live_rows == 0 || base_rows == 0 {
        return 0;
    }
    if live_rows >= base_rows {
        return ndv;
    }
    let d0 = ndv.min(base_rows);
    if d0 <= 1 {
        return 1;
    }
    if d0 == base_rows {
        return live_rows;
    }
    let n = base_rows as f64;
    let k = live_rows as f64;
    let d = d0 as f64;
    let m = n / d; // > 1.0 since d0 < base_rows
    if n - m - k <= 0.0 {
        return d0;
    }
    let ln_p0 = yao_ln_p0(n, k, d);
    let p0 = if ln_p0 >= 0.0 { 1.0 } else { ln_p0.exp() };
    let scaled = (d * (1.0 - p0)).round();
    if !scaled.is_finite() || scaled <= 1.0 {
        1
    } else {
        (scaled as u64).clamp(1, d0.min(live_rows))
    }
}

/// Parses a Puffin `ndv` property strictly per the Puffin specification (non-negative decimal
/// integer with no leading or trailing whitespace).
pub(crate) fn parse_ndv_property(value: &str) -> Option<u64> {
    if value.is_empty() || !value.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    value.parse::<u64>().ok()
}

/// Decodes the distinct-count estimate from a compact Apache DataSketches Theta Sketch (v3).
pub(crate) fn decode_compact_theta_sketch_ndv(bytes: &[u8]) -> Option<u64> {
    if bytes.len() < 8 {
        return None;
    }
    let preamble_longs = bytes[0] & 0x3f;
    let ser_ver = bytes[1];
    let family_id = bytes[2];
    let flags = bytes[5];

    // Compact Theta sketch v3: family ID 3, serialization version 3, compact flag (0x08),
    // and reserved big-endian flag (0x01) unset.
    if ser_ver != 3 || family_id != 3 || (flags & 0x08) == 0 || (flags & 0x01) != 0 {
        return None;
    }
    // Empty flag (0x04).
    if (flags & 0x04) != 0 {
        return Some(0);
    }
    match preamble_longs {
        1 => {
            // Single-item compact sketch has 8-byte header + 8-byte hash entry.
            if bytes.len() < 16 {
                return None;
            }
            Some(1)
        }
        2 => {
            if bytes.len() < 16 {
                return None;
            }
            let retained = u32::from_le_bytes(bytes[8..12].try_into().ok()?);
            let required = usize::try_from(retained)
                .ok()?
                .checked_mul(8)?
                .checked_add(16)?;
            if bytes.len() < required {
                return None;
            }
            Some(u64::from(retained))
        }
        3 => {
            if bytes.len() < 24 {
                return None;
            }
            let retained = u32::from_le_bytes(bytes[8..12].try_into().ok()?);
            let required = usize::try_from(retained)
                .ok()?
                .checked_mul(8)?
                .checked_add(24)?;
            if bytes.len() < required {
                return None;
            }
            let theta = u64::from_le_bytes(bytes[16..24].try_into().ok()?);
            let max_theta = i64::MAX as u64;
            if theta == 0 || theta > max_theta {
                return None;
            }
            let estimate = (f64::from(retained) / (theta as f64 / max_theta as f64)).round();
            if !estimate.is_finite() || estimate < 0.0 || estimate > (u64::MAX as f64) {
                return None;
            }
            Some(estimate as u64)
        }
        _ => None,
    }
}

/// Extracts per-field NDV values from raw Puffin file bytes for the scanned snapshot
/// and allowed field IDs.
#[cfg(test)]
pub(crate) fn read_puffin_ndv(
    bytes: &[u8],
    expected_snapshot_id: i64,
    allowed_field_ids: &HashSet<i32>,
) -> Option<HashMap<i32, u64>> {
    read_puffin_ndv_with_budget(
        bytes,
        expected_snapshot_id,
        allowed_field_ids,
        MAX_TOTAL_DECODED_SKETCH_BYTES,
    )
}

#[cfg(test)]
fn read_puffin_ndv_with_budget(
    bytes: &[u8],
    expected_snapshot_id: i64,
    allowed_field_ids: &HashSet<i32>,
    max_total_decoded_bytes: usize,
) -> Option<HashMap<i32, u64>> {
    read_puffin_ndv_matching(
        bytes,
        allowed_field_ids,
        max_total_decoded_bytes,
        |blob_snapshot_id| (blob_snapshot_id == expected_snapshot_id).then_some(blob_snapshot_id),
    )
    .map(|entries| {
        entries
            .into_iter()
            .map(|(field_id, (ndv, _))| (field_id, ndv))
            .collect()
    })
}

/// Extracts per-field `(ndv, effective_source_snapshot_id)` from raw Puffin file bytes for blobs
/// whose source snapshot ID is accepted by `resolve_source_snapshot`.
fn read_puffin_ndv_matching(
    bytes: &[u8],
    allowed_field_ids: &HashSet<i32>,
    max_total_decoded_bytes: usize,
    mut resolve_source_snapshot: impl FnMut(i64) -> Option<i64>,
) -> Option<HashMap<i32, (u64, i64)>> {
    // Minimum valid Puffin file: 4 (leading magic) + 4 (footer magic) + 4 (size) + 4 (flags) + 4 (trailing magic).
    if bytes.len() < 20 || &bytes[..4] != PUFFIN_MAGIC || &bytes[bytes.len() - 4..] != PUFFIN_MAGIC
    {
        return None;
    }
    let footer_size = i32::from_le_bytes(bytes[bytes.len() - 12..bytes.len() - 8].try_into().ok()?);
    if footer_size < 0 {
        return None;
    }
    let footer_size = usize::try_from(footer_size).ok()?;
    let flags = &bytes[bytes.len() - 8..bytes.len() - 4];
    // Bit 0 of byte 0 indicates LZ4-compressed footer payload; all other bits are reserved.
    if flags != [0, 0, 0, 0] {
        log::debug!("Skipping Puffin file with unsupported or compressed footer flags");
        return None;
    }
    let footer_payload_end = bytes.len().checked_sub(12)?;
    let footer_payload_start = footer_payload_end.checked_sub(footer_size)?;
    let footer_magic_start = footer_payload_start.checked_sub(4)?;
    if footer_magic_start < 4 || &bytes[footer_magic_start..footer_payload_start] != PUFFIN_MAGIC {
        return None;
    }

    let footer: PuffinFooter =
        serde_json::from_slice(&bytes[footer_payload_start..footer_payload_end]).ok()?;
    let mut result = HashMap::new();
    let mut seen_ranges: BTreeMap<usize, usize> = BTreeMap::new();
    let mut total_decoded_bytes = 0usize;
    for blob in footer.blobs {
        if blob.r#type != THETA_SKETCH_BLOB_TYPE || blob.fields.len() != 1 {
            continue;
        }
        let field_id = blob.fields[0];
        if !allowed_field_ids.contains(&field_id) {
            continue;
        }
        let Some(effective_source_snapshot_id) =
            blob.snapshot_id.and_then(&mut resolve_source_snapshot)
        else {
            continue;
        };
        if let Some(raw_ndv) = blob.properties.get(NDV_PROPERTY_KEY) {
            if let Some(ndv) = parse_ndv_property(raw_ndv) {
                result
                    .entry(field_id)
                    .or_insert((ndv, effective_source_snapshot_id));
            }
            continue;
        }
        let (Some(offset), Some(length)) = (blob.offset, blob.length) else {
            continue;
        };
        if offset < 4 || length <= 0 {
            continue;
        }
        let Ok(offset) = usize::try_from(offset) else {
            continue;
        };
        let Ok(length) = usize::try_from(length) else {
            continue;
        };
        let Some(end) = offset.checked_add(length) else {
            continue;
        };
        if end > footer_magic_start {
            continue;
        }
        // Reject duplicate or overlapping blob ranges to prevent repeated decoding of the same payload.
        if seen_ranges
            .range(..=offset)
            .next_back()
            .is_some_and(|(_, &prev_end)| prev_end > offset)
            || seen_ranges
                .range(offset..)
                .next()
                .is_some_and(|(&next_start, _)| next_start < end)
        {
            return None;
        }
        seen_ranges.insert(offset, end);
        if result.contains_key(&field_id) {
            continue;
        }
        let raw_blob = &bytes[offset..end];
        let remaining = max_total_decoded_bytes.saturating_sub(total_decoded_bytes);
        let decoded_blob: Cow<'_, [u8]> = match blob
            .compression_codec
            .as_deref()
            .map(str::to_ascii_lowercase)
            .as_deref()
        {
            None | Some("none") => {
                if raw_blob.len() > remaining {
                    return None;
                }
                if raw_blob.len() > MAX_DECOMPRESSED_SKETCH_BYTES {
                    continue;
                }
                total_decoded_bytes = total_decoded_bytes.saturating_add(raw_blob.len());
                Cow::Borrowed(raw_blob)
            }
            Some("zstd") => {
                let Ok(mut decoder) = zstd::stream::read::Decoder::new(raw_blob) else {
                    continue;
                };
                let limit = remaining.min(MAX_DECOMPRESSED_SKETCH_BYTES);
                let mut out = Vec::new();
                let mut limited = (&mut decoder).take((limit + 1) as u64);
                if limited.read_to_end(&mut out).is_err() {
                    continue;
                }
                if out.len() > remaining {
                    return None;
                }
                if out.len() > MAX_DECOMPRESSED_SKETCH_BYTES {
                    continue;
                }
                total_decoded_bytes = total_decoded_bytes.saturating_add(out.len());
                Cow::Owned(out)
            }
            Some(other) => {
                log::debug!("Skipping Puffin Theta sketch with unsupported codec '{other}'");
                continue;
            }
        };
        if let Some(ndv) = decode_compact_theta_sketch_ndv(&decoded_blob) {
            result.insert(field_id, (ndv, effective_source_snapshot_id));
        }
    }
    Some(result)
}

fn is_nan_scalar(scalar: &ScalarValue) -> bool {
    matches!(scalar, ScalarValue::Float32(Some(v)) if v.is_nan())
        || matches!(scalar, ScalarValue::Float64(Some(v)) if v.is_nan())
}

/// Canonicalize floating-point scalars for SQL distinct counting (`-0.0 == +0.0`, all `NaN` equal)
/// because `ScalarValue::PartialEq`/`Hash` compares raw IEEE-754 bit patterns.
fn canonicalize_float_scalar(scalar: ScalarValue) -> ScalarValue {
    match scalar {
        ScalarValue::Float32(Some(v)) if v.is_nan() => ScalarValue::Float32(Some(f32::NAN)),
        ScalarValue::Float32(Some(0.0)) => ScalarValue::Float32(Some(0.0)),
        ScalarValue::Float64(Some(v)) if v.is_nan() => ScalarValue::Float64(Some(f64::NAN)),
        ScalarValue::Float64(Some(0.0)) => ScalarValue::Float64(Some(0.0)),
        other => other,
    }
}

/// Convert a partition literal (possibly widened by a post-promotion partition statistics file)
/// into a `ScalarValue` matching `target_type`. Returns `None` if it cannot be represented
/// losslessly in `target_type`.
fn partition_literal_to_scalar(
    lit: &crate::spec::Literal,
    target_type: &Type,
) -> Option<ScalarValue> {
    use crate::spec::{Literal, PrimitiveLiteral};

    match (lit, target_type) {
        (Literal::Primitive(PrimitiveLiteral::Long(v)), Type::Primitive(PrimitiveType::Int)) => {
            i32::try_from(*v).ok().map(|n| ScalarValue::Int32(Some(n)))
        }
        (
            Literal::Primitive(PrimitiveLiteral::Double(v)),
            Type::Primitive(PrimitiveType::Float),
        ) => {
            let d = v.into_inner();
            if d.is_nan() {
                Some(ScalarValue::Float32(Some(f32::NAN)))
            } else {
                let f = d as f32;
                (f64::from(f).to_bits() == d.to_bits()).then_some(ScalarValue::Float32(Some(f)))
            }
        }
        (
            Literal::Primitive(PrimitiveLiteral::Int128(v)),
            Type::Primitive(PrimitiveType::Decimal { precision, .. }),
        ) => {
            let fits = if *precision >= 38 {
                true
            } else {
                v.unsigned_abs() < 10u128.pow(*precision)
            };
            fits.then(|| to_scalar(lit, target_type).ok()).flatten()
        }
        _ => {
            let scalar = to_scalar(lit, target_type).ok()?;
            let expected_arrow = iceberg_type_to_arrow(target_type).ok()?;
            (scalar.data_type() == expected_arrow).then_some(scalar)
        }
    }
}

fn is_variable_width_bound_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
            | DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EmptyValuePresence {
    Present,
    Absent,
    Unknown,
}

fn can_encode_empty_bytes(data_type: &DataType) -> bool {
    is_variable_width_bound_type(data_type) || matches!(data_type, DataType::FixedSizeBinary(0))
}

fn is_empty_string_or_binary_scalar(value: &ScalarValue) -> bool {
    matches!(
        value,
        ScalarValue::Utf8(Some(s))
            | ScalarValue::LargeUtf8(Some(s))
            | ScalarValue::Utf8View(Some(s))
            if s.is_empty()
    ) || matches!(
        value,
        ScalarValue::Binary(Some(b))
            | ScalarValue::LargeBinary(Some(b))
            | ScalarValue::BinaryView(Some(b))
            if b.is_empty()
    ) || matches!(value, ScalarValue::FixedSizeBinary(0, Some(_)))
}

struct IdentityColumnAccumulator {
    distinct_non_null: HashSet<ScalarValue>,
    null_count: u64,
    min_value: Option<ScalarValue>,
    max_value: Option<ScalarValue>,
    saw_nan: bool,
    retained_bytes: usize,
}

impl IdentityColumnAccumulator {
    fn new() -> Self {
        Self {
            distinct_non_null: HashSet::new(),
            null_count: 0,
            min_value: None,
            max_value: None,
            saw_nan: false,
            retained_bytes: 0,
        }
    }

    fn update_bound(
        slot: &mut Option<ScalarValue>,
        scalar: &ScalarValue,
        own_bytes: &mut usize,
        retained_bytes: &mut usize,
        budget: usize,
    ) -> Option<()> {
        let old_size = slot.as_ref().map_or(0, ScalarValue::size);
        let new_size = scalar.size();
        if new_size > old_size {
            let delta = new_size - old_size;
            charge_retained_budget(retained_bytes, delta, budget)?;
            *own_bytes = own_bytes.saturating_add(delta);
        } else {
            let delta = old_size - new_size;
            *retained_bytes = retained_bytes.saturating_sub(delta);
            *own_bytes = own_bytes.saturating_sub(delta);
        }
        *slot = Some(scalar.clone());
        Some(())
    }

    fn update(
        &mut self,
        value: Option<ScalarValue>,
        live_records: u64,
        retained_bytes: &mut usize,
        budget: usize,
    ) -> Option<()> {
        match value {
            None => {
                self.null_count = self.null_count.saturating_add(live_records);
            }
            Some(scalar) if scalar.is_null() => {
                self.null_count = self.null_count.saturating_add(live_records);
            }
            Some(scalar) => {
                let scalar = canonicalize_float_scalar(scalar);
                let is_nan = is_nan_scalar(&scalar);
                if is_nan {
                    self.saw_nan = true;
                } else {
                    if self.min_value.as_ref().is_none_or(|cur| &scalar < cur) {
                        Self::update_bound(
                            &mut self.min_value,
                            &scalar,
                            &mut self.retained_bytes,
                            retained_bytes,
                            budget,
                        )?;
                    }
                    if self.max_value.as_ref().is_none_or(|cur| &scalar > cur) {
                        Self::update_bound(
                            &mut self.max_value,
                            &scalar,
                            &mut self.retained_bytes,
                            retained_bytes,
                            budget,
                        )?;
                    }
                }
                if !self.distinct_non_null.contains(&scalar) {
                    let added = scalar.size();
                    charge_retained_budget(retained_bytes, added, budget)?;
                    self.retained_bytes = self.retained_bytes.saturating_add(added);
                    self.distinct_non_null.insert(scalar);
                }
            }
        }
        Some(())
    }

    fn finish(self) -> PartitionColumnStats {
        PartitionColumnStats {
            distinct_count: self.distinct_non_null.len(),
            null_count: self.null_count,
            min_value: if self.saw_nan { None } else { self.min_value },
            max_value: if self.saw_nan { None } else { self.max_value },
        }
    }
}

impl IcebergScan {
    /// Load matching table (Puffin NDV) and partition statistics for the current scan.
    /// Any stale, missing, unreadable, or incompatible statistics fall back safely.
    pub(crate) async fn load_planner_stats(
        &self,
        session: &dyn Session,
        store_ctx: &StoreContext,
        filters: &[Expr],
    ) -> IcebergPlannerStats {
        if self.snapshot.is_none()
            || self.append_snapshots.is_some()
            || self.candidate_file_predicate.is_some()
        {
            return IcebergPlannerStats::default();
        }
        let report_column_stats = report_column_stats_enabled(session);
        let table_ndv = if report_column_stats {
            self.load_table_ndv(session, store_ctx).await
        } else {
            HashMap::new()
        };
        let partition_stats = self
            .load_partition_stats(session, store_ctx, filters, report_column_stats)
            .await;
        IcebergPlannerStats {
            table_ndv,
            partition_stats,
        }
    }

    fn eligible_ndv_field_ids(&self) -> HashSet<i32> {
        self.schema
            .fields()
            .iter()
            .filter(|field| {
                matches!(
                    field.field_type.as_ref(),
                    Type::Primitive(p) if *p != PrimitiveType::Variant
                )
            })
            .map(|field| field.id)
            .collect()
    }

    /// Returns true only when snapshot history proves that `start_id` retains zero legacy V2
    /// position-delete files (every live position-delete file is a V3 Deletion Vector).
    fn prove_no_legacy_v2_pos_deletes(
        &self,
        start_id: i64,
        cache: &mut HashMap<i64, bool>,
    ) -> bool {
        if self.format_version < FormatVersion::V3 {
            return false;
        }
        let mut path = Vec::new();
        let mut visited = HashSet::new();
        let mut cur_id = start_id;
        let mut proven = false;
        let mut hit_step_limit = true;
        for _ in 0..=MAX_LIVE_BOUND_PEEK_STEPS {
            if let Some(&cached) = cache.get(&cur_id) {
                proven = cached;
                hit_step_limit = false;
                break;
            }
            if !visited.insert(cur_id) {
                hit_step_limit = false;
                break;
            }
            let Some(snap) = self.snapshots.get(&cur_id) else {
                hit_step_limit = false;
                break;
            };
            let Some(counts) = SnapshotRowCounts::extract(snap, self.format_version) else {
                hit_step_limit = false;
                break;
            };
            if counts.equality_deletes > 0 {
                hit_step_limit = false;
                break;
            }
            path.push(cur_id);
            if counts.position_deletes == 0
                || (is_pure_v3_dv_addition(snap, self.format_version)
                    && all_live_delete_files_are_added_dvs(snap))
            {
                proven = true;
                hit_step_limit = false;
                break;
            }
            let added_v2_pos_files = !matches!(
                SnapshotRowCounts::parse_optional_prop(
                    snap,
                    summary_props::ADDED_POSITION_DELETE_FILES,
                ),
                Ok(None | Some(0))
            );
            if added_v2_pos_files {
                hit_step_limit = false;
                break;
            }
            let added_pos = match SnapshotRowCounts::parse_optional_prop(
                snap,
                summary_props::ADDED_POSITION_DELETES,
            ) {
                Ok(Some(n)) => n > 0,
                Ok(None) => false,
                Err(()) => true,
            };
            if added_pos && !is_pure_v3_dv_addition(snap, self.format_version) {
                hit_step_limit = false;
                break;
            }
            let Some(parent_id) = snap.parent_snapshot_id() else {
                hit_step_limit = false;
                break;
            };
            match self.snapshots.get(&parent_id) {
                Some(parent) => {
                    let Some(parent_counts) =
                        SnapshotRowCounts::extract(parent, self.format_version)
                    else {
                        hit_step_limit = false;
                        break;
                    };
                    if counts.position_deletes > parent_counts.position_deletes
                        && !is_pure_v3_dv_addition(snap, self.format_version)
                    {
                        hit_step_limit = false;
                        break;
                    }
                    cur_id = parent_id;
                }
                None => {
                    if is_pure_v3_dv_addition(snap, self.format_version)
                        && SnapshotRowCounts::infer_parent(snap, counts)
                            .is_some_and(|p| p.position_deletes == 0)
                    {
                        proven = true;
                    }
                    hit_step_limit = false;
                    break;
                }
            }
        }
        if !hit_step_limit {
            for id in path {
                cache.insert(id, proven);
            }
        } else {
            cache.insert(start_id, false);
        }
        proven
    }

    fn resolve_fresh_puffin_ancestors(
        &self,
        queried: &Snapshot,
        config: &PuffinFallbackConfig,
    ) -> FreshPuffinAncestors {
        struct CandidateAncestor {
            snapshot_id: i64,
            own_bounds: Option<(i128, i128)>,
            net_delta_min: i128,
            net_delta_max: i128,
            cumulative_churn: u64,
            cumulative_removed: u64,
            is_replace_only: bool,
        }

        let queried_snapshot_id = queried.snapshot_id();
        let format_version = self.format_version;
        let mut live_min: i128 = 0;
        let mut live_max: i128 = i128::MAX;
        let mut has_bounds = false;
        let mut bounds_contradicted = false;

        let try_narrow = |cur_min: i128,
                          cur_max: i128,
                          counts: SnapshotRowCounts,
                          net_delta_min: i128,
                          net_delta_max: i128|
         -> Option<(i128, i128)> {
            let (lo, hi) = counts.live_row_bounds();
            let next_min = cur_min.max(lo.saturating_add(net_delta_min));
            let next_max = cur_max.min(hi.saturating_add(net_delta_max));
            (next_min <= next_max).then_some((next_min, next_max))
        };

        let queried_bounds = SnapshotRowCounts::extract(queried, format_version).map(|counts| {
            if let Some((next_min, next_max)) = try_narrow(live_min, live_max, counts, 0, 0) {
                live_min = next_min;
                live_max = next_max;
                has_bounds = true;
            }
            counts.live_row_bounds()
        });

        let mut candidates = vec![CandidateAncestor {
            snapshot_id: queried_snapshot_id,
            own_bounds: queried_bounds,
            net_delta_min: 0,
            net_delta_max: 0,
            cumulative_churn: 0,
            cumulative_removed: 0,
            is_replace_only: true,
        }];
        let mut visited = HashSet::from([queried_snapshot_id]);
        let mut no_legacy_v2_cache: HashMap<i64, bool> = HashMap::new();
        let mut cumulative_churn: u64 = 0;
        let mut cumulative_removed: u64 = 0;
        let mut net_delta_min: i128 = 0;
        let mut net_delta_max: i128 = 0;
        let mut is_replace_only = true;

        let mut current = queried;
        while let Some(parent_id) = current.parent_snapshot_id() {
            if !visited.insert(parent_id) {
                break;
            }
            let op = &current.summary().operation;
            if !config.allowed_operations.allows(op) {
                break;
            }
            match self.snapshots.get(&parent_id) {
                Some(parent) => {
                    if *op == Operation::Replace {
                        // Replace operations (compaction, file/manifest rewrites) keep logical
                        // rows invariant even when V2 position delete files remain dangling.
                        let parent_bounds = SnapshotRowCounts::extract(parent, format_version)
                            .map(|counts| counts.live_row_bounds());
                        if let Some(parent_counts) =
                            SnapshotRowCounts::extract(parent, format_version)
                        {
                            let Some((next_min, next_max)) = try_narrow(
                                live_min,
                                live_max,
                                parent_counts,
                                net_delta_min,
                                net_delta_max,
                            ) else {
                                bounds_contradicted = true;
                                break;
                            };
                            live_min = next_min;
                            live_max = next_max;
                            has_bounds = true;
                        }
                        candidates.push(CandidateAncestor {
                            snapshot_id: parent_id,
                            own_bounds: parent_bounds,
                            net_delta_min,
                            net_delta_max,
                            cumulative_churn,
                            cumulative_removed,
                            is_replace_only,
                        });
                        current = parent;
                        continue;
                    }
                    let (Some(cur_counts), Some(parent_counts)) = (
                        SnapshotRowCounts::extract(current, format_version),
                        SnapshotRowCounts::extract(parent, format_version),
                    ) else {
                        break;
                    };
                    let Some((step_delta_min, step_delta_max, added_records)) =
                        non_replace_step_delta_bounds(
                            current,
                            cur_counts,
                            parent_counts,
                            format_version,
                            || {
                                self.prove_no_legacy_v2_pos_deletes(
                                    parent_id,
                                    &mut no_legacy_v2_cache,
                                )
                            },
                        )
                    else {
                        break;
                    };
                    let step_removed = (i128::from(added_records) - step_delta_min).max(0) as u64;
                    let step_churn = added_records.saturating_add(step_removed);
                    let next_churn = cumulative_churn.saturating_add(step_churn);
                    let next_net_min = net_delta_min.saturating_add(step_delta_min);
                    let next_net_max = net_delta_max.saturating_add(step_delta_max);
                    let Some((next_min, next_max)) = try_narrow(
                        live_min,
                        live_max,
                        parent_counts,
                        next_net_min,
                        next_net_max,
                    ) else {
                        bounds_contradicted = true;
                        break;
                    };
                    let parent_bounds = parent_counts.live_row_bounds();
                    let parent_live_upper =
                        next_max.saturating_sub(next_net_min).min(parent_bounds.1);
                    if next_churn > 0 && !config.within_drift(next_churn, parent_live_upper) {
                        break;
                    }
                    live_min = next_min;
                    live_max = next_max;
                    has_bounds = true;
                    cumulative_churn = next_churn;
                    cumulative_removed = cumulative_removed.saturating_add(step_removed);
                    net_delta_min = next_net_min;
                    net_delta_max = next_net_max;
                    is_replace_only = false;
                    candidates.push(CandidateAncestor {
                        snapshot_id: parent_id,
                        own_bounds: Some(parent_bounds),
                        net_delta_min,
                        net_delta_max,
                        cumulative_churn,
                        cumulative_removed,
                        is_replace_only,
                    });
                    current = parent;
                }
                None => {
                    // Parent snapshot has been expired from metadata.snapshots.
                    if *op == Operation::Replace {
                        let mut parent_bounds = None;
                        if let Some(cur_counts) =
                            SnapshotRowCounts::extract(current, format_version)
                            && let Some(parent_counts) =
                                SnapshotRowCounts::infer_parent(current, cur_counts)
                        {
                            let Some((next_min, next_max)) = try_narrow(
                                live_min,
                                live_max,
                                parent_counts,
                                net_delta_min,
                                net_delta_max,
                            ) else {
                                bounds_contradicted = true;
                                break;
                            };
                            live_min = next_min;
                            live_max = next_max;
                            has_bounds = true;
                            parent_bounds = Some(parent_counts.live_row_bounds());
                        }
                        candidates.push(CandidateAncestor {
                            snapshot_id: parent_id,
                            own_bounds: parent_bounds,
                            net_delta_min,
                            net_delta_max,
                            cumulative_churn,
                            cumulative_removed,
                            is_replace_only,
                        });
                    } else if let Some(cur_counts) =
                        SnapshotRowCounts::extract(current, format_version)
                        && let Some(parent_counts) =
                            SnapshotRowCounts::infer_parent(current, cur_counts)
                        && let Some((step_delta_min, step_delta_max, added_records)) =
                            non_replace_step_delta_bounds(
                                current,
                                cur_counts,
                                parent_counts,
                                format_version,
                                || false,
                            )
                    {
                        let step_removed =
                            (i128::from(added_records) - step_delta_min).max(0) as u64;
                        let step_churn = added_records.saturating_add(step_removed);
                        let next_churn = cumulative_churn.saturating_add(step_churn);
                        let next_net_min = net_delta_min.saturating_add(step_delta_min);
                        let next_net_max = net_delta_max.saturating_add(step_delta_max);
                        match try_narrow(
                            live_min,
                            live_max,
                            parent_counts,
                            next_net_min,
                            next_net_max,
                        ) {
                            Some((next_min, next_max)) => {
                                let parent_bounds = parent_counts.live_row_bounds();
                                let parent_live_upper =
                                    next_max.saturating_sub(next_net_min).min(parent_bounds.1);
                                if next_churn == 0
                                    || config.within_drift(next_churn, parent_live_upper)
                                {
                                    live_min = next_min;
                                    live_max = next_max;
                                    has_bounds = true;
                                    cumulative_removed =
                                        cumulative_removed.saturating_add(step_removed);
                                    candidates.push(CandidateAncestor {
                                        snapshot_id: parent_id,
                                        own_bounds: Some(parent_bounds),
                                        net_delta_min: next_net_min,
                                        net_delta_max: next_net_max,
                                        cumulative_churn: next_churn,
                                        cumulative_removed,
                                        is_replace_only: false,
                                    });
                                }
                            }
                            None => {
                                bounds_contradicted = true;
                            }
                        }
                    }
                    break;
                }
            }
        }

        // If logical live-row bounds are still loose when the fallback walk stopped (for example
        // because drift exceeded the threshold or an operation is excluded from allowed operations),
        // peek further back purely to resolve dangling position deletes without expanding the
        // candidate ancestor set.
        if has_bounds && !bounds_contradicted && live_min < live_max {
            let mut peek_visited = HashSet::from([current.snapshot_id()]);
            let mut peek = current;
            let mut peek_net_min = net_delta_min;
            let mut peek_net_max = net_delta_max;
            for _ in 0..MAX_LIVE_BOUND_PEEK_STEPS {
                if live_min >= live_max {
                    break;
                }
                let Some(parent_id) = peek.parent_snapshot_id() else {
                    break;
                };
                if !peek_visited.insert(parent_id) {
                    break;
                }
                let op = &peek.summary().operation;
                match self.snapshots.get(&parent_id) {
                    Some(parent) => {
                        if *op == Operation::Replace {
                            if let Some(parent_counts) =
                                SnapshotRowCounts::extract(parent, format_version)
                            {
                                let Some((next_min, next_max)) = try_narrow(
                                    live_min,
                                    live_max,
                                    parent_counts,
                                    peek_net_min,
                                    peek_net_max,
                                ) else {
                                    bounds_contradicted = true;
                                    break;
                                };
                                live_min = next_min;
                                live_max = next_max;
                            }
                            peek = parent;
                            continue;
                        }
                        let (Some(cur_counts), Some(parent_counts)) = (
                            SnapshotRowCounts::extract(peek, format_version),
                            SnapshotRowCounts::extract(parent, format_version),
                        ) else {
                            break;
                        };
                        let Some((step_delta_min, step_delta_max, _)) =
                            non_replace_step_delta_bounds(
                                peek,
                                cur_counts,
                                parent_counts,
                                format_version,
                                || {
                                    self.prove_no_legacy_v2_pos_deletes(
                                        parent_id,
                                        &mut no_legacy_v2_cache,
                                    )
                                },
                            )
                        else {
                            break;
                        };
                        peek_net_min = peek_net_min.saturating_add(step_delta_min);
                        peek_net_max = peek_net_max.saturating_add(step_delta_max);
                        let Some((next_min, next_max)) = try_narrow(
                            live_min,
                            live_max,
                            parent_counts,
                            peek_net_min,
                            peek_net_max,
                        ) else {
                            bounds_contradicted = true;
                            break;
                        };
                        live_min = next_min;
                        live_max = next_max;
                        peek = parent;
                    }
                    None => {
                        if let Some(cur_counts) = SnapshotRowCounts::extract(peek, format_version)
                            && let Some(parent_counts) =
                                SnapshotRowCounts::infer_parent(peek, cur_counts)
                        {
                            if *op == Operation::Replace {
                                match try_narrow(
                                    live_min,
                                    live_max,
                                    parent_counts,
                                    peek_net_min,
                                    peek_net_max,
                                ) {
                                    Some((next_min, next_max)) => {
                                        live_min = next_min;
                                        live_max = next_max;
                                    }
                                    None => {
                                        bounds_contradicted = true;
                                    }
                                }
                            } else if let Some((step_delta_min, step_delta_max, _)) =
                                non_replace_step_delta_bounds(
                                    peek,
                                    cur_counts,
                                    parent_counts,
                                    format_version,
                                    || false,
                                )
                            {
                                let next_peek_min = peek_net_min.saturating_add(step_delta_min);
                                let next_peek_max = peek_net_max.saturating_add(step_delta_max);
                                match try_narrow(
                                    live_min,
                                    live_max,
                                    parent_counts,
                                    next_peek_min,
                                    next_peek_max,
                                ) {
                                    Some((next_min, next_max)) => {
                                        live_min = next_min;
                                        live_max = next_max;
                                    }
                                    None => {
                                        bounds_contradicted = true;
                                    }
                                }
                            }
                        }
                        break;
                    }
                }
            }
        }

        let queried_live_rows = if has_bounds && !bounds_contradicted && live_min == live_max {
            u64::try_from(live_min).ok()
        } else {
            None
        };

        let mut ordered_ids = Vec::with_capacity(candidates.len());
        let mut by_id = HashMap::with_capacity(candidates.len());
        for candidate in candidates {
            if candidate.snapshot_id == queried_snapshot_id || candidate.is_replace_only {
                ordered_ids.push(candidate.snapshot_id);
                by_id.insert(
                    candidate.snapshot_id,
                    FreshAncestorEntry {
                        live_rows: queried_live_rows,
                        removed_rows_since: 0,
                        has_additions: false,
                    },
                );
                continue;
            }
            let Some(q_live) = queried_live_rows else {
                break;
            };
            let (lo, hi) = candidate.own_bounds.unwrap_or((0, i128::MAX));
            let entry_min = lo.max(i128::from(q_live).saturating_sub(candidate.net_delta_max));
            let entry_max = hi.min(i128::from(q_live).saturating_sub(candidate.net_delta_min));
            if entry_min != entry_max {
                continue;
            }
            let Ok(entry_live) = u64::try_from(entry_min) else {
                break;
            };
            if !config.within_drift(candidate.cumulative_churn, i128::from(entry_live)) {
                break;
            }
            ordered_ids.push(candidate.snapshot_id);
            by_id.insert(
                candidate.snapshot_id,
                FreshAncestorEntry {
                    live_rows: Some(entry_live),
                    removed_rows_since: candidate.cumulative_removed,
                    has_additions: candidate.cumulative_churn > candidate.cumulative_removed,
                },
            );
        }

        FreshPuffinAncestors {
            ordered_ids,
            by_id,
            queried_snapshot_id,
            queried_live_rows,
        }
    }

    fn resolve_blob_source_snapshot(
        &self,
        fresh: &FreshPuffinAncestors,
        file_snapshot_id: i64,
        blob_snapshot_id: i64,
        replace_ancestor_cache: &mut HashMap<(i64, i64), bool>,
    ) -> Option<i64> {
        // Exact inheritance is independent of the configured fallback operations.
        let is_exact = *replace_ancestor_cache
            .entry((file_snapshot_id, blob_snapshot_id))
            .or_insert_with(|| {
                is_replace_ancestor(file_snapshot_id, blob_snapshot_id, |id| {
                    self.snapshots.get(&id)
                })
            });
        if is_exact {
            return Some(file_snapshot_id);
        }
        fresh
            .by_id
            .contains_key(&blob_snapshot_id)
            .then_some(blob_snapshot_id)
    }

    fn scale_blob_ndv(
        fresh: &FreshPuffinAncestors,
        effective_source_snapshot_id: i64,
        ndv: u64,
    ) -> Option<u64> {
        if effective_source_snapshot_id == fresh.queried_snapshot_id {
            return Some(ndv);
        }
        let Some(entry) = fresh.by_id.get(&effective_source_snapshot_id) else {
            return Some(ndv);
        };
        // An all-null ancestor gives no estimate for values introduced by new rows.
        if ndv == 0 && entry.has_additions {
            return None;
        }
        if entry.removed_rows_since == 0 {
            return Some(ndv);
        }
        let (Some(base_live), Some(queried_live)) = (entry.live_rows, fresh.queried_live_rows)
        else {
            return Some(ndv);
        };
        if queried_live < base_live {
            Some(scale_ndv_for_survival(ndv, base_live, queried_live))
        } else {
            Some(ndv)
        }
    }

    async fn load_table_ndv(
        &self,
        session: &dyn Session,
        store_ctx: &StoreContext,
    ) -> HashMap<i32, u64> {
        let Some(snapshot) = self.snapshot.as_ref() else {
            return HashMap::new();
        };
        if !report_column_stats_enabled(session) || self.statistics_files.is_empty() {
            return HashMap::new();
        }
        let allowed_field_ids = self.eligible_ndv_field_ids();
        if allowed_field_ids.is_empty() {
            return HashMap::new();
        }

        let config = PuffinFallbackConfig::resolve(session);
        let fresh = self.resolve_fresh_puffin_ancestors(snapshot, &config);

        let mut files_by_snapshot: HashMap<i64, Vec<&StatisticsFile>> = HashMap::new();
        for file in &self.statistics_files {
            if fresh.by_id.contains_key(&file.snapshot_id) {
                files_by_snapshot
                    .entry(file.snapshot_id)
                    .or_default()
                    .push(file);
            }
        }
        if files_by_snapshot.is_empty() {
            return HashMap::new();
        }

        // Keep an unknown estimate in the map to avoid reviving an older sketch.
        let mut ndv_by_field_id: HashMap<i32, Option<u64>> = HashMap::new();
        let mut replace_ancestor_cache: HashMap<(i64, i64), bool> = HashMap::new();

        for &candidate_snapshot_id in &fresh.ordered_ids {
            if ndv_by_field_id.len() == allowed_field_ids.len() {
                break;
            }
            let Some(matching_files) = files_by_snapshot.get(&candidate_snapshot_id) else {
                continue;
            };
            let mut files_needing_puffin_read: Vec<&StatisticsFile> = Vec::new();

            for &file in matching_files {
                let mut needs_file_read = file.blob_metadata.is_empty();
                for blob in &file.blob_metadata {
                    if blob.r#type != THETA_SKETCH_BLOB_TYPE || blob.fields.len() != 1 {
                        continue;
                    }
                    let field_id = blob.fields[0];
                    if !allowed_field_ids.contains(&field_id)
                        || ndv_by_field_id.contains_key(&field_id)
                    {
                        continue;
                    }
                    let Some(effective_source_snapshot_id) = self.resolve_blob_source_snapshot(
                        &fresh,
                        file.snapshot_id,
                        blob.snapshot_id,
                        &mut replace_ancestor_cache,
                    ) else {
                        continue;
                    };
                    match blob.properties.get(NDV_PROPERTY_KEY) {
                        Some(raw_ndv) => match parse_ndv_property(raw_ndv) {
                            Some(ndv) => {
                                let scaled =
                                    Self::scale_blob_ndv(&fresh, effective_source_snapshot_id, ndv);
                                ndv_by_field_id.insert(field_id, scaled);
                            }
                            None => {
                                log::debug!(
                                    "Ignoring invalid Iceberg NDV property '{raw_ndv}' for field ID {field_id} in {}",
                                    file.statistics_path
                                );
                            }
                        },
                        None => {
                            needs_file_read = true;
                        }
                    }
                }
                if needs_file_read && file.key_metadata.is_none() {
                    files_needing_puffin_read.push(file);
                }
            }

            for file in files_needing_puffin_read {
                if ndv_by_field_id.len() == allowed_field_ids.len() {
                    break;
                }
                let bytes = match self
                    .read_statistics_file_bytes(
                        session,
                        store_ctx,
                        &file.statistics_path,
                        MAX_PUFFIN_STATS_BYTES,
                    )
                    .await
                {
                    Some(bytes) => bytes,
                    None => continue,
                };
                if let Some(parsed) = read_puffin_ndv_matching(
                    &bytes,
                    &allowed_field_ids,
                    MAX_TOTAL_DECODED_SKETCH_BYTES,
                    |blob_snapshot_id| {
                        self.resolve_blob_source_snapshot(
                            &fresh,
                            file.snapshot_id,
                            blob_snapshot_id,
                            &mut replace_ancestor_cache,
                        )
                    },
                ) {
                    for (field_id, (ndv, effective_source_snapshot_id)) in parsed {
                        ndv_by_field_id.entry(field_id).or_insert_with(|| {
                            Self::scale_blob_ndv(&fresh, effective_source_snapshot_id, ndv)
                        });
                    }
                } else {
                    log::debug!(
                        "Ignoring unreadable or incompatible Puffin statistics file {}",
                        file.statistics_path
                    );
                }
            }
        }

        ndv_by_field_id
            .into_iter()
            .filter_map(|(id, ndv)| ndv.map(|n| (id, n)))
            .collect()
    }

    async fn read_statistics_file_bytes(
        &self,
        session: &dyn Session,
        store_ctx: &StoreContext,
        location: &str,
        max_bytes: u64,
    ) -> Option<bytes::Bytes> {
        let (store, path) = match store_ctx.statistics_object_for_session(session, location) {
            Ok(resolved) => resolved,
            Err(error) => {
                log::debug!("Failed to resolve Iceberg statistics file {location}: {error}");
                return None;
            }
        };
        let result = match store.get(&path).await {
            Ok(result) => result,
            Err(error) => {
                log::debug!("Failed to open Iceberg statistics file {location}: {error}");
                return None;
            }
        };
        if result.meta.size > max_bytes {
            log::debug!(
                "Skipping Iceberg statistics file {location} because size {} exceeds limit {max_bytes}",
                result.meta.size
            );
            return None;
        }
        match result.bytes().await {
            Ok(bytes) => Some(bytes),
            Err(error) => {
                log::debug!("Failed to read Iceberg statistics file {location}: {error}");
                None
            }
        }
    }

    async fn load_partition_stats(
        &self,
        session: &dyn Session,
        store_ctx: &StoreContext,
        filters: &[Expr],
        collect_identity_column_stats: bool,
    ) -> Option<PartitionStatsSummary> {
        self.load_partition_stats_with_budget(
            session,
            store_ctx,
            filters,
            MAX_PARTITION_STATS_MATERIALIZED_BYTES,
            collect_identity_column_stats,
        )
        .await
    }

    async fn load_partition_stats_with_budget(
        &self,
        session: &dyn Session,
        store_ctx: &StoreContext,
        filters: &[Expr],
        max_materialized_bytes: usize,
        collect_identity_column_stats: bool,
    ) -> Option<PartitionStatsSummary> {
        let snapshot = self.snapshot.as_ref()?;
        let file = self
            .partition_statistics_files
            .iter()
            .rfind(|file| file.snapshot_id == snapshot.snapshot_id())?;
        let bytes = self
            .read_statistics_file_bytes(
                session,
                store_ctx,
                &file.statistics_path,
                MAX_PARTITION_STATS_INPUT_BYTES,
            )
            .await?;
        match self.parse_partition_stats_bytes_with_budget(
            file,
            bytes,
            filters,
            max_materialized_bytes,
            collect_identity_column_stats,
        ) {
            Some(summary) => Some(summary),
            None => {
                log::debug!(
                    "Falling back after ignoring incompatible Iceberg partition statistics file {}",
                    file.statistics_path
                );
                None
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn parse_partition_stats_bytes(
        &self,
        file: &PartitionStatisticsFile,
        data: bytes::Bytes,
        filters: &[Expr],
    ) -> Option<PartitionStatsSummary> {
        self.parse_partition_stats_bytes_with_budget(
            file,
            data,
            filters,
            MAX_PARTITION_STATS_MATERIALIZED_BYTES,
            true,
        )
    }

    fn parse_partition_stats_bytes_with_budget(
        &self,
        _file: &PartitionStatisticsFile,
        data: bytes::Bytes,
        filters: &[Expr],
        max_materialized_bytes: usize,
        collect_identity_column_stats: bool,
    ) -> Option<PartitionStatsSummary> {
        let unified_partition = unified_partition_type_from_parts(
            self.latest_table_schema(),
            &self.schema_history,
            &self.partition_specs,
            true,
        )
        .ok()?;
        if unified_partition.fields().is_empty() {
            return None;
        }
        let v3 = self.format_version >= FormatVersion::V3;
        let expected_fields = stats_schema(unified_partition, v3);
        let DataType::Struct(arrow_fields) = iceberg_struct_to_arrow(&expected_fields).ok()? else {
            return None;
        };
        let expected_schema = Arc::new(ArrowSchema::new(arrow_fields));

        if data.starts_with(b"Obj\x01") {
            if let Some(physical) = crate::spec::manifest::stats_avro_physical_header(&data).ok()? {
                let rewritten = partition_stats_avro::open_batches(
                    physical,
                    expected_fields.clone(),
                    Arc::clone(&expected_schema),
                    max_materialized_bytes,
                )
                .and_then(|reader| {
                    let ids = reader.present_partition_field_ids().clone();
                    self.accumulate_partition_stats_batches(
                        reader,
                        Some(&ids),
                        filters,
                        max_materialized_bytes,
                        collect_identity_column_stats,
                    )
                });
                match rewritten {
                    Ok(Some(summary)) => return Some(summary),
                    Err(DataFusionError::ResourcesExhausted(_)) => return None,
                    Ok(None) | Err(_) => {}
                }
            }
            let reader = partition_stats_avro::open_batches(
                data.to_vec(),
                expected_fields,
                expected_schema,
                max_materialized_bytes,
            )
            .ok()?;
            let ids = reader.present_partition_field_ids().clone();
            return self
                .accumulate_partition_stats_batches(
                    reader,
                    Some(&ids),
                    filters,
                    max_materialized_bytes,
                    collect_identity_column_stats,
                )
                .ok()
                .flatten();
        }

        let builder = ParquetRecordBatchReaderBuilder::try_new(data).ok()?;
        let batch_size =
            parquet_partition_stats_batch_size(builder.metadata(), max_materialized_bytes)?;
        let reader = builder.with_batch_size(batch_size).build().ok()?;
        self.accumulate_partition_stats_batches(
            reader.map(|batch| batch.map_err(DataFusionError::from)),
            None,
            filters,
            max_materialized_bytes,
            collect_identity_column_stats,
        )
        .ok()
        .flatten()
    }

    fn accumulate_partition_stats_batches(
        &self,
        batches: impl Iterator<
            Item = datafusion::common::Result<datafusion::arrow::record_batch::RecordBatch>,
        >,
        avro_partition_field_ids: Option<&HashSet<i32>>,
        filters: &[Expr],
        max_materialized_bytes: usize,
        collect_identity_column_stats: bool,
    ) -> datafusion::common::Result<Option<PartitionStatsSummary>> {
        let spec_by_id: HashMap<i32, &PartitionSpec> = self
            .partition_specs
            .iter()
            .map(|spec| (spec.spec_id(), spec))
            .collect();
        let predicate = Predicate::conjunction(&self.schema, filters);

        let mut matching_partitions = 0usize;
        let mut total_data_records = 0u64;
        let mut estimated_live_records = 0u64;
        let mut estimated_live_bytes = 0u64;
        let mut has_deletes = false;
        let mut partition_live_ratios: HashMap<ExactPartitionKey, (u64, u64)> = HashMap::new();
        let mut canonical_partition_live_ratios: HashMap<CanonicalPartitionKey, (u64, u64)> =
            HashMap::new();

        // Track candidate top-level identity partition source fields only when column
        // statistics reporting is enabled, avoiding unnecessary memory and budget use.
        let mut candidate_identity_fields: HashMap<i32, IdentityColumnAccumulator> =
            if collect_identity_column_stats {
                self.schema
                    .fields()
                    .iter()
                    .filter(|field| {
                        self.partition_specs.iter().any(|spec| {
                            spec.fields().iter().any(|pf| {
                                pf.source_id == field.id && pf.transform == Transform::Identity
                            })
                        })
                    })
                    .map(|field| (field.id, IdentityColumnAccumulator::new()))
                    .collect()
            } else {
                HashMap::new()
            };

        let mut total_rows_seen = 0usize;
        let mut retained_bytes = 0usize;
        for batch in batches {
            let batch = batch?;
            let valid = (|| -> Option<()> {
                total_rows_seen = total_rows_seen.checked_add(batch.num_rows())?;
                if total_rows_seen > MAX_PARTITION_STATS_GROUPS {
                    return None;
                }
                let input_schema = batch.schema();
                let mut col_by_id: HashMap<i32, usize> = HashMap::new();
                for (idx, field) in input_schema.fields().iter().enumerate() {
                    if let Some(id) = iceberg_field_id(field).ok().flatten() {
                        col_by_id.insert(id, idx);
                    }
                }
                let partition_col = batch
                    .column(*col_by_id.get(&1)?)
                    .as_any()
                    .downcast_ref::<StructArray>()?;
                let mut part_child_by_id: HashMap<i32, usize> = HashMap::new();
                for (idx, field) in partition_col.fields().iter().enumerate() {
                    if let Some(id) = iceberg_field_id(field).ok().flatten() {
                        part_child_by_id.insert(id, idx);
                    }
                }

                let spec_col = batch.column(*col_by_id.get(&2)?);
                let data_records_col = batch.column(*col_by_id.get(&3)?);
                let data_files_col = batch.column(*col_by_id.get(&4)?);
                let data_bytes_col = batch.column(*col_by_id.get(&5)?);
                let pos_del_records_col = col_by_id.get(&6).map(|&idx| batch.column(idx));
                let pos_del_files_col = col_by_id.get(&7).map(|&idx| batch.column(idx));
                let eq_del_records_col = col_by_id.get(&8).map(|&idx| batch.column(idx));
                let eq_del_files_col = col_by_id.get(&9).map(|&idx| batch.column(idx));
                let total_records_col = col_by_id.get(&10).map(|&idx| batch.column(idx));
                let dv_count_col = col_by_id.get(&13).map(|&idx| batch.column(idx));

                for row in 0..batch.num_rows() {
                    let spec_id = match ScalarValue::try_from_array(spec_col, row).ok()? {
                        ScalarValue::Int32(Some(v)) => v,
                        _ => return None,
                    };
                    let spec = *spec_by_id.get(&spec_id)?;
                    let data_records =
                        match ScalarValue::try_from_array(data_records_col, row).ok()? {
                            ScalarValue::Int64(Some(v)) if v >= 0 => v as u64,
                            _ => return None,
                        };
                    let data_files = match ScalarValue::try_from_array(data_files_col, row).ok()? {
                        ScalarValue::Int32(Some(v)) if v >= 0 => v as u64,
                        _ => return None,
                    };
                    let data_bytes = match ScalarValue::try_from_array(data_bytes_col, row).ok()? {
                        ScalarValue::Int64(Some(v)) if v >= 0 => v as u64,
                        _ => return None,
                    };

                    let pos_del_records = read_optional_non_negative_i64(pos_del_records_col, row)?;
                    let pos_del_files = read_optional_non_negative_i32(pos_del_files_col, row)?;
                    let eq_del_records = read_optional_non_negative_i64(eq_del_records_col, row)?;
                    let eq_del_files = read_optional_non_negative_i32(eq_del_files_col, row)?;
                    let total_records = read_optional_non_negative_i64_opt(total_records_col, row)?;
                    let dv_count = read_optional_non_negative_i32(dv_count_col, row)?;
                    if total_records.is_some_and(|live| live > data_records)
                        || (data_files == 0 && data_records > 0)
                    {
                        return None;
                    }

                    // Validate partition tuple values against this spec by partition field ID.
                    let mut partition_values = Vec::with_capacity(spec.fields().len());
                    for pf in spec.fields() {
                        if pf.transform == Transform::Void {
                            partition_values.push(None);
                            continue;
                        }
                        if let Some(present) = avro_partition_field_ids
                            && !present.contains(&pf.field_id)
                        {
                            return None;
                        }
                        let child_idx = *part_child_by_id.get(&pf.field_id)?;
                        let child_array = partition_col.column(child_idx);
                        let source_field = self.resolve_partition_source_field(pf.source_id)?;
                        let expected_type = if matches!(pf.transform, Transform::Day) {
                            Type::Primitive(PrimitiveType::Date)
                        } else {
                            pf.transform.result_type(&source_field.field_type).ok()?
                        };
                        let literal = if partition_col.is_null(row) || child_array.is_null(row) {
                            None
                        } else {
                            array_value_to_literal(child_array, row, &expected_type).ok()?
                        };
                        partition_values.push(literal);
                    }

                    // Skip empty/deleted partitions left by incremental stats computation.
                    if data_files == 0 {
                        continue;
                    }

                    if !predicate.partition(spec, &partition_values).may_match() {
                        continue;
                    }

                    matching_partitions += 1;
                    // V2 may report a live total without the optional delete counters.
                    let row_has_deletes = total_records.is_some_and(|live| live < data_records)
                        || pos_del_records > 0
                        || pos_del_files > 0
                        || eq_del_records > 0
                        || eq_del_files > 0
                        || dv_count > 0;
                    has_deletes |= row_has_deletes;

                    let live_records = if let Some(exact_live) = total_records {
                        exact_live
                    } else if pos_del_records > 0 && eq_del_records == 0 {
                        data_records.saturating_sub(pos_del_records)
                    } else {
                        data_records
                    };
                    let live_bytes = if data_records > 0 && live_records < data_records {
                        ((data_bytes as f64) * (live_records as f64 / data_records as f64)).ceil()
                            as u64
                    } else {
                        data_bytes
                    };

                    total_data_records = total_data_records.saturating_add(data_records);
                    estimated_live_records = estimated_live_records.saturating_add(live_records);
                    estimated_live_bytes = estimated_live_bytes.saturating_add(live_bytes);

                    // Retain only identity partition columns present in every matching spec,
                    // skipping all-deleted partitions (`live_records == 0`) from live value stats.
                    if collect_identity_column_stats
                        && live_records > 0
                        && !candidate_identity_fields.is_empty()
                    {
                        let mut budget_exceeded = false;
                        candidate_identity_fields.retain(|&source_id, acc| {
                            if budget_exceeded {
                                return false;
                            }
                            let Some(pf_idx) = spec.fields().iter().position(|pf| {
                                pf.source_id == source_id && pf.transform == Transform::Identity
                            }) else {
                                retained_bytes = retained_bytes.saturating_sub(acc.retained_bytes);
                                return false;
                            };
                            let Some(source_field) = self.schema.field_by_id(source_id) else {
                                retained_bytes = retained_bytes.saturating_sub(acc.retained_bytes);
                                return false;
                            };
                            let scalar = match partition_values.get(pf_idx).and_then(|v| v.as_ref())
                            {
                                Some(lit) => {
                                    match partition_literal_to_scalar(lit, &source_field.field_type)
                                    {
                                        Some(s) => Some(s),
                                        None => {
                                            retained_bytes =
                                                retained_bytes.saturating_sub(acc.retained_bytes);
                                            return false;
                                        }
                                    }
                                }
                                None => None,
                            };
                            if acc
                                .update(
                                    scalar,
                                    live_records,
                                    &mut retained_bytes,
                                    max_materialized_bytes,
                                )
                                .is_none()
                            {
                                budget_exceeded = true;
                                return false;
                            }
                            true
                        });
                        if budget_exceeded {
                            return None;
                        }
                    }

                    // A global equality delete can leave a partition untouched. Its explicit
                    // live total must override the aggregate ratio even when every row survived.
                    if (row_has_deletes || total_records.is_some()) && data_records > 0 {
                        let exact_key = exact_partition_key(spec_id, &partition_values);
                        accumulate_ratio_counts(
                            &mut partition_live_ratios,
                            exact_key,
                            live_records,
                            data_records,
                            exact_partition_key_bytes,
                            &mut retained_bytes,
                            max_materialized_bytes,
                        )?;
                        if contains_float_literal(&partition_values) {
                            accumulate_ratio_counts(
                                &mut canonical_partition_live_ratios,
                                (spec_id, partition_values),
                                live_records,
                                data_records,
                                canonical_partition_key_bytes,
                                &mut retained_bytes,
                                max_materialized_bytes,
                            )?;
                        }
                    }
                }
                Some(())
            })();
            if valid.is_none() {
                return Ok(None);
            }
        }

        // An empty file provides no evidence, unlike a populated file with no matches.
        if total_rows_seen == 0 {
            return Ok(None);
        }
        let identity_column_stats = if matching_partitions == 0 {
            HashMap::new()
        } else {
            candidate_identity_fields
                .into_iter()
                .map(|(id, acc)| (id, acc.finish()))
                .collect()
        };

        Ok(Some(PartitionStatsSummary {
            #[cfg(test)]
            matching_partitions,
            total_data_records,
            estimated_live_records,
            estimated_live_bytes,
            has_deletes,
            identity_column_stats,
            partition_live_ratios,
            canonical_partition_live_ratios,
        }))
    }

    /// Clean files and files with only deletion vectors have independent row counts.
    /// Remove their contribution before estimating rows in the remaining files.
    pub(super) fn covered_file_live_ratios<'a>(
        &self,
        summary: &PartitionStatsSummary,
        planned: &'a super::IcebergScanPlan,
    ) -> HashMap<&'a str, f64> {
        let mut ratios = HashMap::new();
        if summary.partition_live_ratios.is_empty() {
            return ratios;
        }

        #[derive(Default)]
        struct Coverage<'a> {
            scanned_rows: u64,
            known_rows: u64,
            known_live_rows: u64,
            dirty_files: Vec<(&'a crate::spec::DataFile, u64)>,
        }

        let mut coverage = HashMap::<ExactPartitionKey, Coverage>::new();
        for task in &planned.tasks {
            let Some((spec_id, values)) = self.normalized_partition_key(&task.data_file) else {
                continue;
            };
            let key = exact_partition_key(spec_id, &values);
            if !summary.partition_live_ratios.contains_key(&key) {
                continue;
            }
            let rows = task.data_file.record_count();
            let counts = coverage.entry(key).or_default();
            counts.scanned_rows = counts.scanned_rows.saturating_add(rows);
            if task.deletes.equality.is_empty()
                && task
                    .deletes
                    .positional
                    .iter()
                    .all(|d| d.is_deletion_vector())
            {
                let live = task.deletes.positional.iter().fold(rows, |remaining, dv| {
                    remaining.saturating_sub(dv.data_file.record_count())
                });
                counts.known_rows = counts.known_rows.saturating_add(rows);
                counts.known_live_rows = counts.known_live_rows.saturating_add(live);
            } else if rows > 0 {
                counts.dirty_files.push((&task.data_file, rows));
            }
        }

        for (key, mut counts) in coverage {
            // File pruning can hide other files with deletes. Keep the partition-wide
            // estimate when the full set of files cannot be accounted for.
            if let Some(&(live, data)) = summary.partition_live_ratios.get(&key)
                && counts.scanned_rows == data
                && counts.known_rows < data
            {
                sort_by_data_file_deterministic(&mut counts.dirty_files, |(file, _)| file);
                let data = u128::from(data - counts.known_rows);
                let live = u128::from(live.saturating_sub(counts.known_live_rows)).min(data);
                // Round cumulative shares so the file estimates sum to the partition
                // estimate even when each individual share is below half a row.
                let mut remainder = data / 2;
                for (file, rows) in counts.dirty_files {
                    let numerator = u128::from(rows) * live + remainder;
                    let share = numerator / data;
                    remainder = numerator % data;
                    ratios.insert(file.file_path(), share as f64 / rows as f64);
                }
            }
        }
        ratios
    }

    pub(crate) fn partition_live_ratio_for_file(
        &self,
        summary: &PartitionStatsSummary,
        file: &crate::spec::DataFile,
    ) -> Option<f64> {
        let key = self.normalized_partition_key(file);
        summary.live_ratio_for_key(key.as_ref())
    }

    fn normalized_partition_key(
        &self,
        file: &crate::spec::DataFile,
    ) -> Option<(i32, Vec<Option<crate::spec::Literal>>)> {
        let spec = self
            .partition_specs
            .iter()
            .find(|spec| spec.spec_id() == file.partition_spec_id)?;
        if file.partition.len() != spec.fields().len() {
            return None;
        }
        let mut values = Vec::with_capacity(spec.fields().len());
        for (pf, value) in spec.fields().iter().zip(&file.partition) {
            if pf.transform == Transform::Void {
                values.push(None);
                continue;
            }
            match value {
                None | Some(crate::spec::Literal::Null) => values.push(None),
                Some(crate::spec::Literal::Primitive(prim)) => {
                    let source_field = self.resolve_partition_source_field(pf.source_id)?;
                    let expected_type = if matches!(pf.transform, Transform::Day) {
                        Type::Primitive(PrimitiveType::Date)
                    } else {
                        pf.transform.result_type(&source_field.field_type).ok()?
                    };
                    let promoted = match &expected_type {
                        Type::Primitive(prim_type) => prim_type
                            .promote_literal(prim)
                            .map(std::borrow::Cow::into_owned)
                            .unwrap_or_else(|| prim.clone()),
                        _ => prim.clone(),
                    };
                    values.push(Some(crate::spec::Literal::Primitive(promoted)));
                }
                Some(other) => values.push(Some(other.clone())),
            }
        }
        Some((file.partition_spec_id, values))
    }

    fn latest_table_schema(&self) -> &crate::spec::Schema {
        std::iter::once(&self.schema)
            .chain(self.schema_history.iter())
            .max_by_key(|s| s.schema_id())
            .unwrap_or(&self.schema)
    }

    fn resolve_partition_source_field(
        &self,
        source_id: i32,
    ) -> Option<&crate::spec::types::NestedFieldRef> {
        std::iter::once(&self.schema)
            .chain(self.schema_history.iter())
            .filter_map(|s| Some((s.schema_id(), s.field_by_id(source_id)?)))
            .max_by_key(|(id, _)| *id)
            .map(|(_, field)| field)
    }

    /// Upper bound on distinct non-null values for top-level identity-partitioned columns
    /// derived from the exact set of surviving `data_files` after manifest/file pruning.
    pub(super) fn surviving_identity_partition_distinct_counts<'a>(
        &self,
        data_files: impl IntoIterator<Item = &'a crate::spec::DataFile>,
    ) -> HashMap<i32, usize> {
        let mut data_files = data_files.into_iter().peekable();
        if data_files.peek().is_none() {
            return HashMap::new();
        }
        let spec_by_id: HashMap<i32, &PartitionSpec> = self
            .partition_specs
            .iter()
            .map(|spec| (spec.spec_id(), spec))
            .collect();
        let mut candidates: HashMap<i32, HashSet<ScalarValue>> = self
            .schema
            .fields()
            .iter()
            .filter(|field| {
                self.partition_specs.iter().any(|spec| {
                    spec.fields()
                        .iter()
                        .any(|pf| pf.source_id == field.id && pf.transform == Transform::Identity)
                })
            })
            .map(|field| (field.id, HashSet::new()))
            .collect();
        if candidates.is_empty() {
            return HashMap::new();
        }
        for file in data_files {
            if file.record_count() == 0 {
                continue;
            }
            let Some(spec) = spec_by_id.get(&file.partition_spec_id) else {
                return HashMap::new();
            };
            candidates.retain(|&source_id, values| {
                let Some(pf_idx) = spec.fields().iter().position(|pf| {
                    pf.source_id == source_id && pf.transform == Transform::Identity
                }) else {
                    return false;
                };
                let Some(source_field) = self.schema.field_by_id(source_id) else {
                    return false;
                };
                let Some(part_val) = file.partition.get(pf_idx) else {
                    return false;
                };
                if let Some(lit) = part_val {
                    let Some(scalar) = partition_literal_to_scalar(lit, &source_field.field_type)
                    else {
                        return false;
                    };
                    if !scalar.is_null() {
                        values.insert(canonicalize_float_scalar(scalar));
                    }
                }
                true
            });
            if candidates.is_empty() {
                break;
            }
        }
        candidates
            .into_iter()
            .map(|(id, values)| (id, values.len()))
            .collect()
    }

    fn empty_string_or_binary_presence(
        &self,
        field_id: i32,
        col_stats: &ColumnStatistics,
        data_files: &[crate::spec::DataFile],
        known_non_null_rows: Option<usize>,
    ) -> EmptyValuePresence {
        if known_non_null_rows == Some(0) {
            return EmptyValuePresence::Absent;
        }
        if !data_files.is_empty() {
            let mut saw_unknown = false;
            for file in data_files {
                let record_count = file.record_count();
                if record_count == 0 {
                    continue;
                }
                if file.null_value_counts.get(&field_id) == Some(&record_count) {
                    continue;
                }
                if let Some(spec) = self
                    .partition_specs
                    .iter()
                    .find(|s| s.spec_id() == file.partition_spec_id)
                    && let Some(pf_idx) = spec.fields().iter().position(|pf| {
                        pf.source_id == field_id && pf.transform == Transform::Identity
                    })
                    && let Some(part_val) = file.partition.get(pf_idx)
                {
                    match part_val {
                        None | Some(crate::spec::Literal::Null) => continue,
                        Some(crate::spec::Literal::Primitive(
                            crate::spec::PrimitiveLiteral::String(s),
                        )) => {
                            if s.is_empty() {
                                return EmptyValuePresence::Present;
                            }
                            continue;
                        }
                        Some(crate::spec::Literal::Primitive(
                            crate::spec::PrimitiveLiteral::Binary(b),
                        )) => {
                            if b.is_empty() {
                                return EmptyValuePresence::Present;
                            }
                            continue;
                        }
                        _ => {}
                    }
                }
                match file.lower_bounds.get(&field_id).map(|d| &d.literal) {
                    Some(crate::spec::PrimitiveLiteral::String(s)) => {
                        if s.is_empty() {
                            return EmptyValuePresence::Present;
                        }
                    }
                    Some(crate::spec::PrimitiveLiteral::Binary(b)) => {
                        if b.is_empty() {
                            return EmptyValuePresence::Present;
                        }
                    }
                    _ => {
                        saw_unknown = true;
                    }
                }
            }
            return if saw_unknown {
                EmptyValuePresence::Unknown
            } else {
                EmptyValuePresence::Absent
            };
        }

        match col_stats.min_value.get_value() {
            Some(min) if !min.is_null() => {
                if is_empty_string_or_binary_scalar(min) {
                    EmptyValuePresence::Present
                } else {
                    EmptyValuePresence::Absent
                }
            }
            _ => EmptyValuePresence::Unknown,
        }
    }

    /// Apply Puffin NDV and partition-statistics-derived distinct counts to table statistics.
    /// All injected distinct counts use `Precision::Inexact` to preserve optimizer soundness.
    pub(crate) fn apply_planner_distinct_counts(
        &self,
        stats: &mut Statistics,
        planner_stats: &IcebergPlannerStats,
        data_files: &[crate::spec::DataFile],
    ) {
        if !planner_stats.has_distinct_counts() {
            return;
        }
        let surviving_identity_ndv =
            self.surviving_identity_partition_distinct_counts(data_files.iter());
        let total_rows = stats.num_rows.get_value().copied();
        for (col_idx, field) in self.arrow_schema.fields().iter().enumerate() {
            let Some(col_stats) = stats.column_statistics.get_mut(col_idx) else {
                break;
            };
            let Some(field_id) = iceberg_field_id(field).ok().flatten() else {
                continue;
            };
            let part_ndv = planner_stats
                .partition_stats
                .as_ref()
                .and_then(|ps| ps.identity_column_stats.get(&field_id))
                .map(|c| c.distinct_count);
            let puffin_ndv = planner_stats
                .table_ndv
                .get(&field_id)
                .and_then(|&v| usize::try_from(v).ok());
            let known_non_null_rows = total_rows.and_then(|rows| {
                col_stats
                    .null_count
                    .get_value()
                    .copied()
                    .map(|nulls| rows.saturating_sub(nulls))
            });
            let Some(mut ndv) = (if let Some(ndv) = part_ndv {
                Some(ndv)
            } else if let Some(ndv) = puffin_ndv {
                if can_encode_empty_bytes(field.data_type()) {
                    // Apache DataSketches Theta skips empty string/binary encodings, so account
                    // for an omitted empty value via scan bounds or leave NDV unknown.
                    match self.empty_string_or_binary_presence(
                        field_id,
                        col_stats,
                        data_files,
                        known_non_null_rows,
                    ) {
                        EmptyValuePresence::Absent => Some(ndv),
                        EmptyValuePresence::Present => Some(ndv.saturating_add(1)),
                        EmptyValuePresence::Unknown => {
                            if ndv == 0 && known_non_null_rows.is_some_and(|n| n > 0) {
                                Some(1)
                            } else {
                                None
                            }
                        }
                    }
                } else {
                    Some(ndv)
                }
            } else {
                None
            }) else {
                continue;
            };
            if let Some(&surviving_ndv) = surviving_identity_ndv.get(&field_id) {
                ndv = ndv.min(surviving_ndv);
            }
            if let Some(rows) = total_rows {
                let non_null_rows = match col_stats.null_count.get_value().copied() {
                    Some(nulls) => rows.saturating_sub(nulls),
                    None => rows,
                };
                ndv = ndv.min(non_null_rows);
            }
            let exact_bounds = matches!(col_stats.min_value, Precision::Exact(_))
                && matches!(col_stats.max_value, Precision::Exact(_));
            let empty_singleton = col_stats
                .min_value
                .get_value()
                .is_some_and(is_empty_string_or_binary_scalar)
                && col_stats
                    .max_value
                    .get_value()
                    .is_some_and(is_empty_string_or_binary_scalar);
            if (empty_singleton || !is_variable_width_bound_type(field.data_type()) || exact_bounds)
                && let (Some(min), Some(max)) = (
                    col_stats.min_value.get_value(),
                    col_stats.max_value.get_value(),
                )
                && !min.is_null()
                && min == max
            {
                ndv = ndv.min(1);
            }
            col_stats.distinct_count = Precision::Inexact(ndv);
        }
    }

    /// Build projected output statistics for `IcebergScanByDataFilesExec` (metadata-as-data path)
    /// from matching partition statistics and/or Puffin table NDV.
    pub(crate) fn build_lazy_scan_statistics(
        &self,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
        planner_stats: &IcebergPlannerStats,
    ) -> Statistics {
        if planner_stats.is_empty() {
            let num_cols = projection.map_or(self.arrow_schema.fields().len(), Vec::len);
            return Statistics {
                num_rows: Precision::Absent,
                total_byte_size: Precision::Absent,
                column_statistics: vec![ColumnStatistics::new_unknown(); num_cols],
            };
        }
        let mut stats = Statistics::new_unknown(&self.arrow_schema);
        if let Some(ps) = &planner_stats.partition_stats {
            let raw_rows = usize::try_from(ps.estimated_live_records).unwrap_or(usize::MAX);
            let rows = if filters.is_empty() {
                limit.map_or(raw_rows, |lim| raw_rows.min(lim))
            } else {
                raw_rows
            };
            let raw_bytes = usize::try_from(ps.estimated_live_bytes).unwrap_or(usize::MAX);
            let bytes = if raw_rows > 0 && rows < raw_rows {
                ((raw_bytes as f64) * (rows as f64 / raw_rows as f64)).ceil() as usize
            } else {
                raw_bytes
            };
            stats.num_rows = Precision::Inexact(rows);
            stats.total_byte_size = Precision::Inexact(bytes);

            for (col_idx, field) in self.arrow_schema.fields().iter().enumerate() {
                if let Some(width) = field.data_type().primitive_width() {
                    stats.column_statistics[col_idx].byte_size =
                        Precision::Inexact(rows.saturating_mul(width));
                }
                if let Some(field_id) = iceberg_field_id(field).ok().flatten()
                    && let Some(part_col) = ps.identity_column_stats.get(&field_id)
                {
                    let null_count = usize::try_from(part_col.null_count)
                        .unwrap_or(usize::MAX)
                        .min(rows);
                    stats.column_statistics[col_idx].null_count = Precision::Inexact(null_count);
                    if let Some(min) = &part_col.min_value {
                        stats.column_statistics[col_idx].min_value =
                            Precision::Inexact(min.clone());
                    }
                    if let Some(max) = &part_col.max_value {
                        stats.column_statistics[col_idx].max_value =
                            Precision::Inexact(max.clone());
                    }
                }
            }
        }

        self.apply_planner_distinct_counts(&mut stats, planner_stats, &[]);

        let Some(proj) = projection else {
            return stats;
        };
        let projected_columns: Vec<ColumnStatistics> = proj
            .iter()
            .map(|&idx| {
                stats
                    .column_statistics
                    .get(idx)
                    .cloned()
                    .unwrap_or_else(ColumnStatistics::new_unknown)
            })
            .collect();
        let projected_bytes = if stats.num_rows.get_value().is_none() {
            stats.total_byte_size
        } else if let Some(narrow) = Self::projected_byte_size(&stats, Some(proj)) {
            Precision::Inexact(narrow)
        } else if proj.is_empty() {
            Precision::Inexact(0)
        } else {
            stats.total_byte_size
        };
        Statistics {
            num_rows: stats.num_rows,
            total_byte_size: projected_bytes,
            column_statistics: projected_columns,
        }
    }
}

/// Applies valid, per-branch `distinct_count` bounds derived from table-level `target`
/// statistics so every branch stays within `[0, non_null_rows]` (and `>= 1` for nonempty
/// non-null branches, `1` for constant branches).
pub(crate) fn apply_branch_distinct_counts(branches: &mut [Statistics], target: &Statistics) {
    let num_cols = target.column_statistics.len();
    for col_idx in 0..num_cols {
        let Some(&target_ndv) = target.column_statistics[col_idx].distinct_count.get_value() else {
            continue;
        };
        for branch in branches.iter_mut() {
            if col_idx >= branch.column_statistics.len() {
                continue;
            }
            let non_null = branch_non_null_rows(branch, col_idx);
            let col = &mut branch.column_statistics[col_idx];
            let is_constant = match (col.min_value.get_value(), col.max_value.get_value()) {
                (Some(min), Some(max)) => !min.is_null() && min == max,
                _ => false,
            };
            let branch_ndv = if target_ndv == 0 || non_null == Some(0) {
                0
            } else if is_constant {
                1
            } else if let Some(rows) = non_null {
                target_ndv.min(rows)
            } else {
                target_ndv
            };
            col.distinct_count = Precision::Inexact(branch_ndv);
        }
    }
}

/// Wraps a multi-branch union plan in [`crate::physical_plan::IcebergStatisticsExec`]
/// when `target` carries table-level distinct counts to preserve across the union.
pub(crate) fn wrap_union_with_distinct_counts(
    plan: Arc<dyn datafusion::physical_plan::ExecutionPlan>,
    target: &Statistics,
) -> Arc<dyn datafusion::physical_plan::ExecutionPlan> {
    let distinct_counts: Vec<Precision<usize>> = target
        .column_statistics
        .iter()
        .map(|col| col.distinct_count.to_inexact())
        .collect();
    if distinct_counts.iter().all(|p| p.get_value().is_none()) {
        return plan;
    }
    Arc::new(crate::physical_plan::IcebergStatisticsExec::new(
        plan,
        distinct_counts,
    ))
}

fn branch_non_null_rows(stats: &Statistics, col_idx: usize) -> Option<usize> {
    let rows = stats.num_rows.get_value().copied()?;
    Some(
        match stats.column_statistics[col_idx]
            .null_count
            .get_value()
            .copied()
        {
            Some(nulls) => rows.saturating_sub(nulls),
            None => rows,
        },
    )
}

fn read_optional_non_negative_i64(col: Option<&Arc<dyn Array>>, row: usize) -> Option<u64> {
    let Some(col) = col else {
        return Some(0);
    };
    match ScalarValue::try_from_array(col, row).ok()? {
        ScalarValue::Int64(None) => Some(0),
        ScalarValue::Int64(Some(v)) if v >= 0 => Some(v as u64),
        _ => None,
    }
}

fn read_optional_non_negative_i64_opt(
    col: Option<&Arc<dyn Array>>,
    row: usize,
) -> Option<Option<u64>> {
    let Some(col) = col else {
        return Some(None);
    };
    match ScalarValue::try_from_array(col, row).ok()? {
        ScalarValue::Int64(None) => Some(None),
        ScalarValue::Int64(Some(v)) if v >= 0 => Some(Some(v as u64)),
        _ => None,
    }
}

fn read_optional_non_negative_i32(col: Option<&Arc<dyn Array>>, row: usize) -> Option<u64> {
    let Some(col) = col else {
        return Some(0);
    };
    match ScalarValue::try_from_array(col, row).ok()? {
        ScalarValue::Int32(None) => Some(0),
        ScalarValue::Int32(Some(v)) if v >= 0 => Some(v as u64),
        _ => None,
    }
}

fn cmp_primitive_literal_total(
    a: &crate::spec::PrimitiveLiteral,
    b: &crate::spec::PrimitiveLiteral,
) -> Ordering {
    a.cmp(b).then_with(|| match (a, b) {
        (crate::spec::PrimitiveLiteral::Float(x), crate::spec::PrimitiveLiteral::Float(y)) => {
            x.0.to_bits().cmp(&y.0.to_bits())
        }
        (crate::spec::PrimitiveLiteral::Double(x), crate::spec::PrimitiveLiteral::Double(y)) => {
            x.0.to_bits().cmp(&y.0.to_bits())
        }
        _ => Ordering::Equal,
    })
}

fn cmp_opt_literal_total(
    a: &Option<crate::spec::Literal>,
    b: &Option<crate::spec::Literal>,
) -> Ordering {
    match (a, b) {
        (None, None) => Ordering::Equal,
        (None, Some(_)) => Ordering::Less,
        (Some(_), None) => Ordering::Greater,
        (Some(x), Some(y)) => cmp_literal_total(x, y),
    }
}

fn cmp_literal_total(a: &crate::spec::Literal, b: &crate::spec::Literal) -> Ordering {
    use crate::spec::Literal;
    match (a, b) {
        (Literal::Null, Literal::Null) => Ordering::Equal,
        (Literal::Null, _) => Ordering::Less,
        (_, Literal::Null) => Ordering::Greater,
        (Literal::Primitive(x), Literal::Primitive(y)) => cmp_primitive_literal_total(x, y),
        (Literal::Primitive(_), _) => Ordering::Less,
        (_, Literal::Primitive(_)) => Ordering::Greater,
        (Literal::Struct(x), Literal::Struct(y)) => x.len().cmp(&y.len()).then_with(|| {
            x.iter()
                .zip(y.iter())
                .find_map(|((k1, v1), (k2, v2))| {
                    let ord = k1.cmp(k2).then_with(|| cmp_opt_literal_total(v1, v2));
                    (ord != Ordering::Equal).then_some(ord)
                })
                .unwrap_or(Ordering::Equal)
        }),
        (Literal::Struct(_), _) => Ordering::Less,
        (_, Literal::Struct(_)) => Ordering::Greater,
        (Literal::List(x), Literal::List(y)) => x.len().cmp(&y.len()).then_with(|| {
            x.iter()
                .zip(y.iter())
                .find_map(|(v1, v2)| {
                    let ord = cmp_opt_literal_total(v1, v2);
                    (ord != Ordering::Equal).then_some(ord)
                })
                .unwrap_or(Ordering::Equal)
        }),
        (Literal::List(_), _) => Ordering::Less,
        (_, Literal::List(_)) => Ordering::Greater,
        (Literal::Map(x), Literal::Map(y)) => x.len().cmp(&y.len()).then_with(|| {
            x.iter()
                .zip(y.iter())
                .find_map(|((k1, v1), (k2, v2))| {
                    let ord = cmp_literal_total(k1, k2).then_with(|| cmp_opt_literal_total(v1, v2));
                    (ord != Ordering::Equal).then_some(ord)
                })
                .unwrap_or(Ordering::Equal)
        }),
    }
}

fn cmp_sorted_bounds(
    a: &[(i32, &crate::spec::PrimitiveLiteral)],
    b: &[(i32, &crate::spec::PrimitiveLiteral)],
) -> Ordering {
    a.len().cmp(&b.len()).then_with(|| {
        a.iter()
            .zip(b.iter())
            .find_map(|((id1, l1), (id2, l2))| {
                let ord = id1
                    .cmp(id2)
                    .then_with(|| cmp_primitive_literal_total(l1, l2));
                (ord != Ordering::Equal).then_some(ord)
            })
            .unwrap_or(Ordering::Equal)
    })
}

struct DeterministicDataFileKey<'a> {
    file: &'a crate::spec::DataFile,
    lower_bounds: Vec<(i32, &'a crate::spec::PrimitiveLiteral)>,
    upper_bounds: Vec<(i32, &'a crate::spec::PrimitiveLiteral)>,
}

impl<'a> DeterministicDataFileKey<'a> {
    fn new(file: &'a crate::spec::DataFile) -> Self {
        let mut lower_bounds: Vec<(i32, &'a crate::spec::PrimitiveLiteral)> = file
            .lower_bounds
            .iter()
            .map(|(&id, d)| (id, &d.literal))
            .collect();
        lower_bounds.sort_unstable_by_key(|(id, _)| *id);
        let mut upper_bounds: Vec<(i32, &'a crate::spec::PrimitiveLiteral)> = file
            .upper_bounds
            .iter()
            .map(|(&id, d)| (id, &d.literal))
            .collect();
        upper_bounds.sort_unstable_by_key(|(id, _)| *id);
        Self {
            file,
            lower_bounds,
            upper_bounds,
        }
    }

    fn cmp_key(&self, other: &Self) -> Ordering {
        self.file
            .partition_spec_id
            .cmp(&other.file.partition_spec_id)
            .then_with(|| {
                self.file
                    .partition
                    .len()
                    .cmp(&other.file.partition.len())
                    .then_with(|| {
                        self.file
                            .partition
                            .iter()
                            .zip(other.file.partition.iter())
                            .find_map(|(x, y)| {
                                let ord = cmp_opt_literal_total(x, y);
                                (ord != Ordering::Equal).then_some(ord)
                            })
                            .unwrap_or(Ordering::Equal)
                    })
            })
            .then_with(|| self.file.record_count.cmp(&other.file.record_count))
            .then_with(|| cmp_sorted_bounds(&self.lower_bounds, &other.lower_bounds))
            .then_with(|| cmp_sorted_bounds(&self.upper_bounds, &other.upper_bounds))
            .then_with(|| self.file.file_path.cmp(&other.file.file_path))
    }
}

/// Sorts `items` using a total, UUID-independent ordering over their Iceberg data files
/// with precomputed sorted column bounds, retaining `file_path` as the final tie-breaker.
pub(super) fn sort_by_data_file_deterministic<T>(
    items: &mut Vec<T>,
    file_of: impl Fn(&T) -> &crate::spec::DataFile,
) {
    if items.len() <= 1 {
        return;
    }
    let order = {
        let keys: Vec<DeterministicDataFileKey<'_>> = items
            .iter()
            .map(|item| DeterministicDataFileKey::new(file_of(item)))
            .collect();
        let mut order: Vec<usize> = (0..keys.len()).collect();
        order.sort_by(|&a, &b| keys[a].cmp_key(&keys[b]));
        order
    };
    let mut slots: Vec<Option<T>> = items.drain(..).map(Some).collect();
    for idx in order {
        if let Some(item) = slots[idx].take() {
            items.push(item);
        }
    }
}

#[cfg(test)]
fn cmp_data_files_deterministic(a: &crate::spec::DataFile, b: &crate::spec::DataFile) -> Ordering {
    DeterministicDataFileKey::new(a).cmp_key(&DeterministicDataFileKey::new(b))
}

#[cfg(test)]
#[expect(clippy::expect_used)]
mod tests {
    use std::collections::{BTreeMap, HashMap, HashSet};
    use std::sync::Arc;

    use bytes::Bytes;
    use datafusion::arrow::array::{
        ArrayRef, Int32Array, Int64Array, RecordBatch, StringArray, StructArray,
    };
    use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
    use datafusion::common::ScalarValue;
    use datafusion::common::stats::{ColumnStatistics, NdvFallback, Precision, Statistics};
    use datafusion::execution::SessionStateBuilder;
    use datafusion::physical_plan::ExecutionPlan;
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};
    use datafusion::prelude::{SessionConfig, SessionContext, col, lit};
    use object_store::ObjectStoreExt;
    use object_store::memory::InMemory;
    use object_store::path::Path as ObjectPath;
    use parquet::arrow::ArrowWriter;
    use sail_common_datafusion::session::config::{SessionConfigProvider, SessionConfigService};
    use url::Url;

    use super::*;
    use crate::io::puffin::{PUFFIN_MAGIC, append_puffin_footer};
    use crate::physical_plan::delete_apply_exec::IcebergDeleteApplyExec;
    use crate::procedure::stats::alpha::AlphaSketch;
    use crate::spec::delete_index::{EqualityDeleteFile, PositionDeleteFile};
    use crate::spec::snapshots::{Operation, SnapshotBuilder, Summary};
    use crate::spec::types::{NestedField, PrimitiveType, StructType, Type};
    use crate::spec::{BlobMetadata, DataFileFormat, PartitionSpec, Schema};

    struct MapConfigProvider(BTreeMap<String, String>);

    impl SessionConfigProvider for MapConfigProvider {
        fn get_options(&self, keys: &[&str]) -> datafusion::common::Result<Vec<Option<String>>> {
            Ok(keys.iter().map(|k| self.0.get(*k).cloned()).collect())
        }

        fn get_options_with_prefix(
            &self,
            prefix: &str,
        ) -> datafusion::common::Result<BTreeMap<String, String>> {
            Ok(self
                .0
                .iter()
                .filter(|(k, _)| k.starts_with(prefix))
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect())
        }
    }

    fn test_schema() -> Schema {
        Schema::builder()
            .with_schema_id(0)
            .with_fields([
                Arc::new(NestedField::optional(
                    1,
                    "id",
                    Type::Primitive(PrimitiveType::Int),
                )),
                Arc::new(NestedField::optional(
                    2,
                    "p",
                    Type::Primitive(PrimitiveType::String),
                )),
                Arc::new(NestedField::optional(
                    3,
                    "v",
                    Type::Primitive(PrimitiveType::Long),
                )),
            ])
            .build()
            .expect("schema")
    }

    fn test_snapshot(id: i64) -> crate::spec::Snapshot {
        SnapshotBuilder::new()
            .with_snapshot_id(id)
            .with_sequence_number(id)
            .with_manifest_list("metadata/list.avro")
            .with_summary(Summary::new(Operation::Append))
            .build()
            .expect("snapshot")
    }

    #[test]
    fn parse_ndv_property_enforces_puffin_spec() {
        assert_eq!(parse_ndv_property("0"), Some(0));
        assert_eq!(parse_ndv_property("42"), Some(42));
        assert_eq!(parse_ndv_property("18446744073709551615"), Some(u64::MAX));
        for bad in [
            "",
            "-1",
            " 42",
            "42 ",
            "+42",
            "42.0",
            "abc",
            "99999999999999999999999",
        ] {
            assert_eq!(parse_ndv_property(bad), None, "expected None for '{bad}'");
        }
    }

    #[test]
    fn decode_compact_theta_sketch_handles_empty_single_exact_and_estimating() {
        // Empty
        let (bytes, est) = AlphaSketch::default().compact();
        assert_eq!(est, 0);
        assert_eq!(decode_compact_theta_sketch_ndv(&bytes), Some(0));

        // Single item
        let mut s1 = AlphaSketch::default();
        s1.update(b"only-one").expect("update");
        let (bytes, est) = s1.compact();
        assert_eq!(est, 1);
        assert_eq!(decode_compact_theta_sketch_ndv(&bytes), Some(1));

        // Multiple exact items
        let mut s5 = AlphaSketch::default();
        for i in 0..5u32 {
            s5.update(&i.to_le_bytes()).expect("update");
        }
        let (bytes, est) = s5.compact();
        assert_eq!(est, 5);
        assert_eq!(decode_compact_theta_sketch_ndv(&bytes), Some(5));

        // Estimating sketch (preamble_longs = 3, retained = 100, theta = MAX_THETA / 2 -> ~200)
        let mut est_bytes = vec![3u8, 3, 3, 0, 0, 0x1a, 0xcc, 0x93];
        est_bytes.extend_from_slice(&100u32.to_le_bytes());
        est_bytes.extend_from_slice(&1.0f32.to_le_bytes());
        est_bytes.extend_from_slice(&((i64::MAX as u64) / 2).to_le_bytes());
        // Truncated payload without retained hash entries must be rejected.
        assert_eq!(decode_compact_theta_sketch_ndv(&est_bytes), None);
        est_bytes.resize(24 + 100 * 8, 0);
        assert_eq!(decode_compact_theta_sketch_ndv(&est_bytes), Some(200));

        // Non-zero lgResizeFactor in upper 2 bits of byte 0 is masked per DataSketches v3 spec.
        let mut est_rf_bytes = est_bytes.clone();
        est_rf_bytes[0] = 3 | (3 << 6);
        assert_eq!(decode_compact_theta_sketch_ndv(&est_rf_bytes), Some(200));

        // Reserved big-endian flag (bit 0) must be rejected before little-endian decoding.
        let mut big_endian_est = est_bytes.clone();
        big_endian_est[5] |= 0x01;
        assert_eq!(decode_compact_theta_sketch_ndv(&big_endian_est), None);
        let mut big_endian_empty = AlphaSketch::default().compact().0;
        big_endian_empty[5] |= 0x01;
        assert_eq!(decode_compact_theta_sketch_ndv(&big_endian_empty), None);

        // Exact sketch (preamble_longs = 2) with truncated hash entries must also be rejected.
        let mut trunc_exact = vec![2u8, 3, 3, 0, 0, 0x1a, 0xcc, 0x93];
        trunc_exact.extend_from_slice(&50u32.to_le_bytes());
        trunc_exact.extend_from_slice(&1.0f32.to_le_bytes());
        assert_eq!(decode_compact_theta_sketch_ndv(&trunc_exact), None);

        // Invalid / corrupt sketches
        assert_eq!(decode_compact_theta_sketch_ndv(&[]), None);
        assert_eq!(
            decode_compact_theta_sketch_ndv(&[2, 2, 3, 0, 0, 0x1a, 0, 0]),
            None
        );
        assert_eq!(
            decode_compact_theta_sketch_ndv(&[3, 3, 3, 0, 0, 0x1a, 0, 0]),
            None
        );
    }

    #[test]
    fn read_puffin_ndv_reads_properties_and_zstd_theta_sketches() {
        let mut sketch = AlphaSketch::default();
        for i in 0..7u32 {
            sketch.update(&i.to_le_bytes()).expect("update");
        }
        let (compact, _) = sketch.compact();
        let compressed = zstd::bulk::compress(&compact, 0).expect("compress");

        let mut bytes = PUFFIN_MAGIC.to_vec();
        let offset = bytes.len();
        bytes.extend_from_slice(&compressed);
        let blobs = vec![
            serde_json::json!({
                "type": THETA_SKETCH_BLOB_TYPE,
                "snapshot-id": 1,
                "sequence-number": 1,
                "fields": [1],
                "offset": 4,
                "length": 0,
                "properties": { "ndv": "42" }
            }),
            serde_json::json!({
                "type": THETA_SKETCH_BLOB_TYPE,
                "snapshot-id": 1,
                "sequence-number": 1,
                "fields": [2],
                "offset": offset,
                "length": compressed.len(),
                "compression-codec": "zstd",
                "properties": {}
            }),
            serde_json::json!({
                "type": "unsupported-blob-v1",
                "snapshot-id": 1,
                "sequence-number": 1,
                "fields": [3],
                "offset": 4,
                "length": 0,
                "properties": { "ndv": "99" }
            }),
            serde_json::json!({
                "type": THETA_SKETCH_BLOB_TYPE,
                "snapshot-id": 1,
                "sequence-number": 1,
                "fields": [1, 2],
                "offset": 4,
                "length": 0,
                "properties": { "ndv": "99" }
            }),
            serde_json::json!({
                "type": THETA_SKETCH_BLOB_TYPE,
                "snapshot-id": 1,
                "sequence-number": 1,
                "fields": [],
                "offset": 4,
                "length": 0,
                "properties": { "ndv": "99" }
            }),
            // Stale blob from an older snapshot must be rejected.
            serde_json::json!({
                "type": THETA_SKETCH_BLOB_TYPE,
                "snapshot-id": 0,
                "sequence-number": 0,
                "fields": [3],
                "offset": offset,
                "length": compressed.len(),
                "compression-codec": "zstd",
                "properties": { "ndv": "888" }
            }),
            // Blob missing snapshot-id must be rejected.
            serde_json::json!({
                "type": THETA_SKETCH_BLOB_TYPE,
                "sequence-number": 1,
                "fields": [4],
                "offset": offset,
                "length": compressed.len(),
                "compression-codec": "zstd",
                "properties": {}
            }),
        ];
        append_puffin_footer(&mut bytes, blobs).expect("footer");

        let allowed = HashSet::from([1, 2, 3, 4]);
        let parsed = read_puffin_ndv(&bytes, 1, &allowed).expect("valid puffin");
        assert_eq!(parsed, HashMap::from([(1, 42), (2, 7)]));
        assert_eq!(read_puffin_ndv(&bytes, 999, &allowed), Some(HashMap::new()));

        // Corrupt magic / truncated
        assert_eq!(read_puffin_ndv(b"bad", 1, &allowed), None);
        let mut bad_flags = bytes.clone();
        let len = bad_flags.len();
        bad_flags[len - 8] = 1; // compressed footer flag
        assert_eq!(read_puffin_ndv(&bad_flags, 1, &allowed), None);
        bad_flags[len - 8] = 0;
        bad_flags[len - 7] = 1; // unknown reserved footer flag
        assert_eq!(read_puffin_ndv(&bad_flags, 1, &allowed), None);

        // Duplicate blob range referencing the same sketch payload must be rejected.
        let mut dup_bytes = PUFFIN_MAGIC.to_vec();
        let dup_offset = dup_bytes.len();
        dup_bytes.extend_from_slice(&compressed);
        append_puffin_footer(
            &mut dup_bytes,
            vec![
                serde_json::json!({
                    "type": THETA_SKETCH_BLOB_TYPE,
                    "snapshot-id": 1,
                    "sequence-number": 1,
                    "fields": [1],
                    "offset": dup_offset,
                    "length": compressed.len(),
                    "compression-codec": "zstd",
                    "properties": {}
                }),
                serde_json::json!({
                    "type": THETA_SKETCH_BLOB_TYPE,
                    "snapshot-id": 1,
                    "sequence-number": 1,
                    "fields": [2],
                    "offset": dup_offset,
                    "length": compressed.len(),
                    "compression-codec": "zstd",
                    "properties": {}
                }),
            ],
        )
        .expect("dup footer");
        assert_eq!(read_puffin_ndv(&dup_bytes, 1, &allowed), None);

        // Overlapping blob ranges must also be rejected.
        let mut overlap_bytes = PUFFIN_MAGIC.to_vec();
        let overlap_offset = overlap_bytes.len();
        overlap_bytes.extend_from_slice(&compressed);
        overlap_bytes.extend_from_slice(&compressed);
        append_puffin_footer(
            &mut overlap_bytes,
            vec![
                serde_json::json!({
                    "type": THETA_SKETCH_BLOB_TYPE,
                    "snapshot-id": 1,
                    "sequence-number": 1,
                    "fields": [1],
                    "offset": overlap_offset,
                    "length": compressed.len(),
                    "compression-codec": "zstd",
                    "properties": {}
                }),
                serde_json::json!({
                    "type": THETA_SKETCH_BLOB_TYPE,
                    "snapshot-id": 1,
                    "sequence-number": 1,
                    "fields": [2],
                    "offset": overlap_offset + compressed.len() - 1,
                    "length": compressed.len(),
                    "compression-codec": "zstd",
                    "properties": {}
                }),
            ],
        )
        .expect("overlap footer");
        assert_eq!(read_puffin_ndv(&overlap_bytes, 1, &allowed), None);

        // Cumulative decoding budget across distinct non-overlapping blobs must be enforced.
        let mut multi_bytes = PUFFIN_MAGIC.to_vec();
        let off1 = multi_bytes.len();
        multi_bytes.extend_from_slice(&compressed);
        let off2 = multi_bytes.len();
        multi_bytes.extend_from_slice(&compressed);
        append_puffin_footer(
            &mut multi_bytes,
            vec![
                serde_json::json!({
                    "type": THETA_SKETCH_BLOB_TYPE,
                    "snapshot-id": 1,
                    "sequence-number": 1,
                    "fields": [1],
                    "offset": off1,
                    "length": compressed.len(),
                    "compression-codec": "zstd",
                    "properties": {}
                }),
                serde_json::json!({
                    "type": THETA_SKETCH_BLOB_TYPE,
                    "snapshot-id": 1,
                    "sequence-number": 1,
                    "fields": [2],
                    "offset": off2,
                    "length": compressed.len(),
                    "compression-codec": "zstd",
                    "properties": {}
                }),
            ],
        )
        .expect("multi footer");
        assert_eq!(
            read_puffin_ndv_with_budget(&multi_bytes, 1, &allowed, compact.len() * 2),
            Some(HashMap::from([(1, 7), (2, 7)]))
        );
        assert_eq!(
            read_puffin_ndv_with_budget(&multi_bytes, 1, &allowed, compact.len() * 2 - 1),
            None
        );
    }

    #[tokio::test]
    async fn load_table_ndv_respects_snapshot_field_id_and_session_toggle()
    -> datafusion::common::Result<()> {
        let schema = Schema::builder()
            .with_schema_id(1)
            .with_fields([
                Arc::new(NestedField::optional(
                    1,
                    "id",
                    Type::Primitive(PrimitiveType::Int),
                )),
                // Renamed field ID 2 from `data` -> `data_renamed`, plus new `data` with ID 4.
                Arc::new(NestedField::optional(
                    2,
                    "data_renamed",
                    Type::Primitive(PrimitiveType::String),
                )),
                Arc::new(NestedField::optional(
                    4,
                    "data",
                    Type::Primitive(PrimitiveType::String),
                )),
            ])
            .build()
            .expect("schema");
        let mut scan = IcebergScan::new(
            "memory:///ndv_table/",
            schema,
            test_snapshot(10),
            vec![PartitionSpec::unpartitioned_spec()],
            0,
        )?;
        scan.statistics_files = vec![
            // Stale snapshot 9 must be ignored.
            StatisticsFile {
                snapshot_id: 9,
                statistics_path: "metadata/stale.puffin".into(),
                file_size_in_bytes: 100,
                file_footer_size_in_bytes: 40,
                key_metadata: None,
                blob_metadata: vec![BlobMetadata {
                    r#type: THETA_SKETCH_BLOB_TYPE.into(),
                    snapshot_id: 9,
                    sequence_number: 1,
                    fields: vec![1],
                    properties: HashMap::from([("ndv".into(), "999".into())]),
                }],
            },
            // Matching snapshot 10 with renamed field ID 2, dropped field ID 3,
            // and stale per-blob snapshot 9 entries (both property and fallback).
            StatisticsFile {
                snapshot_id: 10,
                statistics_path: "metadata/snapshot10.puffin".into(),
                file_size_in_bytes: 100,
                file_footer_size_in_bytes: 40,
                key_metadata: None,
                blob_metadata: vec![
                    BlobMetadata {
                        r#type: THETA_SKETCH_BLOB_TYPE.into(),
                        snapshot_id: 10,
                        sequence_number: 2,
                        fields: vec![1],
                        properties: HashMap::from([("ndv".into(), "50".into())]),
                    },
                    BlobMetadata {
                        r#type: THETA_SKETCH_BLOB_TYPE.into(),
                        snapshot_id: 10,
                        sequence_number: 2,
                        fields: vec![2],
                        properties: HashMap::from([("ndv".into(), "4".into())]),
                    },
                    BlobMetadata {
                        r#type: THETA_SKETCH_BLOB_TYPE.into(),
                        snapshot_id: 10,
                        sequence_number: 2,
                        fields: vec![3], // dropped field ID
                        properties: HashMap::from([("ndv".into(), "7".into())]),
                    },
                    BlobMetadata {
                        r#type: THETA_SKETCH_BLOB_TYPE.into(),
                        snapshot_id: 9, // carried-forward stale blob in snapshot 10 file
                        sequence_number: 1,
                        fields: vec![4],
                        properties: HashMap::from([("ndv".into(), "999".into())]),
                    },
                ],
            },
        ];

        let mut puffin_bytes = PUFFIN_MAGIC.to_vec();
        append_puffin_footer(
            &mut puffin_bytes,
            vec![serde_json::json!({
                "type": THETA_SKETCH_BLOB_TYPE,
                "snapshot-id": 9,
                "sequence-number": 1,
                "fields": [4],
                "offset": 4,
                "length": 0,
                "properties": { "ndv": "999" }
            })],
        )
        .expect("footer");

        let table_url = Url::parse(scan.table_uri()).expect("url");
        let store = Arc::new(InMemory::new());
        store
            .put(
                &ObjectPath::from("ndv_table/metadata/snapshot10.puffin"),
                puffin_bytes.into(),
            )
            .await?;
        let ctx = SessionContext::new();
        ctx.register_object_store(&table_url, store.clone());
        let store_ctx = StoreContext::new(store, &table_url)?;

        let ndv = scan.load_table_ndv(&ctx.state(), &store_ctx).await;
        assert_eq!(ndv, HashMap::from([(1, 50), (2, 4)]));

        // Even when metadata omits properties and triggers binary fallback, a blob from an
        // older snapshot in the Puffin footer must still be ignored.
        scan.statistics_files[1].blob_metadata.clear();
        let fallback_ndv = scan.load_table_ndv(&ctx.state(), &store_ctx).await;
        assert!(fallback_ndv.is_empty());

        // Disabled via spark.sql.iceberg.report-column-stats=false
        let service = SessionConfigService::new(Arc::new(MapConfigProvider(BTreeMap::from([(
            SPARK_REPORT_COLUMN_STATS.to_string(),
            "false".to_string(),
        )]))));
        let disabled_state = SessionStateBuilder::new()
            .with_config(SessionConfig::new().with_extension(Arc::new(service)))
            .build();
        assert!(
            scan.load_table_ndv(&disabled_state, &store_ctx)
                .await
                .is_empty()
        );

        Ok(())
    }

    fn build_partition_stats_parquet(
        part_values: Vec<Option<&str>>,
        spec_ids: Vec<i32>,
        data_records: Vec<i64>,
        data_files: Vec<i32>,
        data_bytes: Vec<i64>,
        pos_del_records: Vec<Option<i64>>,
        total_records: Vec<Option<i64>>,
    ) -> Bytes {
        let part_struct = StructType::new(vec![Arc::new(NestedField::optional(
            1000,
            "p",
            Type::Primitive(PrimitiveType::String),
        ))]);
        let fields = stats_schema(part_struct, false);
        let DataType::Struct(arrow_fields) = iceberg_struct_to_arrow(&fields).expect("arrow")
        else {
            unreachable!()
        };
        let schema = Arc::new(ArrowSchema::new(arrow_fields));
        let DataType::Struct(part_arrow_fields) = schema.field(0).data_type() else {
            unreachable!()
        };
        let n = spec_ids.len();
        let part_arr: ArrayRef = Arc::new(
            StructArray::try_new(
                part_arrow_fields.clone(),
                vec![Arc::new(StringArray::from(part_values)) as ArrayRef],
                None,
            )
            .expect("struct"),
        );
        let cols: Vec<ArrayRef> = vec![
            part_arr,
            Arc::new(Int32Array::from(spec_ids)),
            Arc::new(Int64Array::from(data_records)),
            Arc::new(Int32Array::from(data_files)),
            Arc::new(Int64Array::from(data_bytes)),
            Arc::new(Int64Array::from(pos_del_records)),
            Arc::new(Int32Array::from(vec![None; n])),
            Arc::new(Int64Array::from(vec![None; n])),
            Arc::new(Int32Array::from(vec![None; n])),
            Arc::new(Int64Array::from(total_records)),
            Arc::new(Int64Array::from(vec![None; n])),
            Arc::new(Int64Array::from(vec![None; n])),
        ];
        let batch = RecordBatch::try_new(schema.clone(), cols).expect("batch");
        let mut writer = ArrowWriter::try_new(Vec::new(), schema, None).expect("writer");
        writer.write(&batch).expect("write");
        Bytes::from(writer.into_inner().expect("inner"))
    }

    #[tokio::test]
    async fn partition_stats_filters_partitions_handles_deletes_and_rejects_corrupt()
    -> datafusion::common::Result<()> {
        let spec = PartitionSpec::builder()
            .with_spec_id(0)
            .add_field_with_id(2, 1000, "p", Transform::Identity)
            .build();
        let mut scan = IcebergScan::new(
            "memory:///part_stats_table/",
            test_schema(),
            test_snapshot(5),
            vec![spec],
            0,
        )?;
        let stat_file = PartitionStatisticsFile {
            snapshot_id: 5,
            statistics_path: "metadata/part-stats.parquet".into(),
            file_size_in_bytes: 100,
        };
        scan.partition_statistics_files = vec![stat_file.clone()];

        let bytes = build_partition_stats_parquet(
            vec![Some("a"), Some("b"), Some("empty"), Some("deleted"), None],
            vec![0, 0, 0, 0, 0],
            vec![100, 200, 0, 40, 50],
            vec![2, 3, 0, 1, 1],
            vec![1000, 2000, 0, 400, 500],
            vec![Some(20), Some(0), Some(0), Some(40), Some(0)],
            vec![None, Some(180), None, None, Some(50)],
        );

        let table_url = Url::parse(scan.table_uri()).expect("url");
        let store = Arc::new(InMemory::new());
        store
            .put(
                &ObjectPath::from("part_stats_table/metadata/part-stats.parquet"),
                bytes.clone().into(),
            )
            .await?;
        let ctx = SessionContext::new();
        ctx.register_object_store(&table_url, store.clone());
        let store_ctx = StoreContext::new(store, &table_url)?;

        // Unfiltered: skips `empty` (data_file_count == 0); `a` live = 100-20 = 80, `b` live = 180 (total_record_count),
        // `deleted` live = 40-40 = 0 (excluded from identity column values but retains 0.0 live ratio), `null` live = 50 -> 310.
        let summary = scan
            .load_partition_stats(&ctx.state(), &store_ctx, &[], true)
            .await
            .expect("summary");
        assert_eq!(summary.matching_partitions, 4);
        assert_eq!(summary.estimated_live_records, 310);
        assert!(summary.has_deletes);
        // Global equality deletes may be applied to the null partition even though its
        // own delete counters are zero. All 50 rows survived, so skip aggregate scaling.
        assert_eq!(summary.live_ratio_for_key(None), Some(310.0 / 390.0));
        assert_eq!(summary.live_ratio_for_key(Some(&(0, vec![None]))), None);
        assert_eq!(
            summary.live_ratio_for_key(Some(&(
                0,
                vec![Some(crate::spec::Literal::Primitive(
                    crate::spec::PrimitiveLiteral::String("deleted".into())
                ))]
            ))),
            Some(0.0)
        );
        let p_col = summary.identity_column_stats.get(&2).expect("p stats");
        assert_eq!(p_col.distinct_count, 2); // "a" and "b" (non-null, live_records > 0)
        assert_eq!(p_col.null_count, 50);
        assert_eq!(p_col.min_value, Some(ScalarValue::Utf8(Some("a".into()))));
        assert_eq!(p_col.max_value, Some(ScalarValue::Utf8(Some("b".into()))));

        // Filtered: `p = 'a'` -> only 1 partition matches (80 live rows, 1 distinct value, 0 nulls).
        let filtered = scan
            .load_partition_stats(&ctx.state(), &store_ctx, &[col("p").eq(lit("a"))], true)
            .await
            .expect("filtered summary");
        assert_eq!(filtered.matching_partitions, 1);
        assert_eq!(filtered.estimated_live_records, 80);
        let p_col = filtered.identity_column_stats.get(&2).expect("p stats");
        assert_eq!(p_col.distinct_count, 1);
        assert_eq!(p_col.null_count, 0);

        let no_match = scan
            .parse_partition_stats_bytes(&stat_file, bytes, &[col("p").eq(lit("missing"))])
            .expect("nonempty statistics with no matches");
        assert_eq!(no_match.matching_partitions, 0);
        assert_eq!(no_match.estimated_live_records, 0);

        // Corrupt bytes -> safe fallback (None)
        assert!(
            scan.parse_partition_stats_bytes(&stat_file, Bytes::from_static(b"corrupt"), &[])
                .is_none()
        );

        // Unknown spec_id -> safe fallback (None)
        let bad_spec = build_partition_stats_parquet(
            vec![Some("a")],
            vec![99],
            vec![10],
            vec![1],
            vec![100],
            vec![None],
            vec![None],
        );
        assert!(
            scan.parse_partition_stats_bytes(&stat_file, bad_spec, &[])
                .is_none()
        );

        // Negative counts, records without data files and more live than physical rows.
        for (rows, files, live) in [(-5, 1, None), (5, 0, None), (5, 1, Some(6))] {
            let invalid = build_partition_stats_parquet(
                vec![Some("a")],
                vec![0],
                vec![rows],
                vec![files],
                vec![100],
                vec![None],
                vec![live],
            );
            assert!(
                scan.parse_partition_stats_bytes(&stat_file, invalid, &[])
                    .is_none()
            );
        }

        Ok(())
    }

    #[test]
    fn branch_distinct_counts_stay_valid_and_union_wrapper_preserves_table_ndv()
    -> datafusion::common::Result<()> {
        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("v", DataType::Int64, true),
            Field::new("p", DataType::Int32, false),
        ]));
        let make_branch = |rows: usize, nulls: usize, min_v: i64, max_v: i64, p_val: i32| {
            let v_col = if nulls == rows {
                ColumnStatistics {
                    null_count: Precision::Inexact(nulls),
                    ..ColumnStatistics::new_unknown()
                }
            } else {
                ColumnStatistics {
                    null_count: Precision::Inexact(nulls),
                    min_value: Precision::Inexact(ScalarValue::Int64(Some(min_v))),
                    max_value: Precision::Inexact(ScalarValue::Int64(Some(max_v))),
                    ..ColumnStatistics::new_unknown()
                }
            };
            Statistics {
                num_rows: Precision::Exact(rows),
                total_byte_size: Precision::Inexact(rows * 16),
                column_statistics: vec![
                    v_col,
                    ColumnStatistics {
                        null_count: Precision::Inexact(0),
                        min_value: Precision::Inexact(ScalarValue::Int32(Some(p_val))),
                        max_value: Precision::Inexact(ScalarValue::Int32(Some(p_val))),
                        ..ColumnStatistics::new_unknown()
                    },
                ],
            }
        };
        let mut branches = vec![
            make_branch(40, 0, 0, 117, 1),
            make_branch(40, 10, 1, 118, 2),
            make_branch(10, 10, 0, 0, 3), // all-null `v`, constant `p`
            make_branch(5, 0, 2, 119, 1), // repeated constant `p=1`, small `v`
        ];
        let target = Statistics {
            num_rows: Precision::Exact(95),
            total_byte_size: Precision::Inexact(95 * 16),
            column_statistics: vec![
                ColumnStatistics {
                    distinct_count: Precision::Inexact(120),
                    ..ColumnStatistics::new_unknown()
                },
                ColumnStatistics {
                    distinct_count: Precision::Inexact(3),
                    ..ColumnStatistics::new_unknown()
                },
            ],
        };
        apply_branch_distinct_counts(&mut branches, &target);

        // Every branch keeps valid distinct counts within [0, non_null_rows] and >= 1 when non-null.
        assert_eq!(
            branches[0].column_statistics[0].distinct_count,
            Precision::Inexact(40)
        );
        assert_eq!(
            branches[1].column_statistics[0].distinct_count,
            Precision::Inexact(30)
        );
        assert_eq!(
            branches[2].column_statistics[0].distinct_count,
            Precision::Inexact(0)
        );
        assert_eq!(
            branches[3].column_statistics[0].distinct_count,
            Precision::Inexact(5)
        );
        for branch in &branches {
            assert_eq!(
                branch.column_statistics[1].distinct_count,
                Precision::Inexact(1)
            );
        }

        // Union-level IcebergStatisticsExec applies the table-wide NDV clamped to union non-null rows.
        let child: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(Arc::clone(&schema)));
        let wrapped = wrap_union_with_distinct_counts(child, &target);
        let child_union_stats = Arc::new(Statistics::try_merge_iter_with_ndv_fallback(
            branches.iter(),
            schema.as_ref(),
            NdvFallback::Sum,
        )?);
        let union_stats = wrapped
            .statistics_from_inputs(&[Arc::clone(&child_union_stats)], &StatisticsArgs::new())?;
        // 95 total rows - 20 nulls = 75 non-null rows; target 120 clamps to 75.
        assert_eq!(
            union_stats.column_statistics[0].distinct_count,
            Precision::Inexact(75)
        );
        assert_eq!(
            union_stats.column_statistics[1].distinct_count,
            Precision::Inexact(3)
        );
        // Per-partition statistics do not inject table-wide distinct counts.
        let part_stats = wrapped.statistics_from_inputs(
            &[Arc::clone(&child_union_stats)],
            &StatisticsArgs::new().with_partition(Some(0)),
        )?;
        assert_eq!(part_stats, child_union_stats);

        // Exact singleton non-null bounds (e.g. pushed-down equality filter) clamp NDV to 1,
        // while a table-wide NDV of 0 stays 0 even when null_count is absent.
        let singleton_child_stats = Arc::new(Statistics {
            num_rows: Precision::Inexact(10),
            total_byte_size: Precision::Absent,
            column_statistics: vec![
                ColumnStatistics {
                    null_count: Precision::Absent,
                    min_value: Precision::Exact(ScalarValue::Int32(Some(42))),
                    max_value: Precision::Exact(ScalarValue::Int32(Some(42))),
                    distinct_count: Precision::Inexact(10),
                    ..ColumnStatistics::new_unknown()
                },
                ColumnStatistics {
                    null_count: Precision::Absent,
                    min_value: Precision::Absent,
                    max_value: Precision::Absent,
                    distinct_count: Precision::Absent,
                    ..ColumnStatistics::new_unknown()
                },
            ],
        });
        let zero_target = Statistics {
            num_rows: Precision::Inexact(10),
            total_byte_size: Precision::Absent,
            column_statistics: vec![
                ColumnStatistics {
                    distinct_count: Precision::Inexact(120),
                    ..ColumnStatistics::new_unknown()
                },
                ColumnStatistics {
                    distinct_count: Precision::Inexact(0),
                    ..ColumnStatistics::new_unknown()
                },
            ],
        };
        let singleton_wrapped =
            wrap_union_with_distinct_counts(Arc::new(EmptyExec::new(schema)), &zero_target);
        let clamped_stats = singleton_wrapped
            .statistics_from_inputs(&[singleton_child_stats], &StatisticsArgs::new())?;
        assert_eq!(
            clamped_stats.column_statistics[0].distinct_count,
            Precision::Inexact(1)
        );
        assert_eq!(
            clamped_stats.column_statistics[1].distinct_count,
            Precision::Inexact(0)
        );
        Ok(())
    }

    #[test]
    fn delete_apply_exec_never_reports_exact_statistics_and_accounts_for_dv()
    -> datafusion::common::Result<()> {
        let schema = Arc::new(ArrowSchema::new(vec![Field::new(
            "id",
            DataType::Int32,
            false,
        )]));
        let child: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(Arc::clone(&schema)));
        let child_stats = Arc::new(Statistics {
            num_rows: Precision::Exact(100),
            total_byte_size: Precision::Exact(400),
            column_statistics: vec![ColumnStatistics {
                null_count: Precision::Exact(0),
                min_value: Precision::Exact(ScalarValue::Int32(Some(1))),
                max_value: Precision::Exact(ScalarValue::Int32(Some(100))),
                distinct_count: Precision::Inexact(100),
                sum_value: Precision::Absent,
                byte_size: Precision::Inexact(400),
            }],
        });

        // V3 DV with cardinality 25 -> 75 inexact rows, 300 inexact bytes, all column stats inexact.
        let dv_exec = IcebergDeleteApplyExec::new(
            Arc::clone(&child),
            "data.parquet".into(),
            vec![PositionDeleteFile::DeletionVector {
                path: "dv.puffin".into(),
                range: 0..10,
                cardinality: 25,
            }],
            vec![],
            "memory:///t/".into(),
            test_schema(),
        );
        let dv_stats =
            dv_exec.statistics_from_inputs(&[Arc::clone(&child_stats)], &StatisticsArgs::new())?;
        assert_eq!(dv_stats.num_rows, Precision::Inexact(75));
        assert_eq!(dv_stats.total_byte_size, Precision::Inexact(300));
        assert_eq!(
            dv_stats.column_statistics[0].null_count,
            Precision::Inexact(0)
        );
        assert_eq!(
            dv_stats.column_statistics[0].distinct_count,
            Precision::Inexact(75)
        );
        assert_eq!(
            dv_stats.column_statistics[0].min_value,
            Precision::Inexact(ScalarValue::Int32(Some(1)))
        );

        // V2 position delete + equality delete without ratio -> conservative inexact upper bound (100), never Exact.
        let v2_exec = IcebergDeleteApplyExec::new(
            Arc::clone(&child),
            "data.parquet".into(),
            vec![PositionDeleteFile::File {
                path: "pos.parquet".into(),
                size: 50,
                file_format: DataFileFormat::Parquet,
            }],
            vec![EqualityDeleteFile {
                path: "eq.parquet".into(),
                size: 50,
                file_format: DataFileFormat::Parquet,
                equality_ids: vec![1],
            }],
            "memory:///t/".into(),
            test_schema(),
        );
        let v2_stats =
            v2_exec.statistics_from_inputs(&[Arc::clone(&child_stats)], &StatisticsArgs::new())?;
        assert_eq!(v2_stats.num_rows, Precision::Inexact(100));
        assert_eq!(v2_stats.total_byte_size, Precision::Inexact(400));

        // V2 position delete with partition-stats live ratio -> scales rows/bytes and clamps NDV, still Inexact.
        let v2_scaled = IcebergDeleteApplyExec::new(
            Arc::clone(&child),
            "data.parquet".into(),
            vec![PositionDeleteFile::File {
                path: "pos.parquet".into(),
                size: 50,
                file_format: DataFileFormat::Parquet,
            }],
            vec![],
            "memory:///t/".into(),
            test_schema(),
        )
        .with_estimated_live_ratio(Some(0.2));
        let v2_scaled_stats = v2_scaled
            .statistics_from_inputs(&[Arc::clone(&child_stats)], &StatisticsArgs::new())?;
        assert_eq!(v2_scaled_stats.num_rows, Precision::Inexact(20));
        assert_eq!(v2_scaled_stats.total_byte_size, Precision::Inexact(80));
        assert_eq!(
            v2_scaled_stats.column_statistics[0].distinct_count,
            Precision::Inexact(20)
        );
        assert_eq!(
            v2_scaled_stats.column_statistics[0].byte_size,
            Precision::Inexact(80)
        );

        // Partial-null column scales proportionally and clamps distinct count to live non-null rows.
        let partial_null_stats = Arc::new(Statistics {
            num_rows: Precision::Exact(100),
            total_byte_size: Precision::Exact(400),
            column_statistics: vec![ColumnStatistics {
                null_count: Precision::Inexact(50),
                min_value: Precision::Inexact(ScalarValue::Int32(Some(1))),
                max_value: Precision::Inexact(ScalarValue::Int32(Some(100))),
                distinct_count: Precision::Inexact(49),
                sum_value: Precision::Absent,
                byte_size: Precision::Inexact(400),
            }],
        });
        let v2_partial_null = IcebergDeleteApplyExec::new(
            Arc::clone(&child),
            "data.parquet".into(),
            vec![PositionDeleteFile::File {
                path: "pos.parquet".into(),
                size: 50,
                file_format: DataFileFormat::Parquet,
            }],
            vec![],
            "memory:///t/".into(),
            test_schema(),
        )
        .with_estimated_live_ratio(Some(0.25));
        let v2_partial_stats = v2_partial_null
            .statistics_from_inputs(&[partial_null_stats], &StatisticsArgs::new())?;
        assert_eq!(v2_partial_stats.num_rows, Precision::Inexact(25));
        assert_eq!(
            v2_partial_stats.column_statistics[0].null_count,
            Precision::Inexact(12)
        );
        assert_eq!(
            v2_partial_stats.column_statistics[0].distinct_count,
            Precision::Inexact(13)
        );

        // Zero NDV is preserved when rows remain and null_count is absent (deletes cannot add values).
        let zero_ndv_absent_nulls = Arc::new(Statistics {
            num_rows: Precision::Exact(100),
            total_byte_size: Precision::Exact(400),
            column_statistics: vec![ColumnStatistics {
                null_count: Precision::Absent,
                min_value: Precision::Absent,
                max_value: Precision::Absent,
                distinct_count: Precision::Inexact(0),
                sum_value: Precision::Absent,
                byte_size: Precision::Inexact(400),
            }],
        });
        let v2_zero_ndv_stats = v2_partial_null
            .statistics_from_inputs(&[zero_ndv_absent_nulls], &StatisticsArgs::new())?;
        assert_eq!(v2_zero_ndv_stats.num_rows, Precision::Inexact(25));
        assert_eq!(
            v2_zero_ndv_stats.column_statistics[0].distinct_count,
            Precision::Inexact(0)
        );

        let v2_empty = IcebergDeleteApplyExec::new(
            child,
            "data.parquet".into(),
            vec![PositionDeleteFile::File {
                path: "pos.parquet".into(),
                size: 50,
                file_format: DataFileFormat::Parquet,
            }],
            vec![],
            "memory:///t/".into(),
            test_schema(),
        )
        .with_estimated_live_ratio(Some(0.0));
        let v2_empty_stats =
            v2_empty.statistics_from_inputs(&[child_stats], &StatisticsArgs::new())?;
        assert_eq!(v2_empty_stats.num_rows, Precision::Inexact(0));
        assert_eq!(v2_empty_stats.total_byte_size, Precision::Inexact(0));
        assert_eq!(
            v2_empty_stats.column_statistics[0].distinct_count,
            Precision::Inexact(0)
        );

        // Lazy scan without planner stats must not synthesize Bytes=Inexact(0) on empty projection.
        let lazy_scan = IcebergScan::new(
            "memory:///lazy_empty/",
            test_schema(),
            test_snapshot(1),
            vec![PartitionSpec::unpartitioned_spec()],
            0,
        )?;
        let empty_proj = Vec::new();
        let no_stats_lazy = lazy_scan.build_lazy_scan_statistics(
            Some(&empty_proj),
            &[],
            None,
            &IcebergPlannerStats::default(),
        );
        assert_eq!(no_stats_lazy.num_rows, Precision::Absent);
        assert_eq!(no_stats_lazy.total_byte_size, Precision::Absent);
        assert!(no_stats_lazy.column_statistics.is_empty());

        // Exact string bounds (identity partition) clamp NDV to 1; inexact (potentially truncated) do not.
        let mut exact_str_stats = Statistics {
            num_rows: Precision::Exact(20),
            total_byte_size: Precision::Exact(200),
            column_statistics: vec![
                ColumnStatistics::new_unknown(),
                ColumnStatistics {
                    null_count: Precision::Exact(0),
                    min_value: Precision::Exact(ScalarValue::Utf8(Some("a".into()))),
                    max_value: Precision::Exact(ScalarValue::Utf8(Some("a".into()))),
                    ..ColumnStatistics::new_unknown()
                },
                ColumnStatistics::new_unknown(),
            ],
        };
        let mut inexact_str_stats = exact_str_stats.clone();
        inexact_str_stats.column_statistics[1] =
            inexact_str_stats.column_statistics[1].clone().to_inexact();
        let ndv_only = IcebergPlannerStats {
            table_ndv: HashMap::from([(2, 5)]),
            partition_stats: None,
        };
        lazy_scan.apply_planner_distinct_counts(&mut exact_str_stats, &ndv_only, &[]);
        lazy_scan.apply_planner_distinct_counts(&mut inexact_str_stats, &ndv_only, &[]);
        assert_eq!(
            exact_str_stats.column_statistics[1].distinct_count,
            Precision::Inexact(1)
        );
        assert_eq!(
            inexact_str_stats.column_statistics[1].distinct_count,
            Precision::Inexact(5)
        );

        // IcebergMetadataScanExec overrides inflated multi-file UnionExec NDV with tighter
        // planner NDV, clamps to non-null rows and tighter child NDV, and skips per-partition injection.
        let meta_exec = crate::physical_plan::metadata_scan_exec::IcebergMetadataScanExec::new(
            Arc::new(EmptyExec::new(Arc::clone(&schema))),
        )
        .with_distinct_counts(vec![Precision::Inexact(50)]);
        let limited_child = Arc::new(Statistics {
            num_rows: Precision::Exact(3),
            total_byte_size: Precision::Absent,
            column_statistics: vec![ColumnStatistics::new_unknown()],
        });
        let meta_table_stats = meta_exec
            .statistics_from_inputs(&[Arc::clone(&limited_child)], &StatisticsArgs::new())?;
        assert_eq!(
            meta_table_stats.column_statistics[0].distinct_count,
            Precision::Inexact(3)
        );
        let meta_part_stats = meta_exec.statistics_from_inputs(
            &[limited_child],
            &StatisticsArgs::new().with_partition(Some(0)),
        )?;
        assert_eq!(
            meta_part_stats.column_statistics[0].distinct_count,
            Precision::Absent
        );

        let meta_3 = crate::physical_plan::metadata_scan_exec::IcebergMetadataScanExec::new(
            Arc::new(EmptyExec::new(Arc::clone(&schema))),
        )
        .with_distinct_counts(vec![Precision::Inexact(3)]);
        let inflated_multi_file = Arc::new(Statistics {
            num_rows: Precision::Exact(120),
            total_byte_size: Precision::Absent,
            column_statistics: vec![ColumnStatistics {
                null_count: Precision::Exact(0),
                distinct_count: Precision::Inexact(12),
                ..ColumnStatistics::new_unknown()
            }],
        });
        let tightened =
            meta_3.statistics_from_inputs(&[inflated_multi_file], &StatisticsArgs::new())?;
        assert_eq!(
            tightened.column_statistics[0].distinct_count,
            Precision::Inexact(3)
        );
        let single_const_file = Arc::new(Statistics {
            num_rows: Precision::Exact(2),
            total_byte_size: Precision::Absent,
            column_statistics: vec![ColumnStatistics {
                null_count: Precision::Exact(0),
                distinct_count: Precision::Exact(1),
                ..ColumnStatistics::new_unknown()
            }],
        });
        let preserved_single =
            meta_3.statistics_from_inputs(&[single_const_file], &StatisticsArgs::new())?;
        assert_eq!(
            preserved_single.column_statistics[0].distinct_count,
            Precision::Inexact(1)
        );
        // Collapsed Inexact child NDV (e.g. from multi-column UnionExec overlap heuristic)
        // must not clamp a larger planner NDV down.
        let meta_51 = crate::physical_plan::metadata_scan_exec::IcebergMetadataScanExec::new(
            Arc::new(EmptyExec::new(Arc::clone(&schema))),
        )
        .with_distinct_counts(vec![Precision::Inexact(51)]);
        let collapsed_union = Arc::new(Statistics {
            num_rows: Precision::Exact(51),
            total_byte_size: Precision::Absent,
            column_statistics: vec![ColumnStatistics {
                null_count: Precision::Exact(0),
                distinct_count: Precision::Inexact(2),
                ..ColumnStatistics::new_unknown()
            }],
        });
        let preserved_planner =
            meta_51.statistics_from_inputs(&[collapsed_union], &StatisticsArgs::new())?;
        assert_eq!(
            preserved_planner.column_statistics[0].distinct_count,
            Precision::Inexact(51)
        );

        // StatisticsContext walk also succeeds on EmptyExec child without error.
        let _ = StatisticsContext::new().compute(&v2_exec, &StatisticsArgs::new())?;
        Ok(())
    }

    #[test]
    fn promoted_partition_live_ratio_and_float_identity_ndv_canonicalization()
    -> datafusion::common::Result<()> {
        use crate::spec::{DataContentType, DataFile, Literal, PrimitiveLiteral};

        // Schema with `p` promoted INT -> BIGINT and `f` promoted FLOAT -> DOUBLE.
        let schema = Schema::builder()
            .with_schema_id(1)
            .with_fields([
                Arc::new(NestedField::optional(
                    1,
                    "p",
                    Type::Primitive(PrimitiveType::Long),
                )),
                Arc::new(NestedField::optional(
                    2,
                    "f",
                    Type::Primitive(PrimitiveType::Double),
                )),
            ])
            .build()
            .expect("schema");
        let spec = PartitionSpec::builder()
            .with_spec_id(0)
            .add_field_with_id(1, 1000, "p", Transform::Identity)
            .add_field_with_id(2, 1001, "f", Transform::Identity)
            .build();
        let scan = IcebergScan::new(
            "memory:///promo_float/",
            schema,
            test_snapshot(1),
            vec![spec],
            0,
        )?;

        let key_0 = (
            0,
            vec![
                Some(Literal::Primitive(PrimitiveLiteral::Long(0))),
                Some(Literal::Primitive(PrimitiveLiteral::Double(1.5.into()))),
            ],
        );
        let key_1 = (
            0,
            vec![
                Some(Literal::Primitive(PrimitiveLiteral::Long(1))),
                Some(Literal::Primitive(PrimitiveLiteral::Double(2.5.into()))),
            ],
        );
        let key_neg_zero = (
            0,
            vec![
                Some(Literal::Primitive(PrimitiveLiteral::Long(2))),
                Some(Literal::Primitive(PrimitiveLiteral::Double((-0.0).into()))),
            ],
        );
        let key_pos_zero = (
            0,
            vec![
                Some(Literal::Primitive(PrimitiveLiteral::Long(2))),
                Some(Literal::Primitive(PrimitiveLiteral::Double(0.0.into()))),
            ],
        );
        let key_norm_zero = (
            0,
            vec![
                Some(Literal::Primitive(PrimitiveLiteral::Long(3))),
                Some(Literal::Primitive(PrimitiveLiteral::Double(0.0.into()))),
            ],
        );
        let summary = PartitionStatsSummary {
            matching_partitions: 5,
            total_data_records: 500,
            estimated_live_records: 250,
            estimated_live_bytes: 5000,
            has_deletes: true,
            identity_column_stats: HashMap::new(),
            partition_live_ratios: HashMap::from([
                (exact_partition_key(key_0.0, &key_0.1), (10, 100)),
                (exact_partition_key(key_1.0, &key_1.1), (90, 100)),
                (
                    exact_partition_key(key_neg_zero.0, &key_neg_zero.1),
                    (10, 100),
                ),
                (
                    exact_partition_key(key_pos_zero.0, &key_pos_zero.1),
                    (90, 100),
                ),
                (
                    exact_partition_key(key_norm_zero.0, &key_norm_zero.1),
                    (25, 100),
                ),
            ]),
            canonical_partition_live_ratios: HashMap::from([
                (key_0, (10, 100)),
                (key_1, (90, 100)),
                (key_pos_zero, (100, 200)),
                (key_norm_zero, (25, 100)),
            ]),
        };

        let make_file = |part: Vec<Option<Literal>>| DataFile {
            content: DataContentType::Data,
            file_path: "data/f.parquet".into(),
            file_format: DataFileFormat::Parquet,
            partition: part,
            record_count: 100,
            file_size_in_bytes: 1000,
            column_sizes: HashMap::new(),
            value_counts: HashMap::new(),
            null_value_counts: HashMap::new(),
            nan_value_counts: HashMap::new(),
            lower_bounds: HashMap::new(),
            upper_bounds: HashMap::new(),
            block_size_in_bytes: None,
            key_metadata: None,
            split_offsets: Vec::new(),
            equality_ids: Vec::new(),
            sort_order_id: None,
            first_row_id: None,
            partition_spec_id: 0,
            referenced_data_file: None,
            content_offset: None,
            content_size_in_bytes: None,
        };

        // Pre-promotion manifest stores Int(0) / Float(1.5), which must still match Long(0) / Double(1.5).
        let old_file = make_file(vec![
            Some(Literal::Primitive(PrimitiveLiteral::Int(0))),
            Some(Literal::Primitive(PrimitiveLiteral::Float(1.5.into()))),
        ]);
        let new_file = make_file(vec![
            Some(Literal::Primitive(PrimitiveLiteral::Long(1))),
            Some(Literal::Primitive(PrimitiveLiteral::Double(2.5.into()))),
        ]);
        assert_eq!(
            scan.partition_live_ratio_for_file(&summary, &old_file),
            Some(0.1)
        );
        assert_eq!(
            scan.partition_live_ratio_for_file(&summary, &new_file),
            Some(0.9)
        );

        // Distinct signed-zero (-0.0 vs +0.0) partitions keep separate per-partition ratios,
        // while a normalized +0.0 stats row still matches a -0.0 manifest file via canonical fallback.
        let neg_zero_file = make_file(vec![
            Some(Literal::Primitive(PrimitiveLiteral::Long(2))),
            Some(Literal::Primitive(PrimitiveLiteral::Double((-0.0).into()))),
        ]);
        let pos_zero_file = make_file(vec![
            Some(Literal::Primitive(PrimitiveLiteral::Long(2))),
            Some(Literal::Primitive(PrimitiveLiteral::Double(0.0.into()))),
        ]);
        let norm_neg_zero_file = make_file(vec![
            Some(Literal::Primitive(PrimitiveLiteral::Long(3))),
            Some(Literal::Primitive(PrimitiveLiteral::Double((-0.0).into()))),
        ]);
        assert_eq!(
            scan.partition_live_ratio_for_file(&summary, &neg_zero_file),
            Some(0.1)
        );
        assert_eq!(
            scan.partition_live_ratio_for_file(&summary, &pos_zero_file),
            Some(0.9)
        );
        assert_eq!(
            scan.partition_live_ratio_for_file(&summary, &norm_neg_zero_file),
            Some(0.25)
        );

        // Signed zeros (-0.0, +0.0) and distinct NaN bit patterns canonicalize to 2 distinct values (+ 1.5 -> 3).
        let neg_nan = f64::from_bits(0xfff8_0000_0000_0000);
        let mut acc = IdentityColumnAccumulator::new();
        let mut retained_bytes = 0usize;
        let budget = MAX_PARTITION_STATS_MATERIALIZED_BYTES;
        acc.update(
            Some(ScalarValue::Float64(Some(-0.0))),
            1,
            &mut retained_bytes,
            budget,
        )
        .expect("budget");
        acc.update(
            Some(ScalarValue::Float64(Some(0.0))),
            1,
            &mut retained_bytes,
            budget,
        )
        .expect("budget");
        acc.update(
            Some(ScalarValue::Float64(Some(f64::NAN))),
            1,
            &mut retained_bytes,
            budget,
        )
        .expect("budget");
        acc.update(
            Some(ScalarValue::Float64(Some(neg_nan))),
            1,
            &mut retained_bytes,
            budget,
        )
        .expect("budget");
        acc.update(
            Some(ScalarValue::Float64(Some(1.5))),
            1,
            &mut retained_bytes,
            budget,
        )
        .expect("budget");
        acc.update(None, 2, &mut retained_bytes, budget)
            .expect("budget");
        let finished = acc.finish();
        assert_eq!(finished.distinct_count, 3);
        assert_eq!(finished.null_count, 2);
        assert_eq!(finished.min_value, None);
        assert_eq!(finished.max_value, None);

        let float_files = vec![
            make_file(vec![
                Some(Literal::Primitive(PrimitiveLiteral::Long(0))),
                Some(Literal::Primitive(PrimitiveLiteral::Double((-0.0).into()))),
            ]),
            make_file(vec![
                Some(Literal::Primitive(PrimitiveLiteral::Long(0))),
                Some(Literal::Primitive(PrimitiveLiteral::Double(0.0.into()))),
            ]),
            make_file(vec![
                Some(Literal::Primitive(PrimitiveLiteral::Long(0))),
                Some(Literal::Primitive(PrimitiveLiteral::Double(
                    f64::NAN.into(),
                ))),
            ]),
            make_file(vec![
                Some(Literal::Primitive(PrimitiveLiteral::Long(0))),
                Some(Literal::Primitive(PrimitiveLiteral::Double(neg_nan.into()))),
            ]),
            make_file(vec![
                Some(Literal::Primitive(PrimitiveLiteral::Long(0))),
                Some(Literal::Primitive(PrimitiveLiteral::Double(1.5.into()))),
            ]),
            make_file(vec![
                Some(Literal::Primitive(PrimitiveLiteral::Long(0))),
                None,
            ]),
        ];
        let surviving = scan.surviving_identity_partition_distinct_counts(&float_files);
        assert_eq!(surviving.get(&2), Some(&3));
        Ok(())
    }

    #[test]
    fn time_travel_reads_post_promotion_partition_stats_and_narrows_identity_bounds()
    -> datafusion::common::Result<()> {
        use datafusion::arrow::array::{Decimal128Array, Float64Array};

        use crate::spec::{DataContentType, DataFile, Literal, PrimitiveLiteral};

        // Pre-promotion schema 0 (scanned during time travel) vs post-promotion schema 1 in history.
        let old_schema = Schema::builder()
            .with_schema_id(0)
            .with_fields([
                Arc::new(NestedField::optional(
                    1,
                    "p",
                    Type::Primitive(PrimitiveType::Int),
                )),
                Arc::new(NestedField::optional(
                    2,
                    "f",
                    Type::Primitive(PrimitiveType::Float),
                )),
                Arc::new(NestedField::optional(
                    3,
                    "d",
                    Type::Primitive(PrimitiveType::Decimal {
                        precision: 10,
                        scale: 2,
                    }),
                )),
            ])
            .build()
            .expect("old schema");
        let new_schema = Schema::builder()
            .with_schema_id(1)
            .with_fields([
                Arc::new(NestedField::optional(
                    1,
                    "p",
                    Type::Primitive(PrimitiveType::Long),
                )),
                Arc::new(NestedField::optional(
                    2,
                    "f",
                    Type::Primitive(PrimitiveType::Double),
                )),
                Arc::new(NestedField::optional(
                    3,
                    "d",
                    Type::Primitive(PrimitiveType::Decimal {
                        precision: 18,
                        scale: 2,
                    }),
                )),
            ])
            .build()
            .expect("new schema");
        let spec = PartitionSpec::builder()
            .with_spec_id(0)
            .add_field_with_id(1, 1000, "p", Transform::Identity)
            .add_field_with_id(2, 1001, "f", Transform::Identity)
            .add_field_with_id(3, 1002, "d", Transform::Identity)
            .build();
        let mut scan = IcebergScan::new(
            "memory:///tt_promo/",
            old_schema,
            test_snapshot(1),
            vec![spec],
            0,
        )?;
        scan.schema_history.push(new_schema);

        // Post-promotion Parquet partition statistics file uses widened Int64 / Float64 / Decimal128(18, 2).
        let part_struct = StructType::new(vec![
            Arc::new(NestedField::optional(
                1000,
                "p",
                Type::Primitive(PrimitiveType::Long),
            )),
            Arc::new(NestedField::optional(
                1001,
                "f",
                Type::Primitive(PrimitiveType::Double),
            )),
            Arc::new(NestedField::optional(
                1002,
                "d",
                Type::Primitive(PrimitiveType::Decimal {
                    precision: 18,
                    scale: 2,
                }),
            )),
        ]);
        let fields = stats_schema(part_struct, false);
        let DataType::Struct(arrow_fields) = iceberg_struct_to_arrow(&fields).expect("arrow")
        else {
            unreachable!()
        };
        let stats_arrow_schema = Arc::new(ArrowSchema::new(arrow_fields));
        let DataType::Struct(part_arrow_fields) = stats_arrow_schema.field(0).data_type() else {
            unreachable!()
        };
        let part_arr: ArrayRef = Arc::new(
            StructArray::try_new(
                part_arrow_fields.clone(),
                vec![
                    Arc::new(Int64Array::from(vec![Some(0i64), Some(1i64)])) as ArrayRef,
                    Arc::new(Float64Array::from(vec![Some(-0.0f64), Some(1.5f64)])) as ArrayRef,
                    Arc::new(
                        Decimal128Array::from(vec![Some(125i128), Some(250i128)])
                            .with_precision_and_scale(18, 2)
                            .expect("dec"),
                    ) as ArrayRef,
                ],
                None,
            )
            .expect("struct"),
        );
        let batch = RecordBatch::try_new(
            stats_arrow_schema.clone(),
            vec![
                part_arr,
                Arc::new(Int32Array::from(vec![0, 0])),
                Arc::new(Int64Array::from(vec![100, 100])),
                Arc::new(Int32Array::from(vec![1, 1])),
                Arc::new(Int64Array::from(vec![1000, 1000])),
                Arc::new(Int64Array::from(vec![Some(90), Some(10)])),
                Arc::new(Int32Array::from(vec![Some(1), Some(1)])),
                Arc::new(Int64Array::from(vec![None, None])),
                Arc::new(Int32Array::from(vec![None, None])),
                Arc::new(Int64Array::from(vec![None, None])),
                Arc::new(Int64Array::from(vec![None, None])),
                Arc::new(Int64Array::from(vec![None, None])),
            ],
        )
        .expect("batch");
        let mut writer =
            ArrowWriter::try_new(Vec::new(), stats_arrow_schema, None).expect("writer");
        writer.write(&batch).expect("write");
        let parquet_bytes = Bytes::from(writer.into_inner().expect("inner"));
        let stat_file = PartitionStatisticsFile {
            snapshot_id: 1,
            statistics_path: "metadata/part-stats.parquet".into(),
            file_size_in_bytes: parquet_bytes.len() as i64,
        };

        let summary = scan
            .parse_partition_stats_bytes(&stat_file, parquet_bytes, &[])
            .expect("post-promotion stats must decode during time travel");
        assert_eq!(summary.estimated_live_records, 100);
        let p_col = summary.identity_column_stats.get(&1).expect("p stats");
        assert_eq!(p_col.distinct_count, 2);
        assert_eq!(p_col.min_value, Some(ScalarValue::Int32(Some(0))));
        assert_eq!(p_col.max_value, Some(ScalarValue::Int32(Some(1))));
        let f_col = summary.identity_column_stats.get(&2).expect("f stats");
        assert_eq!(f_col.distinct_count, 2);
        assert_eq!(f_col.min_value, Some(ScalarValue::Float32(Some(0.0))));
        assert_eq!(f_col.max_value, Some(ScalarValue::Float32(Some(1.5))));
        let d_col = summary.identity_column_stats.get(&3).expect("d stats");
        assert_eq!(d_col.distinct_count, 2);
        assert_eq!(
            d_col.min_value,
            Some(ScalarValue::Decimal128(Some(125), 10, 2))
        );
        assert_eq!(
            d_col.max_value,
            Some(ScalarValue::Decimal128(Some(250), 10, 2))
        );

        // Pre-promotion manifest file storing Int / Float / Decimal matches per-partition MOR ratios.
        let pre_promo_file = DataFile {
            content: DataContentType::Data,
            file_path: "data/f0.parquet".into(),
            file_format: DataFileFormat::Parquet,
            partition: vec![
                Some(Literal::Primitive(PrimitiveLiteral::Int(0))),
                Some(Literal::Primitive(PrimitiveLiteral::Float(
                    (-0.0f32).into(),
                ))),
                Some(Literal::Primitive(PrimitiveLiteral::Int128(125))),
            ],
            record_count: 100,
            file_size_in_bytes: 1000,
            column_sizes: HashMap::new(),
            value_counts: HashMap::new(),
            null_value_counts: HashMap::new(),
            nan_value_counts: HashMap::new(),
            lower_bounds: HashMap::new(),
            upper_bounds: HashMap::new(),
            block_size_in_bytes: None,
            key_metadata: None,
            split_offsets: Vec::new(),
            equality_ids: Vec::new(),
            sort_order_id: None,
            first_row_id: None,
            partition_spec_id: 0,
            referenced_data_file: None,
            content_offset: None,
            content_size_in_bytes: None,
        };
        assert_eq!(
            scan.partition_live_ratio_for_file(&summary, &pre_promo_file),
            Some(0.1)
        );

        // Out-of-range / non-lossless widened values return None rather than leaking wrong scalar types.
        assert_eq!(
            partition_literal_to_scalar(
                &Literal::Primitive(PrimitiveLiteral::Long(i64::MAX)),
                &Type::Primitive(PrimitiveType::Int)
            ),
            None
        );
        assert_eq!(
            partition_literal_to_scalar(
                &Literal::Primitive(PrimitiveLiteral::Double(0.1f64.into())),
                &Type::Primitive(PrimitiveType::Float)
            ),
            None
        );
        assert_eq!(
            partition_literal_to_scalar(
                &Literal::Primitive(PrimitiveLiteral::Int128(10_000_000_000)),
                &Type::Primitive(PrimitiveType::Decimal {
                    precision: 10,
                    scale: 2
                })
            ),
            None
        );
        Ok(())
    }

    #[test]
    fn covered_file_live_ratios_handles_clean_appends_rounding_and_deterministic_order()
    -> datafusion::common::Result<()> {
        use crate::datasource::scan::planning::{IcebergFileScanTask, IcebergScanPlan};
        use crate::spec::delete_index::{DeleteFileRef, MatchedDeletes};
        use crate::spec::{
            DataContentType, DataFile, DataFileFormat, Datum, Literal, PrimitiveLiteral,
        };

        let spec = PartitionSpec::builder()
            .with_spec_id(0)
            .add_field_with_id(2, 1000, "p", Transform::Identity)
            .build();
        let scan = IcebergScan::new(
            "memory:///covered_ratios/",
            test_schema(),
            test_snapshot(1),
            vec![spec],
            0,
        )?;

        let make_file = |path: &str, p: &str, rows: u64, min_id: i32, max_id: i32| DataFile {
            content: DataContentType::Data,
            file_path: path.into(),
            file_format: DataFileFormat::Parquet,
            partition: vec![Some(Literal::Primitive(PrimitiveLiteral::String(p.into())))],
            record_count: rows,
            file_size_in_bytes: rows * 10,
            column_sizes: HashMap::new(),
            value_counts: HashMap::new(),
            null_value_counts: HashMap::new(),
            nan_value_counts: HashMap::new(),
            lower_bounds: HashMap::from([(
                1,
                Datum::new(PrimitiveType::Int, PrimitiveLiteral::Int(min_id)),
            )]),
            upper_bounds: HashMap::from([(
                1,
                Datum::new(PrimitiveType::Int, PrimitiveLiteral::Int(max_id)),
            )]),
            block_size_in_bytes: None,
            key_metadata: None,
            split_offsets: Vec::new(),
            equality_ids: Vec::new(),
            sort_order_id: None,
            first_row_id: None,
            partition_spec_id: 0,
            referenced_data_file: None,
            content_offset: None,
            content_size_in_bytes: None,
        };
        let pos_delete = DeleteFileRef {
            data_file: make_file("data/del.parquet", "a", 1, 0, 0),
            data_sequence_number: 2,
            partition_spec_id: 0,
            is_unpartitioned_spec: false,
        };
        let dirty_task = |df: DataFile| IcebergFileScanTask {
            data_file: df,
            data_sequence_number: 1,
            added_snapshot_id: 1,
            deletes: MatchedDeletes {
                positional: vec![pos_delete.clone()],
                equality: Vec::new(),
            },
            residual: Vec::new(),
        };
        let clean_task = |df: DataFile| IcebergFileScanTask {
            data_file: df,
            data_sequence_number: 2,
            added_snapshot_id: 2,
            deletes: MatchedDeletes::default(),
            residual: Vec::new(),
        };

        let key_a = exact_partition_key(
            0,
            &[Some(Literal::Primitive(PrimitiveLiteral::String(
                "a".into(),
            )))],
        );

        // 1. Clean appends + dirty file in same partition: full coverage assigns all deletes to dirty file;
        //    partial coverage (one clean file pruned) returns no per-file override (falls back to partition ratio).
        let summary_appends = PartitionStatsSummary {
            matching_partitions: 1,
            total_data_records: 300,
            estimated_live_records: 210,
            estimated_live_bytes: 2100,
            has_deletes: true,
            identity_column_stats: HashMap::new(),
            partition_live_ratios: HashMap::from([(key_a.clone(), (210, 300))]),
            canonical_partition_live_ratios: HashMap::new(),
        };
        let full_plan = IcebergScanPlan::from_tasks(vec![
            clean_task(make_file("data/c2.parquet", "a", 100, 200, 299)),
            dirty_task(make_file("data/d0.parquet", "a", 100, 0, 99)),
            clean_task(make_file("data/c1.parquet", "a", 100, 100, 199)),
        ]);
        let full_ratios = scan.covered_file_live_ratios(&summary_appends, &full_plan);
        assert_eq!(full_ratios.get("data/d0.parquet"), Some(&0.1));

        let partial_plan = IcebergScanPlan::from_tasks(vec![
            dirty_task(make_file("data/d0.parquet", "a", 100, 0, 99)),
            clean_task(make_file("data/c1.parquet", "a", 100, 100, 199)),
        ]);
        assert!(
            scan.covered_file_live_ratios(&summary_appends, &partial_plan)
                .is_empty()
        );

        // 2. Three 3-row dirty files sharing 1 live row: deterministic rounding preserves total=1
        //    and assigns the surviving row to the same file regardless of manifest task order.
        let summary_rounding = PartitionStatsSummary {
            matching_partitions: 1,
            total_data_records: 9,
            estimated_live_records: 1,
            estimated_live_bytes: 10,
            has_deletes: true,
            identity_column_stats: HashMap::new(),
            partition_live_ratios: HashMap::from([(key_a, (1, 9))]),
            canonical_partition_live_ratios: HashMap::new(),
        };
        let f0 = make_file("data/uuid-z.parquet", "a", 3, 0, 2);
        let f1 = make_file("data/uuid-a.parquet", "a", 3, 3, 5);
        let f2 = make_file("data/uuid-m.parquet", "a", 3, 6, 8);
        let plan_abc = IcebergScanPlan::from_tasks(vec![
            dirty_task(f0.clone()),
            dirty_task(f1.clone()),
            dirty_task(f2.clone()),
        ]);
        let plan_cba =
            IcebergScanPlan::from_tasks(vec![dirty_task(f2), dirty_task(f1), dirty_task(f0)]);
        let ratios_abc = scan.covered_file_live_ratios(&summary_rounding, &plan_abc);
        let ratios_cba = scan.covered_file_live_ratios(&summary_rounding, &plan_cba);
        assert_eq!(ratios_abc, ratios_cba);
        let total_rows: usize = ratios_abc
            .values()
            .map(|&r| (3.0 * r).round() as usize)
            .sum();
        assert_eq!(total_rows, 1);

        // 3. Deterministic ordering distinguishes -0.0 and +0.0 partition keys.
        let mut neg_zero = make_file("data/f_neg.parquet", "a", 10, 0, 9);
        neg_zero.partition = vec![Some(Literal::Primitive(PrimitiveLiteral::Double(
            (-0.0f64).into(),
        )))];
        let mut pos_zero = make_file("data/f_pos.parquet", "a", 10, 0, 9);
        pos_zero.partition = vec![Some(Literal::Primitive(PrimitiveLiteral::Double(
            0.0f64.into(),
        )))];
        assert_ne!(
            cmp_data_files_deterministic(&neg_zero, &pos_zero),
            Ordering::Equal
        );

        // 4. Precomputed sort helper orders by bounds and retains file_path as final tie-breaker.
        let tie_b = make_file("data/uuid-b.parquet", "a", 10, 0, 9);
        let tie_a = make_file("data/uuid-a.parquet", "a", 10, 0, 9);
        let higher_bounds = make_file("data/uuid-0.parquet", "a", 10, 10, 19);
        let mut files = vec![higher_bounds, tie_b, tie_a];
        sort_by_data_file_deterministic(&mut files, |f| f);
        let paths: Vec<&str> = files.iter().map(|f| f.file_path.as_str()).collect();
        assert_eq!(
            paths,
            vec![
                "data/uuid-a.parquet",
                "data/uuid-b.parquet",
                "data/uuid-0.parquet",
            ]
        );
        Ok(())
    }

    #[tokio::test]
    async fn partition_stats_bounds_dictionary_batch_size_and_cumulative_retained_bytes()
    -> datafusion::common::Result<()> {
        use datafusion::arrow::datatypes::Field as ArrowField;

        let schema = Schema::builder()
            .with_schema_id(0)
            .with_fields([
                Arc::new(NestedField::required(
                    1,
                    "k",
                    Type::Primitive(PrimitiveType::Int),
                )),
                Arc::new(NestedField::optional(
                    2,
                    "p",
                    Type::Primitive(PrimitiveType::String),
                )),
            ])
            .build()
            .expect("schema");
        let spec = PartitionSpec::builder()
            .with_spec_id(0)
            .add_field_with_id(1, 1000, "k", Transform::Identity)
            .add_field_with_id(2, 1001, "p", Transform::Identity)
            .build();
        let mut scan = IcebergScan::new(
            "memory:///part_budget_table/",
            schema,
            test_snapshot(1),
            vec![spec],
            0,
        )?;
        scan.partition_statistics_files = vec![PartitionStatisticsFile {
            snapshot_id: 1,
            statistics_path: "metadata/dict-stats.parquet".into(),
            file_size_in_bytes: 100,
        }];

        let build_tuple_stats =
            |keys: Vec<i32>, strings: Vec<String>, pos_del: Vec<Option<i64>>| {
                let n = keys.len();
                let part_fields: Vec<Arc<ArrowField>> = vec![
                    Arc::new(ArrowField::new("k", DataType::Int32, true).with_metadata(
                        HashMap::from([("PARQUET:field_id".into(), "1000".into())]),
                    )),
                    Arc::new(ArrowField::new("p", DataType::Utf8, true).with_metadata(
                        HashMap::from([("PARQUET:field_id".into(), "1001".into())]),
                    )),
                ];
                let part_struct = StructArray::new(
                    part_fields.clone().into(),
                    vec![
                        Arc::new(Int32Array::from(keys)),
                        Arc::new(StringArray::from(strings)),
                    ],
                    None,
                );
                let arrow_schema = Arc::new(ArrowSchema::new(vec![
                    ArrowField::new("partition", DataType::Struct(part_fields.into()), false)
                        .with_metadata(HashMap::from([("PARQUET:field_id".into(), "1".into())])),
                    ArrowField::new("spec_id", DataType::Int32, false)
                        .with_metadata(HashMap::from([("PARQUET:field_id".into(), "2".into())])),
                    ArrowField::new("data_record_count", DataType::Int64, false)
                        .with_metadata(HashMap::from([("PARQUET:field_id".into(), "3".into())])),
                    ArrowField::new("data_file_count", DataType::Int32, false)
                        .with_metadata(HashMap::from([("PARQUET:field_id".into(), "4".into())])),
                    ArrowField::new("total_data_file_size_in_bytes", DataType::Int64, false)
                        .with_metadata(HashMap::from([("PARQUET:field_id".into(), "5".into())])),
                    ArrowField::new("position_delete_record_count", DataType::Int64, true)
                        .with_metadata(HashMap::from([("PARQUET:field_id".into(), "6".into())])),
                ]));
                let batch = RecordBatch::try_new(
                    arrow_schema.clone(),
                    vec![
                        Arc::new(part_struct),
                        Arc::new(Int32Array::from(vec![0; n])),
                        Arc::new(Int64Array::from(vec![10; n])),
                        Arc::new(Int32Array::from(vec![1; n])),
                        Arc::new(Int64Array::from(vec![100; n])),
                        Arc::new(Int64Array::from(pos_del)),
                    ],
                )
                .expect("batch");
                let props = parquet::file::properties::WriterProperties::builder()
                    .set_dictionary_enabled(true)
                    .build();
                let mut writer =
                    ArrowWriter::try_new(Vec::new(), arrow_schema, Some(props)).expect("writer");
                writer.write(&batch).expect("write");
                Bytes::from(writer.into_inner().expect("inner"))
            };

        // 1. Dictionary-encoded row group repeating a 64 KiB string across 500 rows with
        //    distinct integer keys and deletes: conservative batch bound prevents dictionary
        //    expansion, and cumulative retained-key budget returns None instead of retaining ~32 MiB.
        let shared = "x".repeat(64 * 1024);
        let dict_bytes =
            build_tuple_stats((0..500).collect(), vec![shared; 500], vec![Some(1); 500]);
        let builder = ParquetRecordBatchReaderBuilder::try_new(dict_bytes.clone()).expect("reader");
        let budget = 256 * 1024;
        let batch_size =
            parquet_partition_stats_batch_size(builder.metadata(), budget).expect("batch size");
        assert!(
            batch_size <= 4,
            "expected conservative dictionary batch_size <= 4, got {batch_size}"
        );

        let table_url = Url::parse(scan.table_uri()).expect("url");
        let store = Arc::new(InMemory::new());
        store
            .put(
                &ObjectPath::from("part_budget_table/metadata/dict-stats.parquet"),
                dict_bytes.into(),
            )
            .await?;
        let ctx = SessionContext::new();
        ctx.register_object_store(&table_url, store.clone());
        let store_ctx = StoreContext::new(store.clone(), &table_url)?;

        assert!(
            scan.load_partition_stats_with_budget(&ctx.state(), &store_ctx, &[], budget, true)
                .await
                .is_none()
        );

        // 2. Even when the Parquet row group fits within the 128 KiB budget (~99 KiB), retaining
        //    distinct values plus min/max bounds (~132 KiB) in `candidate_identity_fields` exceeds
        //    the retained budget when column reporting is enabled, whereas disabling identity
        //    column collection skips that accumulation and retains the row summary.
        let distinct_strings: Vec<String> = (0..6)
            .map(|i| format!("{i:04}{}", "y".repeat(16 * 1024)))
            .collect();
        let identity_bytes = build_tuple_stats((0..6).collect(), distinct_strings, vec![None; 6]);
        store
            .put(
                &ObjectPath::from("part_budget_table/metadata/dict-stats.parquet"),
                identity_bytes.into(),
            )
            .await?;
        assert!(
            scan.load_partition_stats_with_budget(&ctx.state(), &store_ctx, &[], 128 * 1024, true)
                .await
                .is_none()
        );
        let no_col_summary = scan
            .load_partition_stats_with_budget(&ctx.state(), &store_ctx, &[], 128 * 1024, false)
            .await
            .expect("row summary fits when identity column accumulation is skipped");
        assert_eq!(no_col_summary.matching_partitions, 6);
        assert_eq!(no_col_summary.estimated_live_records, 60);
        assert!(no_col_summary.identity_column_stats.is_empty());

        // 3. Within budget, loading succeeds normally.
        let small_bytes = build_tuple_stats(
            vec![1, 2],
            vec!["a".into(), "b".into()],
            vec![Some(1), Some(2)],
        );
        store
            .put(
                &ObjectPath::from("part_budget_table/metadata/dict-stats.parquet"),
                small_bytes.into(),
            )
            .await?;
        let summary = scan
            .load_partition_stats_with_budget(&ctx.state(), &store_ctx, &[], budget, true)
            .await
            .expect("small stats fit in budget");
        assert_eq!(summary.matching_partitions, 2);
        assert_eq!(summary.partition_live_ratios.len(), 2);
        Ok(())
    }

    #[tokio::test]
    async fn avro_partition_stats_validates_writer_schema_and_enforces_decode_budget()
    -> datafusion::common::Result<()> {
        use datafusion::arrow::datatypes::Field as ArrowField;

        let schema = Schema::builder()
            .with_schema_id(0)
            .with_fields([
                Arc::new(NestedField::required(
                    1,
                    "k",
                    Type::Primitive(PrimitiveType::Int),
                )),
                Arc::new(NestedField::optional(
                    2,
                    "p",
                    Type::Primitive(PrimitiveType::String),
                )),
            ])
            .build()
            .expect("schema");
        let spec = PartitionSpec::builder()
            .with_spec_id(0)
            .add_field_with_id(1, 1000, "k", Transform::Identity)
            .add_field_with_id(2, 1001, "p", Transform::Identity)
            .build();
        let mut scan = IcebergScan::new(
            "memory:///avro_budget_table/",
            schema,
            test_snapshot(1),
            vec![spec],
            0,
        )?;
        let stat_file = PartitionStatisticsFile {
            snapshot_id: 1,
            statistics_path: "metadata/part-stats.avro".into(),
            file_size_in_bytes: 100,
        };
        scan.partition_statistics_files = vec![stat_file.clone()];

        let write_avro_stats = |part_struct_type: crate::spec::StructType,
                                part_fields: Vec<Arc<ArrowField>>,
                                part_arrays: Vec<Arc<dyn Array>>,
                                n: usize| {
            let expected_fields = stats_schema(part_struct_type.clone(), false);
            let part_struct = StructArray::new(part_fields.clone().into(), part_arrays, None);
            let arrow_schema = Arc::new(ArrowSchema::new(vec![
                ArrowField::new("partition", DataType::Struct(part_fields.into()), false)
                    .with_metadata(HashMap::from([("PARQUET:field_id".into(), "1".into())])),
                ArrowField::new("spec_id", DataType::Int32, false)
                    .with_metadata(HashMap::from([("PARQUET:field_id".into(), "2".into())])),
                ArrowField::new("data_record_count", DataType::Int64, false)
                    .with_metadata(HashMap::from([("PARQUET:field_id".into(), "3".into())])),
                ArrowField::new("data_file_count", DataType::Int32, false)
                    .with_metadata(HashMap::from([("PARQUET:field_id".into(), "4".into())])),
                ArrowField::new("total_data_file_size_in_bytes", DataType::Int64, false)
                    .with_metadata(HashMap::from([("PARQUET:field_id".into(), "5".into())])),
                ArrowField::new("position_delete_record_count", DataType::Int64, true)
                    .with_metadata(HashMap::from([("PARQUET:field_id".into(), "6".into())])),
                ArrowField::new("position_delete_file_count", DataType::Int32, true)
                    .with_metadata(HashMap::from([("PARQUET:field_id".into(), "7".into())])),
                ArrowField::new("equality_delete_record_count", DataType::Int64, true)
                    .with_metadata(HashMap::from([("PARQUET:field_id".into(), "8".into())])),
                ArrowField::new("equality_delete_file_count", DataType::Int32, true)
                    .with_metadata(HashMap::from([("PARQUET:field_id".into(), "9".into())])),
                ArrowField::new("total_record_count", DataType::Int64, true)
                    .with_metadata(HashMap::from([("PARQUET:field_id".into(), "10".into())])),
                ArrowField::new("last_updated_at", DataType::Int64, true)
                    .with_metadata(HashMap::from([("PARQUET:field_id".into(), "11".into())])),
                ArrowField::new("last_updated_snapshot_id", DataType::Int64, true)
                    .with_metadata(HashMap::from([("PARQUET:field_id".into(), "12".into())])),
            ]));
            let batch = RecordBatch::try_new(
                arrow_schema,
                vec![
                    Arc::new(part_struct),
                    Arc::new(Int32Array::from(vec![0; n])),
                    Arc::new(Int64Array::from(vec![10; n])),
                    Arc::new(Int32Array::from(vec![1; n])),
                    Arc::new(Int64Array::from(vec![100; n])),
                    Arc::new(Int64Array::from(vec![None; n])),
                    Arc::new(Int32Array::from(vec![None; n])),
                    Arc::new(Int64Array::from(vec![None; n])),
                    Arc::new(Int32Array::from(vec![None; n])),
                    Arc::new(Int64Array::from(vec![None; n])),
                    Arc::new(Int64Array::from(vec![None; n])),
                    Arc::new(Int64Array::from(vec![None; n])),
                ],
            )
            .expect("batch");
            Bytes::from(
                partition_stats_avro::write(
                    &batch,
                    &expected_fields,
                    &part_struct_type,
                    8 * 1024 * 1024,
                )
                .expect("write avro"),
            )
        };

        // 1. Avro file whose writer schema is missing required partition field ID 1001 (`p`)
        //    must be rejected instead of filling `p` with NULL.
        let incomplete_part = crate::spec::StructType::new(vec![Arc::new(NestedField::optional(
            1000,
            "k",
            Type::Primitive(PrimitiveType::Int),
        ))]);
        let incomplete_avro = write_avro_stats(
            incomplete_part,
            vec![Arc::new(
                ArrowField::new("k", DataType::Int32, true)
                    .with_metadata(HashMap::from([("PARQUET:field_id".into(), "1000".into())])),
            )],
            vec![Arc::new(Int32Array::from(vec![1, 2]))],
            2,
        );
        assert!(
            scan.parse_partition_stats_bytes(&stat_file, incomplete_avro, &[])
                .is_none()
        );

        // 2. Avro file whose rows contain a single large string exceeding the decode batch budget
        //    is rejected during streaming decoding rather than materializing up to 256 MiB.
        let full_part = crate::spec::StructType::new(vec![
            Arc::new(NestedField::optional(
                1000,
                "k",
                Type::Primitive(PrimitiveType::Int),
            )),
            Arc::new(NestedField::optional(
                1001,
                "p",
                Type::Primitive(PrimitiveType::String),
            )),
        ]);
        let full_fields = vec![
            Arc::new(
                ArrowField::new("k", DataType::Int32, true)
                    .with_metadata(HashMap::from([("PARQUET:field_id".into(), "1000".into())])),
            ),
            Arc::new(
                ArrowField::new("p", DataType::Utf8, true)
                    .with_metadata(HashMap::from([("PARQUET:field_id".into(), "1001".into())])),
            ),
        ];
        let huge_row_avro = write_avro_stats(
            full_part.clone(),
            full_fields.clone(),
            vec![
                Arc::new(Int32Array::from((0..6).collect::<Vec<i32>>())),
                Arc::new(StringArray::from(vec!["x".repeat(64 * 1024); 6])),
            ],
            6,
        );
        assert!(
            scan.parse_partition_stats_bytes_with_budget(
                &stat_file,
                huge_row_avro.clone(),
                &[],
                32 * 1024,
                true,
            )
            .is_none()
        );
        // 6 rows x 64 KiB = 384 KiB exceeds the 256 KiB budget if materialized all at once,
        // but succeeds when streamed in bounded batches and deduplicated in `candidate_identity_fields`.
        let streamed = scan
            .parse_partition_stats_bytes_with_budget(
                &stat_file,
                huge_row_avro,
                &[],
                256 * 1024,
                true,
            )
            .expect("streams within budget");
        assert_eq!(streamed.matching_partitions, 6);
        assert_eq!(
            streamed
                .identity_column_stats
                .get(&2)
                .expect("p stats")
                .distinct_count,
            1
        );
        Ok(())
    }

    #[test]
    fn puffin_ndv_accounts_for_empty_string_and_binary_values() -> datafusion::common::Result<()> {
        use crate::spec::{DataContentType, DataFile, DataFileFormat, Datum, PrimitiveLiteral};

        let schema = Schema::builder()
            .with_schema_id(0)
            .with_fields([
                Arc::new(NestedField::optional(
                    1,
                    "s",
                    Type::Primitive(PrimitiveType::String),
                )),
                Arc::new(NestedField::optional(
                    2,
                    "b",
                    Type::Primitive(PrimitiveType::Binary),
                )),
            ])
            .build()
            .expect("schema");
        let scan = IcebergScan::new(
            "memory:///empty_string_ndv/",
            schema,
            test_snapshot(1),
            vec![PartitionSpec::unpartitioned_spec()],
            0,
        )?;

        let make_file = |rows: u64,
                         nulls: HashMap<i32, u64>,
                         lower: HashMap<i32, Datum>,
                         upper: HashMap<i32, Datum>| DataFile {
            content: DataContentType::Data,
            file_path: "memory:///empty_string_ndv/data/f.parquet".into(),
            file_format: DataFileFormat::Parquet,
            partition: vec![],
            record_count: rows,
            file_size_in_bytes: 100,
            block_size_in_bytes: None,
            column_sizes: HashMap::new(),
            value_counts: HashMap::new(),
            null_value_counts: nulls,
            nan_value_counts: HashMap::new(),
            lower_bounds: lower,
            upper_bounds: upper,
            key_metadata: None,
            split_offsets: vec![],
            equality_ids: vec![],
            sort_order_id: None,
            first_row_id: None,
            partition_spec_id: 0,
            referenced_data_file: None,
            content_offset: None,
            content_size_in_bytes: None,
        };

        // 1. All-empty string (Puffin NDV 0) + mixed empty/non-empty binary (Puffin NDV 1).
        let file = make_file(
            10,
            HashMap::from([(1, 0), (2, 0)]),
            HashMap::from([
                (
                    1,
                    Datum::new(
                        PrimitiveType::String,
                        PrimitiveLiteral::String(String::new()),
                    ),
                ),
                (
                    2,
                    Datum::new(PrimitiveType::Binary, PrimitiveLiteral::Binary(vec![])),
                ),
            ]),
            HashMap::from([
                (
                    1,
                    Datum::new(
                        PrimitiveType::String,
                        PrimitiveLiteral::String(String::new()),
                    ),
                ),
                (
                    2,
                    Datum::new(PrimitiveType::Binary, PrimitiveLiteral::Binary(vec![1])),
                ),
            ]),
        );
        let mut stats = scan.aggregate_statistics(std::slice::from_ref(&file));
        let planner_stats = IcebergPlannerStats {
            table_ndv: HashMap::from([(1, 0), (2, 1)]),
            partition_stats: None,
        };
        scan.apply_planner_distinct_counts(&mut stats, &planner_stats, &[file]);
        assert_eq!(
            stats.column_statistics[0].distinct_count,
            Precision::Inexact(1)
        );
        assert_eq!(
            stats.column_statistics[1].distinct_count,
            Precision::Inexact(2)
        );

        // 2. Mixed empty/non-empty string (Puffin NDV 2 -> 3) + non-empty binary (Puffin NDV 2 -> 2).
        let file = make_file(
            10,
            HashMap::from([(1, 0), (2, 0)]),
            HashMap::from([
                (
                    1,
                    Datum::new(
                        PrimitiveType::String,
                        PrimitiveLiteral::String(String::new()),
                    ),
                ),
                (
                    2,
                    Datum::new(PrimitiveType::Binary, PrimitiveLiteral::Binary(vec![1])),
                ),
            ]),
            HashMap::from([
                (
                    1,
                    Datum::new(PrimitiveType::String, PrimitiveLiteral::String("z".into())),
                ),
                (
                    2,
                    Datum::new(PrimitiveType::Binary, PrimitiveLiteral::Binary(vec![2])),
                ),
            ]),
        );
        let mut stats = scan.aggregate_statistics(std::slice::from_ref(&file));
        let planner_stats = IcebergPlannerStats {
            table_ndv: HashMap::from([(1, 2), (2, 2)]),
            partition_stats: None,
        };
        scan.apply_planner_distinct_counts(&mut stats, &planner_stats, &[file]);
        assert_eq!(
            stats.column_statistics[0].distinct_count,
            Precision::Inexact(3)
        );
        assert_eq!(
            stats.column_statistics[1].distinct_count,
            Precision::Inexact(2)
        );

        // 3. All-NULL string (Puffin NDV 0 -> 0) even with no bounds.
        let file = make_file(10, HashMap::from([(1, 10)]), HashMap::new(), HashMap::new());
        let mut stats = scan.aggregate_statistics(std::slice::from_ref(&file));
        let planner_stats = IcebergPlannerStats {
            table_ndv: HashMap::from([(1, 0)]),
            partition_stats: None,
        };
        scan.apply_planner_distinct_counts(&mut stats, &planner_stats, &[file]);
        assert_eq!(
            stats.column_statistics[0].distinct_count,
            Precision::Inexact(0)
        );

        // 4. Missing bounds: known non-null rows with NDV 0 proves all-empty (NDV 1),
        //    whereas NDV > 0 without bounds stays unknown because empty presence is unknown.
        let file = make_file(
            10,
            HashMap::from([(1, 0), (2, 0)]),
            HashMap::new(),
            HashMap::new(),
        );
        let mut stats = scan.aggregate_statistics(std::slice::from_ref(&file));
        let planner_stats = IcebergPlannerStats {
            table_ndv: HashMap::from([(1, 0), (2, 2)]),
            partition_stats: None,
        };
        scan.apply_planner_distinct_counts(&mut stats, &planner_stats, &[file]);
        assert_eq!(
            stats.column_statistics[0].distinct_count,
            Precision::Inexact(1)
        );
        assert_eq!(stats.column_statistics[1].distinct_count, Precision::Absent);

        // 5. Missing bounds AND missing null counts with NDV 0 stays unknown (all-NULL vs all-empty).
        let file = make_file(10, HashMap::new(), HashMap::new(), HashMap::new());
        let mut stats = scan.aggregate_statistics(std::slice::from_ref(&file));
        let planner_stats = IcebergPlannerStats {
            table_ndv: HashMap::from([(1, 0)]),
            partition_stats: None,
        };
        scan.apply_planner_distinct_counts(&mut stats, &planner_stats, &[file]);
        assert_eq!(stats.column_statistics[0].distinct_count, Precision::Absent);
        Ok(())
    }

    #[test]
    fn avro_partition_stats_falls_back_on_later_batch_fixed_decode_error()
    -> datafusion::common::Result<()> {
        use datafusion::arrow::array::FixedSizeBinaryArray;
        use datafusion::arrow::datatypes::Field as ArrowField;

        let schema = Schema::builder()
            .with_schema_id(0)
            .with_fields([
                Arc::new(NestedField::required(
                    1,
                    "k",
                    Type::Primitive(PrimitiveType::Int),
                )),
                Arc::new(NestedField::optional(
                    2,
                    "fx",
                    Type::Primitive(PrimitiveType::Fixed(4)),
                )),
            ])
            .build()
            .expect("schema");
        let spec = PartitionSpec::builder()
            .with_spec_id(0)
            .add_field_with_id(1, 1000, "k", Transform::Identity)
            .add_field_with_id(2, 1001, "fx", Transform::Identity)
            .build();
        let mut scan = IcebergScan::new(
            "memory:///avro_fixed_fallback/",
            schema,
            test_snapshot(1),
            vec![spec],
            0,
        )?;
        let stat_file = PartitionStatisticsFile {
            snapshot_id: 1,
            statistics_path: "metadata/part-stats.avro".into(),
            file_size_in_bytes: 100,
        };
        scan.partition_statistics_files = vec![stat_file.clone()];

        // 1025 rows: first 1024 (batch 0) have NULL fixed partition values, so the rewritten
        // FIXED-to-bytes Avro header succeeds on batch 0; row 1024 (batch 1) carries a standard
        // fixed payload whose leading byte (0x7f) fails Avro `bytes` decoding and must trigger
        // a full restart on the original Avro stream.
        let n = 1025usize;
        let part_struct_type = crate::spec::StructType::new(vec![
            Arc::new(NestedField::optional(
                1000,
                "k",
                Type::Primitive(PrimitiveType::Int),
            )),
            Arc::new(NestedField::optional(
                1001,
                "fx",
                Type::Primitive(PrimitiveType::Fixed(4)),
            )),
        ]);
        let expected_fields = stats_schema(part_struct_type.clone(), false);
        let part_fields = vec![
            Arc::new(
                ArrowField::new("k", DataType::Int32, true)
                    .with_metadata(HashMap::from([("PARQUET:field_id".into(), "1000".into())])),
            ),
            Arc::new(
                ArrowField::new("fx", DataType::FixedSizeBinary(4), true)
                    .with_metadata(HashMap::from([("PARQUET:field_id".into(), "1001".into())])),
            ),
        ];
        let mut fx_vals: Vec<Option<[u8; 4]>> = vec![None; n];
        fx_vals[n - 1] = Some([0x7f, 0x01, 0x02, 0x03]);
        let fx_array = FixedSizeBinaryArray::try_from_sparse_iter_with_size(
            fx_vals.iter().map(|v| v.as_ref().map(|b| b.as_slice())),
            4,
        )?;
        let part_struct = StructArray::new(
            part_fields.clone().into(),
            vec![
                Arc::new(Int32Array::from((0..n as i32).collect::<Vec<i32>>())),
                Arc::new(fx_array),
            ],
            None,
        );
        let arrow_schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("partition", DataType::Struct(part_fields.into()), false)
                .with_metadata(HashMap::from([("PARQUET:field_id".into(), "1".into())])),
            ArrowField::new("spec_id", DataType::Int32, false)
                .with_metadata(HashMap::from([("PARQUET:field_id".into(), "2".into())])),
            ArrowField::new("data_record_count", DataType::Int64, false)
                .with_metadata(HashMap::from([("PARQUET:field_id".into(), "3".into())])),
            ArrowField::new("data_file_count", DataType::Int32, false)
                .with_metadata(HashMap::from([("PARQUET:field_id".into(), "4".into())])),
            ArrowField::new("total_data_file_size_in_bytes", DataType::Int64, false)
                .with_metadata(HashMap::from([("PARQUET:field_id".into(), "5".into())])),
            ArrowField::new("position_delete_record_count", DataType::Int64, true)
                .with_metadata(HashMap::from([("PARQUET:field_id".into(), "6".into())])),
            ArrowField::new("position_delete_file_count", DataType::Int32, true)
                .with_metadata(HashMap::from([("PARQUET:field_id".into(), "7".into())])),
            ArrowField::new("equality_delete_record_count", DataType::Int64, true)
                .with_metadata(HashMap::from([("PARQUET:field_id".into(), "8".into())])),
            ArrowField::new("equality_delete_file_count", DataType::Int32, true)
                .with_metadata(HashMap::from([("PARQUET:field_id".into(), "9".into())])),
            ArrowField::new("total_record_count", DataType::Int64, true)
                .with_metadata(HashMap::from([("PARQUET:field_id".into(), "10".into())])),
            ArrowField::new("last_updated_at", DataType::Int64, true)
                .with_metadata(HashMap::from([("PARQUET:field_id".into(), "11".into())])),
            ArrowField::new("last_updated_snapshot_id", DataType::Int64, true)
                .with_metadata(HashMap::from([("PARQUET:field_id".into(), "12".into())])),
        ]));
        let batch = RecordBatch::try_new(
            arrow_schema,
            vec![
                Arc::new(part_struct),
                Arc::new(Int32Array::from(vec![0; n])),
                Arc::new(Int64Array::from(vec![10; n])),
                Arc::new(Int32Array::from(vec![1; n])),
                Arc::new(Int64Array::from(vec![100; n])),
                Arc::new(Int64Array::from(vec![None; n])),
                Arc::new(Int32Array::from(vec![None; n])),
                Arc::new(Int64Array::from(vec![None; n])),
                Arc::new(Int32Array::from(vec![None; n])),
                Arc::new(Int64Array::from(vec![None; n])),
                Arc::new(Int64Array::from(vec![None; n])),
                Arc::new(Int64Array::from(vec![None; n])),
            ],
        )?;
        let avro_bytes = Bytes::from(partition_stats_avro::write(
            &batch,
            &expected_fields,
            &part_struct_type,
            8 * 1024 * 1024,
        )?);
        // Sanity check: the physical-header rewrite does apply to this standard Avro file.
        assert!(
            crate::spec::manifest::stats_avro_physical_header(&avro_bytes)
                .expect("header rewrite")
                .is_some()
        );

        let summary = scan
            .parse_partition_stats_bytes(&stat_file, avro_bytes, &[])
            .expect("falls back cleanly to original Avro stream on batch 1 error");
        assert_eq!(summary.matching_partitions, n);
        assert_eq!(summary.estimated_live_records, (n as u64) * 10);
        let fx_stats = summary.identity_column_stats.get(&2).expect("fx stats");
        assert_eq!(fx_stats.distinct_count, 1);
        assert_eq!(fx_stats.null_count, ((n - 1) as u64) * 10);
        Ok(())
    }

    #[test]
    fn scale_ndv_for_survival_matches_yao_and_cardenas_boundaries() {
        // Boundary conditions
        assert_eq!(scale_ndv_for_survival(0, 1000, 500), 0);
        assert_eq!(scale_ndv_for_survival(500, 1000, 0), 0);
        assert_eq!(scale_ndv_for_survival(500, 0, 500), 0);
        assert_eq!(scale_ndv_for_survival(500, 1000, 1000), 500);
        assert_eq!(scale_ndv_for_survival(500, 1000, 1200), 500);
        assert_eq!(scale_ndv_for_survival(1, 1000, 1), 1);

        // Unique key (D == N): exact linear survival
        assert_eq!(scale_ndv_for_survival(1000, 1000, 900), 900);
        assert_eq!(scale_ndv_for_survival(1000, 1000, 500), 500);

        // Multiplicity m = 2: 500 * (1 - 100*99 / (1000*999)) = 495.045 -> 495
        assert_eq!(scale_ndv_for_survival(500, 1000, 900), 495);
        // Multiplicity m = 2 at 50% survival: 500 * (1 - 500*499 / (1000*999)) = 375.125 -> 375
        assert_eq!(scale_ndv_for_survival(500, 1000, 500), 375);

        // Low cardinality (m = 250): deleting 100 or 500 rows leaves all 4 distinct values intact
        assert_eq!(scale_ndv_for_survival(4, 1000, 900), 4);
        assert_eq!(scale_ndv_for_survival(4, 1000, 500), 4);

        // Large-scale Stirling regime (N > 1e6)
        assert_eq!(
            scale_ndv_for_survival(10_000_000, 10_000_000, 8_000_000),
            8_000_000
        );
        let large_m2 = scale_ndv_for_survival(5_000_000, 10_000_000, 5_000_000);
        assert!((3_749_990..=3_750_010).contains(&large_m2), "{large_m2}");
        assert_eq!(scale_ndv_for_survival(100, 10_000_000, 8_000_000), 100);

        // Large-scale Cardenas regime (tiny survival rate k << N, k/D = 0.5 -> ~3935)
        let cardenas = scale_ndv_for_survival(10_000, 10_000_000, 5_000);
        assert!((3_930..=3_940).contains(&cardenas), "{cardenas}");

        // Large-scale boundary regime (b < 20, small deleted count)
        let small_del = scale_ndv_for_survival(6_666_667, 10_000_000, 9_999_998);
        assert!((6_666_665..=6_666_667).contains(&small_del), "{small_del}");

        // Monotonicity in live_rows
        let mut prev = 0;
        for live in (0..=1000).step_by(50) {
            let scaled = scale_ndv_for_survival(500, 1000, live);
            assert!(
                scaled >= prev,
                "non-monotonic at live={live}: {scaled} < {prev}"
            );
            assert!(scaled <= live.min(500));
            prev = scaled;
        }
    }

    #[tokio::test]
    async fn load_table_ndv_ancestor_fallback_drift_operations_mor_scaling_and_expiration()
    -> datafusion::common::Result<()> {
        let schema = Schema::builder()
            .with_schema_id(1)
            .with_fields([
                Arc::new(NestedField::optional(
                    1,
                    "id",
                    Type::Primitive(PrimitiveType::Int),
                )),
                Arc::new(NestedField::optional(
                    2,
                    "pair",
                    Type::Primitive(PrimitiveType::Int),
                )),
                Arc::new(NestedField::optional(
                    3,
                    "cat",
                    Type::Primitive(PrimitiveType::String),
                )),
            ])
            .build()
            .expect("schema");

        let make_snap =
            |id: i64, parent: Option<i64>, op: Operation, props: &[(&str, &str)]| -> Snapshot {
                let mut summary = Summary::new(op)
                    .with_property("total-position-deletes", "0")
                    .with_property("total-equality-deletes", "0");
                for &(k, v) in props {
                    summary = summary.with_property(k, v);
                }
                let mut builder = Snapshot::builder()
                    .with_snapshot_id(id)
                    .with_sequence_number(id)
                    .with_timestamp_ms(id * 1000)
                    .with_manifest_list(format!("memory:///t/metadata/snap-{id}.avro"))
                    .with_summary(summary)
                    .with_schema_id(1);
                if let Some(p) = parent {
                    builder = builder.with_parent_snapshot_id(p);
                }
                builder.build().expect("snapshot")
            };

        let make_stats_file = |file_snap: i64, blob_snap: i64, path: &str| StatisticsFile {
            snapshot_id: file_snap,
            statistics_path: path.into(),
            file_size_in_bytes: 100,
            file_footer_size_in_bytes: 40,
            key_metadata: None,
            blob_metadata: vec![
                BlobMetadata {
                    r#type: THETA_SKETCH_BLOB_TYPE.into(),
                    snapshot_id: blob_snap,
                    sequence_number: blob_snap,
                    fields: vec![1],
                    properties: HashMap::from([("ndv".into(), "1000".into())]),
                },
                BlobMetadata {
                    r#type: THETA_SKETCH_BLOB_TYPE.into(),
                    snapshot_id: blob_snap,
                    sequence_number: blob_snap,
                    fields: vec![2],
                    properties: HashMap::from([("ndv".into(), "500".into())]),
                },
                BlobMetadata {
                    r#type: THETA_SKETCH_BLOB_TYPE.into(),
                    snapshot_id: blob_snap,
                    sequence_number: blob_snap,
                    fields: vec![3],
                    properties: HashMap::from([("ndv".into(), "4".into())]),
                },
            ],
        };

        let state_with =
            |stats_config: IcebergStatisticsConfig| {
                SessionStateBuilder::new()
                    .with_config(SessionConfig::new().with_extension(Arc::new(
                        IcebergStatisticsSessionConfig::new(stats_config),
                    )))
                    .build()
            };

        let table_url = Url::parse("memory:///t/").expect("url");
        let store = Arc::new(InMemory::new());
        let store_ctx = StoreContext::new(store.clone(), &table_url)?;

        // S1: 1000 rows (stats computed here)
        let s1 = make_snap(1, None, Operation::Append, &[("total-records", "1000")]);
        // S2: Append +80 rows (8% drift <= 10% default)
        let s2 = make_snap(
            2,
            Some(1),
            Operation::Append,
            &[("total-records", "1080"), ("added-records", "80")],
        );
        // S3: Replace (compaction of S2 -> 0 logical churn)
        let s3 = make_snap(3, Some(2), Operation::Replace, &[("total-records", "1080")]);
        // S4: Append +70 rows (cumulative 150 / 1000 = 15% > 10% default, <= 20% custom)
        let s4 = make_snap(
            4,
            Some(3),
            Operation::Append,
            &[("total-records", "1150"), ("added-records", "70")],
        );
        // S5: Overwrite of S1 (same row count, blocked by default operations)
        let s5 = make_snap(
            5,
            Some(1),
            Operation::Overwrite,
            &[
                ("total-records", "1000"),
                ("added-records", "50"),
                ("deleted-records", "50"),
            ],
        );
        // S6: V3 DV MoR Delete on S1 (100 position deletes -> 900 live rows, 10% drift)
        let s6 = make_snap(
            6,
            Some(1),
            Operation::Delete,
            &[
                ("total-records", "1000"),
                ("total-delete-files", "1"),
                ("total-position-deletes", "100"),
                ("added-position-deletes", "100"),
                ("added-delete-files", "1"),
                ("added-dvs", "1"),
            ],
        );
        // S7: MoR Delete on S1 with equality deletes -> blocked conservatively
        let s7 = make_snap(
            7,
            Some(1),
            Operation::Delete,
            &[
                ("total-records", "1000"),
                ("total-equality-deletes", "5"),
                ("added-equality-deletes", "5"),
            ],
        );

        let all_snaps: HashMap<i64, Snapshot> = [&s1, &s2, &s3, &s4, &s5, &s6, &s7]
            .into_iter()
            .map(|s| (s.snapshot_id(), s.clone()))
            .collect();

        let build_scan =
            |snap: &Snapshot, snaps: &HashMap<i64, Snapshot>, stats_files: Vec<StatisticsFile>| {
                let mut scan = IcebergScan::new(
                    "memory:///t/",
                    schema.clone(),
                    snap.clone(),
                    vec![PartitionSpec::unpartitioned_spec()],
                    0,
                )
                .expect("scan");
                scan.snapshots = Arc::new(snaps.clone());
                scan.statistics_files = stats_files;
                scan
            };

        let s1_stats = vec![make_stats_file(1, 1, "metadata/s1.stats")];
        let default_state = state_with(IcebergStatisticsConfig::default());

        // 1. S3 (Replace -> Append 8% -> S1): within default 10% drift -> inherits S1 NDV!
        let scan_s3 = build_scan(&s3, &all_snaps, s1_stats.clone());
        assert_eq!(
            scan_s3.load_table_ndv(&default_state, &store_ctx).await,
            HashMap::from([(1, 1000), (2, 500), (3, 4)])
        );

        // 2. S4 (15% cumulative drift): rejected under default 10%, accepted when raised to 20%
        let scan_s4 = build_scan(&s4, &all_snaps, s1_stats.clone());
        assert!(
            scan_s4
                .load_table_ndv(&default_state, &store_ctx)
                .await
                .is_empty()
        );
        let drift20_state = state_with(IcebergStatisticsConfig {
            puffin_ndv_max_row_drift: 0.20,
            ..IcebergStatisticsConfig::default()
        });
        assert_eq!(
            scan_s4.load_table_ndv(&drift20_state, &store_ctx).await,
            HashMap::from([(1, 1000), (2, 500), (3, 4)])
        );
        // Empty fallback operations disables ancestor fallback completely.
        let strict_state = state_with(IcebergStatisticsConfig {
            puffin_ndv_max_row_drift: 0.20,
            puffin_ndv_fallback_operations: vec![],
            ..IcebergStatisticsConfig::default()
        });
        assert!(
            scan_s4
                .load_table_ndv(&strict_state, &store_ctx)
                .await
                .is_empty()
        );

        // 3. S5 (Overwrite): blocked by default, allowed when overwrite is enabled + drift allows churn=100 (10%)
        let scan_s5 = build_scan(&s5, &all_snaps, s1_stats.clone());
        assert!(
            scan_s5
                .load_table_ndv(&default_state, &store_ctx)
                .await
                .is_empty()
        );
        let allow_overwrite = state_with(IcebergStatisticsConfig {
            puffin_ndv_fallback_operations: vec![
                IcebergFallbackOperation::Append,
                IcebergFallbackOperation::Replace,
                IcebergFallbackOperation::Delete,
                IcebergFallbackOperation::Overwrite,
            ],
            ..IcebergStatisticsConfig::default()
        });
        assert_eq!(
            scan_s5.load_table_ndv(&allow_overwrite, &store_ctx).await,
            HashMap::from([(1, 1000), (2, 500), (3, 4)])
        );

        // 4. S6 (V3 DV MoR position delete 100/1000 -> 90% survival): Yao/Cardenas NDV scaling!
        let mut scan_s6 = build_scan(&s6, &all_snaps, s1_stats.clone());
        scan_s6.format_version = FormatVersion::V3;
        assert_eq!(
            scan_s6.load_table_ndv(&default_state, &store_ctx).await,
            HashMap::from([(1, 900), (2, 495), (3, 4)])
        );

        // 5. S7 (added equality deletes): conservatively rejected
        let scan_s7 = build_scan(&s7, &all_snaps, s1_stats.clone());
        assert!(
            scan_s7
                .load_table_ndv(&default_state, &store_ctx)
                .await
                .is_empty()
        );

        // 6. Expired source snapshot stand-in: S1 expired, S8 (Replace, parent=1) has carried-forward
        //    StatisticsFile(8) with blob.snapshot_id = 1. Must NOT drop to empty!
        let s8 = make_snap(8, Some(1), Operation::Replace, &[("total-records", "1000")]);
        let expired_snaps = HashMap::from([(8, s8.clone())]);
        let scan_s8 = build_scan(
            &s8,
            &expired_snaps,
            vec![make_stats_file(8, 1, "metadata/s8.stats")],
        );
        assert_eq!(
            scan_s8.load_table_ndv(&default_state, &store_ctx).await,
            HashMap::from([(1, 1000), (2, 500), (3, 4)])
        );

        // 7. Expired parent S1 when StatisticsFile(1) is still present and S6 (V3 DV MoR Delete,
        //    parent=1) carries delta summary properties: infers parent live rows and scales NDV!
        let expired_parent_snaps = HashMap::from([(6, s6.clone())]);
        let mut scan_s6_expired_parent = build_scan(&s6, &expired_parent_snaps, s1_stats);
        scan_s6_expired_parent.format_version = FormatVersion::V3;
        assert_eq!(
            scan_s6_expired_parent
                .load_table_ndv(&default_state, &store_ctx)
                .await,
            HashMap::from([(1, 900), (2, 495), (3, 4)])
        );

        Ok(())
    }

    #[test]
    fn yao_ln_p0_stirling_small_delete_regime_matches_exact() {
        // Exact integer-multiplicity check using falling-factorial log-ratio (zero cancellation):
        // P0 = prod_{j=0..m-1} (b - j) / (n - j).
        let mut checked = 0usize;
        for n in [1_441_440.0_f64, 3_603_600.0, 10_810_800.0] {
            for b in [5usize, 10, 15, 19] {
                let k = n - (b as f64);
                for m_int in 2..b {
                    if !(n as usize).is_multiple_of(m_int) {
                        continue;
                    }
                    let d = n / (m_int as f64);
                    let c = (b - m_int) as f64;
                    if c <= 0.0 || c >= 10.0 {
                        continue;
                    }
                    let exact: f64 = (0..m_int)
                        .map(|j| (((b - j) as f64) / (n - (j as f64))).ln())
                        .sum();
                    let approx = yao_ln_p0(n, k, d);
                    let err = (approx - exact).abs();
                    assert!(
                        err < 1e-11,
                        "Stirling error too large for n={n}, b={b}, m={m_int}: approx={approx}, exact={exact}, err={err}"
                    );
                    checked += 1;
                }
            }
        }
        assert!(
            checked > 50,
            "expected >50 small-delete cases, got {checked}"
        );

        // Non-integer multiplicity check near the N = 1e6 threshold against Lanczos ln_gamma.
        let n = 1_000_001.0_f64;
        for b in [5.0_f64, 10.0, 15.0, 19.0] {
            let k = n - b;
            for m_int in 2..(b as usize) {
                let d = (n / (m_int as f64)).round();
                let m = n / d;
                let c = n - m - k;
                if c <= 0.0 || c >= 10.0 {
                    continue;
                }
                let a = n - m;
                let exact =
                    ln_gamma(a + 1.0) + ln_gamma(b + 1.0) - ln_gamma(n + 1.0) - ln_gamma(c + 1.0);
                let approx = yao_ln_p0(n, k, d);
                let err = (approx - exact).abs();
                assert!(
                    err < 1e-7,
                    "Stirling error too large for n={n}, b={b}, d={d}: approx={approx}, exact={exact}, err={err}"
                );
            }
        }
    }

    #[tokio::test]
    async fn load_table_ndv_dangling_pos_deletes_equality_deletes_strict_carried_forward_and_empty_parent()
    -> datafusion::common::Result<()> {
        let schema = Schema::builder()
            .with_schema_id(1)
            .with_fields([
                Arc::new(NestedField::optional(
                    1,
                    "id",
                    Type::Primitive(PrimitiveType::Int),
                )),
                Arc::new(NestedField::optional(
                    2,
                    "cat",
                    Type::Primitive(PrimitiveType::String),
                )),
            ])
            .build()
            .map_err(|e| DataFusionError::Internal(e.to_string()))?;

        let make_snap = |id: i64,
                         parent: Option<i64>,
                         op: Operation,
                         props: &[(&str, &str)]|
         -> datafusion::common::Result<Snapshot> {
            let mut summary = Summary::new(op)
                .with_property("total-position-deletes", "0")
                .with_property("total-equality-deletes", "0");
            for &(k, v) in props {
                summary = summary.with_property(k, v);
            }
            let mut builder = Snapshot::builder()
                .with_snapshot_id(id)
                .with_sequence_number(id)
                .with_timestamp_ms(id * 1000)
                .with_manifest_list(format!("memory:///t2/metadata/snap-{id}.avro"))
                .with_summary(summary)
                .with_schema_id(1);
            if let Some(p) = parent {
                builder = builder.with_parent_snapshot_id(p);
            }
            builder
                .build()
                .map_err(|e| DataFusionError::Internal(e.to_string()))
        };

        let make_stats =
            |file_snap: i64, blob_snap: i64, id_ndv: u64, cat_ndv: u64| StatisticsFile {
                snapshot_id: file_snap,
                statistics_path: format!("metadata/s{file_snap}.stats"),
                file_size_in_bytes: 100,
                file_footer_size_in_bytes: 40,
                key_metadata: None,
                blob_metadata: vec![
                    BlobMetadata {
                        r#type: THETA_SKETCH_BLOB_TYPE.into(),
                        snapshot_id: blob_snap,
                        sequence_number: blob_snap,
                        fields: vec![1],
                        properties: HashMap::from([("ndv".into(), id_ndv.to_string())]),
                    },
                    BlobMetadata {
                        r#type: THETA_SKETCH_BLOB_TYPE.into(),
                        snapshot_id: blob_snap,
                        sequence_number: blob_snap,
                        fields: vec![2],
                        properties: HashMap::from([("ndv".into(), cat_ndv.to_string())]),
                    },
                ],
            };

        let state_with =
            |stats_config: IcebergStatisticsConfig| {
                SessionStateBuilder::new()
                    .with_config(SessionConfig::new().with_extension(Arc::new(
                        IcebergStatisticsSessionConfig::new(stats_config),
                    )))
                    .build()
            };

        let table_url =
            Url::parse("memory:///t2/").map_err(|e| DataFusionError::Internal(e.to_string()))?;
        let store_ctx = StoreContext::new(Arc::new(InMemory::new()), &table_url)?;

        let build_scan = |snap: &Snapshot,
                          snaps: &[&Snapshot],
                          stats_files: Vec<StatisticsFile>|
         -> datafusion::common::Result<IcebergScan> {
            let mut scan = IcebergScan::new(
                "memory:///t2/",
                schema.clone(),
                snap.clone(),
                vec![PartitionSpec::unpartitioned_spec()],
                0,
            )?;
            scan.snapshots = Arc::new(
                snaps
                    .iter()
                    .map(|s| (s.snapshot_id(), (*s).clone()))
                    .collect(),
            );
            scan.statistics_files = stats_files;
            Ok(scan)
        };

        let default_state = state_with(IcebergStatisticsConfig::default());
        let drift65_state = state_with(IcebergStatisticsConfig {
            puffin_ndv_max_row_drift: 0.65,
            ..IcebergStatisticsConfig::default()
        });
        let strict_state = state_with(IcebergStatisticsConfig {
            puffin_ndv_fallback_operations: vec![],
            ..IcebergStatisticsConfig::default()
        });
        let append_only_state = state_with(IcebergStatisticsConfig {
            puffin_ndv_fallback_operations: vec![IcebergFallbackOperation::Append],
            ..IcebergStatisticsConfig::default()
        });

        // 1. Dangling V2 position deletes (<50% delete): 5% delete + Replace keeping dangling pos-del.
        let s1 = make_snap(1, None, Operation::Append, &[("total-records", "1000")])?;
        let s2 = make_snap(
            2,
            Some(1),
            Operation::Delete,
            &[
                ("total-records", "1000"),
                ("total-position-deletes", "50"),
                ("added-position-deletes", "50"),
            ],
        )?;
        let s3 = make_snap(
            3,
            Some(2),
            Operation::Replace,
            &[
                ("total-records", "950"),
                ("total-position-deletes", "50"),
                ("deleted-records", "1000"),
                ("added-records", "950"),
            ],
        )?;
        let s3_clean = make_snap(
            4,
            Some(3),
            Operation::Replace,
            &[
                ("total-records", "950"),
                ("total-position-deletes", "0"),
                ("removed-position-deletes", "50"),
            ],
        )?;
        let scan_dangling_5pct =
            build_scan(&s3, &[&s1, &s2, &s3], vec![make_stats(1, 1, 1000, 4)])?;
        assert_eq!(
            scan_dangling_5pct
                .load_table_ndv(&default_state, &store_ctx)
                .await,
            HashMap::from([(1, 950), (2, 4)])
        );
        let scan_cleaned_5pct = build_scan(
            &s3_clean,
            &[&s1, &s2, &s3, &s3_clean],
            vec![make_stats(1, 1, 1000, 4)],
        )?;
        assert_eq!(
            scan_cleaned_5pct
                .load_table_ndv(&default_state, &store_ctx)
                .await,
            HashMap::from([(1, 950), (2, 4)])
        );

        // 2. Dangling V2 position deletes (>50% delete -> total_records < position_deletes) +
        //    post-compaction Append (both with parent intact and with Replace parent expired).
        let d60 = make_snap(
            12,
            Some(1),
            Operation::Delete,
            &[
                ("total-records", "1000"),
                ("total-position-deletes", "600"),
                ("added-position-deletes", "600"),
            ],
        )?;
        let r60 = make_snap(
            13,
            Some(12),
            Operation::Replace,
            &[
                ("total-records", "400"),
                ("total-position-deletes", "600"),
                ("deleted-records", "1000"),
                ("added-records", "400"),
            ],
        )?;
        let a40 = make_snap(
            14,
            Some(13),
            Operation::Append,
            &[
                ("total-records", "440"),
                ("total-position-deletes", "600"),
                ("added-records", "40"),
            ],
        )?;
        let scan_dangling_60pct =
            build_scan(&r60, &[&s1, &d60, &r60], vec![make_stats(1, 1, 1000, 4)])?;
        assert_eq!(
            scan_dangling_60pct
                .load_table_ndv(&drift65_state, &store_ctx)
                .await,
            HashMap::from([(1, 400), (2, 4)])
        );
        // Post-compaction Append +40 on 400 live rows (10% drift) with Stats(13) works even when
        // "replace" is excluded from fallback operations or when Replace's parent is expired.
        let scan_post_append = build_scan(
            &a40,
            &[&s1, &d60, &r60, &a40],
            vec![make_stats(13, 13, 400, 4)],
        )?;
        assert_eq!(
            scan_post_append
                .load_table_ndv(&append_only_state, &store_ctx)
                .await,
            HashMap::from([(1, 400), (2, 4)])
        );
        let scan_post_append_expired_parent =
            build_scan(&a40, &[&r60, &a40], vec![make_stats(13, 13, 400, 4)])?;
        assert_eq!(
            scan_post_append_expired_parent
                .load_table_ndv(&default_state, &store_ctx)
                .await,
            HashMap::from([(1, 400), (2, 4)])
        );
        // If Replace's parent is expired and Replace lacks delta properties, refuse ambiguous drift.
        let r60_no_delta = make_snap(
            15,
            Some(12),
            Operation::Replace,
            &[("total-records", "400"), ("total-position-deletes", "600")],
        )?;
        let a40_after_no_delta = make_snap(
            16,
            Some(15),
            Operation::Append,
            &[
                ("total-records", "440"),
                ("total-position-deletes", "600"),
                ("added-records", "40"),
            ],
        )?;
        let scan_ambiguous = build_scan(
            &a40_after_no_delta,
            &[&r60_no_delta, &a40_after_no_delta],
            vec![make_stats(15, 15, 400, 4)],
        )?;
        assert!(
            scan_ambiguous
                .load_table_ndv(&default_state, &store_ctx)
                .await
                .is_empty()
        );

        // 3. Active equality deletes block non-Replace fallback (both present and expired parent),
        //    while pure Replace remains valid.
        let eq1 = make_snap(
            21,
            None,
            Operation::Delete,
            &[("total-records", "1000"), ("total-equality-deletes", "1")],
        )?;
        let eq2_append = make_snap(
            22,
            Some(21),
            Operation::Append,
            &[
                ("total-records", "1100"),
                ("added-records", "100"),
                ("total-equality-deletes", "1"),
            ],
        )?;
        let eq2_replace = make_snap(
            23,
            Some(21),
            Operation::Replace,
            &[("total-records", "500"), ("total-equality-deletes", "0")],
        )?;
        let scan_eq_append = build_scan(
            &eq2_append,
            &[&eq1, &eq2_append],
            vec![make_stats(21, 21, 500, 1)],
        )?;
        assert!(
            scan_eq_append
                .load_table_ndv(&default_state, &store_ctx)
                .await
                .is_empty()
        );
        let scan_eq_append_expired = build_scan(
            &eq2_append,
            &[&eq2_append],
            vec![make_stats(21, 21, 500, 1)],
        )?;
        assert!(
            scan_eq_append_expired
                .load_table_ndv(&default_state, &store_ctx)
                .await
                .is_empty()
        );
        let scan_eq_replace = build_scan(
            &eq2_replace,
            &[&eq1, &eq2_replace],
            vec![make_stats(21, 21, 500, 1)],
        )?;
        assert_eq!(
            scan_eq_replace
                .load_table_ndv(&default_state, &store_ctx)
                .await,
            HashMap::from([(1, 500), (2, 1)])
        );

        // 4. Exact-snapshot StatisticsFile(S2) carrying forward blob(S1) works under
        //    fallback_operations=[] (before and after expiring S1) and ["append"],
        //    while rejecting a stale blob across Overwrite.
        let c1 = make_snap(31, None, Operation::Append, &[("total-records", "1000")])?;
        let c2 = make_snap(
            32,
            Some(31),
            Operation::Replace,
            &[("total-records", "1000")],
        )?;
        let c3 = make_snap(
            33,
            Some(32),
            Operation::Replace,
            &[("total-records", "1000")],
        )?;
        let c4_append = make_snap(
            34,
            Some(33),
            Operation::Append,
            &[("total-records", "1050"), ("added-records", "50")],
        )?;
        let scan_strict_before_expire =
            build_scan(&c2, &[&c1, &c2], vec![make_stats(32, 31, 1000, 4)])?;
        assert_eq!(
            scan_strict_before_expire
                .load_table_ndv(&strict_state, &store_ctx)
                .await,
            HashMap::from([(1, 1000), (2, 4)])
        );
        let carried = make_stats(33, 31, 1000, 4);
        let unverified = build_scan(&c3, &[&c3], vec![carried.clone()])?;
        assert!(
            unverified
                .load_table_ndv(&strict_state, &store_ctx)
                .await
                .is_empty()
        );
        let scan_strict_after_expire = build_scan(&c3, &[&c2, &c3], vec![carried])?;
        assert_eq!(
            scan_strict_after_expire
                .load_table_ndv(&strict_state, &store_ctx)
                .await,
            HashMap::from([(1, 1000), (2, 4)])
        );
        let scan_append_only = build_scan(
            &c4_append,
            &[&c1, &c2, &c3, &c4_append],
            vec![make_stats(33, 31, 1000, 4)],
        )?;
        assert_eq!(
            scan_append_only
                .load_table_ndv(&append_only_state, &store_ctx)
                .await,
            HashMap::from([(1, 1000), (2, 4)])
        );
        let ov1 = make_snap(
            41,
            Some(31),
            Operation::Overwrite,
            &[
                ("total-records", "1000"),
                ("added-records", "500"),
                ("deleted-records", "500"),
            ],
        )?;
        let ov2 = make_snap(
            42,
            Some(41),
            Operation::Replace,
            &[("total-records", "1000")],
        )?;
        let scan_stale_blob =
            build_scan(&ov2, &[&c1, &ov1, &ov2], vec![make_stats(42, 31, 1000, 4)])?;
        assert!(
            scan_stale_blob
                .load_table_ndv(&default_state, &store_ctx)
                .await
                .is_empty()
        );

        // 5. Empty parent snapshot (0 rows, ndv=0) is never inherited into a non-empty snapshot.
        let e0 = make_snap(50, None, Operation::Append, &[("total-records", "0")])?;
        let e1 = make_snap(
            51,
            Some(50),
            Operation::Append,
            &[("total-records", "1"), ("added-records", "1")],
        )?;
        let high_drift_state = state_with(IcebergStatisticsConfig {
            puffin_ndv_max_row_drift: 5.0,
            ..IcebergStatisticsConfig::default()
        });
        let scan_empty_parent = build_scan(&e1, &[&e0, &e1], vec![make_stats(50, 50, 0, 0)])?;
        assert!(
            scan_empty_parent
                .load_table_ndv(&high_drift_state, &store_ctx)
                .await
                .is_empty()
        );

        Ok(())
    }

    #[tokio::test]
    async fn load_table_ndv_rejects_ambiguous_dangling_pos_deletes_and_unbounded_overwrite()
    -> datafusion::common::Result<()> {
        let schema = Schema::builder()
            .with_schema_id(1)
            .with_fields([
                Arc::new(NestedField::optional(
                    1,
                    "id",
                    Type::Primitive(PrimitiveType::Int),
                )),
                Arc::new(NestedField::optional(
                    2,
                    "cat",
                    Type::Primitive(PrimitiveType::String),
                )),
            ])
            .build()
            .map_err(|e| DataFusionError::Internal(e.to_string()))?;

        let make_raw_snap = |id: i64,
                             parent: Option<i64>,
                             op: Operation,
                             props: &[(&str, &str)]|
         -> datafusion::common::Result<Snapshot> {
            let mut summary = Summary::new(op);
            for &(k, v) in props {
                summary = summary.with_property(k, v);
            }
            let mut builder = Snapshot::builder()
                .with_snapshot_id(id)
                .with_sequence_number(id)
                .with_timestamp_ms(id * 1000)
                .with_manifest_list(format!("memory:///t3/metadata/snap-{id}.avro"))
                .with_summary(summary)
                .with_schema_id(1);
            if let Some(p) = parent {
                builder = builder.with_parent_snapshot_id(p);
            }
            builder
                .build()
                .map_err(|e| DataFusionError::Internal(e.to_string()))
        };

        let make_snap = |id: i64,
                         parent: Option<i64>,
                         op: Operation,
                         props: &[(&str, &str)]|
         -> datafusion::common::Result<Snapshot> {
            let mut with_defaults = vec![
                ("total-position-deletes", "0"),
                ("total-equality-deletes", "0"),
            ];
            with_defaults.extend_from_slice(props);
            make_raw_snap(id, parent, op, &with_defaults)
        };

        let make_stats =
            |file_snap: i64, blob_snap: i64, id_ndv: u64, cat_ndv: u64| StatisticsFile {
                snapshot_id: file_snap,
                statistics_path: format!("metadata/s{file_snap}.stats"),
                file_size_in_bytes: 100,
                file_footer_size_in_bytes: 40,
                key_metadata: None,
                blob_metadata: vec![
                    BlobMetadata {
                        r#type: THETA_SKETCH_BLOB_TYPE.into(),
                        snapshot_id: blob_snap,
                        sequence_number: blob_snap,
                        fields: vec![1],
                        properties: HashMap::from([("ndv".into(), id_ndv.to_string())]),
                    },
                    BlobMetadata {
                        r#type: THETA_SKETCH_BLOB_TYPE.into(),
                        snapshot_id: blob_snap,
                        sequence_number: blob_snap,
                        fields: vec![2],
                        properties: HashMap::from([("ndv".into(), cat_ndv.to_string())]),
                    },
                ],
            };

        let state_with =
            |stats_config: IcebergStatisticsConfig| {
                SessionStateBuilder::new()
                    .with_config(SessionConfig::new().with_extension(Arc::new(
                        IcebergStatisticsSessionConfig::new(stats_config),
                    )))
                    .build()
            };

        let table_url =
            Url::parse("memory:///t3/").map_err(|e| DataFusionError::Internal(e.to_string()))?;
        let store_ctx = StoreContext::new(Arc::new(InMemory::new()), &table_url)?;

        let build_scan = |snap: &Snapshot,
                          snaps: &[Snapshot],
                          stats_files: Vec<StatisticsFile>|
         -> datafusion::common::Result<IcebergScan> {
            let mut scan = IcebergScan::new(
                "memory:///t3/",
                schema.clone(),
                snap.clone(),
                vec![PartitionSpec::unpartitioned_spec()],
                0,
            )?;
            scan.snapshots = Arc::new(snaps.iter().map(|s| (s.snapshot_id(), s.clone())).collect());
            scan.statistics_files = stats_files;
            Ok(scan)
        };

        let default_state = state_with(IcebergStatisticsConfig::default());
        let append_only_state = state_with(IcebergStatisticsConfig {
            puffin_ndv_fallback_operations: vec![IcebergFallbackOperation::Append],
            ..IcebergStatisticsConfig::default()
        });
        let overwrite_zero_drift_state = state_with(IcebergStatisticsConfig {
            puffin_ndv_max_row_drift: 0.0,
            puffin_ndv_fallback_operations: vec![IcebergFallbackOperation::Overwrite],
            ..IcebergStatisticsConfig::default()
        });

        // 1. Shared V2 position deletes + whole-file DELETE dropping data files creates newly
        //    dangling deletes: refuse both fallback across the drop and post-stats MoR scaling,
        //    while exact-snapshot stats remain readable.
        let s1 = make_snap(
            1,
            None,
            Operation::Append,
            &[("total-records", "2000"), ("added-records", "2000")],
        )?;
        let s2 = make_snap(
            2,
            Some(1),
            Operation::Delete,
            &[
                ("total-records", "2000"),
                ("total-position-deletes", "910"),
                ("added-position-deletes", "910"),
            ],
        )?;
        let s3 = make_snap(
            3,
            Some(2),
            Operation::Delete,
            &[
                ("total-records", "1000"),
                ("total-position-deletes", "910"),
                ("deleted-records", "1000"),
            ],
        )?;
        let s4 = make_snap(
            4,
            Some(3),
            Operation::Delete,
            &[
                ("total-records", "1000"),
                ("total-position-deletes", "915"),
                ("added-position-deletes", "5"),
            ],
        )?;
        let scan_exact_s3 = build_scan(
            &s3,
            &[s1.clone(), s2.clone(), s3.clone()],
            vec![make_stats(3, 3, 990, 4)],
        )?;
        assert_eq!(
            scan_exact_s3
                .load_table_ndv(&default_state, &store_ctx)
                .await,
            HashMap::from([(1, 990), (2, 4)])
        );
        let scan_post_drop_mor = build_scan(
            &s4,
            &[s1.clone(), s2.clone(), s3.clone(), s4.clone()],
            vec![make_stats(3, 3, 990, 4)],
        )?;
        assert!(
            scan_post_drop_mor
                .load_table_ndv(&default_state, &store_ctx)
                .await
                .is_empty()
        );
        let scan_across_drop = build_scan(
            &s3,
            &[s1.clone(), s2.clone(), s3.clone()],
            vec![make_stats(1, 1, 2000, 4)],
        )?;
        assert!(
            scan_across_drop
                .load_table_ndv(&default_state, &store_ctx)
                .await
                .is_empty()
        );
        // Expired parent of a data-file-dropping Delete with active position deletes is also rejected.
        let scan_expired_drop = build_scan(
            &s3,
            std::slice::from_ref(&s3),
            vec![make_stats(2, 2, 1090, 4)],
        )?;
        assert!(
            scan_expired_drop
                .load_table_ndv(&default_state, &store_ctx)
                .await
                .is_empty()
        );

        // 2a. Expired ancestry at Append after Replace with dangling deletes (< 50% of total_records).
        let exp_a1 = make_snap(
            20,
            Some(19),
            Operation::Append,
            &[
                ("total-records", "650"),
                ("total-position-deletes", "400"),
                ("added-records", "50"),
            ],
        )?;
        let exp_a2 = make_snap(
            21,
            Some(20),
            Operation::Delete,
            &[
                ("total-records", "650"),
                ("total-position-deletes", "425"),
                ("added-position-deletes", "25"),
            ],
        )?;
        let scan_exp_append = build_scan(
            &exp_a2,
            &[exp_a1, exp_a2.clone()],
            vec![make_stats(20, 20, 650, 4)],
        )?;
        assert!(
            scan_exp_append
                .load_table_ndv(&default_state, &store_ctx)
                .await
                .is_empty()
        );

        // 2b. Expired ancestry at second Replace carrying delta properties with dangling deletes.
        let exp_r1 = make_snap(
            30,
            Some(29),
            Operation::Replace,
            &[
                ("total-records", "600"),
                ("total-position-deletes", "400"),
                ("deleted-records", "600"),
                ("added-records", "600"),
            ],
        )?;
        let exp_r2 = make_snap(
            31,
            Some(30),
            Operation::Delete,
            &[
                ("total-records", "600"),
                ("total-position-deletes", "420"),
                ("added-position-deletes", "20"),
            ],
        )?;
        let scan_exp_replace = build_scan(
            &exp_r2,
            &[exp_r1, exp_r2.clone()],
            vec![make_stats(30, 30, 600, 4)],
        )?;
        assert!(
            scan_exp_replace
                .load_table_ndv(&default_state, &store_ctx)
                .await
                .is_empty()
        );

        // 2c. No expiration, > 64 snapshots after Replace exhausting MAX_LIVE_BOUND_PEEK_STEPS.
        let mut chain = vec![
            make_snap(100, None, Operation::Append, &[("total-records", "1000")])?,
            make_snap(
                101,
                Some(100),
                Operation::Delete,
                &[
                    ("total-records", "1000"),
                    ("total-position-deletes", "400"),
                    ("added-position-deletes", "400"),
                ],
            )?,
            make_snap(
                102,
                Some(101),
                Operation::Replace,
                &[
                    ("total-records", "600"),
                    ("total-position-deletes", "400"),
                    ("deleted-records", "1000"),
                    ("added-records", "600"),
                ],
            )?,
        ];
        let mut total = 600u64;
        for step in 0..=MAX_LIVE_BOUND_PEEK_STEPS {
            let id = 103 + (step as i64);
            total += 1;
            chain.push(make_snap(
                id,
                Some(id - 1),
                Operation::Append,
                &[
                    ("total-records", &total.to_string()),
                    ("total-position-deletes", "400"),
                    ("added-records", "1"),
                ],
            )?);
        }
        let big_append_id = 103 + (MAX_LIVE_BOUND_PEEK_STEPS as i64) + 1;
        total += 100;
        chain.push(make_snap(
            big_append_id,
            Some(big_append_id - 1),
            Operation::Append,
            &[
                ("total-records", &total.to_string()),
                ("total-position-deletes", "400"),
                ("added-records", "100"),
            ],
        )?);
        let mor_del_id = big_append_id + 1;
        let mor_del = make_snap(
            mor_del_id,
            Some(big_append_id),
            Operation::Delete,
            &[
                ("total-records", &total.to_string()),
                ("total-position-deletes", "425"),
                ("added-position-deletes", "25"),
            ],
        )?;
        chain.push(mor_del.clone());
        let scan_peek_truncated = build_scan(
            &mor_del,
            &chain,
            vec![make_stats(big_append_id, big_append_id, total, 4)],
        )?;
        assert!(
            scan_peek_truncated
                .load_table_ndv(&default_state, &store_ctx)
                .await
                .is_empty()
        );

        // 2d. Peek loop resolves an expired non-Replace parent with zero position deletes
        //     when position deletes are V3 Deletion Vectors (unique positions proven).
        let p_del = make_snap(
            401,
            Some(400),
            Operation::Delete,
            &[
                ("total-records", "1000"),
                ("total-delete-files", "1"),
                ("total-position-deletes", "50"),
                ("added-position-deletes", "50"),
                ("added-delete-files", "1"),
                ("added-dvs", "1"),
            ],
        )?;
        let p_app = make_snap(
            402,
            Some(401),
            Operation::Append,
            &[
                ("total-records", "1010"),
                ("total-delete-files", "1"),
                ("total-position-deletes", "50"),
                ("added-records", "10"),
            ],
        )?;
        let mut scan_peek_expired_non_replace = build_scan(
            &p_app,
            &[p_del, p_app.clone()],
            vec![make_stats(401, 401, 950, 4)],
        )?;
        scan_peek_expired_non_replace.format_version = FormatVersion::V3;
        assert_eq!(
            scan_peek_expired_non_replace
                .load_table_ndv(&append_only_state, &store_ctx)
                .await,
            HashMap::from([(1, 950), (2, 4)])
        );

        // 3. Overwrite omitting optional added-records cannot bound churn even with max_row_drift=0.0.
        let ov_base = make_snap(500, None, Operation::Append, &[("total-records", "1000")])?;
        let ov_no_added = make_snap(
            501,
            Some(500),
            Operation::Overwrite,
            &[("total-records", "1000")],
        )?;
        let scan_ov_no_added = build_scan(
            &ov_no_added,
            &[ov_base, ov_no_added.clone()],
            vec![make_stats(500, 500, 1000, 4)],
        )?;
        assert!(
            scan_ov_no_added
                .load_table_ndv(&overwrite_zero_drift_state, &store_ctx)
                .await
                .is_empty()
        );

        // 4. Non-Replace removal of dangling position deletes is rejected across all three variants:
        //    (a) equal K data + K dangling pos deletes (zero-churn fast path / bounds_contradicted),
        //    (b) 510 data + 500 dangling pos deletes after snapshot expiration (cur pos deletes = 0),
        //    (c) simultaneous removed-position-deletes = R and added-position-deletes = A >= R.
        let d_base = make_snap(
            600,
            None,
            Operation::Append,
            &[("total-records", "1500"), ("added-records", "1500")],
        )?;
        let d_mor = make_snap(
            601,
            Some(600),
            Operation::Delete,
            &[
                ("total-records", "1500"),
                ("total-position-deletes", "500"),
                ("added-position-deletes", "500"),
            ],
        )?;
        let d_rep = make_snap(
            602,
            Some(601),
            Operation::Replace,
            &[
                ("total-records", "1000"),
                ("total-position-deletes", "500"),
                ("deleted-records", "1000"),
                ("added-records", "500"),
            ],
        )?;
        let d_drop_equal = make_snap(
            603,
            Some(602),
            Operation::Delete,
            &[
                ("total-records", "500"),
                ("total-position-deletes", "0"),
                ("deleted-records", "500"),
                ("removed-position-deletes", "500"),
            ],
        )?;
        let scan_drop_equal = build_scan(
            &d_drop_equal,
            &[
                d_base.clone(),
                d_mor.clone(),
                d_rep.clone(),
                d_drop_equal.clone(),
            ],
            vec![make_stats(602, 602, 1000, 55)],
        )?;
        assert!(
            scan_drop_equal
                .load_table_ndv(&default_state, &store_ctx)
                .await
                .is_empty()
        );

        let d_drop_510 = make_snap(
            604,
            Some(602),
            Operation::Delete,
            &[
                ("total-records", "490"),
                ("total-position-deletes", "0"),
                ("deleted-records", "510"),
                ("removed-position-deletes", "500"),
            ],
        )?;
        let scan_drop_510_expired = build_scan(
            &d_drop_510,
            &[d_rep.clone(), d_drop_510.clone()],
            vec![make_stats(602, 602, 1000, 54)],
        )?;
        assert!(
            scan_drop_510_expired
                .load_table_ndv(&default_state, &store_ctx)
                .await
                .is_empty()
        );
        let scan_drop_510_parent_expired = build_scan(
            &d_drop_510,
            std::slice::from_ref(&d_drop_510),
            vec![make_stats(602, 602, 1000, 54)],
        )?;
        assert!(
            scan_drop_510_parent_expired
                .load_table_ndv(&default_state, &store_ctx)
                .await
                .is_empty()
        );

        let d_swap_pos = make_snap(
            605,
            Some(602),
            Operation::Delete,
            &[
                ("total-records", "1000"),
                ("total-position-deletes", "500"),
                ("removed-position-deletes", "200"),
                ("added-position-deletes", "200"),
            ],
        )?;
        let scan_swap_pos = build_scan(
            &d_swap_pos,
            &[
                d_base.clone(),
                d_mor.clone(),
                d_rep.clone(),
                d_swap_pos.clone(),
            ],
            vec![make_stats(602, 602, 1000, 55)],
        )?;
        assert!(
            scan_swap_pos
                .load_table_ndv(&default_state, &store_ctx)
                .await
                .is_empty()
        );
        // Same simultaneous remove+add in the live-bound peek loop is also rejected.
        let d_swap_then_append = make_snap(
            606,
            Some(605),
            Operation::Append,
            &[
                ("total-records", "1010"),
                ("total-position-deletes", "500"),
                ("added-records", "10"),
            ],
        )?;
        let scan_swap_peek = build_scan(
            &d_swap_then_append,
            &[d_base, d_mor, d_rep, d_swap_pos, d_swap_then_append.clone()],
            vec![make_stats(605, 605, 800, 40)],
        )?;
        assert!(
            scan_swap_peek
                .load_table_ndv(&append_only_state, &store_ctx)
                .await
                .is_empty()
        );

        // 4d. Pure V3 Deletion Vector merge on live data files (removed-dvs == removed-delete-files
        //     <= added-dvs, no data files dropped) remains eligible for Yao scaling.
        let v3_base = make_snap(
            650,
            None,
            Operation::Append,
            &[("total-records", "1000"), ("added-records", "1000")],
        )?;
        let v3_del1 = make_snap(
            651,
            Some(650),
            Operation::Delete,
            &[
                ("total-records", "1000"),
                ("total-position-deletes", "100"),
                ("added-position-deletes", "100"),
                ("added-delete-files", "1"),
                ("added-dvs", "1"),
            ],
        )?;
        let v3_del2 = make_snap(
            652,
            Some(651),
            Operation::Delete,
            &[
                ("total-records", "1000"),
                ("total-position-deletes", "500"),
                ("removed-position-deletes", "100"),
                ("added-position-deletes", "500"),
                ("removed-delete-files", "1"),
                ("removed-dvs", "1"),
                ("added-delete-files", "1"),
                ("added-dvs", "1"),
            ],
        )?;
        let drift55_state = state_with(IcebergStatisticsConfig {
            puffin_ndv_max_row_drift: 0.55,
            ..IcebergStatisticsConfig::default()
        });
        let mut scan_v3_dv_merge = build_scan(
            &v3_del2,
            &[v3_base, v3_del1, v3_del2.clone()],
            vec![make_stats(650, 650, 1000, 4)],
        )?;
        scan_v3_dv_merge.format_version = FormatVersion::V3;
        assert_eq!(
            scan_v3_dv_merge
                .load_table_ndv(&drift55_state, &store_ctx)
                .await,
            HashMap::from([(1, 500), (2, 4)])
        );

        // 5. Expired StatisticsFile(S2) carrying a stale expired blob(S1) is rejected because
        //    zero Replace steps were observed from S2.
        let exp_s3 = make_snap(
            703,
            Some(702),
            Operation::Append,
            &[("total-records", "5110"), ("added-records", "10")],
        )?;
        let scan_expired_stale_blob = build_scan(
            &exp_s3,
            std::slice::from_ref(&exp_s3),
            vec![make_stats(702, 701, 100, 2)],
        )?;
        assert!(
            scan_expired_stale_blob
                .load_table_ndv(&default_state, &store_ctx)
                .await
                .is_empty()
        );

        // 6. Snapshots missing delete totals must return unknown counts on V2/V3 unless
        //    total-delete-files=0 explicitly establishes zero delete files (while V1 allows
        //    absent delete counters because V1 has no delete files).
        let partial_del_base = make_raw_snap(
            800,
            None,
            Operation::Append,
            &[
                ("total-records", "1000"),
                ("total-delete-files", "0"),
                ("total-position-deletes", "0"),
                ("total-equality-deletes", "0"),
            ],
        )?;
        let missing_eq_total = make_raw_snap(
            801,
            Some(800),
            Operation::Delete,
            &[
                ("total-records", "1000"),
                ("total-delete-files", "1"),
                ("total-position-deletes", "0"),
            ],
        )?;
        assert!(SnapshotRowCounts::extract(&missing_eq_total, FormatVersion::V2).is_none());
        let scan_missing_eq = build_scan(
            &missing_eq_total,
            &[partial_del_base.clone(), missing_eq_total.clone()],
            vec![make_stats(800, 800, 1000, 4)],
        )?;
        assert!(
            scan_missing_eq
                .load_table_ndv(&default_state, &store_ctx)
                .await
                .is_empty()
        );

        let missing_pos_total = make_raw_snap(
            802,
            Some(800),
            Operation::Delete,
            &[
                ("total-records", "1000"),
                ("total-delete-files", "1"),
                ("total-equality-deletes", "0"),
            ],
        )?;
        assert!(SnapshotRowCounts::extract(&missing_pos_total, FormatVersion::V2).is_none());
        let scan_missing_pos = build_scan(
            &missing_pos_total,
            &[partial_del_base.clone(), missing_pos_total.clone()],
            vec![make_stats(800, 800, 1000, 4)],
        )?;
        assert!(
            scan_missing_pos
                .load_table_ndv(&default_state, &store_ctx)
                .await
                .is_empty()
        );

        // Absent total-delete-files with missing delete totals must NOT default to zero on V2/V3
        // (e.g., Delete snapshot with added-position-deletes=500 but no total-* delete counters).
        let missing_all_del_totals = make_raw_snap(
            803,
            Some(800),
            Operation::Delete,
            &[("total-records", "1000"), ("added-position-deletes", "500")],
        )?;
        assert!(SnapshotRowCounts::extract(&missing_all_del_totals, FormatVersion::V2).is_none());
        let scan_missing_all_del = build_scan(
            &missing_all_del_totals,
            &[partial_del_base.clone(), missing_all_del_totals.clone()],
            vec![make_stats(800, 800, 1000, 4)],
        )?;
        assert!(
            scan_missing_all_del
                .load_table_ndv(&default_state, &store_ctx)
                .await
                .is_empty()
        );

        // Explicitly total-delete-files=0 establishes zero delete totals even when omitted,
        // unless contradicted by a positive delete total.
        let explicit_zero_del_files = make_raw_snap(
            804,
            Some(800),
            Operation::Append,
            &[
                ("total-records", "1050"),
                ("added-records", "50"),
                ("total-delete-files", "0"),
            ],
        )?;
        assert_eq!(
            SnapshotRowCounts::extract(&explicit_zero_del_files, FormatVersion::V2),
            Some(SnapshotRowCounts {
                total_records: 1050,
                position_deletes: 0,
                equality_deletes: 0,
            })
        );
        let scan_explicit_zero_del = build_scan(
            &explicit_zero_del_files,
            &[partial_del_base.clone(), explicit_zero_del_files.clone()],
            vec![make_stats(800, 800, 1000, 4)],
        )?;
        assert_eq!(
            scan_explicit_zero_del
                .load_table_ndv(&default_state, &store_ctx)
                .await,
            HashMap::from([(1, 1000), (2, 4)])
        );

        let contradictory_zero_del_files = make_raw_snap(
            805,
            Some(800),
            Operation::Append,
            &[
                ("total-records", "1050"),
                ("total-delete-files", "0"),
                ("total-position-deletes", "5"),
            ],
        )?;
        assert!(
            SnapshotRowCounts::extract(&contradictory_zero_del_files, FormatVersion::V2).is_none()
        );

        // V1 tables cannot have delete files, so absent delete counters safely default to 0.
        let v1_base = make_raw_snap(806, None, Operation::Append, &[("total-records", "1000")])?;
        let v1_append = make_raw_snap(
            807,
            Some(806),
            Operation::Append,
            &[("total-records", "1050"), ("added-records", "50")],
        )?;
        assert_eq!(
            SnapshotRowCounts::extract(&v1_append, FormatVersion::V1),
            Some(SnapshotRowCounts {
                total_records: 1050,
                position_deletes: 0,
                equality_deletes: 0,
            })
        );
        let mut scan_v1 = build_scan(
            &v1_append,
            &[v1_base, v1_append.clone()],
            vec![make_stats(806, 806, 1000, 4)],
        )?;
        scan_v1.format_version = FormatVersion::V1;
        assert_eq!(
            scan_v1.load_table_ndv(&default_state, &store_ctx).await,
            HashMap::from([(1, 1000), (2, 4)])
        );

        // 7. V2 position-delete records are not guaranteed unique across delete files:
        //    concurrent V2 MoR deletes covering the same 50 positions must NOT resolve 900 live
        //    rows or scale unique-key NDV to 900 when 950 rows survive; once clean compaction
        //    materializes the 950 live rows, scaling uses the exact 950 surviving rows.
        let v2_overlap_base = make_snap(
            850,
            None,
            Operation::Append,
            &[("total-records", "1000"), ("added-records", "1000")],
        )?;
        let v2_overlap_del1 = make_snap(
            851,
            Some(850),
            Operation::Delete,
            &[
                ("total-records", "1000"),
                ("total-delete-files", "1"),
                ("total-position-deletes", "50"),
                ("added-delete-files", "1"),
                ("added-position-delete-files", "1"),
                ("added-position-deletes", "50"),
            ],
        )?;
        let v2_overlap_del2 = make_snap(
            852,
            Some(851),
            Operation::Delete,
            &[
                ("total-records", "1000"),
                ("total-delete-files", "2"),
                ("total-position-deletes", "100"),
                ("added-delete-files", "1"),
                ("added-position-delete-files", "1"),
                ("added-position-deletes", "50"),
            ],
        )?;
        let scan_v2_overlap = build_scan(
            &v2_overlap_del2,
            &[
                v2_overlap_base.clone(),
                v2_overlap_del1.clone(),
                v2_overlap_del2.clone(),
            ],
            vec![make_stats(850, 850, 1000, 4)],
        )?;
        assert!(
            scan_v2_overlap
                .load_table_ndv(&default_state, &store_ctx)
                .await
                .is_empty()
        );
        // After clean compaction materializes the 950 surviving rows (deduplicating the 50
        // overlapping deletes), live rows are proven exact (950) and NDV scales to 950, not 900.
        let v2_overlap_compacted = make_snap(
            853,
            Some(852),
            Operation::Replace,
            &[
                ("total-records", "950"),
                ("total-delete-files", "0"),
                ("total-position-deletes", "0"),
                ("deleted-records", "1000"),
                ("added-records", "950"),
                ("removed-position-deletes", "100"),
            ],
        )?;
        let scan_v2_overlap_compacted = build_scan(
            &v2_overlap_compacted,
            &[
                v2_overlap_base,
                v2_overlap_del1,
                v2_overlap_del2,
                v2_overlap_compacted.clone(),
            ],
            vec![make_stats(850, 850, 1000, 4)],
        )?;
        assert_eq!(
            scan_v2_overlap_compacted
                .load_table_ndv(&default_state, &store_ctx)
                .await,
            HashMap::from([(1, 950), (2, 4)])
        );

        // 7b. V2 table upgraded to V3 retaining a shared legacy V2 position-delete file:
        //     adding a V3 DV that absorbs 50 legacy positions + 1 new delete must NOT collapse
        //     delta bounds to (-51, -51) or scale NDV as if 51 new rows were removed.
        let v2_to_v3_base = make_snap(
            860,
            None,
            Operation::Append,
            &[("total-records", "1000"), ("added-records", "1000")],
        )?;
        let v2_to_v3_legacy_del = make_snap(
            861,
            Some(860),
            Operation::Delete,
            &[
                ("total-records", "1000"),
                ("total-delete-files", "1"),
                ("total-position-deletes", "50"),
                ("added-delete-files", "1"),
                ("added-position-delete-files", "1"),
                ("added-position-deletes", "50"),
            ],
        )?;
        let v2_to_v3_dv_del = make_snap(
            862,
            Some(861),
            Operation::Delete,
            &[
                ("total-records", "1000"),
                ("total-delete-files", "2"),
                ("total-position-deletes", "101"),
                ("added-delete-files", "1"),
                ("added-dvs", "1"),
                ("added-position-deletes", "51"),
            ],
        )?;
        let mut scan_v2_to_v3_overlap = build_scan(
            &v2_to_v3_dv_del,
            &[
                v2_to_v3_base.clone(),
                v2_to_v3_legacy_del.clone(),
                v2_to_v3_dv_del.clone(),
            ],
            vec![make_stats(861, 861, 950, 4)],
        )?;
        scan_v2_to_v3_overlap.format_version = FormatVersion::V3;
        assert!(
            scan_v2_to_v3_overlap
                .load_table_ndv(&default_state, &store_ctx)
                .await
                .is_empty()
        );
        // Contrast with a pure V3 table adding a second DV on another data file (total-delete-files=2,
        // no legacy V2 position-delete files anywhere in history): exact Yao scaling applies.
        let v3_multi_dv_1 = make_snap(
            871,
            Some(860),
            Operation::Delete,
            &[
                ("total-records", "1000"),
                ("total-delete-files", "1"),
                ("total-position-deletes", "50"),
                ("added-delete-files", "1"),
                ("added-dvs", "1"),
                ("added-position-deletes", "50"),
            ],
        )?;
        let v3_multi_dv_2 = make_snap(
            872,
            Some(871),
            Operation::Delete,
            &[
                ("total-records", "1000"),
                ("total-delete-files", "2"),
                ("total-position-deletes", "100"),
                ("added-delete-files", "1"),
                ("added-dvs", "1"),
                ("added-position-deletes", "50"),
            ],
        )?;
        let mut scan_v3_multi_dv = build_scan(
            &v3_multi_dv_2,
            &[v2_to_v3_base, v3_multi_dv_1, v3_multi_dv_2.clone()],
            vec![make_stats(860, 860, 1000, 4)],
        )?;
        scan_v3_multi_dv.format_version = FormatVersion::V3;
        assert_eq!(
            scan_v3_multi_dv
                .load_table_ndv(&default_state, &store_ctx)
                .await,
            HashMap::from([(1, 900), (2, 4)])
        );

        // 8. Partial column coverage across many retained Replace compactions resolves the
        //    tracked field once and skips already-handled fields on older inherited files.
        let mut chain_snaps = vec![make_snap(
            900,
            None,
            Operation::Append,
            &[("total-records", "1000"), ("added-records", "1000")],
        )?];
        let mut chain_stats = vec![];
        for id in 901..=950 {
            chain_snaps.push(make_snap(
                id,
                Some(id - 1),
                Operation::Replace,
                &[("total-records", "1000")],
            )?);
            chain_stats.push(StatisticsFile {
                snapshot_id: id,
                statistics_path: format!("memory:///puffin_r2/metadata/s{id}.stats"),
                file_size_in_bytes: 100,
                file_footer_size_in_bytes: 40,
                key_metadata: None,
                blob_metadata: vec![BlobMetadata {
                    r#type: THETA_SKETCH_BLOB_TYPE.into(),
                    snapshot_id: 900,
                    sequence_number: 900,
                    fields: vec![1],
                    properties: HashMap::from([(NDV_PROPERTY_KEY.into(), "1000".into())]),
                }],
            });
        }
        let latest_chain_snap = chain_snaps
            .last()
            .ok_or_else(|| DataFusionError::Internal("expected non-empty chain".to_string()))?
            .clone();
        let scan_partial_chain = build_scan(&latest_chain_snap, &chain_snaps, chain_stats)?;
        assert_eq!(
            scan_partial_chain
                .load_table_ndv(&default_state, &store_ctx)
                .await,
            HashMap::from([(1, 1000)])
        );

        Ok(())
    }
}
