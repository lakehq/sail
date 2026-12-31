// SPDX-License-Identifier: Apache-2.0
// SPDX-FileComment: Credit: https://github.com/delta-io/delta-rs/blob/3607c314cbdd2ad06c6ee0677b92a29f695c71f3/crates/core/src/writer/stats.rs
// SPDX-FileAttributionText: License: https://github.com/delta-io/delta-rs/blob/5575ad16bf641420404611d65f4ad7626e9acb16/LICENSE.txt
// SPDX-FileCopyrightText: Copyright (2020) QP Hou and a number of other contributors.
// SPDX-FileCopyrightText: Portions Copyright (2025) LakeSail, Inc.
// SPDX-FileContributor: Modified by LakeSail, Inc. in 2025

use std::cmp::min;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::ops::AddAssign;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use datafusion::common::scalar::ScalarValue;
use indexmap::IndexMap;
use parquet::basic::{LogicalType, TimeUnit};
use parquet::file::metadata::{ParquetMetaData, RowGroupMetaData};
use parquet::file::statistics::Statistics;
use parquet::schema::types::{ColumnDescriptor, SchemaDescriptor};
use parquet_variant::{ObjectBuilder, VariantBuilder};

use crate::conversion::ScalarExt;
use crate::conversion::scalar::{
    canonicalize_f32, canonicalize_f64, canonicalize_nan_f32, canonicalize_nan_f64,
    format_delta_non_finite_float,
};
use crate::deletion_vector::z85;
use crate::spec::utils::encode_path;
use crate::spec::{
    Add, ColumnCountStat, ColumnName, ColumnValueStat, DataSkippingNumIndexedCols,
    DeltaError as DeltaTableError, SelectedStatsColumn, StatValue, Stats, column_path_starts_with,
    is_skipping_eligible_parquet_column, physical_path_eq,
};

#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum FloatStatBounds {
    F32 { min: f32, max: f32 },
    F64 { min: f64, max: f64 },
}

impl FloatStatBounds {
    pub(crate) fn observe_f32(slot: &mut Option<Self>, raw: f32) {
        let val = canonicalize_nan_f32(raw);
        match slot {
            Some(Self::F32 { min, max }) => {
                if val.total_cmp(min).is_lt() {
                    *min = val;
                }
                if val.total_cmp(max).is_gt() {
                    *max = val;
                }
            }
            Some(Self::F64 { min, max }) => {
                let val64 = canonicalize_nan_f64(f64::from(val));
                if val64.total_cmp(min).is_lt() {
                    *min = val64;
                }
                if val64.total_cmp(max).is_gt() {
                    *max = val64;
                }
            }
            None => {
                *slot = Some(Self::F32 { min: val, max: val });
            }
        }
    }

    pub(crate) fn observe_f64(slot: &mut Option<Self>, raw: f64) {
        let val = canonicalize_nan_f64(raw);
        match slot {
            Some(Self::F64 { min, max }) => {
                if val.total_cmp(min).is_lt() {
                    *min = val;
                }
                if val.total_cmp(max).is_gt() {
                    *max = val;
                }
            }
            Some(Self::F32 { min, max }) => {
                let min64 = canonicalize_nan_f64(f64::from(*min));
                let max64 = canonicalize_nan_f64(f64::from(*max));
                *slot = Some(Self::F64 {
                    min: if val.total_cmp(&min64).is_lt() {
                        val
                    } else {
                        min64
                    },
                    max: if val.total_cmp(&max64).is_gt() {
                        val
                    } else {
                        max64
                    },
                });
            }
            None => {
                *slot = Some(Self::F64 { min: val, max: val });
            }
        }
    }

    fn to_stats_scalars(self) -> (StatsScalar, StatsScalar) {
        match self {
            Self::F32 { min, max } => (StatsScalar::Float32(min), StatsScalar::Float32(max)),
            Self::F64 { min, max } => (StatsScalar::Float64(min), StatsScalar::Float64(max)),
        }
    }
}

pub(crate) const DEFAULT_STRING_PREFIX_LENGTH: usize = 32;

pub(crate) fn string_prefix_length(
    properties: &crate::spec::TableProperties,
    session_default: Option<&str>,
) -> datafusion_common::Result<usize> {
    if let Some(length) = properties.data_skipping_string_prefix_length {
        return Ok(length);
    }
    let Some(value) = session_default else {
        return Ok(DEFAULT_STRING_PREFIX_LENGTH);
    };
    let length = value.parse::<i32>().map_err(|_| {
        datafusion_common::DataFusionError::Plan(format!(
            "Invalid {}: {value}",
            crate::options::STRING_PREFIX_LENGTH
        ))
    })?;
    Ok(length.max(0) as usize)
}

/// Column selection rules for collecting per-file Delta statistics.
pub(crate) struct StatsSelection<'a> {
    pub num_indexed_cols: DataSkippingNumIndexedCols,
    pub string_prefix_length: usize,
    pub stats_columns: &'a Option<Vec<ColumnName>>,
    pub selected_stats_columns: Option<&'a [SelectedStatsColumn]>,
    pub stats_excluded_columns: &'a HashSet<String>,
}

/// Creates an [`Add`] log action struct with statistics.
pub(crate) fn create_add(
    partition_values: &IndexMap<String, ScalarValue>,
    path: String,
    size: i64,
    file_metadata: &ParquetMetaData,
    selection: &StatsSelection<'_>,
    repeated_null_counts: &HashMap<ColumnName, u64>,
) -> Result<Add, DeltaTableError> {
    create_add_with_float_bounds(
        partition_values,
        path,
        size,
        file_metadata,
        selection,
        repeated_null_counts,
        &HashMap::new(),
    )
}

pub(crate) fn create_add_with_float_bounds(
    partition_values: &IndexMap<String, ScalarValue>,
    path: String,
    size: i64,
    file_metadata: &ParquetMetaData,
    selection: &StatsSelection<'_>,
    repeated_null_counts: &HashMap<ColumnName, u64>,
    float_bounds: &HashMap<ColumnName, FloatStatBounds>,
) -> Result<Add, DeltaTableError> {
    let stats = stats_from_file_metadata(
        partition_values,
        file_metadata,
        selection,
        repeated_null_counts,
        float_bounds,
    )?;
    let stats_string = stats
        .to_json_string()
        .map_err(|e| DeltaTableError::generic(format!("Failed to serialize stats: {e}")))?;

    // Determine the modification timestamp to include in the add action - milliseconds since epoch
    let modification_time = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|e| DeltaTableError::generic(format!("System time before Unix epoch: {e}")))?
        .as_millis() as i64;

    Ok(Add {
        path: encode_path(&path),
        size,
        partition_values: partition_values
            .iter()
            .map(|(k, v)| {
                let value = if v.is_null() {
                    None
                } else {
                    let serialized = v.serialize();
                    (!serialized.is_empty()).then(|| serialized.into_owned())
                };
                (k.clone(), value)
            })
            .collect(),
        modification_time,
        data_change: true,
        stats: Some(stats_string),
        tags: None,
        deletion_vector: None,
        // The commit assigns the row tracking information, since the row ID high-water mark
        // and the commit version are known only then.
        base_row_id: None,
        default_row_commit_version: None,
        clustering_provider: None,
        commit_version: None,
        commit_timestamp: None,
    })
}
fn stats_from_file_metadata(
    partition_values: &IndexMap<String, ScalarValue>,
    file_metadata: &ParquetMetaData,
    selection: &StatsSelection<'_>,
    repeated_null_counts: &HashMap<ColumnName, u64>,
    float_bounds: &HashMap<ColumnName, FloatStatBounds>,
) -> Result<Stats, DeltaTableError> {
    let schema_descriptor = file_metadata.file_metadata().schema_descr();
    let row_group_metadata: Vec<RowGroupMetaData> = file_metadata.row_groups().to_vec();

    stats_from_metadata(
        partition_values,
        Arc::new(schema_descriptor.clone()),
        row_group_metadata,
        file_metadata.file_metadata().num_rows(),
        selection,
        repeated_null_counts,
        float_bounds,
    )
}

fn stats_from_metadata(
    partition_values: &IndexMap<String, ScalarValue>,
    schema_descriptor: Arc<SchemaDescriptor>,
    row_group_metadata: Vec<RowGroupMetaData>,
    num_rows: i64,
    selection: &StatsSelection<'_>,
    repeated_null_counts: &HashMap<ColumnName, u64>,
    float_bounds: &HashMap<ColumnName, FloatStatBounds>,
) -> Result<Stats, DeltaTableError> {
    let stats_excluded_columns = selection.stats_excluded_columns;
    let mut min_values: HashMap<String, ColumnValueStat> = HashMap::new();
    let mut max_values: HashMap<String, ColumnValueStat> = HashMap::new();
    let mut null_count: HashMap<String, ColumnCountStat> = HashMap::new();

    let mut handle_column = |idx: usize, allow_min_max: bool| -> Result<(), DeltaTableError> {
        let column_descr = schema_descriptor.column(idx);
        let column_path = column_descr.path();
        let column_path_parts = column_path.parts();
        let Some(top_level_column) = column_path_parts.first() else {
            return Ok(());
        };

        if partition_values.contains_key(top_level_column)
            || stats_excluded_columns.contains(top_level_column)
        {
            return Ok(());
        }

        let logical_type = column_descr.logical_type_ref();
        let collect_min_max = allow_min_max
            && is_skipping_eligible_parquet_column(column_descr.physical_type(), logical_type);
        let mut maybe_stats: Option<AggregatedStats> = None;
        for group in &row_group_metadata {
            let Some(statistics) = group.column(idx).statistics() else {
                // A file statistic is exact only when every row group contributes evidence.
                maybe_stats = None;
                break;
            };
            let group_num_rows = u64::try_from(group.num_rows()).ok();
            let next = AggregatedStats::from_parquet(
                statistics,
                logical_type,
                collect_min_max,
                group_num_rows,
            );
            if let Some(current) = maybe_stats.as_mut() {
                *current += next;
            } else {
                maybe_stats = Some(next);
            }
        }

        if let Some(mut stats) = maybe_stats {
            if collect_min_max
                && column_descr.max_rep_level() == 0
                && let Some(fb) =
                    float_bounds.get(&ColumnName::new(column_path_parts.iter().cloned()))
            {
                let (fb_min, fb_max) = fb.to_stats_scalars();
                stats.min = Some(fb_min);
                stats.max = Some(fb_max);
            }
            stats.truncate_strings(selection.string_prefix_length);
            apply_min_max_for_column(
                stats,
                column_descr.clone(),
                column_descr.path().parts(),
                &mut min_values,
                &mut max_values,
                &mut null_count,
                repeated_null_counts,
            )?;
        }

        Ok(())
    };

    let num_columns = schema_descriptor.num_columns();
    if let Some(selected_cols) = selection.selected_stats_columns {
        for idx in 0..num_columns {
            let matched = {
                let column_descr = schema_descriptor.column(idx);
                let parts = column_descr.path().parts();
                selected_cols.iter().find(|col| {
                    if col.is_repeated_container {
                        column_path_starts_with(parts, col.physical_path.path(), true)
                    } else {
                        physical_path_eq(parts, col.physical_path.path())
                    }
                })
            };
            if let Some(col) = matched {
                handle_column(idx, col.collect_min_max && !col.is_repeated_container)?;
            }
        }
    } else if let Some(stats_cols) = selection.stats_columns {
        // Fallback for callers without a Delta kernel schema:
        // `delta.dataSkippingStatsColumns` overrides `delta.dataSkippingNumIndexedCols` using
        // case-insensitive prefix matching.
        if !stats_cols.is_empty() {
            for idx in 0..num_columns {
                let selected = {
                    let column_descr = schema_descriptor.column(idx);
                    let parts = column_descr.path().parts();
                    stats_cols
                        .iter()
                        .any(|configured| column_path_starts_with(parts, configured.path(), true))
                };
                if selected {
                    handle_column(idx, true)?;
                }
            }
        }
    } else {
        let limit = match selection.num_indexed_cols.limit() {
            None => num_columns,
            Some(count) => {
                usize::try_from(count).map_or(num_columns, |limit| min(limit, num_columns))
            }
        };
        for idx in 0..limit {
            handle_column(idx, true)?;
        }
    }

    apply_variant_stats_from_footer(
        partition_values,
        schema_descriptor.as_ref(),
        &row_group_metadata,
        stats_excluded_columns,
        float_bounds,
        &mut min_values,
        &mut max_values,
        &mut null_count,
    )?;

    Ok(Stats {
        min_values,
        max_values,
        num_records: num_rows,
        null_count,
        tight_bounds: true,
    })
}

fn apply_variant_stats_from_footer(
    partition_values: &IndexMap<String, ScalarValue>,
    schema_descriptor: &SchemaDescriptor,
    row_group_metadata: &[RowGroupMetaData],
    stats_excluded_columns: &HashSet<String>,
    float_bounds: &HashMap<ColumnName, FloatStatBounds>,
    min_values: &mut HashMap<String, ColumnValueStat>,
    max_values: &mut HashMap<String, ColumnValueStat>,
    null_counts: &mut HashMap<String, ColumnCountStat>,
) -> Result<(), DeltaTableError> {
    if stats_excluded_columns.is_empty() {
        return Ok(());
    }

    let column_indices = schema_descriptor
        .columns()
        .iter()
        .enumerate()
        .map(|(index, column)| (column.path().parts().to_vec(), index))
        .collect::<HashMap<_, _>>();

    for top_level_column in stats_excluded_columns {
        if partition_values.contains_key(top_level_column) {
            continue;
        }
        let metadata_path = vec![top_level_column.clone(), "metadata".to_string()];
        if let Some(index) = column_indices.get(&metadata_path) {
            let null_count = row_group_metadata.iter().try_fold(0u64, |total, group| {
                let count = group.column(*index).statistics()?.null_count_opt()?;
                total.checked_add(count)
            });
            if let Some(null_count) = null_count.and_then(|value| i64::try_from(value).ok()) {
                null_counts.insert(top_level_column.clone(), ColumnCountStat::Value(null_count));
            }
        }
    }

    let mut variant_min_values: HashMap<String, BTreeMap<String, StatsScalar>> = HashMap::new();
    let mut variant_max_values: HashMap<String, BTreeMap<String, StatsScalar>> = HashMap::new();

    for (typed_value_index, column_descr) in schema_descriptor.columns().iter().enumerate() {
        let typed_value_path = column_descr.path().parts();
        if typed_value_path.last().map(String::as_str) != Some("typed_value") {
            continue;
        }

        let Some(top_level_column) = typed_value_path.first() else {
            continue;
        };
        if !stats_excluded_columns.contains(top_level_column)
            || partition_values.contains_key(top_level_column)
        {
            continue;
        }

        let leaf_path = typed_value_path
            .iter()
            .take(typed_value_path.len() - 1)
            .cloned()
            .collect::<Vec<_>>();
        let mut value_path = leaf_path.clone();
        value_path.push("value".to_string());
        let Some(value_index) = column_indices.get(&value_path) else {
            continue;
        };

        let remaining_path = leaf_path.iter().skip(1).cloned().collect::<Vec<_>>();
        if contains_variant_array_path(&remaining_path) {
            continue;
        }

        let mut aggregated: Option<AggregatedStats> = None;
        let mut valid = true;
        for group in row_group_metadata {
            let Some(value_null_count) = group
                .column(*value_index)
                .statistics()
                .and_then(|stats| stats.null_count_opt())
            else {
                valid = false;
                break;
            };
            if value_null_count != group.num_rows() as u64 {
                valid = false;
                break;
            }

            let Some(stats) = group.column(typed_value_index).statistics() else {
                valid = false;
                break;
            };
            let group_num_rows = u64::try_from(group.num_rows()).ok();
            let next = AggregatedStats::from_parquet(
                stats,
                column_descr.logical_type_ref(),
                true,
                group_num_rows,
            );
            if let Some(current) = aggregated.as_mut() {
                *current += next;
            } else {
                aggregated = Some(next);
            }
        }
        if !valid {
            continue;
        }

        let Some(mut aggregated) = aggregated else {
            continue;
        };
        if let Some(fb) = float_bounds.get(&ColumnName::new(typed_value_path.iter().cloned())) {
            let (fb_min, fb_max) = fb.to_stats_scalars();
            aggregated.min = Some(fb_min);
            aggregated.max = Some(fb_max);
        }
        let path = normalized_variant_stats_path(&remaining_path)?;
        if let Some(min) = aggregated.min.and_then(variant_stats_scalar) {
            variant_min_values
                .entry(top_level_column.clone())
                .or_default()
                .insert(path.clone(), min);
        }
        if let Some(max) = aggregated.max.and_then(variant_stats_scalar) {
            variant_max_values
                .entry(top_level_column.clone())
                .or_default()
                .insert(path, max);
        }
    }

    for (column, values) in variant_min_values {
        if let Some(encoded) = encode_variant_stats_object(values)? {
            min_values.insert(column, ColumnValueStat::Value(StatValue::String(encoded)));
        }
    }
    for (column, values) in variant_max_values {
        if let Some(encoded) = encode_variant_stats_object(values)? {
            max_values.insert(column, ColumnValueStat::Value(StatValue::String(encoded)));
        }
    }

    Ok(())
}

fn contains_variant_array_path(path: &[String]) -> bool {
    path.array_windows::<2>()
        .any(|[left, right]| left == "list" && right == "element")
}

fn normalized_variant_stats_path(path: &[String]) -> Result<String, DeltaTableError> {
    if path.is_empty() {
        return Ok("$".to_string());
    }

    let mut result = String::from("$");
    for (index, part) in path.iter().enumerate() {
        if index % 2 == 0 {
            if part != "typed_value" {
                return Err(DeltaTableError::generic(format!(
                    "invalid shredded variant stats path: expected typed_value, got {part}"
                )));
            }
        } else {
            result.push_str("['");
            result.push_str(&escape_variant_stats_path_field(part));
            result.push_str("']");
        }
    }
    Ok(result)
}

fn escape_variant_stats_path_field(field: &str) -> String {
    let mut escaped = String::with_capacity(field.len());
    for c in field.chars() {
        match c {
            '\\' => escaped.push_str("\\\\"),
            '\'' => escaped.push_str("\\'"),
            '\u{08}' => escaped.push_str("\\b"),
            '\u{0c}' => escaped.push_str("\\f"),
            '\n' => escaped.push_str("\\n"),
            '\r' => escaped.push_str("\\r"),
            '\t' => escaped.push_str("\\t"),
            c if (c as u32) < 0x20 => escaped.push_str(&format!("\\u{:04x}", c as u32)),
            c => escaped.push(c),
        }
    }
    escaped
}

fn variant_stats_scalar(scalar: StatsScalar) -> Option<StatsScalar> {
    match scalar {
        StatsScalar::Boolean(_)
        | StatsScalar::Bytes(_)
        | StatsScalar::Decimal { .. }
        | StatsScalar::Uuid(_) => None,
        scalar => Some(scalar),
    }
}

fn encode_variant_stats_object(
    values: BTreeMap<String, StatsScalar>,
) -> Result<Option<String>, DeltaTableError> {
    if values.is_empty() {
        return Ok(None);
    }

    let mut builder = VariantBuilder::new();
    {
        let mut object = builder.new_object();
        for (path, value) in values {
            insert_variant_stats_field(&mut object, &path, value);
        }
        object.finish();
    }
    let (metadata, value) = builder.finish();
    let mut combined = Vec::with_capacity(metadata.len() + value.len());
    combined.extend_from_slice(&metadata);
    combined.extend_from_slice(&value);
    z85::z85_encode_padded(&combined).map(Some)
}

fn insert_variant_stats_field(object: &mut ObjectBuilder<'_, ()>, path: &str, value: StatsScalar) {
    match value {
        StatsScalar::Int32(value) => object.insert(path, value),
        StatsScalar::Int64(value) => object.insert(path, value),
        StatsScalar::Float32(value) => object.insert(path, value),
        StatsScalar::Float64(value) => object.insert(path, value),
        StatsScalar::Date(value) => object.insert(path, value),
        StatsScalar::Timestamp(value) => object.insert(path, value.and_utc()),
        StatsScalar::TimestampNtz(value) => object.insert(path, value),
        StatsScalar::String(value) => object.insert(path, value.as_str()),
        StatsScalar::Boolean(_)
        | StatsScalar::Decimal { .. }
        | StatsScalar::Bytes(_)
        | StatsScalar::Uuid(_) => {}
    }
}

/// Normalize a Spark variant path expression (e.g. `"$"`, `"$.a.b"`, `"$['a']['b']"`)
/// to the canonical JSON-path key stored inside Delta's Z85-encoded shredded variant stats object.
///
/// Returns `None` if the path is invalid or traverses an array index (array elements are not
/// indexed in shredded variant file statistics).
pub(crate) fn normalize_spark_variant_path(path: &str) -> Option<String> {
    use parquet_variant::VariantPathElement;
    use sail_function::scalar::variant::variant_get::spark_path_to_variant_path;

    let parsed = spark_path_to_variant_path(path, "variant_get").ok()?;
    let mut result = String::from("$");
    for element in parsed.iter() {
        match element {
            VariantPathElement::Field { name } => {
                result.push_str("['");
                result.push_str(&escape_variant_stats_path_field(name));
                result.push_str("']");
            }
            VariantPathElement::Index { .. } | VariantPathElement::ListElement => return None,
        }
    }
    Some(result)
}

/// Decode a Z85-encoded Delta shredded Variant statistics object and extract the bound for
/// `normalized_path` as a [`ScalarValue`] matching `target_type`.
///
/// Returns `None` if decoding fails, the path is absent, or the stored Variant value type does
/// not safely match `target_type` (preserving conservative file retention when implicit casts
/// such as string-to-int could change ordering).
pub(crate) fn decode_variant_stats_bound(
    encoded_z85: &str,
    normalized_path: &str,
    target_type: &datafusion::arrow::datatypes::DataType,
) -> Option<ScalarValue> {
    use parquet_variant::{Variant, VariantMetadata};

    let decoded = z85::z85_decode(encoded_z85).ok()?;
    let metadata = VariantMetadata::try_new(&decoded).ok()?;
    let value_bytes = decoded.get(metadata.size()..)?;
    let root = Variant::try_new_with_metadata(metadata, value_bytes).ok()?;
    let Variant::Object(object) = root else {
        return None;
    };
    let bound = object.get(normalized_path)?;
    variant_bound_to_scalar(bound, target_type)
}

fn variant_bound_to_scalar(
    bound: parquet_variant::Variant<'_, '_>,
    target_type: &datafusion::arrow::datatypes::DataType,
) -> Option<ScalarValue> {
    use chrono::Datelike;
    use datafusion::arrow::datatypes::{DataType as ArrowDataType, TimeUnit as ArrowTimeUnit};
    use parquet_variant::Variant;

    let unix_epoch = chrono::NaiveDate::from_ymd_opt(1970, 1, 1)?;
    match (bound, target_type) {
        (Variant::Int8(v), ArrowDataType::Int8) => Some(ScalarValue::Int8(Some(v))),
        (Variant::Int8(v), ArrowDataType::Int16) => Some(ScalarValue::Int16(Some(i16::from(v)))),
        (Variant::Int8(v), ArrowDataType::Int32) => Some(ScalarValue::Int32(Some(i32::from(v)))),
        (Variant::Int8(v), ArrowDataType::Int64) => Some(ScalarValue::Int64(Some(i64::from(v)))),
        (Variant::Int16(v), ArrowDataType::Int8) => {
            i8::try_from(v).ok().map(|v| ScalarValue::Int8(Some(v)))
        }
        (Variant::Int16(v), ArrowDataType::Int16) => Some(ScalarValue::Int16(Some(v))),
        (Variant::Int16(v), ArrowDataType::Int32) => Some(ScalarValue::Int32(Some(i32::from(v)))),
        (Variant::Int16(v), ArrowDataType::Int64) => Some(ScalarValue::Int64(Some(i64::from(v)))),
        (Variant::Int32(v), ArrowDataType::Int8) => {
            i8::try_from(v).ok().map(|v| ScalarValue::Int8(Some(v)))
        }
        (Variant::Int32(v), ArrowDataType::Int16) => {
            i16::try_from(v).ok().map(|v| ScalarValue::Int16(Some(v)))
        }
        (Variant::Int32(v), ArrowDataType::Int32) => Some(ScalarValue::Int32(Some(v))),
        (Variant::Int32(v), ArrowDataType::Int64) => Some(ScalarValue::Int64(Some(i64::from(v)))),
        (Variant::Int64(v), ArrowDataType::Int8) => {
            i8::try_from(v).ok().map(|v| ScalarValue::Int8(Some(v)))
        }
        (Variant::Int64(v), ArrowDataType::Int16) => {
            i16::try_from(v).ok().map(|v| ScalarValue::Int16(Some(v)))
        }
        (Variant::Int64(v), ArrowDataType::Int32) => {
            i32::try_from(v).ok().map(|v| ScalarValue::Int32(Some(v)))
        }
        (Variant::Int64(v), ArrowDataType::Int64) => Some(ScalarValue::Int64(Some(v))),
        (Variant::Float(v), ArrowDataType::Float32) => {
            Some(ScalarValue::Float32(Some(canonicalize_f32(v))))
        }
        (Variant::Float(v), ArrowDataType::Float64) => {
            Some(ScalarValue::Float64(Some(canonicalize_f64(f64::from(v)))))
        }
        (Variant::Double(v), ArrowDataType::Float64) => {
            Some(ScalarValue::Float64(Some(canonicalize_f64(v))))
        }
        (Variant::String(v), ArrowDataType::Utf8) => Some(ScalarValue::Utf8(Some(v.to_string()))),
        (Variant::String(v), ArrowDataType::LargeUtf8) => {
            Some(ScalarValue::LargeUtf8(Some(v.to_string())))
        }
        (Variant::String(v), ArrowDataType::Utf8View) => {
            Some(ScalarValue::Utf8View(Some(v.to_string())))
        }
        (Variant::ShortString(v), ArrowDataType::Utf8) => {
            Some(ScalarValue::Utf8(Some(v.as_str().to_string())))
        }
        (Variant::ShortString(v), ArrowDataType::LargeUtf8) => {
            Some(ScalarValue::LargeUtf8(Some(v.as_str().to_string())))
        }
        (Variant::ShortString(v), ArrowDataType::Utf8View) => {
            Some(ScalarValue::Utf8View(Some(v.as_str().to_string())))
        }
        (Variant::Date(v), ArrowDataType::Date32) => {
            let days = v
                .num_days_from_ce()
                .checked_sub(unix_epoch.num_days_from_ce())?;
            Some(ScalarValue::Date32(Some(days)))
        }
        (
            Variant::TimestampNtzMicros(v),
            ArrowDataType::Timestamp(ArrowTimeUnit::Microsecond, None),
        ) => Some(ScalarValue::TimestampMicrosecond(
            Some(v.and_utc().timestamp_micros()),
            None,
        )),
        (
            Variant::TimestampMicros(v),
            ArrowDataType::Timestamp(ArrowTimeUnit::Microsecond, Some(tz)),
        ) if tz.as_ref().eq_ignore_ascii_case("UTC") => Some(ScalarValue::TimestampMicrosecond(
            Some(v.timestamp_micros()),
            Some(Arc::clone(tz)),
        )),
        _ => None,
    }
}

/// Logical scalars extracted from statistics for ordering purposes
#[derive(Debug, Clone, PartialEq, PartialOrd)]
enum StatsScalar {
    Boolean(bool),
    Int32(i32),
    Int64(i64),
    Float32(f32),
    Float64(f64),
    Date(chrono::NaiveDate),
    Timestamp(chrono::NaiveDateTime),
    TimestampNtz(chrono::NaiveDateTime),
    Decimal { unscaled: i128, scale: i32 },
    String(String),
    Bytes(Vec<u8>),
    Uuid(uuid::Uuid),
}

impl StatsScalar {
    fn try_from_stats(
        stats: &Statistics,
        logical_type: Option<&LogicalType>,
        use_min: bool,
    ) -> Result<Self, DeltaTableError> {
        macro_rules! get_stat {
            ($val: expr_2021) => {{
                let bound = if use_min {
                    $val.min_opt()
                } else {
                    $val.max_opt()
                };
                *bound.ok_or_else(|| {
                    DeltaTableError::generic("Missing Parquet column statistic bound")
                })?
            }};
        }

        match (stats, logical_type) {
            (Statistics::Boolean(v), _) => Ok(Self::Boolean(get_stat!(v))),
            (Statistics::Int32(v), Some(LogicalType::Date)) => {
                let days = get_stat!(v);
                let date = chrono::NaiveDate::from_epoch_days(days).ok_or_else(|| {
                    DeltaTableError::generic(format!("Date statistic out of range: {days}"))
                })?;
                Ok(Self::Date(date))
            }
            (Statistics::Int32(v), Some(LogicalType::Decimal(decimal))) => Ok(Self::Decimal {
                unscaled: i128::from(get_stat!(v)),
                scale: decimal.scale,
            }),
            (Statistics::Int32(v), _) => Ok(Self::Int32(get_stat!(v))),
            (Statistics::Int64(v), Some(LogicalType::Timestamp(timestamp_type))) => {
                let v = get_stat!(v);
                let timestamp = match timestamp_type.unit {
                    TimeUnit::MILLIS => chrono::DateTime::from_timestamp_millis(v),
                    TimeUnit::MICROS => chrono::DateTime::from_timestamp_micros(v),
                    TimeUnit::NANOS => {
                        let secs = v.div_euclid(1_000_000_000);
                        let nanosecs = v.rem_euclid(1_000_000_000) as u32;
                        chrono::DateTime::from_timestamp(secs, nanosecs)
                    }
                };
                let timestamp = timestamp.ok_or_else(|| {
                    DeltaTableError::generic(format!("Failed to parse timestamp: {v}"))
                })?;
                if timestamp_type.is_adjusted_to_u_t_c {
                    Ok(Self::Timestamp(timestamp.naive_utc()))
                } else {
                    Ok(Self::TimestampNtz(timestamp.naive_utc()))
                }
            }
            (Statistics::Int64(v), Some(LogicalType::Decimal(decimal))) => Ok(Self::Decimal {
                unscaled: i128::from(get_stat!(v)),
                scale: decimal.scale,
            }),
            (Statistics::Int64(v), _) => Ok(Self::Int64(get_stat!(v))),
            (Statistics::Float(v), _) => Ok(Self::Float32(canonicalize_nan_f32(get_stat!(v)))),
            (Statistics::Double(v), _) => Ok(Self::Float64(canonicalize_nan_f64(get_stat!(v)))),
            (Statistics::ByteArray(v), logical_type) => {
                let bytes = if use_min {
                    v.min_bytes_opt()
                } else {
                    v.max_bytes_opt()
                }
                .ok_or_else(|| {
                    DeltaTableError::generic("Missing ByteArray column statistic bound")
                })?;
                match logical_type {
                    None => Ok(Self::Bytes(bytes.to_vec())),
                    Some(LogicalType::String) => {
                        let string = String::from_utf8(bytes.to_vec()).map_err(|_| {
                            DeltaTableError::generic(format!(
                                "Failed to parse string from bytes: {bytes:?}"
                            ))
                        })?;
                        Ok(Self::String(string))
                    }
                    Some(LogicalType::Decimal(decimal)) => {
                        decode_decimal_be_bytes(bytes, decimal.precision, decimal.scale)
                    }
                    _ => Err(DeltaTableError::generic(format!(
                        "Unsupported logical type for ByteArray: {logical_type:?}"
                    ))),
                }
            }
            (Statistics::FixedLenByteArray(v), Some(LogicalType::Decimal(decimal))) => {
                let val = if use_min {
                    v.min_bytes_opt()
                } else {
                    v.max_bytes_opt()
                }
                .ok_or_else(|| {
                    DeltaTableError::generic("Missing FixedLenByteArray column statistic bound")
                })?;
                decode_decimal_be_bytes(val, decimal.precision, decimal.scale)
            }
            (Statistics::FixedLenByteArray(v), Some(LogicalType::Uuid)) => {
                let val = if use_min {
                    v.min_bytes_opt()
                } else {
                    v.max_bytes_opt()
                }
                .ok_or_else(|| DeltaTableError::generic("Missing UUID column statistic bound"))?;

                let bytes: [u8; 16] = val.try_into().map_err(|_| {
                    DeltaTableError::generic(format!(
                        "Invalid UUID length: expected 16 bytes, got {}",
                        val.len()
                    ))
                })?;

                let val = uuid::Uuid::from_bytes(bytes);
                Ok(Self::Uuid(val))
            }
            _ => Err(DeltaTableError::generic(format!(
                "Unsupported statistics type: {stats:?} with logical type: {logical_type:?}"
            ))),
        }
    }
}

fn decode_decimal_be_bytes(
    bytes: &[u8],
    precision: i32,
    scale: i32,
) -> Result<StatsScalar, DeltaTableError> {
    let extended = sign_extend_be::<16>(bytes).ok_or_else(|| {
        if bytes.is_empty() {
            DeltaTableError::generic("Cannot decode an empty decimal statistic")
        } else {
            DeltaTableError::generic(format!(
                "Decimal too large: {bytes:?}, precision: {precision}"
            ))
        }
    })?;
    Ok(StatsScalar::Decimal {
        unscaled: i128::from_be_bytes(extended),
        scale,
    })
}

/// Performs big-endian two's-complement sign extension for non-empty slices up to `N` bytes.
fn sign_extend_be<const N: usize>(b: &[u8]) -> Option<[u8; N]> {
    let (&first, _) = b.split_first()?;
    let offset = N.checked_sub(b.len())?;
    let is_negative = (first & 0x80) != 0;
    let mut result = if is_negative {
        [0xffu8; N]
    } else {
        [0x00u8; N]
    };
    result.get_mut(offset..)?.copy_from_slice(b);
    Some(result)
}

fn decimal_stats_number(
    unscaled: i128,
    scale: i32,
) -> Result<Box<serde_json::value::RawValue>, DeltaTableError> {
    let scale = usize::try_from(scale).map_err(|_| {
        DeltaTableError::generic(format!("Decimal statistic has a negative scale: {scale}"))
    })?;
    let digits = unscaled.unsigned_abs().to_string();
    let mut value = String::with_capacity(digits.len().saturating_add(scale).saturating_add(3));
    if unscaled.is_negative() {
        value.push('-');
    }
    match digits.len().checked_sub(scale) {
        Some(integer_digits) if scale > 0 && integer_digits > 0 => {
            value.push_str(&digits[..integer_digits]);
            value.push('.');
            value.push_str(&digits[integer_digits..]);
        }
        _ if scale > 0 => {
            value.push_str("0.");
            value.extend(std::iter::repeat_n('0', scale - digits.len()));
            value.push_str(&digits);
        }
        _ => value.push_str(&digits),
    }
    serde_json::value::RawValue::from_string(value.clone()).map_err(|error| {
        DeltaTableError::generic(format!(
            "Failed to encode decimal statistic {value}: {error}"
        ))
    })
}

impl TryFrom<StatsScalar> for StatValue {
    type Error = DeltaTableError;

    fn try_from(scalar: StatsScalar) -> Result<Self, Self::Error> {
        Ok(match scalar {
            StatsScalar::Boolean(v) => Self::Boolean(v),
            StatsScalar::Int32(v) => Self::Number(v.into()),
            StatsScalar::Int64(v) => Self::Number(v.into()),
            StatsScalar::Float32(v) => {
                if !v.is_finite() {
                    Self::String(format_delta_non_finite_float(f64::from(v)).to_string())
                } else {
                    let normalized = f64::from(canonicalize_nan_f32(v));
                    serde_json::Number::from_f64(normalized)
                        .map(Self::Number)
                        .unwrap_or_else(|| {
                            Self::String(format_delta_non_finite_float(normalized).to_string())
                        })
                }
            }
            StatsScalar::Float64(v) => {
                if !v.is_finite() {
                    Self::String(format_delta_non_finite_float(v).to_string())
                } else {
                    let normalized = canonicalize_nan_f64(v);
                    serde_json::Number::from_f64(normalized)
                        .map(Self::Number)
                        .unwrap_or_else(|| {
                            Self::String(format_delta_non_finite_float(normalized).to_string())
                        })
                }
            }
            StatsScalar::Date(v) => Self::String(v.format("%Y-%m-%d").to_string()),
            StatsScalar::Timestamp(v) => {
                Self::String(v.format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string())
            }
            StatsScalar::TimestampNtz(v) => {
                Self::String(v.format("%Y-%m-%dT%H:%M:%S%.3f").to_string())
            }
            StatsScalar::Decimal { unscaled, scale } => {
                Self::ExactNumber(decimal_stats_number(unscaled, scale)?)
            }
            StatsScalar::String(v) => Self::String(v),
            StatsScalar::Bytes(v) => {
                let escaped_bytes = v
                    .into_iter()
                    .flat_map(std::ascii::escape_default)
                    .collect::<Vec<u8>>();
                // escape_default always produces valid ASCII.
                let escaped_string = String::from_utf8_lossy_owned(escaped_bytes);
                Self::String(escaped_string)
            }
            StatsScalar::Uuid(v) => Self::String(v.hyphenated().to_string()),
        })
    }
}

fn stats_scalar_extreme(lhs: StatsScalar, rhs: StatsScalar, is_min: bool) -> StatsScalar {
    match (&lhs, &rhs) {
        (StatsScalar::Float32(l), StatsScalar::Float32(r)) => {
            let (l, r) = (canonicalize_nan_f32(*l), canonicalize_nan_f32(*r));
            let take_lhs = if is_min {
                l.total_cmp(&r).is_le()
            } else {
                l.total_cmp(&r).is_ge()
            };
            StatsScalar::Float32(if take_lhs { l } else { r })
        }
        (StatsScalar::Float64(l), StatsScalar::Float64(r)) => {
            let (l, r) = (canonicalize_nan_f64(*l), canonicalize_nan_f64(*r));
            let take_lhs = if is_min {
                l.total_cmp(&r).is_le()
            } else {
                l.total_cmp(&r).is_ge()
            };
            StatsScalar::Float64(if take_lhs { l } else { r })
        }
        _ => {
            if (is_min && lhs < rhs) || (!is_min && lhs > rhs) {
                lhs
            } else {
                rhs
            }
        }
    }
}

/// Aggregated stats from multiple row groups
struct AggregatedStats {
    pub min: Option<StatsScalar>,
    pub max: Option<StatsScalar>,
    pub null_count: Option<u64>,
    pub has_unindexed_non_null: bool,
}

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/delta-io/delta/blob/v4.5.0/spark/src/main/scala/org/apache/spark/sql/delta/stats/StatisticsCollection.scala#L920-L987
fn truncate_string_max(value: &mut String, length: usize) -> bool {
    if value.is_empty() || value.len() <= length {
        return true;
    }
    if length == 0 {
        return false;
    }
    // Delta's maximum uses JVM String offsets. Never split a surrogate pair,
    // and extend past U+10FFFF only while the prefix stays within twice the limit.
    let mut units = 0;
    for (offset, c) in value.char_indices() {
        if units >= length && c != char::MAX {
            value.truncate(offset);
            value.push(if c < '\x7f' { '\x7f' } else { char::MAX });
            return true;
        }
        units += c.len_utf16();
        if units > length.saturating_mul(2) {
            return false;
        }
    }
    true
}
// SPDX-SnippetEnd

impl AggregatedStats {
    fn truncate_strings(&mut self, length: usize) {
        // Delta's minimum uses Spark substring, which counts Unicode code points.
        if let Some(StatsScalar::String(value)) = &mut self.min
            && let Some((offset, _)) = value.char_indices().nth(length)
        {
            value.truncate(offset);
        }
        if let Some(StatsScalar::String(value)) = &mut self.max
            && !truncate_string_max(value, length)
        {
            self.max = None;
        }
    }

    fn from_parquet(
        stats: &Statistics,
        logical_type: Option<&LogicalType>,
        collect_min_max: bool,
        group_num_rows: Option<u64>,
    ) -> Self {
        let null_count = stats.null_count_opt();
        if !collect_min_max {
            return Self {
                min: None,
                max: None,
                null_count,
                has_unindexed_non_null: false,
            };
        }
        if stats.min_bytes_opt().is_some() && stats.max_bytes_opt().is_some() {
            let min = StatsScalar::try_from_stats(stats, logical_type, true).ok();
            let max = StatsScalar::try_from_stats(stats, logical_type, false).ok();
            let has_unindexed_non_null = min.is_none() || max.is_none();
            Self {
                min,
                max,
                null_count,
                has_unindexed_non_null,
            }
        } else {
            let provably_all_null = group_num_rows.is_some_and(|n| null_count == Some(n));
            Self {
                min: None,
                max: None,
                null_count,
                has_unindexed_non_null: !provably_all_null,
            }
        }
    }
}

impl AddAssign for AggregatedStats {
    fn add_assign(&mut self, rhs: Self) {
        let has_unindexed = self.has_unindexed_non_null || rhs.has_unindexed_non_null;
        self.has_unindexed_non_null = has_unindexed;
        if has_unindexed {
            self.min = None;
            self.max = None;
        } else {
            self.min = match (self.min.take(), rhs.min) {
                (Some(lhs), Some(rhs)) => Some(stats_scalar_extreme(lhs, rhs, true)),
                (Some(x), None) | (None, Some(x)) => Some(x),
                (None, None) => None,
            };
            self.max = match (self.max.take(), rhs.max) {
                (Some(lhs), Some(rhs)) => Some(stats_scalar_extreme(lhs, rhs, false)),
                (Some(x), None) | (None, Some(x)) => Some(x),
                (None, None) => None,
            };
        }
        self.null_count = self
            .null_count
            .zip(rhs.null_count)
            .and_then(|(left, right)| left.checked_add(right));
    }
}

fn insert_value_stat(
    values: &mut HashMap<String, ColumnValueStat>,
    path: &[String],
    value: StatValue,
) -> Result<(), DeltaTableError> {
    let Some((field, remaining)) = path.split_first() else {
        return Err(DeltaTableError::generic(
            "column value statistic has an empty path",
        ));
    };
    if remaining.is_empty() {
        values.insert(field.clone(), ColumnValueStat::Value(value));
        return Ok(());
    }

    let child = values
        .entry(field.clone())
        .or_insert_with(|| ColumnValueStat::Column(HashMap::new()));
    match child {
        ColumnValueStat::Column(children) => insert_value_stat(children, remaining, value),
        ColumnValueStat::Value(_) => Err(DeltaTableError::generic(format!(
            "cannot nest a column value statistic below {field:?}"
        ))),
    }
}

fn insert_count_stat(
    null_counts: &mut HashMap<String, ColumnCountStat>,
    path: &[String],
    null_count: i64,
) -> Result<(), DeltaTableError> {
    let Some((field, remaining)) = path.split_first() else {
        return Err(DeltaTableError::generic(
            "column null-count statistic has an empty path",
        ));
    };
    if remaining.is_empty() {
        null_counts.insert(field.clone(), ColumnCountStat::Value(null_count));
        return Ok(());
    }

    let child = null_counts
        .entry(field.clone())
        .or_insert_with(|| ColumnCountStat::Column(HashMap::new()));
    match child {
        ColumnCountStat::Column(null_counts) => {
            insert_count_stat(null_counts, remaining, null_count)
        }
        ColumnCountStat::Value(_) => Err(DeltaTableError::generic(format!(
            "cannot nest a column null-count statistic below {field:?}"
        ))),
    }
}

fn apply_min_max_for_column(
    statistics: AggregatedStats,
    column_descr: Arc<ColumnDescriptor>,
    column_path_parts: &[String],
    min_values: &mut HashMap<String, ColumnValueStat>,
    max_values: &mut HashMap<String, ColumnValueStat>,
    null_counts: &mut HashMap<String, ColumnCountStat>,
    repeated_null_counts: &HashMap<ColumnName, u64>,
) -> Result<(), DeltaTableError> {
    // A repeated Parquet leaf counts null elements as well as null containers. Delta requires the
    // null count of the array or map itself, so only use counts observed from Arrow container data.
    if column_descr.max_rep_level() > 0 {
        if let Some((path, null_count)) = repeated_null_counts
            .iter()
            .filter(|(path, _)| column_path_parts.starts_with(path.path()))
            .max_by_key(|(path, _)| path.path().len())
            .and_then(|(path, value)| i64::try_from(*value).ok().map(|value| (path, value)))
        {
            insert_count_stat(null_counts, path.path(), null_count)?;
        }

        return Ok(());
    }

    if let Some(min) = statistics.min {
        insert_value_stat(min_values, column_path_parts, StatValue::try_from(min)?)?;
    }

    if let Some(max) = statistics.max {
        insert_value_stat(max_values, column_path_parts, StatValue::try_from(max)?)?;
    }

    if let Some(null_count) = statistics
        .null_count
        .and_then(|value| i64::try_from(value).ok())
    {
        insert_count_stat(null_counts, column_path_parts, null_count)?;
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    #![expect(clippy::expect_used, clippy::unwrap_used, clippy::panic)]

    use parquet::file::statistics::Statistics;

    use super::*;

    #[test]
    fn stats_scalar_handles_timestamp_ntz_correctly() {
        let micros = 1_700_000_000_123_456;
        let stats = Statistics::int64(Some(micros), Some(micros), None, Some(0), false);

        let logical_timestamp = LogicalType::timestamp(true, TimeUnit::MICROS);
        let logical_timestamp_ntz = LogicalType::timestamp(false, TimeUnit::MICROS);

        let expected = chrono::DateTime::from_timestamp_micros(micros)
            .expect("valid timestamp")
            .naive_utc();

        let scalar_timestamp =
            StatsScalar::try_from_stats(&stats, Some(&logical_timestamp), true).unwrap();
        let scalar_timestamp_ntz =
            StatsScalar::try_from_stats(&stats, Some(&logical_timestamp_ntz), true).unwrap();

        if let StatsScalar::Timestamp(value) = &scalar_timestamp {
            assert_eq!(value, &expected);
        } else {
            panic!("Expected timestamp scalar");
        }

        if let StatsScalar::TimestampNtz(value) = &scalar_timestamp_ntz {
            assert_eq!(value, &expected);
        } else {
            panic!("Expected timestamp ntz scalar");
        }

        let timestamp_json = StatValue::try_from(scalar_timestamp).unwrap();
        let timestamp_ntz_json = StatValue::try_from(scalar_timestamp_ntz).unwrap();

        assert_eq!(
            timestamp_json,
            StatValue::String(expected.format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string())
        );
        assert_eq!(
            timestamp_ntz_json,
            StatValue::String(expected.format("%Y-%m-%dT%H:%M:%S%.3f").to_string())
        );
    }

    #[test]
    fn decimal_stats_preserve_exact_values() {
        let integer = StatValue::try_from(StatsScalar::Decimal {
            unscaled: 9_007_199_254_740_993,
            scale: 0,
        })
        .unwrap();
        let fractional = StatValue::try_from(StatsScalar::Decimal {
            unscaled: -12_345_678_901_234_567_890_123_456_789_012_345_678,
            scale: 18,
        })
        .unwrap();

        assert_eq!(serde_json::to_string(&integer).unwrap(), "9007199254740993");
        assert_eq!(
            serde_json::to_string(&fractional).unwrap(),
            "-12345678901234567890.123456789012345678"
        );
    }

    #[test]
    fn aggregated_stats_require_every_row_group_field() {
        let complete = Statistics::int32(Some(1), Some(3), None, Some(0), false);
        let missing_bounds = Statistics::int32(None, None, None, Some(2), false);
        let missing_null_count = Statistics::int32(Some(0), Some(4), None, None, false);

        let mut bounds = AggregatedStats::from_parquet(&complete, None, true, None);
        bounds += AggregatedStats::from_parquet(&missing_bounds, None, true, None);
        assert_eq!(bounds.min, None);
        assert_eq!(bounds.max, None);
        assert_eq!(bounds.null_count, Some(2));

        let mut nulls = AggregatedStats::from_parquet(&complete, None, true, None);
        nulls += AggregatedStats::from_parquet(&missing_null_count, None, true, None);
        assert_eq!(nulls.null_count, None);
    }

    #[test]
    fn byte_array_decimal_stats_decode_and_reject_invalid_lengths() {
        use parquet::data_type::ByteArray;

        let decimal_type = LogicalType::decimal(2, 10);
        // -123.45 -> -12345 = 0xCFC7 (2-byte big-endian two's complement);
        //  678.90 ->  67890 = 0x010932 (3-byte big-endian two's complement).
        let valid = Statistics::byte_array(
            Some(ByteArray::from(vec![0xCF, 0xC7])),
            Some(ByteArray::from(vec![0x01, 0x09, 0x32])),
            None,
            Some(0),
            false,
        );
        let min_scalar = StatsScalar::try_from_stats(&valid, Some(&decimal_type), true).unwrap();
        let max_scalar = StatsScalar::try_from_stats(&valid, Some(&decimal_type), false).unwrap();
        assert_eq!(
            min_scalar,
            StatsScalar::Decimal {
                unscaled: -12_345,
                scale: 2,
            }
        );
        assert_eq!(
            max_scalar,
            StatsScalar::Decimal {
                unscaled: 67_890,
                scale: 2,
            }
        );
        assert_eq!(
            serde_json::to_string(&StatValue::try_from(min_scalar).unwrap()).unwrap(),
            "-123.45"
        );
        assert_eq!(
            serde_json::to_string(&StatValue::try_from(max_scalar).unwrap()).unwrap(),
            "678.90"
        );

        let empty = Statistics::byte_array(
            Some(ByteArray::from(Vec::<u8>::new())),
            Some(ByteArray::from(vec![0x01; 17])),
            None,
            Some(0),
            false,
        );
        assert!(StatsScalar::try_from_stats(&empty, Some(&decimal_type), true).is_err());
        assert!(StatsScalar::try_from_stats(&empty, Some(&decimal_type), false).is_err());
    }

    #[test]
    fn variant_stats_z85_roundtrip_and_path_normalization() {
        use datafusion::arrow::datatypes::DataType as ArrowDataType;

        assert_eq!(normalize_spark_variant_path("$").as_deref(), Some("$"));
        assert_eq!(
            normalize_spark_variant_path("$.a.b").as_deref(),
            Some("$['a']['b']")
        );
        assert_eq!(
            normalize_spark_variant_path("$['a.b']['c\\'d']").as_deref(),
            Some("$['a.b']['c\\'d']")
        );
        assert_eq!(normalize_spark_variant_path("$.arr[0]"), None);

        let mut map = BTreeMap::new();
        map.insert("$['id']".to_string(), StatsScalar::Int32(42));
        map.insert(
            "$['name']".to_string(),
            StatsScalar::String("delta".to_string()),
        );
        map.insert("$['score']".to_string(), StatsScalar::Float64(-0.0));
        let encoded = encode_variant_stats_object(map).unwrap().unwrap();

        assert_eq!(
            decode_variant_stats_bound(&encoded, "$['id']", &ArrowDataType::Int32),
            Some(ScalarValue::Int32(Some(42)))
        );
        assert_eq!(
            decode_variant_stats_bound(&encoded, "$['id']", &ArrowDataType::Int64),
            Some(ScalarValue::Int64(Some(42)))
        );
        // Type mismatch (Int32 stat queried as Utf8) must conservatively return None.
        assert_eq!(
            decode_variant_stats_bound(&encoded, "$['id']", &ArrowDataType::Utf8),
            None
        );
        assert_eq!(
            decode_variant_stats_bound(&encoded, "$['name']", &ArrowDataType::Utf8),
            Some(ScalarValue::Utf8(Some("delta".to_string())))
        );
        // -0.0 is canonicalized to +0.0.
        assert_eq!(
            decode_variant_stats_bound(&encoded, "$['score']", &ArrowDataType::Float64),
            Some(ScalarValue::Float64(Some(0.0)))
        );
        assert_eq!(
            decode_variant_stats_bound(&encoded, "$['missing']", &ArrowDataType::Int32),
            None
        );
    }
}
