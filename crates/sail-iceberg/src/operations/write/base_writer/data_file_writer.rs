// SPDX-License-Identifier: Apache-2.0

use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};

use ordered_float::OrderedFloat;
use parquet::basic::{ConvertedType, LogicalType, TimeUnit, Type as PhysicalType};
use parquet::file::metadata::ParquetMetaData;
use parquet::file::statistics::{Statistics, ValueStatistics};
use parquet::schema::types::ColumnDescriptor;

use crate::operations::write::WriteOutcome;
use crate::operations::write::arrow_parquet::ParquetFileMeta;
use crate::operations::write::metrics::{MetricsConfig, MetricsMode};
use crate::spec::types::values::{Literal, PrimitiveLiteral};
use crate::spec::types::{PrimitiveType, Type};
use crate::spec::{DataContentType, DataFile, DataFileFormat, Datum, Schema};

mod variant;

pub struct DataFileWriter {
    pub partition_spec_id: i32,
    pub file_path: String,
    pub partition_values: Vec<Option<Literal>>,
}

impl DataFileWriter {
    pub fn new(
        partition_spec_id: i32,
        file_path: String,
        partition_values: Vec<Option<Literal>>,
    ) -> Self {
        Self {
            partition_spec_id,
            file_path,
            partition_values,
        }
    }

    /// Finish a delete-file write without collecting column bounds.
    pub fn finish_without_bounds(self, meta: ParquetFileMeta) -> Result<WriteOutcome, String> {
        let empty_schema = Schema::builder().with_schema_id(0).build()?;
        self.finish_with_schema(meta, &empty_schema, &MetricsConfig::counts())
    }

    pub fn finish_with_schema(
        self,
        meta: ParquetFileMeta,
        iceberg_schema: &Schema,
        metrics: &MetricsConfig,
    ) -> Result<WriteOutcome, String> {
        let aggregated =
            aggregate_from_parquet_metadata(&meta.parquet_metadata, iceberg_schema, metrics)?;

        let data_file = DataFile {
            content: DataContentType::Data,
            file_path: self.file_path,
            file_format: DataFileFormat::Parquet,
            partition: self.partition_values,
            record_count: meta.num_rows,
            file_size_in_bytes: meta.file_size,
            column_sizes: aggregated.column_sizes,
            value_counts: aggregated.value_counts,
            null_value_counts: aggregated.null_value_counts,
            nan_value_counts: aggregated.nan_value_counts,
            lower_bounds: aggregated.lower_bounds,
            upper_bounds: aggregated.upper_bounds,
            block_size_in_bytes: None,
            key_metadata: None,
            split_offsets: aggregated.split_offsets,
            equality_ids: Vec::new(),
            sort_order_id: None,
            first_row_id: None,
            partition_spec_id: self.partition_spec_id,
            referenced_data_file: None,
            content_offset: None,
            content_size_in_bytes: None,
        };
        Ok(WriteOutcome { data_file })
    }
}

#[derive(Default)]
pub(crate) struct AggregatedMetadata {
    pub(crate) column_sizes: HashMap<i32, u64>,
    pub(crate) value_counts: HashMap<i32, u64>,
    pub(crate) null_value_counts: HashMap<i32, u64>,
    pub(crate) nan_value_counts: HashMap<i32, u64>,
    pub(crate) lower_bounds: HashMap<i32, Datum>,
    pub(crate) upper_bounds: HashMap<i32, Datum>,
    split_offsets: Vec<i64>,
}

struct MetricColumnInfo<'a> {
    field_id: i32,
    count_values: bool,
    repeated: bool,
    primitive_type: Option<&'a PrimitiveType>,
}

fn typed_statistics_bounds<T>(
    statistics: &ValueStatistics<T>,
    iceberg_type: &PrimitiveType,
    to_literal: impl Fn(&T) -> Option<PrimitiveLiteral>,
) -> (Option<Datum>, Option<Datum>) {
    let lower = if statistics.min_is_exact() {
        statistics
            .min_opt()
            .and_then(&to_literal)
            .map(|literal| Datum::new(iceberg_type.clone(), literal))
    } else {
        None
    };
    let upper = if statistics.max_is_exact() {
        statistics
            .max_opt()
            .and_then(to_literal)
            .map(|literal| Datum::new(iceberg_type.clone(), literal))
    } else {
        None
    };
    (lower, upper)
}

fn signed_bytes_to_i128(bytes: &[u8]) -> Option<i128> {
    if bytes.is_empty() || bytes.len() > size_of::<i128>() {
        return None;
    }
    let fill = if bytes[0] & 0x80 == 0 { 0 } else { u8::MAX };
    let mut value = [fill; size_of::<i128>()];
    let offset = value.len() - bytes.len();
    value[offset..].copy_from_slice(bytes);
    Some(i128::from_be_bytes(value))
}

fn bytes_to_literal(bytes: &[u8], iceberg_type: &PrimitiveType) -> Option<PrimitiveLiteral> {
    match iceberg_type {
        PrimitiveType::String => std::str::from_utf8(bytes)
            .ok()
            .map(|value| PrimitiveLiteral::String(value.to_string())),
        PrimitiveType::Uuid => bytes
            .try_into()
            .ok()
            .map(u128::from_be_bytes)
            .map(PrimitiveLiteral::UInt128),
        PrimitiveType::Fixed(length) if bytes.len() == *length as usize => {
            Some(PrimitiveLiteral::Binary(bytes.to_vec()))
        }
        PrimitiveType::Binary => Some(PrimitiveLiteral::Binary(bytes.to_vec())),
        PrimitiveType::Decimal { .. } => signed_bytes_to_i128(bytes).map(PrimitiveLiteral::Int128),
        _ => None,
    }
}

fn parquet_statistics_bounds(
    statistics: &Statistics,
    iceberg_type: &PrimitiveType,
) -> (Option<Datum>, Option<Datum>) {
    match (statistics, iceberg_type) {
        (Statistics::Boolean(statistics), PrimitiveType::Boolean) => {
            typed_statistics_bounds(statistics, iceberg_type, |value| {
                Some(PrimitiveLiteral::Boolean(*value))
            })
        }
        (Statistics::Int32(statistics), PrimitiveType::Int | PrimitiveType::Date) => {
            typed_statistics_bounds(statistics, iceberg_type, |value| {
                Some(PrimitiveLiteral::Int(*value))
            })
        }
        (Statistics::Int32(statistics), PrimitiveType::Decimal { .. }) => {
            typed_statistics_bounds(statistics, iceberg_type, |value| {
                Some(PrimitiveLiteral::Int128(i128::from(*value)))
            })
        }
        (
            Statistics::Int64(statistics),
            PrimitiveType::Long
            | PrimitiveType::Time
            | PrimitiveType::Timestamp
            | PrimitiveType::Timestamptz
            | PrimitiveType::TimestampNs
            | PrimitiveType::TimestamptzNs,
        ) => typed_statistics_bounds(statistics, iceberg_type, |value| {
            Some(PrimitiveLiteral::Long(*value))
        }),
        (Statistics::Int64(statistics), PrimitiveType::Decimal { .. }) => {
            typed_statistics_bounds(statistics, iceberg_type, |value| {
                Some(PrimitiveLiteral::Int128(i128::from(*value)))
            })
        }
        (Statistics::Float(statistics), PrimitiveType::Float) => {
            typed_statistics_bounds(statistics, iceberg_type, |value| {
                (!value.is_nan()).then_some(PrimitiveLiteral::Float(OrderedFloat(*value)))
            })
        }
        (Statistics::Double(statistics), PrimitiveType::Double) => {
            typed_statistics_bounds(statistics, iceberg_type, |value| {
                (!value.is_nan()).then_some(PrimitiveLiteral::Double(OrderedFloat(*value)))
            })
        }
        (Statistics::ByteArray(statistics), _) => {
            typed_statistics_bounds(statistics, iceberg_type, |value| {
                bytes_to_literal(value.data(), iceberg_type)
            })
        }
        (Statistics::FixedLenByteArray(statistics), _) => {
            typed_statistics_bounds(statistics, iceberg_type, |value| {
                bytes_to_literal(value.data(), iceberg_type)
            })
        }
        _ => (None, None),
    }
}

fn floating_nan_count(
    statistics: Option<&Statistics>,
    null_count: Option<u64>,
    num_values: u64,
) -> Option<u64> {
    if num_values == 0 {
        return Some(0);
    }
    let statistics = statistics?;
    if !matches!(statistics, Statistics::Float(_) | Statistics::Double(_)) {
        return None;
    }
    if let Some(nan_count) = statistics.nan_count_opt() {
        return Some(nan_count);
    }
    // All-null row groups have no non-null values encoded, so Parquet may omit nan_count.
    if null_count == Some(num_values) {
        return Some(0);
    }
    None
}

fn bound_cmp(left: &PrimitiveLiteral, right: &PrimitiveLiteral) -> Ordering {
    match (left, right) {
        (PrimitiveLiteral::Float(left), PrimitiveLiteral::Float(right)) => {
            left.0.total_cmp(&right.0)
        }
        (PrimitiveLiteral::Double(left), PrimitiveLiteral::Double(right)) => {
            left.0.total_cmp(&right.0)
        }
        _ => left.cmp(right),
    }
}

fn update_bound(
    bounds: &mut HashMap<i32, Datum>,
    unknown: &mut HashSet<i32>,
    field_id: i32,
    value: Option<Datum>,
    lower: bool,
) {
    if unknown.contains(&field_id) {
        return;
    }
    let Some(value) = value else {
        bounds.remove(&field_id);
        unknown.insert(field_id);
        return;
    };
    bounds
        .entry(field_id)
        .and_modify(|current| {
            let ordering = bound_cmp(&value.literal, &current.literal);
            if (lower && ordering.is_lt()) || (!lower && ordering.is_gt()) {
                *current = value.clone();
            }
        })
        .or_insert(value);
}

fn aggregate_from_parquet_metadata(
    parquet_meta: &ParquetMetaData,
    iceberg_schema: &Schema,
    metrics: &MetricsConfig,
) -> Result<AggregatedMetadata, String> {
    let schema_descr = parquet_meta.file_metadata().schema_descr();
    let metric_fields = schema_descr
        .columns()
        .iter()
        .map(|column| {
            let mut node = schema_descr.root_schema();
            let mut field_id = None;
            let mut variant_depth = None;
            let mut repeated = column.max_rep_level() > 0;
            for (depth, name) in column.path().parts().iter().enumerate() {
                node = node
                    .get_fields()
                    .iter()
                    .find(|field| field.name() == name)?
                    .as_ref();
                let info = node.get_basic_info();
                if info.has_id() {
                    field_id = Some(info.id());
                    if let Some(field) = iceberg_schema.field_by_id(info.id()) {
                        match field.field_type.as_ref() {
                            Type::Primitive(PrimitiveType::Variant) => {
                                variant_depth = Some(depth);
                            }
                            Type::List(_) | Type::Map(_) => {
                                repeated = true;
                            }
                            Type::Primitive(_) | Type::Struct(_) => {}
                        }
                    }
                }
            }
            let count_values = variant_depth.is_none_or(|depth| {
                column.path().parts().len() == depth + 2
                    && column.path().parts()[depth + 1] == "metadata"
            });
            field_id.map(|id| MetricColumnInfo {
                field_id: id,
                count_values,
                repeated,
                primitive_type: iceberg_schema.field_by_id(id).and_then(|field| {
                    match field.field_type.as_ref() {
                        Type::Primitive(primitive_type) => Some(primitive_type),
                        Type::Struct(_) | Type::List(_) | Type::Map(_) => None,
                    }
                }),
            })
        })
        .collect::<Vec<_>>();

    aggregate_columns(parquet_meta, metrics, &metric_fields, false)
}

pub(crate) fn imported_parquet_metrics(
    metadata: &ParquetMetaData,
    schema: &Schema,
    config: &MetricsConfig,
    ids: &[Option<i32>],
) -> Result<AggregatedMetadata, String> {
    let columns = metadata.file_metadata().schema_descr().columns();
    if columns.len() != ids.len() {
        return Err("Invalid Parquet leaf column mapping".into());
    }
    let mut seen = HashSet::new();
    let mut fields = Vec::with_capacity(columns.len());
    for (index, (column, id)) in columns.iter().zip(ids).enumerate() {
        let Some(field) = id.and_then(|id| schema.field_by_id(id)) else {
            fields.push(None);
            continue;
        };
        let Type::Primitive(ty) = field.field_type.as_ref() else {
            fields.push(None);
            continue;
        };
        if !seen.insert(field.id) {
            return Err(format!(
                "Multiple Parquet columns map to Iceberg field ID {}",
                field.id
            ));
        }
        // Iceberg's footer reader retains only the compressed size for repeated
        // leaves, INT96, and columns missing statistics in any row group.
        let count_values = column.max_rep_level() == 0
            && (matches!(ty, PrimitiveType::Variant) || compatible_import_type(column, ty))
            && metadata.row_groups().iter().all(|rg| {
                rg.column(index).statistics().is_some_and(|stats| {
                    // Required leaves can have nulls from an optional parent.
                    // Only a nullable physical leaf can violate the required
                    // target field itself. Variant counts come from a separate
                    // required metadata child, so check the group's nullability.
                    if field.required
                        && (column.self_type().is_optional()
                            || (matches!(ty, PrimitiveType::Variant) && column.max_def_level() > 0))
                        && stats.null_count_opt() != Some(0)
                    {
                        return false;
                    }
                    if stats.null_count_opt().is_none()
                        && stats.min_bytes_opt().is_none()
                        && stats.max_bytes_opt().is_none()
                    {
                        return false;
                    }
                    // A naive timestamp cast to UTC also has to fit chrono's
                    // datetime range, even without a change in units.
                    let attach_utc = matches!(ty, PrimitiveType::Timestamptz)
                        && matches!(column.logical_type_ref(), Some(LogicalType::Timestamp(t)) if !t.is_adjusted_to_u_t_c);
                    if let Some(scale) = timestamp_scale(column, ty)
                        && (scale > 1 || attach_utc)
                        && stats.null_count_opt() != u64::try_from(rg.num_rows()).ok()
                    {
                        let Statistics::Int64(values) = stats else {
                            return false;
                        };
                        let fits = |value: &i64| {
                            value.checked_mul(scale).is_some_and(|v| {
                                !attach_utc || chrono::DateTime::from_timestamp_micros(v).is_some()
                            })
                        };
                        return values.min_opt().is_some_and(fits) && values.max_opt().is_some_and(fits);
                    }
                    true
                })
            });
        fields.push(Some(MetricColumnInfo {
            field_id: field.id,
            count_values,
            repeated: column.max_rep_level() > 0,
            primitive_type: Some(ty),
        }));
    }
    let mut result = aggregate_columns(metadata, config, &fields, true)?;
    for (index, field) in fields.iter().enumerate() {
        let Some(field) = field else { continue };
        // Java compares UUIDs as two signed longs, Parquet as unsigned bytes.
        // Only singleton ranges are safe for both readers.
        if matches!(field.primitive_type, Some(PrimitiveType::Uuid))
            && result.lower_bounds.get(&field.field_id) != result.upper_bounds.get(&field.field_id)
        {
            result.lower_bounds.remove(&field.field_id);
            result.upper_bounds.remove(&field.field_id);
        }
        let mode = config.mode(field.field_id);
        if matches!(field.primitive_type, Some(PrimitiveType::Variant))
            && !field.repeated
            && mode.has_bounds()
            && let Some((lower, upper)) = variant::bounds(metadata, index, mode)
        {
            result.lower_bounds.insert(field.field_id, lower);
            result.upper_bounds.insert(field.field_id, upper);
        }
    }
    Ok(result)
}

// A cast that can fail or change nullability must not be bypassed by
// metadata-only COUNT, MIN or MAX. Keep just the size for such imports.
fn compatible_import_type(column: &ColumnDescriptor, ty: &PrimitiveType) -> bool {
    use ConvertedType as C;
    use PhysicalType as T;
    use PrimitiveType as P;

    let converted = column.converted_type();
    let logical = column.logical_type_ref();
    let plain = converted == C::NONE && logical.is_none();
    match (column.physical_type(), ty) {
        (T::BOOLEAN, P::Boolean) | (T::FLOAT, P::Float | P::Double) | (T::DOUBLE, P::Double) => {
            plain
        }
        (T::INT32, P::Int | P::Long) => {
            plain
                || matches!(
                    converted,
                    C::INT_8 | C::INT_16 | C::INT_32 | C::UINT_8 | C::UINT_16
                )
        }
        (T::INT64, P::Long) => plain || converted == C::INT_64,
        (_, P::Decimal { precision, scale }) => {
            converted == C::DECIMAL
                && column.type_scale() == *scale as i32
                && column.type_precision() <= *precision as i32
        }
        (T::INT32, P::Date) => converted == C::DATE,
        (T::INT64, P::Time) => converted == C::TIME_MICROS,
        (T::INT64, P::Timestamp | P::Timestamptz | P::TimestampNs | P::TimestamptzNs) => {
            matches!(converted, C::TIMESTAMP_MILLIS | C::TIMESTAMP_MICROS)
                || matches!(logical, Some(LogicalType::Timestamp(_)))
        }
        (T::BYTE_ARRAY, P::String) => converted == C::UTF8,
        (T::BYTE_ARRAY, P::Binary) => plain || converted == C::UTF8,
        (T::FIXED_LEN_BYTE_ARRAY, P::Fixed(width)) => {
            plain && column.type_length() as u64 == *width
        }
        (T::FIXED_LEN_BYTE_ARRAY, P::Uuid) => {
            column.type_length() == 16 && (plain || matches!(logical, Some(LogicalType::Uuid)))
        }
        _ => matches!(logical, Some(LogicalType::Unknown)),
    }
}

fn timestamp_scale(column: &ColumnDescriptor, ty: &PrimitiveType) -> Option<i64> {
    use PrimitiveType as P;
    let nanos = match ty {
        P::Timestamp | P::Timestamptz => false,
        P::TimestampNs | P::TimestamptzNs => true,
        _ => return None,
    };
    match column.converted_type() {
        ConvertedType::TIMESTAMP_MILLIS => Some(if nanos { 1_000_000 } else { 1_000 }),
        ConvertedType::TIMESTAMP_MICROS => Some(if nanos { 1_000 } else { 1 }),
        _ if nanos
            && matches!(column.logical_type_ref(), Some(LogicalType::Timestamp(t)) if t.unit == TimeUnit::NANOS) =>
        {
            Some(1)
        }
        _ => None,
    }
}

fn imported_statistics_bounds(
    statistics: &Statistics,
    column: &ColumnDescriptor,
    ty: &PrimitiveType,
) -> (Option<Datum>, Option<Datum>) {
    use PrimitiveType as P;

    let (mut lower, mut upper) = match (statistics, ty) {
        (
            Statistics::Int64(stats),
            P::Timestamp | P::Timestamptz | P::TimestampNs | P::TimestamptzNs,
        ) => {
            let Some(scale) = timestamp_scale(column, ty) else {
                return (None, None);
            };
            typed_statistics_bounds(stats, ty, |v| {
                v.checked_mul(scale).map(PrimitiveLiteral::Long)
            })
        }
        (Statistics::Int32(stats), P::Long) => {
            typed_statistics_bounds(stats, ty, |v| Some(PrimitiveLiteral::Long(i64::from(*v))))
        }
        (Statistics::Float(stats), P::Double) => typed_statistics_bounds(stats, ty, |v| {
            (!v.is_nan()).then_some(PrimitiveLiteral::Double(OrderedFloat(f64::from(*v))))
        }),
        (Statistics::ByteArray(_) | Statistics::FixedLenByteArray(_), _) => {
            // parquet-mr omits the optional exactness flags. Modern min_value
            // and max_value remain conservative bounds without those flags.
            if statistics.is_min_max_deprecated() {
                return (None, None);
            }
            let bound =
                |bytes: &[u8]| bytes_to_literal(bytes, ty).map(|v| Datum::new(ty.clone(), v));
            (
                statistics.min_bytes_opt().and_then(bound),
                statistics.max_bytes_opt().and_then(bound),
            )
        }
        _ => parquet_statistics_bounds(statistics, ty),
    };
    // Parquet writers may compare both signed zeros as equal. Enclose both
    // when translating their extrema to Iceberg's total ordering.
    for (bound, zero) in [(&mut lower, -0.0), (&mut upper, 0.0)] {
        match bound.as_mut().map(|d| &mut d.literal) {
            Some(PrimitiveLiteral::Float(v)) if v.0 == 0.0 => v.0 = zero as f32,
            Some(PrimitiveLiteral::Double(v)) if v.0 == 0.0 => v.0 = zero,
            _ => {}
        }
    }
    (lower, upper)
}

fn aggregate_columns(
    metadata: &ParquetMetaData,
    metrics: &MetricsConfig,
    metric_fields: &[Option<MetricColumnInfo<'_>>],
    imported: bool,
) -> Result<AggregatedMetadata, String> {
    let mut col_sizes: HashMap<i32, u64> = HashMap::new();
    let mut val_counts: HashMap<i32, u64> = HashMap::new();
    let mut null_counts: HashMap<i32, u64> = HashMap::new();
    let mut null_counts_unknown: HashSet<i32> = HashSet::new();
    let mut nan_counts: HashMap<i32, u64> = HashMap::new();
    let mut nan_counts_unknown: HashSet<i32> = HashSet::new();
    let mut lower_bounds: HashMap<i32, Datum> = HashMap::new();
    let mut lower_bounds_unknown: HashSet<i32> = HashSet::new();
    let mut upper_bounds: HashMap<i32, Datum> = HashMap::new();
    let mut upper_bounds_unknown: HashSet<i32> = HashSet::new();
    let mut split_offsets: Vec<i64> = Vec::new();

    for rg in metadata.row_groups() {
        if !imported && let Some(off) = rg.file_offset() {
            split_offsets.push(off);
        }
        for (column_index, column) in rg.columns().iter().enumerate() {
            let Some(info) = &metric_fields[column_index] else {
                continue;
            };
            let field_id = info.field_id;
            let mode = metrics.mode(field_id);
            if mode == MetricsMode::None {
                continue;
            }
            // The Variant metadata leaf alone does not represent the size of the column.
            let variant_metadata =
                imported && matches!(info.primitive_type, Some(PrimitiveType::Variant));
            if !variant_metadata {
                *col_sizes.entry(field_id).or_insert(0) += u64::try_from(column.compressed_size())
                    .map_err(|_| format!("Negative Parquet column size for field {field_id}"))?;
            }
            if !info.count_values {
                continue;
            }
            let num_values = u64::try_from(column.num_values())
                .map_err(|_| format!("Negative Parquet value count for field {field_id}"))?;
            *val_counts.entry(field_id).or_insert(0) += num_values;

            let statistics = column.statistics();
            let null_count = statistics.and_then(Statistics::null_count_opt);
            if !null_counts_unknown.contains(&field_id) {
                if let Some(null_count) = null_count {
                    *null_counts.entry(field_id).or_insert(0) += null_count;
                } else {
                    // A missing row-group statistic makes the file-level count unknown.
                    null_counts.remove(&field_id);
                    null_counts_unknown.insert(field_id);
                }
            }

            let is_floating = matches!(
                info.primitive_type,
                Some(PrimitiveType::Float | PrimitiveType::Double)
            );
            let row_group_nan_count = if is_floating {
                floating_nan_count(statistics, null_count, num_values)
            } else {
                None
            };
            if !imported && is_floating && !info.repeated && !nan_counts_unknown.contains(&field_id)
            {
                if let Some(nan_count) = row_group_nan_count {
                    *nan_counts.entry(field_id).or_insert(0) += nan_count;
                } else {
                    // A missing row-group NaN count makes the file-level count unknown.
                    nan_counts.remove(&field_id);
                    nan_counts_unknown.insert(field_id);
                }
            }

            if variant_metadata || !mode.has_bounds() {
                continue;
            }
            let Some(primitive_type) = info.primitive_type else {
                continue;
            };
            let has_no_ordinary_values = num_values == 0
                || null_count.is_some_and(|nulls| {
                    nulls == num_values
                        || (is_floating
                            && row_group_nan_count
                                .is_some_and(|nans| nulls.saturating_add(nans) == num_values))
                });
            if has_no_ordinary_values {
                continue;
            }
            let (lower, upper) = statistics
                .map(|statistics| {
                    if imported {
                        imported_statistics_bounds(
                            statistics,
                            column.column_descr(),
                            primitive_type,
                        )
                    } else {
                        parquet_statistics_bounds(statistics, primitive_type)
                    }
                })
                .unwrap_or((None, None));
            update_bound(
                &mut lower_bounds,
                &mut lower_bounds_unknown,
                field_id,
                lower,
                true,
            );
            update_bound(
                &mut upper_bounds,
                &mut upper_bounds_unknown,
                field_id,
                upper,
                false,
            );
        }
    }

    let truncate = |bounds: HashMap<i32, Datum>, upper| {
        bounds
            .into_iter()
            .filter_map(|(id, bound)| {
                metrics
                    .mode(id)
                    .truncate_bound(bound, upper)
                    .map(|bound| (id, bound))
            })
            .collect()
    };
    Ok(AggregatedMetadata {
        column_sizes: col_sizes,
        value_counts: val_counts,
        null_value_counts: null_counts,
        nan_value_counts: nan_counts,
        lower_bounds: truncate(lower_bounds, false),
        upper_bounds: truncate(upper_bounds, true),
        split_offsets,
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::Int32Array;
    use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::prelude::{col, lit};
    use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
    use parquet::data_type::ByteArray;
    use parquet::file::properties::WriterProperties;
    use parquet::file::statistics::Statistics;

    use super::*;
    use crate::operations::write::arrow_parquet::ArrowParquetWriter;
    use crate::spec::types::values::PrimitiveLiteral;
    use crate::spec::types::{NestedField, PrimitiveType};

    #[test]
    fn parquet_integer_statistics_produce_iceberg_bounds() {
        let statistics = Statistics::int32(Some(1), Some(3), None, Some(0), false);

        let (lower, upper) = parquet_statistics_bounds(&statistics, &PrimitiveType::Int);

        assert_eq!(
            lower,
            Some(Datum::new(PrimitiveType::Int, PrimitiveLiteral::Int(1)))
        );
        assert_eq!(
            upper,
            Some(Datum::new(PrimitiveType::Int, PrimitiveLiteral::Int(3)))
        );
    }

    #[test]
    fn data_file_writer_preserves_parquet_integer_bounds() -> Result<(), String> {
        futures::executor::block_on(async {
            let arrow_schema = Arc::new(ArrowSchema::new(vec![
                Field::new("id", DataType::Int32, false).with_metadata(HashMap::from([(
                    PARQUET_FIELD_ID_META_KEY.to_string(),
                    "1".to_string(),
                )])),
            ]));
            let batch = RecordBatch::try_new(
                arrow_schema.clone(),
                vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
            )
            .map_err(|error| error.to_string())?;
            let mut parquet_writer = ArrowParquetWriter::try_new(
                arrow_schema.as_ref(),
                WriterProperties::builder().build(),
                Vec::new(),
            )?;
            parquet_writer.write_batch(&batch).await?;
            let (_, metadata) = parquet_writer.close().await?;
            let iceberg_schema = Schema::builder()
                .with_schema_id(0)
                .with_fields(vec![Arc::new(NestedField::required(
                    1,
                    "id",
                    Type::Primitive(PrimitiveType::Int),
                ))])
                .build()?;

            let outcome = DataFileWriter::new(0, "data.parquet".to_string(), vec![])
                .finish_with_schema(
                    metadata,
                    &iceberg_schema,
                    &MetricsConfig::from_properties(
                        &iceberg_schema,
                        &crate::spec::SortOrder::unsorted_order(),
                        &HashMap::new(),
                    )?,
                )?;

            assert_eq!(
                outcome.data_file.lower_bounds.get(&1),
                Some(&Datum::new(PrimitiveType::Int, PrimitiveLiteral::Int(1)))
            );
            assert_eq!(
                outcome.data_file.upper_bounds.get(&1),
                Some(&Datum::new(PrimitiveType::Int, PrimitiveLiteral::Int(3)))
            );

            let (kept, mask) = crate::datasource::pruning::prune_files(
                &[col("id").gt(lit(10i32))],
                None,
                vec![outcome.data_file],
                &iceberg_schema,
            );
            assert!(kept.is_empty());
            assert_eq!(mask, Some(vec![false]));
            Ok(())
        })
    }

    #[test]
    fn variant_metrics_and_unknown_fields_follow_logical_storage() -> Result<(), String> {
        use datafusion::arrow::array::{BinaryArray, NullArray, StructArray};
        use datafusion::arrow::buffer::NullBuffer;
        use parquet::basic::LogicalType;

        futures::executor::block_on(async {
            let children = vec![
                Arc::new(Field::new("metadata", DataType::Binary, false)),
                Arc::new(Field::new("value", DataType::Binary, false)),
            ];
            let variant = StructArray::try_new(
                children.clone().into(),
                vec![
                    Arc::new(BinaryArray::from(vec![Some(&[1, 0, 0][..]), None])),
                    Arc::new(BinaryArray::from(vec![Some(&[0][..]), None])),
                ],
                Some(NullBuffer::from(vec![true, false])),
            )
            .map_err(|error| error.to_string())?;
            let schema = Arc::new(ArrowSchema::new(vec![
                Field::new("v", DataType::Struct(children.into()), true).with_metadata(
                    HashMap::from([
                        (PARQUET_FIELD_ID_META_KEY.to_string(), "1".to_string()),
                        (
                            "ARROW:extension:name".to_string(),
                            "arrow.parquet.variant".to_string(),
                        ),
                    ]),
                ),
                Field::new("unknown", DataType::Null, true).with_metadata(HashMap::from([(
                    PARQUET_FIELD_ID_META_KEY.to_string(),
                    "2".to_string(),
                )])),
            ]));
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![Arc::new(variant), Arc::new(NullArray::new(2))],
            )
            .map_err(|error| error.to_string())?;
            let mut writer = ArrowParquetWriter::try_new(
                &schema,
                WriterProperties::builder().build(),
                Vec::new(),
            )?;
            writer.write_batch(&batch).await?;
            let (_, metadata) = writer.close().await?;
            let fields = metadata
                .parquet_metadata
                .file_metadata()
                .schema_descr()
                .root_schema()
                .get_fields();
            assert_eq!(fields.len(), 1);
            assert!(matches!(
                fields[0].get_basic_info().logical_type_ref(),
                Some(LogicalType::Variant(_))
            ));
            let iceberg_schema = Schema::builder()
                .with_fields(vec![
                    Arc::new(NestedField::optional(
                        1,
                        "v",
                        Type::Primitive(PrimitiveType::Variant),
                    )),
                    Arc::new(NestedField::optional(
                        2,
                        "unknown",
                        Type::Primitive(PrimitiveType::Unknown),
                    )),
                ])
                .build()?;
            let outcome = DataFileWriter::new(0, "data.parquet".to_string(), vec![])
                .finish_with_schema(
                    metadata,
                    &iceberg_schema,
                    &MetricsConfig::from_properties(
                        &iceberg_schema,
                        &crate::spec::SortOrder::unsorted_order(),
                        &HashMap::new(),
                    )?,
                )?;
            assert_eq!(outcome.data_file.record_count, 2);
            assert_eq!(outcome.data_file.value_counts, HashMap::from([(1, 2)]));
            assert_eq!(outcome.data_file.null_value_counts, HashMap::from([(1, 1)]));
            Ok(())
        })
    }

    #[test]
    fn aggregate_statistics_are_absent_when_any_file_metric_is_missing() {
        let mut bounds = HashMap::new();
        let mut unknown = HashSet::new();
        update_bound(
            &mut bounds,
            &mut unknown,
            1,
            Some(Datum::new(PrimitiveType::Int, PrimitiveLiteral::Int(1))),
            true,
        );
        update_bound(&mut bounds, &mut unknown, 1, None, true);
        update_bound(
            &mut bounds,
            &mut unknown,
            1,
            Some(Datum::new(PrimitiveType::Int, PrimitiveLiteral::Int(0))),
            true,
        );
        assert!(!bounds.contains_key(&1));
        assert!(unknown.contains(&1));
    }

    #[test]
    fn statistics_drop_bounds_that_do_not_match_current_arrow_type() {
        let statistics = Statistics::int32(Some(1), Some(3), None, Some(0), false);

        let (lower, upper) = parquet_statistics_bounds(&statistics, &PrimitiveType::String);

        assert_eq!(lower, None);
        assert_eq!(upper, None);
    }

    #[test]
    fn imported_bounds_enclose_signed_zeros() -> Result<(), Box<dyn std::error::Error>> {
        use parquet::schema::parser::parse_message_type;
        use parquet::schema::types::SchemaDescriptor;

        let schema = SchemaDescriptor::new(
            parse_message_type("message row { optional double value; }")?.into(),
        );
        let stats = Statistics::double(Some(0.0), Some(-0.0), None, Some(0), false);
        let (lower, upper) =
            imported_statistics_bounds(&stats, &schema.column(0), &PrimitiveType::Double);
        let bits = |bound: Option<Datum>| match bound?.literal {
            PrimitiveLiteral::Double(v) => Some(v.0.to_bits()),
            _ => None,
        };
        assert_eq!(bits(lower), Some((-0.0_f64).to_bits()));
        assert_eq!(bits(upper), Some(0.0_f64.to_bits()));
        Ok(())
    }

    #[test]
    fn imported_byte_bounds_do_not_require_exactness_flags()
    -> Result<(), Box<dyn std::error::Error>> {
        use parquet::schema::parser::parse_message_type;
        use parquet::schema::types::SchemaDescriptor;

        let schema = SchemaDescriptor::new(
            parse_message_type("message row { optional binary label (UTF8); }")?.into(),
        );
        // parquet-rs decodes omitted parquet-mr exactness flags as false.
        for deprecated in [false, true] {
            let stats = Statistics::ByteArray(
                ValueStatistics::new(
                    Some(ByteArray::from("alpha")),
                    Some(ByteArray::from("omega")),
                    None,
                    Some(0),
                    deprecated,
                )
                .with_min_is_exact(false)
                .with_max_is_exact(false),
            );
            let (lower, upper) =
                imported_statistics_bounds(&stats, &schema.column(0), &PrimitiveType::String);
            assert_eq!(
                lower.map(|v| v.literal),
                (!deprecated).then(|| PrimitiveLiteral::String("alpha".into()))
            );
            assert_eq!(
                upper.map(|v| v.literal),
                (!deprecated).then(|| PrimitiveLiteral::String("omega".into()))
            );
        }
        Ok(())
    }

    #[test]
    fn parquet_string_statistics_produce_iceberg_bounds() {
        let statistics = Statistics::byte_array(
            Some(ByteArray::from("alpha")),
            Some(ByteArray::from("omega")),
            None,
            Some(0),
            false,
        );

        let (lower, upper) = parquet_statistics_bounds(&statistics, &PrimitiveType::String);

        assert_eq!(
            lower,
            Some(Datum::new(
                PrimitiveType::String,
                PrimitiveLiteral::String("alpha".to_string())
            ))
        );
        assert_eq!(
            upper,
            Some(Datum::new(
                PrimitiveType::String,
                PrimitiveLiteral::String("omega".to_string())
            ))
        );
    }

    fn field_with_id(name: &str, data_type: DataType, nullable: bool, id: i32) -> Field {
        Field::new(name, data_type, nullable).with_metadata(HashMap::from([(
            PARQUET_FIELD_ID_META_KEY.to_string(),
            id.to_string(),
        )]))
    }

    fn write_and_finish(
        batches: &[RecordBatch],
        iceberg_schema: &Schema,
        writer_props: WriterProperties,
        metrics: &MetricsConfig,
    ) -> Result<DataFile, String> {
        futures::executor::block_on(async {
            let arrow_schema = batches[0].schema();
            let mut writer =
                ArrowParquetWriter::try_new(arrow_schema.as_ref(), writer_props, Vec::new())?;
            for batch in batches {
                writer.write_batch(batch).await?;
            }
            let (_, metadata) = writer.close().await?;
            let outcome = DataFileWriter::new(0, "data.parquet".to_string(), vec![])
                .finish_with_schema(metadata, iceberg_schema, metrics)?;
            Ok(outcome.data_file)
        })
    }

    #[test]
    fn float_and_double_nan_counts_and_bounds_cover_nested_and_edge_values() -> Result<(), String> {
        use datafusion::arrow::array::{
            ArrayRef, Float32Array, Float64Array, ListArray, MapArray, StringArray, StructArray,
        };
        use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer};

        use crate::spec::types::{ListType, MapType, StructType};

        let neg_nan_f32 = f32::from_bits(0xffc0_0001);
        let payload_nan_f64 = f64::from_bits(0x7ff8_0000_0000_0001);
        let neg_nan_f64 = f64::from_bits(0xfff8_0000_0000_0000);

        let struct_children = vec![
            Arc::new(field_with_id("sf", DataType::Float32, true, 5)),
            Arc::new(field_with_id("sd", DataType::Float64, true, 6)),
        ];
        let map_entries_field = Arc::new(Field::new(
            "entries",
            DataType::Struct(
                vec![
                    Arc::new(field_with_id("key", DataType::Utf8, false, 10)),
                    Arc::new(field_with_id("value", DataType::Float32, true, 11)),
                ]
                .into(),
            ),
            false,
        ));
        let arrow_schema = Arc::new(ArrowSchema::new(vec![
            field_with_id("id", DataType::Int32, false, 1),
            field_with_id("f", DataType::Float32, true, 2),
            field_with_id("d", DataType::Float64, true, 3),
            field_with_id(
                "s",
                DataType::Struct(struct_children.clone().into()),
                true,
                4,
            ),
            field_with_id(
                "arr",
                DataType::List(Arc::new(field_with_id(
                    "element",
                    DataType::Float64,
                    true,
                    8,
                ))),
                true,
                7,
            ),
            field_with_id(
                "m",
                DataType::Map(map_entries_field.clone(), false),
                true,
                9,
            ),
        ]));

        let struct_array = StructArray::try_new(
            struct_children.into(),
            vec![
                Arc::new(Float32Array::from(vec![
                    Some(f32::NAN),
                    None,
                    Some(neg_nan_f32),
                ])) as ArrayRef,
                Arc::new(Float64Array::from(vec![
                    Some(f64::NEG_INFINITY),
                    None,
                    Some(f64::INFINITY),
                ])) as ArrayRef,
            ],
            Some(NullBuffer::from(vec![true, false, true])),
        )
        .map_err(|error| error.to_string())?;
        let list_array = ListArray::try_new(
            Arc::new(field_with_id("element", DataType::Float64, true, 8)),
            OffsetBuffer::new(vec![0, 2, 2, 3].into()),
            Arc::new(Float64Array::from(vec![
                Some(f64::NAN),
                Some(f64::NAN),
                Some(f64::NAN),
            ])),
            None,
        )
        .map_err(|error| error.to_string())?;
        let map_entries = StructArray::try_new(
            vec![
                Arc::new(field_with_id("key", DataType::Utf8, false, 10)),
                Arc::new(field_with_id("value", DataType::Float32, true, 11)),
            ]
            .into(),
            vec![
                Arc::new(StringArray::from(vec!["a", "b"])) as ArrayRef,
                Arc::new(Float32Array::from(vec![Some(f32::NAN), Some(1.5)])) as ArrayRef,
            ],
            None,
        )
        .map_err(|error| error.to_string())?;
        let map_array = MapArray::try_new(
            map_entries_field,
            OffsetBuffer::new(vec![0, 1, 2, 2].into()),
            map_entries,
            None,
            false,
        )
        .map_err(|error| error.to_string())?;

        let batch = RecordBatch::try_new(
            arrow_schema,
            vec![
                Arc::new(Int32Array::from(vec![1, 2, 3])),
                Arc::new(Float32Array::from(vec![
                    Some(1.25),
                    Some(neg_nan_f32),
                    None,
                ])),
                Arc::new(Float64Array::from(vec![
                    Some(payload_nan_f64),
                    Some(neg_nan_f64),
                    Some(4.5),
                ])),
                Arc::new(struct_array),
                Arc::new(list_array),
                Arc::new(map_array),
            ],
        )
        .map_err(|error| error.to_string())?;

        let iceberg_schema = Schema::builder()
            .with_schema_id(0)
            .with_fields(vec![
                Arc::new(NestedField::required(
                    1,
                    "id",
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
                    Type::Primitive(PrimitiveType::Double),
                )),
                Arc::new(NestedField::optional(
                    4,
                    "s",
                    Type::Struct(StructType::new(vec![
                        Arc::new(NestedField::optional(
                            5,
                            "sf",
                            Type::Primitive(PrimitiveType::Float),
                        )),
                        Arc::new(NestedField::optional(
                            6,
                            "sd",
                            Type::Primitive(PrimitiveType::Double),
                        )),
                    ])),
                )),
                Arc::new(NestedField::optional(
                    7,
                    "arr",
                    Type::List(ListType::new(Arc::new(NestedField::optional(
                        8,
                        "element",
                        Type::Primitive(PrimitiveType::Double),
                    )))),
                )),
                Arc::new(NestedField::optional(
                    9,
                    "m",
                    Type::Map(MapType::new(
                        Arc::new(NestedField::required(
                            10,
                            "key",
                            Type::Primitive(PrimitiveType::String),
                        )),
                        Arc::new(NestedField::optional(
                            11,
                            "value",
                            Type::Primitive(PrimitiveType::Float),
                        )),
                    )),
                )),
            ])
            .build()?;

        let metrics = MetricsConfig::from_properties(
            &iceberg_schema,
            &crate::spec::SortOrder::unsorted_order(),
            &HashMap::new(),
        )?;
        let file = write_and_finish(
            &[batch],
            &iceberg_schema,
            WriterProperties::builder().build(),
            &metrics,
        )?;

        // Top-level and struct-nested float/double fields record NaN counts; non-floats and list/map leaves do not.
        assert_eq!(
            file.nan_value_counts,
            HashMap::from([(2, 1), (3, 2), (5, 2), (6, 0)])
        );
        // Bounds exclude NaNs and omit all-NaN fields (field 5 and repeated all-NaN field 8).
        assert_eq!(
            file.lower_bounds.get(&2),
            Some(&Datum::new(
                PrimitiveType::Float,
                PrimitiveLiteral::Float(OrderedFloat(1.25))
            ))
        );
        assert_eq!(
            file.upper_bounds.get(&2),
            Some(&Datum::new(
                PrimitiveType::Float,
                PrimitiveLiteral::Float(OrderedFloat(1.25))
            ))
        );
        assert_eq!(
            file.lower_bounds.get(&3),
            Some(&Datum::new(
                PrimitiveType::Double,
                PrimitiveLiteral::Double(OrderedFloat(4.5))
            ))
        );
        assert_eq!(
            file.upper_bounds.get(&3),
            Some(&Datum::new(
                PrimitiveType::Double,
                PrimitiveLiteral::Double(OrderedFloat(4.5))
            ))
        );
        assert!(!file.lower_bounds.contains_key(&5));
        assert!(!file.upper_bounds.contains_key(&5));
        assert_eq!(
            file.lower_bounds.get(&6),
            Some(&Datum::new(
                PrimitiveType::Double,
                PrimitiveLiteral::Double(OrderedFloat(f64::NEG_INFINITY))
            ))
        );
        assert_eq!(
            file.upper_bounds.get(&6),
            Some(&Datum::new(
                PrimitiveType::Double,
                PrimitiveLiteral::Double(OrderedFloat(f64::INFINITY))
            ))
        );
        assert!(!file.lower_bounds.contains_key(&8));
        assert!(!file.upper_bounds.contains_key(&8));
        Ok(())
    }

    #[test]
    fn multi_row_group_floating_metrics_handle_all_nan_all_null_and_signed_zero()
    -> Result<(), String> {
        use datafusion::arrow::array::{Float32Array, Float64Array};

        let arrow_schema = Arc::new(ArrowSchema::new(vec![
            field_with_id("f", DataType::Float32, true, 1),
            field_with_id("d", DataType::Float64, true, 2),
        ]));
        let iceberg_schema = Schema::builder()
            .with_schema_id(0)
            .with_fields(vec![
                Arc::new(NestedField::optional(
                    1,
                    "f",
                    Type::Primitive(PrimitiveType::Float),
                )),
                Arc::new(NestedField::optional(
                    2,
                    "d",
                    Type::Primitive(PrimitiveType::Double),
                )),
            ])
            .build()?;
        let metrics = MetricsConfig::from_properties(
            &iceberg_schema,
            &crate::spec::SortOrder::unsorted_order(),
            &HashMap::new(),
        )?;
        let multi_rg_props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(2))
            .build();

        // RG1: all-NaN, RG2: all-NULL, RG3: [+0.0, 2.0], RG4: [-0.0, NaN]
        let batch = RecordBatch::try_new(
            arrow_schema.clone(),
            vec![
                Arc::new(Float32Array::from(vec![
                    Some(f32::NAN),
                    Some(f32::NAN),
                    None,
                    None,
                    Some(0.0_f32),
                    Some(2.0_f32),
                    Some(-0.0_f32),
                    Some(f32::NAN),
                ])),
                Arc::new(Float64Array::from(vec![
                    None,
                    None,
                    Some(f64::NAN),
                    None,
                    Some(0.0_f64),
                    Some(5.0_f64),
                    Some(-0.0_f64),
                    Some(f64::NAN),
                ])),
            ],
        )
        .map_err(|error| error.to_string())?;
        let file = write_and_finish(&[batch], &iceberg_schema, multi_rg_props.clone(), &metrics)?;

        assert_eq!(file.split_offsets.len(), 4);
        assert_eq!(file.value_counts, HashMap::from([(1, 8), (2, 8)]));
        assert_eq!(file.null_value_counts, HashMap::from([(1, 2), (2, 3)]));
        assert_eq!(file.nan_value_counts, HashMap::from([(1, 3), (2, 2)]));
        let Some(Datum {
            literal: PrimitiveLiteral::Float(f_lower),
            ..
        }) = file.lower_bounds.get(&1)
        else {
            return Err("missing float lower bound".to_string());
        };
        assert!(f_lower.0 == 0.0 && f_lower.0.is_sign_negative());
        assert_eq!(
            file.upper_bounds.get(&1),
            Some(&Datum::new(
                PrimitiveType::Float,
                PrimitiveLiteral::Float(OrderedFloat(2.0))
            ))
        );
        let Some(Datum {
            literal: PrimitiveLiteral::Double(d_lower),
            ..
        }) = file.lower_bounds.get(&2)
        else {
            return Err("missing double lower bound".to_string());
        };
        assert!(d_lower.0 == 0.0 && d_lower.0.is_sign_negative());
        assert_eq!(
            file.upper_bounds.get(&2),
            Some(&Datum::new(
                PrimitiveType::Double,
                PrimitiveLiteral::Double(OrderedFloat(5.0))
            ))
        );

        // All-NULL file records 0 NaNs and omits bounds.
        let all_null_batch = RecordBatch::try_new(
            arrow_schema.clone(),
            vec![
                Arc::new(Float32Array::from(vec![None, None])),
                Arc::new(Float64Array::from(vec![None, None])),
            ],
        )
        .map_err(|error| error.to_string())?;
        let all_null_file = write_and_finish(
            &[all_null_batch],
            &iceberg_schema,
            multi_rg_props.clone(),
            &metrics,
        )?;
        assert_eq!(
            all_null_file.null_value_counts,
            HashMap::from([(1, 2), (2, 2)])
        );
        assert_eq!(
            all_null_file.nan_value_counts,
            HashMap::from([(1, 0), (2, 0)])
        );
        assert!(all_null_file.lower_bounds.is_empty());
        assert!(all_null_file.upper_bounds.is_empty());

        // All-NaN file records full NaN counts and omits bounds.
        let all_nan_batch = RecordBatch::try_new(
            arrow_schema,
            vec![
                Arc::new(Float32Array::from(vec![Some(f32::NAN), Some(f32::NAN)])),
                Arc::new(Float64Array::from(vec![Some(f64::NAN), None])),
            ],
        )
        .map_err(|error| error.to_string())?;
        let all_nan_file =
            write_and_finish(&[all_nan_batch], &iceberg_schema, multi_rg_props, &metrics)?;
        assert_eq!(
            all_nan_file.null_value_counts,
            HashMap::from([(1, 0), (2, 1)])
        );
        assert_eq!(
            all_nan_file.nan_value_counts,
            HashMap::from([(1, 2), (2, 1)])
        );
        assert!(all_nan_file.lower_bounds.is_empty());
        assert!(all_nan_file.upper_bounds.is_empty());
        Ok(())
    }

    #[test]
    fn disabled_or_missing_statistics_leave_nan_counts_unknown() -> Result<(), String> {
        use datafusion::arrow::array::Float64Array;
        use parquet::file::properties::EnabledStatistics;

        let arrow_schema = Arc::new(ArrowSchema::new(vec![field_with_id(
            "d",
            DataType::Float64,
            true,
            1,
        )]));
        let iceberg_schema = Schema::builder()
            .with_schema_id(0)
            .with_fields(vec![Arc::new(NestedField::optional(
                1,
                "d",
                Type::Primitive(PrimitiveType::Double),
            ))])
            .build()?;
        let metrics = MetricsConfig::from_properties(
            &iceberg_schema,
            &crate::spec::SortOrder::unsorted_order(),
            &HashMap::new(),
        )?;
        let batch = RecordBatch::try_new(
            arrow_schema,
            vec![Arc::new(Float64Array::from(vec![Some(1.0), Some(2.0)]))],
        )
        .map_err(|error| error.to_string())?;
        let no_stats_props = WriterProperties::builder()
            .set_statistics_enabled(EnabledStatistics::None)
            .build();
        let file = write_and_finish(&[batch], &iceberg_schema, no_stats_props, &metrics)?;

        assert_eq!(file.value_counts, HashMap::from([(1, 2)]));
        assert!(file.null_value_counts.is_empty());
        assert!(file.nan_value_counts.is_empty());
        assert!(file.lower_bounds.is_empty());
        assert!(file.upper_bounds.is_empty());

        // Legacy statistics without nan_count on non-null rows also remain unknown (never 0).
        let legacy_stats = Statistics::double(Some(1.0), Some(2.0), None, Some(0), false);
        assert_eq!(floating_nan_count(Some(&legacy_stats), Some(0), 2), None);
        // All-null legacy statistics still have 0 NaNs.
        let all_null_stats = Statistics::double(None, None, None, Some(2), false);
        assert_eq!(
            floating_nan_count(Some(&all_null_stats), Some(2), 2),
            Some(0)
        );
        // NaN bounds in legacy statistics are dropped.
        let nan_stats = Statistics::double(Some(f64::NAN), Some(f64::NAN), None, Some(0), false);
        assert_eq!(
            parquet_statistics_bounds(&nan_stats, &PrimitiveType::Double),
            (None, None)
        );
        Ok(())
    }

    #[test]
    fn metrics_modes_control_nan_value_counts() -> Result<(), String> {
        use datafusion::arrow::array::{Float32Array, Float64Array};

        let arrow_schema = Arc::new(ArrowSchema::new(vec![
            field_with_id("f_none", DataType::Float32, true, 1),
            field_with_id("f_counts", DataType::Float32, true, 2),
            field_with_id("d_full", DataType::Float64, true, 3),
        ]));
        let iceberg_schema = Schema::builder()
            .with_schema_id(0)
            .with_fields(vec![
                Arc::new(NestedField::optional(
                    1,
                    "f_none",
                    Type::Primitive(PrimitiveType::Float),
                )),
                Arc::new(NestedField::optional(
                    2,
                    "f_counts",
                    Type::Primitive(PrimitiveType::Float),
                )),
                Arc::new(NestedField::optional(
                    3,
                    "d_full",
                    Type::Primitive(PrimitiveType::Double),
                )),
            ])
            .build()?;
        let properties = HashMap::from([
            (
                "write.metadata.metrics.default".to_string(),
                "none".to_string(),
            ),
            (
                "write.metadata.metrics.column.f_counts".to_string(),
                "counts".to_string(),
            ),
            (
                "write.metadata.metrics.column.d_full".to_string(),
                "full".to_string(),
            ),
        ]);
        let metrics = MetricsConfig::from_properties(
            &iceberg_schema,
            &crate::spec::SortOrder::unsorted_order(),
            &properties,
        )?;
        let batch = RecordBatch::try_new(
            arrow_schema,
            vec![
                Arc::new(Float32Array::from(vec![Some(f32::NAN), Some(1.0)])),
                Arc::new(Float32Array::from(vec![Some(f32::NAN), Some(2.0)])),
                Arc::new(Float64Array::from(vec![Some(3.0), Some(4.0)])),
            ],
        )
        .map_err(|error| error.to_string())?;
        let file = write_and_finish(
            &[batch],
            &iceberg_schema,
            WriterProperties::builder().build(),
            &metrics,
        )?;

        assert_eq!(file.nan_value_counts, HashMap::from([(2, 1), (3, 0)]));
        assert!(!file.lower_bounds.contains_key(&1));
        assert!(!file.lower_bounds.contains_key(&2));
        assert_eq!(
            file.lower_bounds.get(&3),
            Some(&Datum::new(
                PrimitiveType::Double,
                PrimitiveLiteral::Double(OrderedFloat(3.0))
            ))
        );
        Ok(())
    }
}
