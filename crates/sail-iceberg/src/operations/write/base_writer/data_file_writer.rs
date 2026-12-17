// SPDX-License-Identifier: Apache-2.0

use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};

use ordered_float::OrderedFloat;
use parquet::file::statistics::{Statistics, ValueStatistics};

use crate::operations::write::WriteOutcome;
use crate::operations::write::arrow_parquet::ParquetFileMeta;
use crate::operations::write::metrics::{MetricsConfig, MetricsMode};
use crate::spec::types::values::{Literal, PrimitiveLiteral};
use crate::spec::types::{PrimitiveType, Type};
use crate::spec::{DataContentType, DataFile, DataFileFormat, Datum, Schema};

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

struct AggregatedMetadata {
    column_sizes: HashMap<i32, u64>,
    value_counts: HashMap<i32, u64>,
    null_value_counts: HashMap<i32, u64>,
    nan_value_counts: HashMap<i32, u64>,
    lower_bounds: HashMap<i32, Datum>,
    upper_bounds: HashMap<i32, Datum>,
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
    parquet_meta: &parquet::file::metadata::ParquetMetaData,
    iceberg_schema: &Schema,
    metrics: &MetricsConfig,
) -> Result<AggregatedMetadata, String> {
    let row_groups = parquet_meta.row_groups();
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

    for rg in row_groups {
        if let Some(off) = rg.file_offset() {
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
            *col_sizes.entry(field_id).or_insert(0) += column.compressed_size() as u64;
            if !info.count_values {
                continue;
            }
            let num_values = column.num_values() as u64;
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
            if is_floating && !info.repeated && !nan_counts_unknown.contains(&field_id) {
                if let Some(nan_count) = row_group_nan_count {
                    *nan_counts.entry(field_id).or_insert(0) += nan_count;
                } else {
                    // A missing row-group NaN count makes the file-level count unknown.
                    nan_counts.remove(&field_id);
                    nan_counts_unknown.insert(field_id);
                }
            }

            if !mode.has_bounds() {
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
                .map(|statistics| parquet_statistics_bounds(statistics, primitive_type))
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
