// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, RecordBatch, RecordBatchOptions, new_null_array};
use datafusion::arrow::compute::CastOptions;
use datafusion::arrow::datatypes::{
    DataType, Field, FieldRef, Fields, Schema, SchemaRef, TimeUnit, UnionFields,
};
use datafusion_common::format::DEFAULT_CAST_OPTIONS;
use datafusion_common::{DataFusionError, Result};
use datafusion_expr::ColumnarValue;
use sail_common::datetime::timezone::SparkTimeZone;

pub use crate::array::container_walk::{
    StructMatchMode, WalkConfig, cast_timestamp_relaxed_tz_euclid, cast_with_options_euclid,
    mask_inactive_slots, prepare_list_values_and_offsets, restore_inactive_nulls_after_mask,
    transform_arrow_array_with_fields, visible_offset_slice, walk_arrow_array,
};
use crate::array::encoding::try_new_null_array;
pub use crate::array::ipc::{read_record_batches, record_batch_with_schema, write_record_batches};
pub use crate::array::relabel::{
    can_relabel_allowing_dropped_type_metadata, can_relabel_zero_copy,
    normalize_array_timestamps_to_utc, normalize_field_timestamps_to_utc,
    normalize_record_batch_timestamps_to_utc, normalize_schema_timestamps_to_utc, relabel_array,
    relabel_array_timestamps, relabel_field_timestamps, relabel_record_batch_timestamps,
    relabel_schema_timestamps,
};
pub use crate::array::timestamp_shift::{
    TimestampShiftDirection, cast_date_to_timestamp_masked,
    cast_timestamp_array_tz_and_unit_masked, shift_timestamp_array_ticks,
    shift_timestamp_array_ticks_masked,
};
use crate::data_type::normalize_map_entries_nullability;
use crate::metadata::{
    SPARK_TIME_PRECISION_METADATA_KEY, field_with_time_precision,
    may_contain_nested_field_metadata, time_data_type_for_precision, time_precision_for_data_type,
};
use crate::time_truncate::{
    field_needs_time_truncation_for_coercion, truncate_array_time_to_field,
};
use crate::utils::scalar::scalar_from_array;

/// Adapts a [`ColumnarValue`] whose physical storage already matches `target_type` so nested
/// child [`Field`] definitions (metadata and nullability) match `target_type`.
pub fn relabel_columnar_to_type(
    value: ColumnarValue,
    target_type: &DataType,
) -> Result<ColumnarValue> {
    if !may_contain_nested_field_metadata(target_type) || &value.data_type() == target_type {
        return Ok(value);
    }
    match value {
        ColumnarValue::Array(array) => {
            if can_relabel_zero_copy(array.data_type(), target_type) {
                relabel_array(&array, target_type).map(ColumnarValue::Array)
            } else {
                cast_array_positionally_recursively(&array, target_type).map(ColumnarValue::Array)
            }
        }
        ColumnarValue::Scalar(scalar) => {
            let array = scalar.to_array_of_size(1)?;
            let relabeled = if can_relabel_zero_copy(array.data_type(), target_type) {
                relabel_array(&array, target_type)?
            } else {
                cast_array_positionally_recursively(&array, target_type)?
            };
            scalar_from_array(&relabeled, 0).map(ColumnarValue::Scalar)
        }
    }
}

pub fn cast_record_batch_positionally(
    batch: RecordBatch,
    schema: SchemaRef,
) -> Result<RecordBatch> {
    let fields = schema.fields();
    let columns = batch.columns();
    let columns = fields
        .iter()
        .zip(columns)
        .map(|(field, column)| {
            let casted = cast_array_positionally_recursively(column, field.data_type())?;
            truncate_array_time_to_field(&casted, field)
        })
        .collect::<Result<Vec<_>>>()?;
    if columns.is_empty() {
        Ok(RecordBatch::try_new_with_options(
            schema,
            columns,
            &RecordBatchOptions::default().with_row_count(Some(batch.num_rows())),
        )?)
    } else {
        Ok(RecordBatch::try_new(schema, columns)?)
    }
}

/// Normalizes an inbound Spark Connect `LocalRelation` Arrow schema when no explicit Spark
/// schema accompanies the IPC stream, matching Spark's `ArrowUtils.fromArrowSchema`:
/// - `Time64(Nanosecond)` tagged with valid `"SPARK::time::precision"` (`0..=9`) resolves to the
///   2-tier physical `Time64` representation for `TIME(p)`.
/// - Untagged `Time64(Nanosecond)` defaults to `TIME(6)` (`Time64(Microsecond)`), because PySpark's
///   Arrow wire conversion (`to_arrow_type(TimeType)`) serializes `TimeType(6)` as untagged
///   `time64[ns]`.
pub fn normalize_local_relation_schema(schema: &Schema) -> Schema {
    let fields: Fields = schema
        .fields()
        .iter()
        .map(|f| Arc::new(normalize_local_relation_field(f)))
        .collect();
    Schema::new_with_metadata(fields, schema.metadata().clone())
}

fn replace_encoded_leaf_time_type(dt: &DataType, target_leaf: DataType) -> DataType {
    match dt {
        DataType::Dictionary(k, v) => DataType::Dictionary(
            k.clone(),
            Box::new(replace_encoded_leaf_time_type(v, target_leaf)),
        ),
        DataType::RunEndEncoded(run_ends, values) => {
            let mut inner = values
                .as_ref()
                .clone()
                .with_data_type(replace_encoded_leaf_time_type(
                    values.data_type(),
                    target_leaf,
                ));
            inner
                .metadata_mut()
                .remove(SPARK_TIME_PRECISION_METADATA_KEY);
            DataType::RunEndEncoded(Arc::clone(run_ends), Arc::new(inner))
        }
        _ => target_leaf,
    }
}

fn normalize_local_relation_field(field: &Field) -> Field {
    normalize_local_relation_field_inner(field, true)
}

fn normalize_local_relation_field_inner(field: &Field, promote_nullable: bool) -> Field {
    let nullable = field.is_nullable()
        || (promote_nullable && crate::data_type::logical_values_nullable(field.data_type()));
    let field = field.clone().with_nullable(nullable);
    if crate::schema::is_opaque_storage_field(&field) {
        return field;
    }
    let leaf = crate::data_type::unwrap_encoded_field(&field);
    let raw_p = leaf
        .metadata()
        .get(SPARK_TIME_PRECISION_METADATA_KEY)
        .and_then(|raw| raw.parse::<u8>().ok());
    match leaf.data_type() {
        DataType::Time64(TimeUnit::Nanosecond) => {
            let p = raw_p.filter(|&p| p <= 9).unwrap_or(6);
            let target_dt =
                replace_encoded_leaf_time_type(field.data_type(), time_data_type_for_precision(p));
            field_with_time_precision(field.with_data_type(target_dt), p)
        }
        DataType::Time64(TimeUnit::Microsecond)
        | DataType::Time32(TimeUnit::Millisecond | TimeUnit::Second) => {
            if let Some(default_p) = time_precision_for_data_type(leaf.data_type()) {
                let p = raw_p.filter(|&p| p <= default_p).unwrap_or(default_p);
                let target_dt =
                    replace_encoded_leaf_time_type(field.data_type(), leaf.data_type().clone());
                field_with_time_precision(field.with_data_type(target_dt), p)
            } else {
                field
            }
        }
        _ => {
            let normalized_dt = normalize_local_relation_data_type(field.data_type());
            field.with_data_type(normalized_dt)
        }
    }
}

fn normalize_local_relation_data_type(data_type: &DataType) -> DataType {
    if crate::variant::is_marked_variant_storage_type(data_type) {
        return data_type.clone();
    }
    match data_type {
        DataType::Struct(fields) => DataType::Struct(
            fields
                .iter()
                .map(|f| Arc::new(normalize_local_relation_field(f)))
                .collect(),
        ),
        DataType::List(item) => DataType::List(Arc::new(normalize_local_relation_field(item))),
        DataType::LargeList(item) => {
            DataType::LargeList(Arc::new(normalize_local_relation_field(item)))
        }
        DataType::FixedSizeList(item, size) => {
            DataType::FixedSizeList(Arc::new(normalize_local_relation_field(item)), *size)
        }
        DataType::ListView(item) => {
            DataType::ListView(Arc::new(normalize_local_relation_field(item)))
        }
        DataType::LargeListView(item) => {
            DataType::LargeListView(Arc::new(normalize_local_relation_field(item)))
        }
        DataType::Map(entries, sorted) => {
            let entries_dt = match entries.data_type() {
                DataType::Struct(kv) if let [key_field, val_field] = kv.as_ref() => {
                    DataType::Struct(
                        vec![
                            Arc::new(normalize_local_relation_field_inner(key_field, false)),
                            Arc::new(normalize_local_relation_field_inner(val_field, true)),
                        ]
                        .into(),
                    )
                }
                other => normalize_local_relation_data_type(other),
            };
            let normalized_entries = normalize_map_entries_nullability(
                entries.as_ref().clone().with_data_type(entries_dt),
                false,
            );
            DataType::Map(Arc::new(normalized_entries), *sorted)
        }
        DataType::Dictionary(key_type, val_type) => DataType::Dictionary(
            key_type.clone(),
            Box::new(normalize_local_relation_data_type(val_type)),
        ),
        DataType::RunEndEncoded(run_ends, values) => DataType::RunEndEncoded(
            Arc::clone(run_ends),
            Arc::new(normalize_local_relation_field(values)),
        ),
        DataType::Union(fields, mode) => {
            let (type_ids, new_fields): (Vec<i8>, Vec<FieldRef>) = fields
                .iter()
                .map(|(id, f)| (id, Arc::new(normalize_local_relation_field(f))))
                .unzip();
            UnionFields::try_new(type_ids, new_fields)
                .map(|uf| DataType::Union(uf, *mode))
                .unwrap_or_else(|_| data_type.clone())
        }
        _ => data_type.clone(),
    }
}

/// Cast a RecordBatch to a target schema with relaxed timezone handling.
///
/// This function is similar to `cast_record_batch` but handles timestamp timezone
/// differences more gracefully by reinterpreting timezone metadata without converting
/// the underlying values. This is useful for Iceberg writes where timezone metadata
/// needs to be adjusted but the actual timestamp values should remain unchanged.
pub fn cast_record_batch_relaxed_tz(
    batch: &RecordBatch,
    target: &SchemaRef,
) -> Result<RecordBatch> {
    if target.fields().is_empty() {
        return Ok(RecordBatch::try_new_with_options(
            target.clone(),
            vec![],
            &RecordBatchOptions::default().with_row_count(Some(batch.num_rows())),
        )?);
    }
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(target.fields().len());

    for field in target.fields() {
        let idx = batch.schema().index_of(field.name());
        let src = match idx {
            Ok(i) => batch.column(i),
            Err(_) => {
                if field.is_nullable() {
                    cols.push(new_null_array(field.data_type(), batch.num_rows()));
                    continue;
                } else {
                    return Err(DataFusionError::Plan(format!(
                        "Missing required column '{}' in input batch",
                        field.name()
                    )));
                }
            }
        };

        let casted = cast_array_recursively(src, field.data_type())?;
        cols.push(casted);
    }

    if cols.is_empty() {
        Ok(RecordBatch::try_new_with_options(
            target.clone(),
            cols,
            &RecordBatchOptions::default().with_row_count(Some(batch.num_rows())),
        )?)
    } else {
        Ok(RecordBatch::try_new(target.clone(), cols)?)
    }
}

pub fn cast_array_recursively(src: &ArrayRef, target_type: &DataType) -> Result<ArrayRef> {
    if src.data_type() == target_type {
        return Ok(Arc::clone(src));
    }
    let src_field = Field::new("item", src.data_type().clone(), true);
    let target_field = Field::new("item", target_type.clone(), true);
    let cast_options = CastOptions::default();
    walk_arrow_array(
        src,
        &src_field,
        &target_field,
        None,
        WalkConfig {
            cast_options: &cast_options,
            mask_inactive: false,
            compact_inactive_buffers: false,
            try_cast_bubble_up: false,
            struct_matching: StructMatchMode::ByNameCaseInsensitive,
        },
        &mut |arr, _, tf, _| {
            if matches!(
                (arr.data_type(), tf.data_type()),
                (DataType::Timestamp(_, _), DataType::Timestamp(_, _))
            ) {
                return Ok(Some(cast_timestamp_relaxed_tz_euclid(
                    arr,
                    tf.data_type(),
                    &cast_options,
                )?));
            }
            Ok(None)
        },
    )
}

pub fn cast_array_positionally_recursively(
    src: &ArrayRef,
    target_type: &DataType,
) -> Result<ArrayRef> {
    if src.data_type() == target_type {
        return Ok(Arc::clone(src));
    }
    if can_relabel_zero_copy(src.data_type(), target_type) {
        return relabel_array(src, target_type);
    }
    let src_field = Field::new("item", src.data_type().clone(), true);
    let target_field = Field::new("item", target_type.clone(), true);
    let cast_options = CastOptions::default();
    transform_arrow_array_with_fields(
        src,
        &src_field,
        &target_field,
        None,
        &cast_options,
        false,
        &mut |arr, _, tf, _| {
            if can_relabel_zero_copy(arr.data_type(), tf.data_type()) {
                return Ok(Some(relabel_array(arr, tf.data_type())?));
            }
            Ok(None)
        },
    )
}

/// Strictly casts `src` to `target_field` using coercion struct-matching semantics (reordering
/// unique same-name-set structs by name, and matching renamed or duplicate-name structs
/// positionally), skipping inactive container child slots, converting session-timezone
/// `DATE`/`TIMESTAMP` leaves when `spark_timezone` is `Some`, and truncating sub-precision
/// `TIME(p)` digits when needed.
pub fn cast_array_for_coercion(
    src: &ArrayRef,
    source_field: Option<&Field>,
    target_field: &Field,
    spark_timezone: Option<SparkTimeZone>,
) -> Result<ArrayRef> {
    let needs_trunc = field_needs_time_truncation_for_coercion(source_field, target_field);
    if src.data_type() == target_field.data_type() && !needs_trunc {
        return Ok(Arc::clone(src));
    }

    let fallback_src;
    let src_field = match source_field {
        Some(f) => f,
        None => {
            fallback_src = Field::new("item", src.data_type().clone(), true);
            &fallback_src
        }
    };

    let casted = walk_arrow_array(
        src,
        src_field,
        target_field,
        None,
        WalkConfig {
            cast_options: &DEFAULT_CAST_OPTIONS,
            mask_inactive: true,
            compact_inactive_buffers: false,
            try_cast_bubble_up: false,
            struct_matching: StructMatchMode::Coercion,
        },
        &mut |arr, _, tf, active_mask| {
            if arr.data_type().is_null() {
                return Ok(Some(try_new_null_array(tf.data_type(), arr.len())?));
            }
            if matches!(
                arr.data_type(),
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
            ) && matches!(tf.data_type(), DataType::Time32(_) | DataType::Time64(_))
            {
                return Ok(Some(crate::string_to_time::cast_string_array_to_time_leaf(
                    arr,
                    tf,
                    false,
                    active_mask,
                )?));
            }
            if let Some(tz) = spark_timezone {
                match (arr.data_type(), tf.data_type()) {
                    (DataType::Timestamp(_, _), DataType::Timestamp(_, _)) => {
                        return Ok(Some(cast_timestamp_array_tz_and_unit_masked(
                            arr,
                            tf.data_type(),
                            tz,
                            false,
                            active_mask,
                        )?));
                    }
                    (
                        DataType::Date32 | DataType::Date64,
                        DataType::Timestamp(to_unit, to_tz @ Some(_)),
                    ) => {
                        return Ok(Some(cast_date_to_timestamp_masked(
                            arr,
                            *to_unit,
                            to_tz.clone(),
                            tz,
                            false,
                            active_mask,
                        )?));
                    }
                    _ => {}
                }
            }
            Ok(None)
        },
    )?;

    if needs_trunc {
        truncate_array_time_to_field(&casted, target_field)
    } else {
        Ok(casted)
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::arrow::array::{
        Array, ArrayRef, DictionaryArray, FixedSizeListArray, Int32Array, ListArray, MapArray,
        RunArray, StructArray, UnionArray,
    };
    use datafusion::arrow::buffer::OffsetBuffer;
    use datafusion::arrow::datatypes::{Field, FieldRef, Fields, Schema, UnionFields};

    use super::*;

    fn make_struct_array(fields: Vec<Field>, columns: Vec<ArrayRef>) -> StructArray {
        let field_refs_vec: Vec<FieldRef> = fields.into_iter().map(Arc::new).collect();
        let field_refs: Fields = field_refs_vec.into();
        StructArray::new(field_refs, columns, None)
    }

    #[test]
    fn cast_struct_reorders_fields_by_name() {
        let a_values = Arc::new(Int32Array::from(vec![Some(1), Some(2)]));
        let b_values = Arc::new(Int32Array::from(vec![Some(10), Some(20)]));
        let a_ref: ArrayRef = a_values.clone();
        let b_ref: ArrayRef = b_values.clone();
        let struct_array = Arc::new(make_struct_array(
            vec![
                Field::new("b", DataType::Int32, true),
                Field::new("a", DataType::Int32, true),
            ],
            vec![b_ref, a_ref],
        ));

        let input_schema = Arc::new(Schema::new(vec![Field::new(
            "payload",
            DataType::Struct(
                vec![
                    Arc::new(Field::new("b", DataType::Int32, true)),
                    Arc::new(Field::new("a", DataType::Int32, true)),
                ]
                .into(),
            ),
            true,
        )]));

        let batch = RecordBatch::try_new(input_schema, vec![struct_array]).unwrap();

        let target_schema = Arc::new(Schema::new(vec![Field::new(
            "payload",
            DataType::Struct(
                vec![
                    Arc::new(Field::new("a", DataType::Int32, true)),
                    Arc::new(Field::new("b", DataType::Int32, true)),
                ]
                .into(),
            ),
            true,
        )]));

        let casted = cast_record_batch_relaxed_tz(&batch, &target_schema).unwrap();
        let payload = casted
            .column(0)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        let a_cast = payload
            .column_by_name("a")
            .unwrap()
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let b_cast = payload
            .column_by_name("b")
            .unwrap()
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();

        assert_eq!(a_cast.values(), a_values.values());
        assert_eq!(b_cast.values(), b_values.values());
    }

    #[test]
    fn cast_struct_populates_missing_optional_fields() {
        let a_values = Arc::new(Int32Array::from(vec![Some(5), Some(6)]));
        let a_ref: ArrayRef = a_values.clone();
        let struct_array = Arc::new(make_struct_array(
            vec![Field::new("a", DataType::Int32, true)],
            vec![a_ref],
        ));
        let input_schema = Arc::new(Schema::new(vec![Field::new(
            "payload",
            DataType::Struct(vec![Arc::new(Field::new("a", DataType::Int32, true))].into()),
            true,
        )]));
        let batch = RecordBatch::try_new(input_schema, vec![struct_array]).unwrap();

        let target_schema = Arc::new(Schema::new(vec![Field::new(
            "payload",
            DataType::Struct(
                vec![
                    Arc::new(Field::new("a", DataType::Int32, true)),
                    Arc::new(Field::new("b", DataType::Int32, true)),
                ]
                .into(),
            ),
            true,
        )]));

        let casted = cast_record_batch_relaxed_tz(&batch, &target_schema).unwrap();
        let payload = casted
            .column(0)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        let b_cast = payload
            .column_by_name("b")
            .unwrap()
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(b_cast.null_count(), b_cast.len());
    }

    #[test]
    fn cast_array_positionally_struct_swapped_names_and_nullability() {
        use datafusion::arrow::array::{AsArray, StringArray};

        let struct_array: ArrayRef = Arc::new(make_struct_array(
            vec![
                Field::new("b", DataType::Int32, false),
                Field::new("a", DataType::Utf8, false),
            ],
            vec![
                Arc::new(Int32Array::from(vec![10, 20])),
                Arc::new(StringArray::from(vec!["x", "y"])),
            ],
        ));
        let target_type = DataType::Struct(
            vec![
                Arc::new(Field::new("a", DataType::Int32, true)),
                Arc::new(Field::new("b", DataType::Utf8, true)),
            ]
            .into(),
        );

        let casted = cast_array_positionally_recursively(&struct_array, &target_type).unwrap();
        assert_eq!(casted.data_type(), &target_type);
        let s = casted.as_struct();
        assert_eq!(
            s.column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .values(),
            &[10, 20]
        );
        assert_eq!(s.column(1).as_string::<i32>().value(0), "x");
    }

    #[test]
    fn cast_array_positionally_zero_field_struct() {
        let empty = Arc::new(StructArray::new_empty_fields(3, None)) as ArrayRef;
        let target_type = DataType::Struct(Fields::empty());
        let casted = cast_array_positionally_recursively(&empty, &target_type).unwrap();
        assert_eq!(casted.len(), 3);
        assert_eq!(casted.data_type(), &target_type);
    }

    #[test]
    fn cast_array_positionally_map_and_sliced_containers() {
        use datafusion::arrow::array::types::Int32Type as ArrowInt32Type;
        use datafusion::arrow::array::{Int64Array, ListViewArray, StringArray};
        use datafusion::arrow::buffer::{NullBuffer, ScalarBuffer};

        let entries = StructArray::new(
            vec![
                Arc::new(Field::new("key", DataType::Utf8, false)),
                Arc::new(Field::new("value", DataType::Int64, true)),
            ]
            .into(),
            vec![
                Arc::new(StringArray::from(vec!["drop", "keep"])),
                Arc::new(Int64Array::from(vec![None, Some(7)])),
            ],
            None,
        );
        let nullable_map_field =
            Arc::new(Field::new("entries", entries.data_type().clone(), false));
        let full_map: ArrayRef = Arc::new(
            MapArray::try_new(
                nullable_map_field,
                OffsetBuffer::from_lengths([1, 1]),
                entries,
                None,
                false,
            )
            .unwrap(),
        );
        let sliced_map = full_map.slice(1, 1);

        let non_null_map_type = DataType::Map(
            Arc::new(Field::new(
                "entries",
                DataType::Struct(
                    vec![
                        Arc::new(Field::new("key", DataType::Utf8, false)),
                        Arc::new(Field::new("value", DataType::Int64, false)),
                    ]
                    .into(),
                ),
                false,
            )),
            false,
        );
        let narrowed =
            cast_array_positionally_recursively(&sliced_map, &non_null_map_type).unwrap();
        assert_eq!(narrowed.data_type(), &non_null_map_type);
        let widened = cast_array_positionally_recursively(&narrowed, full_map.data_type()).unwrap();
        assert_eq!(widened.data_type(), full_map.data_type());

        let nullable_list: ArrayRef = Arc::new(
            ListArray::try_new(
                Arc::new(Field::new_list_field(DataType::Int32, true)),
                OffsetBuffer::from_lengths([1, 2]),
                Arc::new(Int32Array::from(vec![None, Some(1), Some(2)])),
                None,
            )
            .unwrap(),
        );
        let non_null_list_type =
            DataType::List(Arc::new(Field::new_list_field(DataType::Int32, false)));
        let narrowed_list =
            cast_array_positionally_recursively(&nullable_list.slice(1, 1), &non_null_list_type)
                .unwrap();
        assert_eq!(narrowed_list.data_type(), &non_null_list_type);

        let list_view: ArrayRef = Arc::new(
            ListViewArray::try_new(
                Arc::new(Field::new_list_field(DataType::Int32, true)),
                ScalarBuffer::from(vec![0i32, 1]),
                ScalarBuffer::from(vec![1i32, 2]),
                Arc::new(Int32Array::from(vec![None, Some(5), Some(6)])),
                None,
            )
            .unwrap(),
        );
        let non_null_lv_type =
            DataType::ListView(Arc::new(Field::new_list_field(DataType::Int32, false)));
        let narrowed_lv =
            cast_array_positionally_recursively(&list_view.slice(1, 1), &non_null_lv_type).unwrap();
        assert_eq!(narrowed_lv.data_type(), &non_null_lv_type);

        let inner_struct = Arc::new(make_struct_array(
            vec![Field::new("x", DataType::Int32, false)],
            vec![Arc::new(Int32Array::from(Vec::<i32>::new()))],
        )) as ArrayRef;
        let fsl_zero: ArrayRef = Arc::new(
            FixedSizeListArray::try_new_with_length(
                Arc::new(Field::new_list_field(
                    inner_struct.data_type().clone(),
                    false,
                )),
                0,
                inner_struct,
                None,
                3,
            )
            .unwrap(),
        );
        let fsl_target = DataType::FixedSizeList(
            Arc::new(Field::new_list_field(
                DataType::Struct(vec![Arc::new(Field::new("y", DataType::Int32, true))].into()),
                true,
            )),
            0,
        );
        let fsl_cast = cast_array_positionally_recursively(&fsl_zero, &fsl_target).unwrap();
        assert_eq!(fsl_cast.len(), 3);
        assert_eq!(fsl_cast.data_type(), &fsl_target);

        let dict_vals: ArrayRef = Arc::new(make_struct_array(
            vec![Field::new("b", DataType::Int32, false)],
            vec![Arc::new(Int32Array::from(vec![11, 22]))],
        ));
        let dict: ArrayRef = Arc::new(
            DictionaryArray::try_new(Int32Array::from(vec![Some(0), None]), dict_vals).unwrap(),
        );
        let nullable_struct_type =
            DataType::Struct(vec![Arc::new(Field::new("a", DataType::Int32, true))].into());
        let dict_target = DataType::Dictionary(
            Box::new(DataType::Int32),
            Box::new(nullable_struct_type.clone()),
        );
        let dict_cast = cast_array_positionally_recursively(&dict, &dict_target).unwrap();
        assert_eq!(dict_cast.data_type(), &dict_target);

        let ree_vals: ArrayRef = Arc::new(make_struct_array(
            vec![Field::new("b", DataType::Int32, false)],
            vec![Arc::new(Int32Array::from(vec![1, 2]))],
        ));
        let ree: ArrayRef = Arc::new(
            RunArray::<ArrowInt32Type>::try_new(&Int32Array::from(vec![2, 4]), ree_vals.as_ref())
                .unwrap(),
        );
        let ree_target = DataType::RunEndEncoded(
            Arc::new(Field::new("run_ends", DataType::Int32, false)),
            Arc::new(Field::new("values", nullable_struct_type.clone(), true)),
        );
        let ree_cast = cast_array_positionally_recursively(&ree, &ree_target).unwrap();
        assert_eq!(ree_cast.data_type(), &ree_target);
        assert_eq!(ree_cast.len(), 4);

        let union_src_fields: UnionFields = [(
            0,
            Arc::new(Field::new(
                "s",
                DataType::Struct(vec![Arc::new(Field::new("b", DataType::Int32, false))].into()),
                false,
            )),
        )]
        .into_iter()
        .collect();
        let union_child: ArrayRef = Arc::new(make_struct_array(
            vec![Field::new("b", DataType::Int32, false)],
            vec![Arc::new(Int32Array::from(vec![9, 10]))],
        ));
        let union_arr: ArrayRef = Arc::new(
            UnionArray::try_new(
                union_src_fields,
                ScalarBuffer::from(vec![0i8, 0]),
                None,
                vec![union_child],
            )
            .unwrap(),
        );
        let union_target = DataType::Union(
            [(0, Arc::new(Field::new("u", nullable_struct_type, true)))]
                .into_iter()
                .collect(),
            datafusion::arrow::datatypes::UnionMode::Sparse,
        );
        let union_cast = cast_array_positionally_recursively(&union_arr, &union_target).unwrap();
        assert_eq!(union_cast.data_type(), &union_target);

        let nullable_struct: ArrayRef = Arc::new(make_struct_array(
            vec![Field::new("a", DataType::Int32, true)],
            vec![Arc::new(Int32Array::from(vec![Some(1), None]))],
        ));
        let non_null_struct_type =
            DataType::Struct(vec![Arc::new(Field::new("a", DataType::Int32, false))].into());
        assert!(
            cast_array_positionally_recursively(&nullable_struct, &non_null_struct_type).is_err()
        );
        let masked_null_struct: ArrayRef = Arc::new(StructArray::new(
            vec![Arc::new(Field::new("a", DataType::Int32, true))].into(),
            vec![Arc::new(Int32Array::from(vec![Some(1), None]))],
            Some(NullBuffer::from(vec![true, false])),
        ));
        assert!(
            cast_array_positionally_recursively(&masked_null_struct, &non_null_struct_type).is_ok()
        );
    }
}
