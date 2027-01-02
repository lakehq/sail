// SPDX-License-Identifier: Apache-2.0

//! Sub-precision value truncation for Spark `TIME(0..9)` across scalar and nested containers.

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, DictionaryArray, FixedSizeListArray, GenericListArray,
    GenericListViewArray, MapArray, PrimitiveArray, RunArray, StructArray, UnionArray,
    downcast_dictionary_array, make_array,
};
use arrow::datatypes::{
    DataType, Field, FieldRef, Int16Type, Int32Type, Int64Type, RunEndIndexType,
    Time32MillisecondType, Time64MicrosecondType, Time64NanosecondType, TimeUnit, UnionFields,
};
use datafusion_common::{DataFusionError, Result, exec_err, internal_err};
use datafusion_expr::{
    ColumnarValue, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    Volatility,
};

use crate::data_type::{
    has_unique_field_names, list_element_field, normalize_map_entries_nullability,
    struct_fields_by_name, unwrap_encoded_field,
};
use crate::metadata::{
    SPARK_TIME_PRECISION_METADATA_KEY, field_time_precision, field_with_type_metadata,
    sync_top_level_type_metadata, time_precision_for_data_type,
};

fn truncate_ticks_i64(ticks: i64, scale: i64) -> i64 {
    ticks
        .checked_div(scale)
        .and_then(|q| q.checked_mul(scale))
        .unwrap_or(ticks)
}

fn truncate_ticks_i32(ticks: i32, scale: i32) -> i32 {
    ticks
        .checked_div(scale)
        .and_then(|q| q.checked_mul(scale))
        .unwrap_or(ticks)
}

/// Returns `Some(10^(unit_p - p))` when `field` (unwrapping outer `Dictionary` / `RunEndEncoded`)
/// is an Arrow `Time32`/`Time64` whose declared Spark `TIME(p)` precision `p` is strictly smaller
/// than the physical Arrow time unit's resolution `unit_p`.
pub fn time_truncation_scale(field: &Field) -> Option<i64> {
    let leaf = unwrap_encoded_field(field);
    let unit_p = time_precision_for_data_type(leaf.data_type())?;
    let target_p = field_time_precision(&leaf)?;
    if target_p < unit_p {
        10_i64.checked_pow(u32::from(unit_p - target_p))
    } else {
        None
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum StructMatchMode {
    Positional,
    Coercion,
    ByName,
}

/// Returns `true` when converting values from `src_field` (if known) into `target_field`
/// can leave non-zero fractional-second digits narrower than `target_field`'s `TIME(p)`
/// precision at the top level or inside any nested `Struct`/`List`/`Map`/`Union` child.
pub fn field_needs_time_truncation(src_field: Option<&Field>, target_field: &Field) -> bool {
    field_needs_time_truncation_inner(src_field, target_field, StructMatchMode::Positional)
}

/// Coercion-aware variant of [`field_needs_time_truncation`] that matches reordered unique-field
/// structs by field name rather than positionally.
pub fn field_needs_time_truncation_for_coercion(
    src_field: Option<&Field>,
    target_field: &Field,
) -> bool {
    field_needs_time_truncation_inner(src_field, target_field, StructMatchMode::Coercion)
}

/// Name-projected variant of [`field_needs_time_truncation`] that matches struct fields strictly
/// by name (without falling back to positional indices when names differ or arities change).
pub fn field_needs_time_truncation_by_name(
    src_field: Option<&Field>,
    target_field: &Field,
) -> bool {
    field_needs_time_truncation_inner(src_field, target_field, StructMatchMode::ByName)
}

fn field_needs_time_truncation_inner(
    src_field: Option<&Field>,
    target_field: &Field,
    mode: StructMatchMode,
) -> bool {
    let target_leaf = unwrap_encoded_field(target_field);
    let src_leaf = src_field.map(unwrap_encoded_field);
    if src_leaf.as_ref().is_some_and(|s| s.data_type().is_null()) {
        return false;
    }

    if let (Some(unit_p), Some(target_p)) = (
        time_precision_for_data_type(target_leaf.data_type()),
        field_time_precision(&target_leaf),
    ) {
        if target_p >= unit_p {
            return false;
        }
        // `STRING -> TIME(p)` leaves are lowered to `StringToTimeCast`, which parses and
        // truncates directly to `target_p`.
        if src_leaf.as_ref().is_some_and(|s| s.data_type().is_string()) {
            return false;
        }
        if let Some(src_p) = src_leaf.as_ref().and_then(field_time_precision)
            && src_p <= target_p
        {
            return false;
        }
        return true;
    }

    if crate::schema::is_opaque_storage_field(target_field)
        || crate::schema::is_opaque_storage_field(&target_leaf)
    {
        return false;
    }

    match target_leaf.data_type() {
        DataType::Struct(target_fields) => match mode {
            StructMatchMode::ByName => {
                let src_fields = match src_leaf.as_ref().map(Field::data_type) {
                    Some(DataType::Struct(sf)) => Some(sf),
                    _ => None,
                };
                target_fields.iter().any(|tf| {
                    let sf = match src_fields {
                        Some(sf) => {
                            let Some(matched) =
                                sf.iter().find(|f| f.name() == tf.name()).map(AsRef::as_ref)
                            else {
                                // Missing target struct fields are filled with NULLs by
                                // `nested_struct::cast_column`, never matched by position.
                                return false;
                            };
                            Some(matched)
                        }
                        None => None,
                    };
                    field_needs_time_truncation_inner(sf, tf.as_ref(), mode)
                })
            }
            StructMatchMode::Positional | StructMatchMode::Coercion => {
                let src_fields = match src_leaf.as_ref().map(Field::data_type) {
                    Some(DataType::Struct(sf)) if sf.len() == target_fields.len() => Some(sf),
                    _ => None,
                };
                let by_name = src_fields
                    .filter(|_| mode == StructMatchMode::Coercion)
                    .and_then(|sf| {
                        struct_fields_by_name(
                            target_fields,
                            sf,
                            has_unique_field_names(target_fields),
                        )
                    });
                target_fields.iter().enumerate().any(|(idx, tf)| {
                    let sf = match (&by_name, src_fields) {
                        (Some(map), _) => map.get(tf.name().as_str()).copied().map(AsRef::as_ref),
                        (None, Some(sf)) => sf.get(idx).map(AsRef::as_ref),
                        (None, None) => None,
                    };
                    field_needs_time_truncation_inner(sf, tf.as_ref(), mode)
                })
            }
        },
        DataType::List(target_item)
        | DataType::LargeList(target_item)
        | DataType::FixedSizeList(target_item, _)
        | DataType::ListView(target_item)
        | DataType::LargeListView(target_item) => {
            let src_item = src_leaf
                .as_ref()
                .and_then(|s| list_element_field(s.data_type()).map(AsRef::as_ref));
            field_needs_time_truncation_inner(src_item, target_item.as_ref(), mode)
        }
        DataType::Map(target_entries, _) => {
            let src_entries = match src_leaf.as_ref().map(Field::data_type) {
                Some(DataType::Map(se, _)) => Some(se.as_ref()),
                _ => None,
            };
            if let (Some(DataType::Struct(src_kv)), DataType::Struct(tgt_kv)) = (
                src_entries.map(Field::data_type),
                target_entries.data_type(),
            ) && let ([sk, sv], [tk, tv]) = (src_kv.as_ref(), tgt_kv.as_ref())
            {
                field_needs_time_truncation_inner(Some(sk.as_ref()), tk.as_ref(), mode)
                    || field_needs_time_truncation_inner(Some(sv.as_ref()), tv.as_ref(), mode)
            } else {
                field_needs_time_truncation_inner(src_entries, target_entries.as_ref(), mode)
            }
        }
        DataType::Union(target_fields, _) => {
            let src_fields = match src_leaf.as_ref().map(Field::data_type) {
                Some(DataType::Union(sf, _)) => Some(sf),
                _ => None,
            };
            target_fields.iter().any(|(type_id, tf)| {
                let sf = src_fields
                    .and_then(|sf| sf.iter().find(|(id, _)| *id == type_id))
                    .map(|(_, f)| f.as_ref());
                field_needs_time_truncation_inner(sf, tf.as_ref(), mode)
            })
        }
        _ => false,
    }
}

fn merged_child_type(source_dt: Option<&DataType>, target_dt: &DataType) -> DataType {
    if crate::variant::is_marked_variant_storage_type(target_dt) {
        return target_dt.clone();
    }
    let src_list_elem = || source_dt.and_then(list_element_field).map(AsRef::as_ref);
    match target_dt {
        DataType::Struct(target_fields) => {
            let src_fields = match source_dt {
                Some(DataType::Struct(sf)) if sf.len() == target_fields.len() => Some(sf),
                _ => None,
            };
            DataType::Struct(
                target_fields
                    .iter()
                    .enumerate()
                    .map(|(idx, tf)| {
                        let sf = src_fields.and_then(|sf| sf.get(idx)).map(AsRef::as_ref);
                        Arc::new(merged_child_field(sf, tf.as_ref()))
                    })
                    .collect(),
            )
        }
        DataType::List(target_item) => DataType::List(Arc::new(merged_child_field(
            src_list_elem(),
            target_item.as_ref(),
        ))),
        DataType::LargeList(target_item) => DataType::LargeList(Arc::new(merged_child_field(
            src_list_elem(),
            target_item.as_ref(),
        ))),
        DataType::FixedSizeList(target_item, size) => DataType::FixedSizeList(
            Arc::new(merged_child_field(src_list_elem(), target_item.as_ref())),
            *size,
        ),
        DataType::ListView(target_item) => DataType::ListView(Arc::new(merged_child_field(
            src_list_elem(),
            target_item.as_ref(),
        ))),
        DataType::LargeListView(target_item) => DataType::LargeListView(Arc::new(
            merged_child_field(src_list_elem(), target_item.as_ref()),
        )),
        DataType::Map(target_entries, sorted) => {
            let src_entries = match source_dt {
                Some(DataType::Map(se, _)) => Some(se.as_ref()),
                _ => None,
            };
            let merged_entries = normalize_map_entries_nullability(
                merged_child_field(src_entries, target_entries.as_ref()),
                false,
            );
            DataType::Map(Arc::new(merged_entries), *sorted)
        }
        DataType::Dictionary(key_type, target_val) => {
            let src_val = match source_dt {
                Some(DataType::Dictionary(_, sv)) => Some(sv.as_ref()),
                _ => None,
            };
            DataType::Dictionary(
                key_type.clone(),
                Box::new(merged_child_type(src_val, target_val.as_ref())),
            )
        }
        DataType::RunEndEncoded(run_ends, target_vals) => {
            let src_vals = match source_dt {
                Some(DataType::RunEndEncoded(_, sv)) => Some(sv.as_ref()),
                _ => None,
            };
            DataType::RunEndEncoded(
                Arc::clone(run_ends),
                Arc::new(merged_child_field(src_vals, target_vals.as_ref())),
            )
        }
        DataType::Union(target_fields, mode) => {
            let src_fields = match source_dt {
                Some(DataType::Union(sf, _)) => Some(sf),
                _ => None,
            };
            let (type_ids, fields): (Vec<i8>, Vec<FieldRef>) = target_fields
                .iter()
                .map(|(type_id, tf)| {
                    let sf = src_fields
                        .and_then(|sf| sf.iter().find(|(id, _)| *id == type_id))
                        .map(|(_, f)| f.as_ref());
                    (type_id, Arc::new(merged_child_field(sf, tf.as_ref())))
                })
                .unzip();
            UnionFields::try_new(type_ids, fields)
                .map(|uf| DataType::Union(uf, *mode))
                .unwrap_or_else(|_| target_dt.clone())
        }
        _ => target_dt.clone(),
    }
}

fn merged_child_field(source: Option<&Field>, target: &Field) -> Field {
    let nullable = target.is_nullable() || source.is_some_and(Field::is_nullable);
    let data_type = if crate::schema::is_opaque_storage_field(target) {
        target.data_type().clone()
    } else {
        merged_child_type(source.map(Field::data_type), target.data_type())
    };
    target
        .clone()
        .with_data_type(data_type)
        .with_nullable(nullable)
}

fn clean_target_field(target: &Field) -> Field {
    let data_type = if crate::schema::is_opaque_storage_field(target) {
        target.data_type().clone()
    } else {
        merged_child_type(None, target.data_type())
    };
    field_with_type_metadata(target.name(), target, target.is_nullable()).with_data_type(data_type)
}

fn time_truncate_output_field(source: &Field, target: &Field) -> Field {
    let data_type = if crate::schema::is_opaque_storage_field(target) {
        target.data_type().clone()
    } else {
        merged_child_type(Some(source.data_type()), target.data_type())
    };
    let metadata = sync_top_level_type_metadata(source.metadata(), target.metadata());
    let field = Field::new(
        target.name(),
        data_type,
        source.is_nullable() || target.is_nullable(),
    );
    if metadata.is_empty() {
        field
    } else {
        field.with_metadata(metadata)
    }
}

/// Truncates sub-precision fractional-second digits toward zero on `array` (whose physical shape
/// already matches `target_field.data_type()` up to nested field metadata/nullability) according
/// to `target_field`'s [`SPARK_TIME_PRECISION_METADATA_KEY`] at top level and any nested child.
pub fn truncate_array_time_to_field(array: &ArrayRef, target_field: &Field) -> Result<ArrayRef> {
    if array.data_type().is_null()
        || crate::schema::is_opaque_storage_field(target_field)
        || (array.data_type() == target_field.data_type()
            && !field_needs_time_truncation(None, target_field))
    {
        return Ok(Arc::clone(array));
    }

    match (array.data_type(), target_field.data_type()) {
        (DataType::Time32(TimeUnit::Millisecond), DataType::Time32(TimeUnit::Millisecond)) => {
            if let Some(scale) = time_truncation_scale(target_field)
                && let Ok(scale_i32) = i32::try_from(scale)
            {
                let prim = array.as_primitive::<Time32MillisecondType>();
                return Ok(Arc::new(prim.unary::<_, Time32MillisecondType>(|v| {
                    truncate_ticks_i32(v, scale_i32)
                })));
            }
            Ok(Arc::clone(array))
        }
        (DataType::Time64(TimeUnit::Microsecond), DataType::Time64(TimeUnit::Microsecond)) => {
            if let Some(scale) = time_truncation_scale(target_field) {
                let prim = array.as_primitive::<Time64MicrosecondType>();
                return Ok(Arc::new(prim.unary::<_, Time64MicrosecondType>(|v| {
                    truncate_ticks_i64(v, scale)
                })));
            }
            Ok(Arc::clone(array))
        }
        (DataType::Time64(TimeUnit::Nanosecond), DataType::Time64(TimeUnit::Nanosecond)) => {
            if let Some(scale) = time_truncation_scale(target_field) {
                let prim = array.as_primitive::<Time64NanosecondType>();
                return Ok(Arc::new(prim.unary::<_, Time64NanosecondType>(|v| {
                    truncate_ticks_i64(v, scale)
                })));
            }
            Ok(Arc::clone(array))
        }
        (DataType::Struct(_), DataType::Struct(target_fields)) => {
            let struct_array = array
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(|| {
                    DataFusionError::Internal("Failed to downcast array to StructArray".to_string())
                })?;
            if struct_array.num_columns() != target_fields.len() {
                return Err(DataFusionError::Plan(format!(
                    "Struct field count mismatch in time truncation: expected {}, got {}",
                    target_fields.len(),
                    struct_array.num_columns()
                )));
            }
            let children = struct_array
                .columns()
                .iter()
                .zip(target_fields.iter())
                .map(|(col, tf)| truncate_array_time_to_field(col, tf))
                .collect::<Result<Vec<_>>>()?;
            Ok(Arc::new(StructArray::try_new_with_length(
                target_fields.clone(),
                children,
                struct_array.nulls().cloned(),
                struct_array.len(),
            )?))
        }
        (DataType::List(_), DataType::List(target_item)) => {
            let list = array
                .as_any()
                .downcast_ref::<GenericListArray<i32>>()
                .ok_or_else(|| {
                    DataFusionError::Internal("Failed to downcast array to ListArray".to_string())
                })?;
            let values = truncate_array_time_to_field(list.values(), target_item)?;
            Ok(Arc::new(GenericListArray::<i32>::try_new(
                Arc::clone(target_item),
                list.offsets().clone(),
                values,
                list.nulls().cloned(),
            )?))
        }
        (DataType::LargeList(_), DataType::LargeList(target_item)) => {
            let list = array
                .as_any()
                .downcast_ref::<GenericListArray<i64>>()
                .ok_or_else(|| {
                    DataFusionError::Internal(
                        "Failed to downcast array to LargeListArray".to_string(),
                    )
                })?;
            let values = truncate_array_time_to_field(list.values(), target_item)?;
            Ok(Arc::new(GenericListArray::<i64>::try_new(
                Arc::clone(target_item),
                list.offsets().clone(),
                values,
                list.nulls().cloned(),
            )?))
        }
        (
            DataType::FixedSizeList(_, src_size),
            DataType::FixedSizeList(target_item, target_size),
        ) if src_size == target_size => {
            let list = array
                .as_any()
                .downcast_ref::<FixedSizeListArray>()
                .ok_or_else(|| {
                    DataFusionError::Internal(
                        "Failed to downcast array to FixedSizeListArray".to_string(),
                    )
                })?;
            let values = truncate_array_time_to_field(list.values(), target_item)?;
            Ok(Arc::new(FixedSizeListArray::try_new_with_length(
                Arc::clone(target_item),
                *target_size,
                values,
                list.nulls().cloned(),
                list.len(),
            )?))
        }
        (DataType::ListView(_), DataType::ListView(target_item)) => {
            let lv = array
                .as_any()
                .downcast_ref::<GenericListViewArray<i32>>()
                .ok_or_else(|| {
                    DataFusionError::Internal(
                        "Failed to downcast array to ListViewArray".to_string(),
                    )
                })?;
            let values = truncate_array_time_to_field(lv.values(), target_item)?;
            Ok(Arc::new(GenericListViewArray::<i32>::try_new(
                Arc::clone(target_item),
                lv.offsets().clone(),
                lv.sizes().clone(),
                values,
                lv.nulls().cloned(),
            )?))
        }
        (DataType::LargeListView(_), DataType::LargeListView(target_item)) => {
            let lv = array
                .as_any()
                .downcast_ref::<GenericListViewArray<i64>>()
                .ok_or_else(|| {
                    DataFusionError::Internal(
                        "Failed to downcast array to LargeListViewArray".to_string(),
                    )
                })?;
            let values = truncate_array_time_to_field(lv.values(), target_item)?;
            Ok(Arc::new(GenericListViewArray::<i64>::try_new(
                Arc::clone(target_item),
                lv.offsets().clone(),
                lv.sizes().clone(),
                values,
                lv.nulls().cloned(),
            )?))
        }
        (DataType::Map(_, _), DataType::Map(target_entries, sorted)) => {
            let map = array.as_any().downcast_ref::<MapArray>().ok_or_else(|| {
                DataFusionError::Internal("Failed to downcast array to MapArray".to_string())
            })?;
            let entries: ArrayRef = Arc::new(map.entries().clone());
            let truncated_entries = truncate_array_time_to_field(&entries, target_entries)?;
            let struct_entries = truncated_entries
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(|| {
                    DataFusionError::Internal(
                        "Map entries must remain StructArray after time truncation".to_string(),
                    )
                })?
                .clone();
            Ok(Arc::new(MapArray::try_new(
                Arc::clone(target_entries),
                map.offsets().clone(),
                struct_entries,
                map.nulls().cloned(),
                *sorted,
            )?))
        }
        (DataType::Dictionary(src_k, _), DataType::Dictionary(tgt_k, tgt_v)) if src_k == tgt_k => {
            let val_field = target_field.clone().with_data_type(tgt_v.as_ref().clone());
            downcast_dictionary_array! {
                array => {
                    let values = truncate_array_time_to_field(array.values(), &val_field)?;
                    Ok(Arc::new(DictionaryArray::try_new(array.keys().clone(), values)?))
                }
                other => Err(DataFusionError::Internal(format!(
                    "Failed to downcast array to DictionaryArray: {other}"
                ))),
            }
        }
        (
            DataType::RunEndEncoded(src_run_ends, _),
            DataType::RunEndEncoded(tgt_run_ends, tgt_values),
        ) if src_run_ends.data_type() == tgt_run_ends.data_type() => {
            let mut val_field = tgt_values.as_ref().clone();
            if !val_field
                .metadata()
                .contains_key(SPARK_TIME_PRECISION_METADATA_KEY)
                && let Some(p) = target_field
                    .metadata()
                    .get(SPARK_TIME_PRECISION_METADATA_KEY)
            {
                val_field
                    .metadata_mut()
                    .insert(SPARK_TIME_PRECISION_METADATA_KEY.to_string(), p.clone());
            }
            match src_run_ends.data_type() {
                DataType::Int16 => {
                    truncate_run_array::<Int16Type>(array, target_field.data_type(), &val_field)
                }
                DataType::Int32 => {
                    truncate_run_array::<Int32Type>(array, target_field.data_type(), &val_field)
                }
                DataType::Int64 => {
                    truncate_run_array::<Int64Type>(array, target_field.data_type(), &val_field)
                }
                other => Err(DataFusionError::Plan(format!(
                    "Unsupported RunEndEncoded run_ends type: {other}"
                ))),
            }
        }
        (DataType::Union(src_fields, src_mode), DataType::Union(tgt_fields, tgt_mode))
            if src_mode == tgt_mode
                && src_fields.len() == tgt_fields.len()
                && tgt_fields
                    .iter()
                    .all(|(tid, _)| src_fields.iter().any(|(sid, _)| sid == tid)) =>
        {
            let union_array = array.as_any().downcast_ref::<UnionArray>().ok_or_else(|| {
                DataFusionError::Internal("Failed to downcast array to UnionArray".to_string())
            })?;
            let children = tgt_fields
                .iter()
                .map(|(type_id, tf)| truncate_array_time_to_field(union_array.child(type_id), tf))
                .collect::<Result<Vec<_>>>()?;
            Ok(Arc::new(UnionArray::try_new(
                tgt_fields.clone(),
                union_array.type_ids().clone(),
                union_array.offsets().cloned(),
                children,
            )?))
        }
        _ => Ok(Arc::clone(array)),
    }
}

fn truncate_run_array<K: RunEndIndexType>(
    array: &ArrayRef,
    target_type: &DataType,
    val_field: &Field,
) -> Result<ArrayRef> {
    let run_array = array
        .as_any()
        .downcast_ref::<RunArray<K>>()
        .ok_or_else(|| {
            DataFusionError::Internal("Failed to downcast array to RunArray".to_string())
        })?;
    let values = truncate_array_time_to_field(&run_array.values_slice(), val_field)?;
    let run_ends = PrimitiveArray::<K>::from_iter_values(run_array.run_ends().sliced_values());
    let new_run = RunArray::<K>::try_new(&run_ends, values.as_ref())?;
    if new_run.data_type() == target_type {
        Ok(Arc::new(new_run))
    } else {
        let data = new_run
            .into_data()
            .into_builder()
            .data_type(target_type.clone())
            .build()?;
        Ok(make_array(data))
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct TimeTruncate {
    signature: Signature,
    target: FieldRef,
}

impl TimeTruncate {
    pub fn new(target: FieldRef) -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
            target,
        }
    }

    pub fn target(&self) -> &FieldRef {
        &self.target
    }
}

impl ScalarUDFImpl for TimeTruncate {
    fn name(&self) -> &str {
        "time_truncate"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let [source] = args.arg_fields else {
            return exec_err!("time_truncate expects one argument");
        };
        Ok(Arc::new(
            time_truncate_output_field(source, &self.target).with_name(self.name()),
        ))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [source] = args.args.as_slice() else {
            return exec_err!("time_truncate expects one argument");
        };
        let scalar = matches!(source, ColumnarValue::Scalar(_));
        let array = source.to_array(if scalar { 1 } else { args.number_rows })?;
        let output = truncate_array_time_to_field(&array, &args.return_field)?;
        if scalar {
            Ok(ColumnarValue::Scalar(
                crate::utils::scalar::scalar_from_array(&output, 0)?,
            ))
        } else {
            Ok(ColumnarValue::Array(output))
        }
    }
}

fn is_already_time_truncated_to(expr: &Expr, clean_target: &Field) -> bool {
    match expr {
        Expr::ScalarFunction(func) => func
            .func
            .inner()
            .downcast_ref::<TimeTruncate>()
            .is_some_and(|tt| {
                tt.target().data_type() == clean_target.data_type()
                    && tt.target().metadata() == clean_target.metadata()
                    && (!clean_target.is_nullable() || tt.target().is_nullable())
            }),
        Expr::Cast(cast) if cast.field.data_type() == clean_target.data_type() => {
            is_already_time_truncated_to(&cast.expr, clean_target)
        }
        Expr::Alias(alias) => is_already_time_truncated_to(&alias.expr, clean_target),
        _ => false,
    }
}

/// Wraps `expr` (whose physical Arrow type already matches `target_field.data_type()`) in
/// [`TimeTruncate`] whenever sub-precision `TIME(p)` truncation from `src_field` to `target_field`
/// is required.
pub fn truncate_time_expr_if_needed(
    expr: Expr,
    src_field: Option<&Field>,
    target_field: &Field,
) -> Expr {
    truncate_time_expr_inner(expr, src_field, target_field, StructMatchMode::Positional)
}

/// Coercion-aware variant of [`truncate_time_expr_if_needed`] that matches reordered unique-field
/// structs by field name rather than positionally.
pub fn truncate_time_expr_for_coercion_if_needed(
    expr: Expr,
    src_field: Option<&Field>,
    target_field: &Field,
) -> Expr {
    truncate_time_expr_inner(expr, src_field, target_field, StructMatchMode::Coercion)
}

/// Name-projected variant of [`truncate_time_expr_if_needed`] that matches struct fields strictly
/// by name (without falling back to positional indices when names differ or arities change).
pub fn truncate_time_expr_by_name_if_needed(
    expr: Expr,
    src_field: Option<&Field>,
    target_field: &Field,
) -> Expr {
    truncate_time_expr_inner(expr, src_field, target_field, StructMatchMode::ByName)
}

fn truncate_time_expr_inner(
    expr: Expr,
    src_field: Option<&Field>,
    target_field: &Field,
    mode: StructMatchMode,
) -> Expr {
    if field_needs_time_truncation_inner(src_field, target_field, mode) {
        let out_nullable = src_field
            .is_some_and(|sf| crate::metadata::cast_output_nullable(sf, target_field.data_type()));
        let clean_target = Arc::new(clean_target_field(target_field).with_nullable(out_nullable));
        if is_already_time_truncated_to(&expr, &clean_target) {
            expr
        } else {
            ScalarUDF::from(TimeTruncate::new(clean_target)).call(vec![expr])
        }
    } else {
        expr
    }
}
