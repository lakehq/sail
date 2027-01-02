// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BooleanBufferBuilder, DictionaryArray, FixedSizeListArray,
    GenericListArray, GenericListViewArray, Int32Array, MapArray, OffsetSizeTrait, PrimitiveArray,
    RunArray, StructArray, UnionArray, downcast_dictionary_array, make_array, new_empty_array,
    new_null_array,
};
use datafusion::arrow::buffer::{NullBuffer, ScalarBuffer};
use datafusion::arrow::compute::{CastOptions, cast_with_options, take};
use datafusion::arrow::datatypes::{
    ArrowDictionaryKeyType, ArrowNativeType, ArrowPrimitiveType, DataType, Field, FieldRef,
    RunEndIndexType, UnionMode,
};
use datafusion::arrow::error::ArrowError;
use datafusion_common::{DataFusionError, Result, ScalarValue};
use datafusion_expr::ColumnarValue;

use crate::array::container_walk::{StructMatchMode, mask_inactive_slots};
use crate::data_type::{can_take_null_indices, unwrap_dictionary_and_ree};

macro_rules! dispatch_dict_key {
    ($dt:expr, |$k:ident| { $($body:tt)* }) => {
        match $dt {
            DataType::Int8 => { type $k = arrow::datatypes::Int8Type; $($body)* }
            DataType::Int16 => { type $k = arrow::datatypes::Int16Type; $($body)* }
            DataType::Int32 => { type $k = arrow::datatypes::Int32Type; $($body)* }
            DataType::Int64 => { type $k = arrow::datatypes::Int64Type; $($body)* }
            DataType::UInt8 => { type $k = arrow::datatypes::UInt8Type; $($body)* }
            DataType::UInt16 => { type $k = arrow::datatypes::UInt16Type; $($body)* }
            DataType::UInt32 => { type $k = arrow::datatypes::UInt32Type; $($body)* }
            DataType::UInt64 => { type $k = arrow::datatypes::UInt64Type; $($body)* }
            other => Err(DataFusionError::Plan(format!(
                "Unsupported Dictionary key type: {other}"
            ))),
        }
    };
}
pub(crate) use dispatch_dict_key;

macro_rules! dispatch_run_end {
    ($dt:expr, |$k:ident| { $($body:tt)* }) => {
        match $dt {
            DataType::Int16 => { type $k = arrow::datatypes::Int16Type; $($body)* }
            DataType::Int32 => { type $k = arrow::datatypes::Int32Type; $($body)* }
            DataType::Int64 => { type $k = arrow::datatypes::Int64Type; $($body)* }
            other => Err(DataFusionError::Plan(format!(
                "Unsupported RunEndEncoded run_ends type: {other}"
            ))),
        }
    };
}
pub(crate) use dispatch_run_end;

pub(crate) fn active_dictionary_mask<K: ArrowDictionaryKeyType>(
    dict: &DictionaryArray<K>,
    active_mask: Option<&NullBuffer>,
) -> Option<NullBuffer> {
    let dict_len = dict.values().len();
    if dict_len == 0 {
        return None;
    }
    let mut active = BooleanBufferBuilder::new(dict_len);
    active.append_n(dict_len, false);
    let keys = dict.keys();
    let effective_mask = active_mask.filter(|n| n.null_count() > 0);
    let mut seen_active = 0usize;
    if keys.null_count() == 0 && effective_mask.is_none() {
        for key in keys.values() {
            let idx = key.as_usize();
            if idx < dict_len && !active.get_bit(idx) {
                active.set_bit(idx, true);
                seen_active += 1;
                if seen_active == dict_len {
                    return None;
                }
            }
        }
    } else {
        for (i, key) in keys.values().iter().enumerate() {
            if keys.is_valid(i) && effective_mask.is_none_or(|n| n.is_valid(i)) {
                let idx = key.as_usize();
                if idx < dict_len && !active.get_bit(idx) {
                    active.set_bit(idx, true);
                    seen_active += 1;
                    if seen_active == dict_len {
                        return None;
                    }
                }
            }
        }
    }
    Some(NullBuffer::new(active.finish()))
}

pub(crate) fn scan_run_array_runs<K: RunEndIndexType>(
    run_array: &RunArray<K>,
    active_mask: Option<&NullBuffer>,
    build_expand: bool,
) -> Result<(Option<NullBuffer>, Option<Vec<i32>>)>
where
    K::Native: Into<i64>,
{
    let logical_len = run_array.len();
    if let Some(mask) = active_mask
        && mask.len() != logical_len
    {
        return Err(DataFusionError::Internal(format!(
            "Active mask length {} != RunArray length {}",
            mask.len(),
            logical_len
        )));
    }
    let effective_mask = active_mask.filter(|n| n.null_count() > 0);
    if logical_len == 0 || (effective_mask.is_none() && !build_expand) {
        return Ok((None, build_expand.then(Vec::new)));
    }
    let start_phys = run_array.get_start_physical_index();
    let end_phys = run_array.get_end_physical_index();
    let offset = run_array.offset();
    let run_ends = run_array.run_ends().values();
    let mut runs = effective_mask
        .is_some()
        .then(|| BooleanBufferBuilder::new(end_phys.saturating_sub(start_phys) + 1));
    let mut expand = build_expand.then(|| Vec::with_capacity(logical_len));
    let mut prev_logical_end = 0usize;
    for (rel_idx, phys_idx) in (start_phys..=end_phys).enumerate() {
        let Some(&raw_end) = run_ends.get(phys_idx) else {
            return Err(DataFusionError::Internal(
                "RunArray physical index out of bounds".to_string(),
            ));
        };
        let raw_end_usize = usize::try_from(raw_end.into()).map_err(|_| {
            DataFusionError::Internal(format!(
                "Invalid negative RunArray end value: {}",
                raw_end.into()
            ))
        })?;
        let logical_end = raw_end_usize.saturating_sub(offset).min(logical_len);
        let span = logical_end.checked_sub(prev_logical_end).ok_or_else(|| {
            DataFusionError::Internal("RunArray run ends are not monotonic".to_string())
        })?;
        if let (Some(active), Some(parent_nulls)) = (runs.as_mut(), effective_mask) {
            active
                .append(span > 0 && parent_nulls.slice(prev_logical_end, span).null_count() < span);
        }
        if let Some(indices) = expand.as_mut() {
            let rel_i32 = i32::try_from(rel_idx).map_err(|_| {
                DataFusionError::Execution("RunArray active runs exceed i32 indices".to_string())
            })?;
            indices.extend(std::iter::repeat_n(rel_i32, span));
        }
        prev_logical_end = logical_end;
    }
    let active_runs = runs
        .map(|mut b| NullBuffer::new(b.finish()))
        .filter(|m| m.null_count() > 0);
    Ok((active_runs, expand))
}

pub(crate) fn build_identity_dictionary_typed<K: ArrowDictionaryKeyType>(
    values: ArrayRef,
) -> Result<ArrayRef>
where
    K::Native: TryFrom<usize>,
{
    let keys_vec: Vec<K::Native> = (0..values.len())
        .map(|i| {
            K::Native::try_from(i).map_err(|_| {
                DataFusionError::ArrowError(
                    Box::new(ArrowError::CastError(format!(
                        "Dictionary key index {i} overflows {}",
                        K::DATA_TYPE
                    ))),
                    None,
                )
            })
        })
        .collect::<Result<_>>()?;
    let keys = PrimitiveArray::<K>::new(ScalarBuffer::from(keys_vec), values.nulls().cloned());
    Ok(Arc::new(DictionaryArray::<K>::try_new(keys, values)?))
}

pub(crate) fn build_run_array_for_end_type(
    run_ends_src: Option<&ArrayRef>,
    values: &ArrayRef,
    target_type: &DataType,
    dst_re: &Field,
    dst_v: &Field,
) -> Result<ArrayRef> {
    if !dst_v.is_nullable() && values.logical_null_count() > 0 {
        return Err(ArrowError::InvalidArgumentError(format!(
            "Found nulls for non-nullable RunEndEncoded field {:?}",
            dst_v.name()
        ))
        .into());
    }
    let strict_opts = CastOptions {
        safe: false,
        ..Default::default()
    };
    dispatch_run_end!(dst_re.data_type(), |K| {
        let run_ends: PrimitiveArray<K> = if let Some(src_re) = run_ends_src {
            let cast_re = cast_with_options(src_re, dst_re.data_type(), &strict_opts)?;
            cast_re
                .as_primitive_opt::<K>()
                .ok_or_else(|| {
                    DataFusionError::Internal(format!(
                        "Failed to downcast run ends to {}",
                        dst_re.data_type()
                    ))
                })?
                .clone()
        } else {
            let ends: Vec<<K as ArrowPrimitiveType>::Native> = (1..=values.len())
                .map(|i| {
                    <K as ArrowPrimitiveType>::Native::try_from(i).map_err(|_| {
                        DataFusionError::ArrowError(
                            Box::new(ArrowError::CastError(format!(
                                "RunEndEncoded run end {i} overflows {}",
                                dst_re.data_type()
                            ))),
                            None,
                        )
                    })
                })
                .collect::<Result<_>>()?;
            PrimitiveArray::<K>::from(ends)
        };
        let run = RunArray::<K>::try_new(&run_ends, values.as_ref())?;
        if run.data_type() == target_type {
            Ok(Arc::new(run) as ArrayRef)
        } else {
            Ok(make_array(
                run.into_data()
                    .into_builder()
                    .data_type(target_type.clone())
                    .build()?,
            ))
        }
    })
}

fn narrow_ree_exceeds_take_len(re_type: &DataType, take_len: usize) -> bool {
    match re_type {
        DataType::Int16 => take_len > i16::MAX as usize,
        DataType::Int32 => take_len > i32::MAX as usize,
        _ => false,
    }
}

fn max_offset_span<O: OffsetSizeTrait + Into<i64>>(offsets: &[O]) -> usize {
    offsets
        .windows(2)
        .filter_map(|w| {
            let [start, end] = w else {
                return None;
            };
            let s = usize::try_from((*start).into()).ok()?;
            let e = usize::try_from((*end).into()).ok()?;
            e.checked_sub(s)
        })
        .max()
        .unwrap_or(0)
}

fn max_view_size<O: OffsetSizeTrait + Into<i64>>(sizes: &[O]) -> usize {
    sizes
        .iter()
        .filter_map(|&size| usize::try_from(size.into()).ok())
        .max()
        .unwrap_or(0)
}

fn peel_one_encoded_layer(arr: &dyn Array) -> Option<ArrayRef> {
    match arr.data_type() {
        DataType::Dictionary(_, _) => downcast_dictionary_array! {
            arr => Some(Arc::clone(arr.values())),
            _ => None,
        },
        DataType::RunEndEncoded(re, _) => match re.data_type() {
            DataType::Int16 => arr
                .as_any()
                .downcast_ref::<RunArray<arrow::datatypes::Int16Type>>()
                .map(RunArray::values_slice),
            DataType::Int32 => arr
                .as_any()
                .downcast_ref::<RunArray<arrow::datatypes::Int32Type>>()
                .map(RunArray::values_slice),
            DataType::Int64 => arr
                .as_any()
                .downcast_ref::<RunArray<arrow::datatypes::Int64Type>>()
                .map(RunArray::values_slice),
            _ => None,
        },
        _ => None,
    }
}

fn peel_encoded_layers(array: &dyn Array) -> Option<ArrayRef> {
    let mut cur = peel_one_encoded_layer(array)?;
    while let Some(next) = peel_one_encoded_layer(cur.as_ref()) {
        cur = next;
    }
    Some(cur)
}

fn list_or_map_child_take_len(
    array: Option<&dyn Array>,
    take_len: usize,
) -> (Option<ArrayRef>, usize) {
    let Some(arr) = array else {
        return (None, usize::MAX);
    };
    match arr.data_type() {
        DataType::List(_) => {
            arr.as_any()
                .downcast_ref::<GenericListArray<i32>>()
                .map_or((None, usize::MAX), |l| {
                    let span = max_offset_span(l.offsets().as_ref());
                    (Some(Arc::clone(l.values())), take_len.saturating_mul(span))
                })
        }
        DataType::LargeList(_) => {
            arr.as_any()
                .downcast_ref::<GenericListArray<i64>>()
                .map_or((None, usize::MAX), |l| {
                    let span = max_offset_span(l.offsets().as_ref());
                    (Some(Arc::clone(l.values())), take_len.saturating_mul(span))
                })
        }
        DataType::ListView(_) => arr
            .as_any()
            .downcast_ref::<GenericListViewArray<i32>>()
            .map_or((None, usize::MAX), |l| {
                let span = max_view_size(l.sizes().as_ref());
                (Some(Arc::clone(l.values())), take_len.saturating_mul(span))
            }),
        DataType::LargeListView(_) => arr
            .as_any()
            .downcast_ref::<GenericListViewArray<i64>>()
            .map_or((None, usize::MAX), |l| {
                let span = max_view_size(l.sizes().as_ref());
                (Some(Arc::clone(l.values())), take_len.saturating_mul(span))
            }),
        DataType::Map(_, _) => arr.as_map_opt().map_or((None, usize::MAX), |m| {
            let span = max_offset_span(m.offsets().as_ref());
            (
                Some(Arc::new(m.entries().clone()) as ArrayRef),
                take_len.saturating_mul(span),
            )
        }),
        DataType::FixedSizeList(_, len) if *len >= 0 => arr
            .as_any()
            .downcast_ref::<FixedSizeListArray>()
            .map_or((None, usize::MAX), |fsl| {
                let span = usize::try_from(*len).unwrap_or(usize::MAX);
                (
                    Some(Arc::clone(fsl.values())),
                    take_len.saturating_mul(span),
                )
            }),
        _ => (None, usize::MAX),
    }
}

fn needs_narrow_ree_for_take(
    dt: &DataType,
    array: Option<&dyn Array>,
    take_len: usize,
    struct_matching: StructMatchMode,
) -> bool {
    if take_len == 0 {
        return false;
    }
    match dt {
        DataType::RunEndEncoded(re, values) => {
            if narrow_ree_exceeds_take_len(re.data_type(), take_len) {
                return true;
            }
            let peeled = array.and_then(|a| {
                matches!(a.data_type(), DataType::RunEndEncoded(_, _))
                    .then(|| peel_one_encoded_layer(a))
                    .flatten()
            });
            let next_arr = peeled.as_deref().or(array);
            needs_narrow_ree_for_take(values.data_type(), next_arr, take_len, struct_matching)
        }
        DataType::Dictionary(_, values) => {
            let peeled = array.and_then(|a| {
                matches!(a.data_type(), DataType::Dictionary(_, _))
                    .then(|| peel_one_encoded_layer(a))
                    .flatten()
            });
            let next_arr = peeled.as_deref().or(array);
            needs_narrow_ree_for_take(values, next_arr, take_len, struct_matching)
        }
        _ => {
            let peeled = array.and_then(peel_encoded_layers);
            let cur = peeled.as_deref().or(array);
            match dt {
                DataType::Struct(fields) => {
                    let s = cur.and_then(AsArray::as_struct_opt);
                    let use_positional =
                        s.is_some_and(|s| struct_matching.uses_positional(s.fields(), fields));
                    fields.iter().enumerate().any(|(i, f)| {
                        let child = s
                            .and_then(|s| {
                                let idx = if use_positional {
                                    Some(i)
                                } else {
                                    struct_matching.find_source_field_index(s.fields(), f.name())
                                }?;
                                s.columns().get(idx)
                            })
                            .map(ArrayRef::as_ref);
                        needs_narrow_ree_for_take(f.data_type(), child, take_len, struct_matching)
                    })
                }
                DataType::List(field)
                | DataType::LargeList(field)
                | DataType::ListView(field)
                | DataType::LargeListView(field)
                | DataType::Map(field, _) => {
                    let (child_arr, child_take_len) = list_or_map_child_take_len(cur, take_len);
                    needs_narrow_ree_for_take(
                        field.data_type(),
                        child_arr.as_deref(),
                        child_take_len,
                        struct_matching,
                    )
                }
                DataType::FixedSizeList(field, len) if *len > 0 => {
                    let expanded =
                        usize::try_from(*len).map_or(usize::MAX, |n| take_len.saturating_mul(n));
                    let child = cur
                        .and_then(|a| a.as_any().downcast_ref::<FixedSizeListArray>())
                        .map(|fsl| fsl.values().as_ref());
                    needs_narrow_ree_for_take(field.data_type(), child, expanded, struct_matching)
                }
                DataType::Union(fields, _) => {
                    let u = cur.and_then(|a| a.as_any().downcast_ref::<UnionArray>());
                    fields.iter().any(|(type_id, f)| {
                        let child = u.and_then(|u| match u.data_type() {
                            DataType::Union(uf, _) if uf.iter().any(|(id, _)| id == type_id) => {
                                Some(u.child(type_id).as_ref())
                            }
                            _ => None,
                        });
                        needs_narrow_ree_for_take(f.data_type(), child, take_len, struct_matching)
                    })
                }
                _ => false,
            }
        }
    }
}

pub(crate) fn array_needs_narrow_ree_take_safe(array: &dyn Array, take_len: usize) -> bool {
    needs_narrow_ree_for_take(
        array.data_type(),
        Some(array),
        take_len,
        StructMatchMode::Positional,
    )
}

pub(crate) fn target_needs_narrow_ree_for_take(
    target_dt: &DataType,
    source_array: &dyn Array,
    take_len: usize,
    struct_matching: StructMatchMode,
) -> bool {
    needs_narrow_ree_for_take(target_dt, Some(source_array), take_len, struct_matching)
}

fn update_field_for_safe_child(field: &FieldRef, child: &ArrayRef) -> FieldRef {
    if child.data_type() == field.data_type()
        && (field.is_nullable() || child.logical_null_count() == 0)
    {
        Arc::clone(field)
    } else {
        Arc::new(
            field
                .as_ref()
                .clone()
                .with_data_type(child.data_type().clone())
                .with_nullable(field.is_nullable() || child.logical_null_count() > 0),
        )
    }
}

fn make_take_safe_list<O: OffsetSizeTrait + Into<i64>>(
    array: &ArrayRef,
    field: &FieldRef,
    take_len: usize,
) -> Result<ArrayRef> {
    let list = array
        .as_any()
        .downcast_ref::<GenericListArray<O>>()
        .ok_or_else(|| {
            DataFusionError::Internal(format!("Failed to downcast {}ListArray", O::PREFIX))
        })?;
    let max_span = max_offset_span(list.offsets().as_ref());
    let safe_vals = make_take_safe(list.values(), false, take_len.saturating_mul(max_span))?;
    let nf = update_field_for_safe_child(field, &safe_vals);
    Ok(Arc::new(GenericListArray::<O>::try_new(
        nf,
        list.offsets().clone(),
        safe_vals,
        list.nulls().cloned(),
    )?))
}

fn make_take_safe_list_view<O: OffsetSizeTrait + Into<i64>>(
    array: &ArrayRef,
    field: &FieldRef,
    take_len: usize,
) -> Result<ArrayRef> {
    let lv = array
        .as_any()
        .downcast_ref::<GenericListViewArray<O>>()
        .ok_or_else(|| {
            DataFusionError::Internal(format!("Failed to downcast {}ListViewArray", O::PREFIX))
        })?;
    let max_span = max_view_size(lv.sizes().as_ref());
    let safe_vals = make_take_safe(lv.values(), false, take_len.saturating_mul(max_span))?;
    let nf = update_field_for_safe_child(field, &safe_vals);
    Ok(Arc::new(GenericListViewArray::<O>::try_new(
        nf,
        lv.offsets().clone(),
        lv.sizes().clone(),
        safe_vals,
        lv.nulls().cloned(),
    )?))
}

pub(crate) fn make_take_safe(
    array: &ArrayRef,
    has_null_indices: bool,
    take_len: usize,
) -> Result<ArrayRef> {
    let needs_null_safety = has_null_indices && !can_take_null_indices(array.data_type());
    let needs_ree_unpack = array_needs_narrow_ree_take_safe(array.as_ref(), take_len);
    if !needs_null_safety && !needs_ree_unpack {
        return Ok(Arc::clone(array));
    }
    match array.data_type() {
        DataType::RunEndEncoded(src_re, src_v) => dispatch_run_end!(src_re.data_type(), |K| {
            let run_array = array
                .as_any()
                .downcast_ref::<RunArray<K>>()
                .ok_or_else(|| {
                    DataFusionError::Internal("Failed to downcast RunArray".to_string())
                })?;
            if run_array.is_empty() {
                let empty_values = new_empty_array(src_v.data_type());
                return make_take_safe(&empty_values, has_null_indices, take_len);
            }
            let active_values = run_array.values_slice();
            let safe_values = make_take_safe(
                &active_values,
                has_null_indices,
                run_array.len().max(take_len),
            )?;
            let (_, indices) = scan_run_array_runs(run_array, None, true)?;
            let idx_array = Int32Array::from(indices.unwrap_or_default());
            Ok(take(safe_values.as_ref(), &idx_array, None)?)
        }),
        DataType::Dictionary(k, _) => dispatch_dict_key!(k.as_ref(), |K| {
            let dict = array
                .as_any()
                .downcast_ref::<DictionaryArray<K>>()
                .ok_or_else(|| {
                    DataFusionError::Internal("Failed to downcast DictionaryArray".to_string())
                })?;
            let safe_vals = make_take_safe(dict.values(), false, take_len)?;
            Ok(Arc::new(DictionaryArray::<K>::try_new(
                dict.keys().clone(),
                safe_vals,
            )?))
        }),
        DataType::Struct(fields) => {
            let s = array.as_struct_opt().ok_or_else(|| {
                DataFusionError::Internal("Failed to downcast StructArray".to_string())
            })?;
            let mut new_fields = Vec::with_capacity(fields.len());
            let mut new_cols = Vec::with_capacity(fields.len());
            for (i, f) in fields.iter().enumerate() {
                let c = s.columns().get(i).ok_or_else(|| {
                    DataFusionError::Internal(format!(
                        "Struct column index {i} out of bounds for {} columns",
                        s.num_columns()
                    ))
                })?;
                let safe_c = make_take_safe(c, has_null_indices, take_len)?;
                new_fields.push(update_field_for_safe_child(f, &safe_c));
                new_cols.push(safe_c);
            }
            Ok(Arc::new(StructArray::try_new_with_length(
                new_fields.into(),
                new_cols,
                s.nulls().cloned(),
                s.len(),
            )?))
        }
        DataType::List(field) => make_take_safe_list::<i32>(array, field, take_len),
        DataType::LargeList(field) => make_take_safe_list::<i64>(array, field, take_len),
        DataType::ListView(field) => make_take_safe_list_view::<i32>(array, field, take_len),
        DataType::LargeListView(field) => make_take_safe_list_view::<i64>(array, field, take_len),
        DataType::Map(field, ordered) => {
            let map = array.as_map_opt().ok_or_else(|| {
                DataFusionError::Internal("Failed to downcast MapArray".to_string())
            })?;
            let max_span = max_offset_span(map.offsets().as_ref());
            let entries_ref: ArrayRef = Arc::new(map.entries().clone());
            let safe_entries_ref =
                make_take_safe(&entries_ref, false, take_len.saturating_mul(max_span))?;
            let safe_entries = safe_entries_ref.as_struct_opt().ok_or_else(|| {
                DataFusionError::Internal("Failed to downcast Map entries StructArray".to_string())
            })?;
            let nf = update_field_for_safe_child(field, &safe_entries_ref);
            Ok(Arc::new(MapArray::try_new(
                nf,
                map.offsets().clone(),
                safe_entries.clone(),
                map.nulls().cloned(),
                *ordered,
            )?))
        }
        DataType::FixedSizeList(field, len) if *len > 0 => {
            let fsl = array
                .as_any()
                .downcast_ref::<FixedSizeListArray>()
                .ok_or_else(|| {
                    DataFusionError::Internal("Failed to downcast FixedSizeListArray".to_string())
                })?;
            let expanded = usize::try_from(*len).map_or(usize::MAX, |n| take_len.saturating_mul(n));
            let safe_vals = make_take_safe(fsl.values(), has_null_indices, expanded)?;
            let nf = update_field_for_safe_child(field, &safe_vals);
            Ok(Arc::new(FixedSizeListArray::try_new_with_length(
                nf,
                *len,
                safe_vals,
                fsl.nulls().cloned(),
                fsl.len(),
            )?))
        }
        DataType::Union(fields, _mode) => {
            let u = array.as_any().downcast_ref::<UnionArray>().ok_or_else(|| {
                DataFusionError::Internal("Failed to downcast UnionArray".to_string())
            })?;
            let mut widened = !needs_null_safety;
            let mut new_fields = Vec::with_capacity(fields.len());
            let mut new_children = Vec::with_capacity(fields.len());
            for (type_id, f) in fields.iter() {
                let child = u.child(type_id);
                if !widened {
                    widened = true;
                    let safe_child = make_take_safe(child, has_null_indices, take_len)?;
                    let nf = Arc::new(
                        f.as_ref()
                            .clone()
                            .with_data_type(safe_child.data_type().clone())
                            .with_nullable(true),
                    );
                    new_fields.push((type_id, nf));
                    new_children.push(safe_child);
                } else if array_needs_narrow_ree_take_safe(child.as_ref(), take_len) {
                    let safe_child = make_take_safe(child, false, take_len)?;
                    new_fields.push((type_id, update_field_for_safe_child(f, &safe_child)));
                    new_children.push(safe_child);
                } else {
                    new_fields.push((type_id, Arc::clone(f)));
                    new_children.push(Arc::clone(child));
                }
            }
            Ok(Arc::new(UnionArray::try_new(
                new_fields.into_iter().collect(),
                u.type_ids().clone(),
                u.offsets().cloned(),
                new_children,
            )?))
        }
        _ => Ok(Arc::clone(array)),
    }
}

pub(crate) fn rebuild_dictionary_keys<K: ArrowDictionaryKeyType>(
    keys: &PrimitiveArray<K>,
    sk: &DataType,
    dk: &DataType,
    values: ArrayRef,
    cast_options: &CastOptions<'_>,
) -> Result<ArrayRef> {
    if sk == dk {
        Ok(Arc::new(DictionaryArray::try_new(keys.clone(), values)?))
    } else {
        let keys_ref: ArrayRef = Arc::new(keys.clone());
        let cast_keys = cast_with_options(&keys_ref, dk, cast_options)?;
        dispatch_dict_key!(dk, |DK| {
            let prim = cast_keys.as_primitive_opt::<DK>().ok_or_else(|| {
                DataFusionError::Internal(format!("Failed to downcast dictionary keys to {dk}"))
            })?;
            Ok(Arc::new(DictionaryArray::<DK>::try_new(
                prim.clone(),
                values,
            )?))
        })
    }
}

fn validate_new_null_array(data_type: &DataType, len: usize) -> Result<()> {
    if len == 0 {
        return Ok(());
    }
    match data_type {
        DataType::RunEndEncoded(r, v) => {
            let fits = match r.data_type() {
                DataType::Int16 => i16::try_from(len).is_ok(),
                DataType::Int32 => i32::try_from(len).is_ok(),
                DataType::Int64 => i64::try_from(len).is_ok(),
                _ => false,
            };
            if !fits {
                return Err(ArrowError::CastError(format!(
                    "RunEndEncoded run end {len} overflows {}",
                    r.data_type()
                ))
                .into());
            }
            validate_new_null_array(v.data_type(), 1)
        }
        DataType::Union(fields, mode) => {
            if fields.is_empty() || (*mode == UnionMode::Dense && i32::try_from(len).is_err()) {
                return Err(ArrowError::CastError(format!(
                    "Cannot construct null array of length {len} for {data_type}"
                ))
                .into());
            }
            for (idx, (_, f)) in fields.iter().enumerate() {
                if idx == 0 || *mode == UnionMode::Sparse {
                    validate_new_null_array(f.data_type(), len)?;
                }
            }
            Ok(())
        }
        DataType::Struct(fields) => fields
            .iter()
            .try_for_each(|f| validate_new_null_array(f.data_type(), len)),
        DataType::FixedSizeList(f, list_len) => {
            let child_len = usize::try_from(*list_len)
                .ok()
                .and_then(|n| n.checked_mul(len))
                .ok_or_else(|| {
                    ArrowError::CastError(format!(
                        "FixedSizeList({list_len}) null array length {len} overflows"
                    ))
                })?;
            validate_new_null_array(f.data_type(), child_len)
        }
        DataType::FixedSizeBinary(w) if *w < 0 => Err(ArrowError::CastError(format!(
            "Cannot construct null array for {data_type}"
        ))
        .into()),
        DataType::Dictionary(k, _) if k.primitive_width().is_none() => {
            Err(ArrowError::CastError(format!("Unsupported Dictionary key type: {k}")).into())
        }
        _ => Ok(()),
    }
}

/// Fallible wrapper around `arrow::array::new_null_array` that checks run-end capacity and
/// container invariants before delegating, returning an `ArrowError::CastError` instead of
/// panicking.
pub fn try_new_null_array(data_type: &DataType, len: usize) -> Result<ArrayRef> {
    if len == 0 {
        return Ok(new_empty_array(data_type));
    }
    validate_new_null_array(data_type, len)?;
    Ok(new_null_array(data_type, len))
}

/// Peels outer `Dictionary` and `RunEndEncoded` wrappers from a `ScalarValue`.
pub fn unpack_encoded_scalar(scalar: ScalarValue) -> ScalarValue {
    match scalar {
        ScalarValue::Dictionary(_, inner) | ScalarValue::RunEndEncoded(_, _, inner) => {
            unpack_encoded_scalar(*inner)
        }
        other => other,
    }
}

/// Borrows the leaf `ScalarValue` beneath any outer `Dictionary` or `RunEndEncoded` wrappers.
pub fn unpack_encoded_scalar_ref(mut scalar: &ScalarValue) -> &ScalarValue {
    loop {
        match scalar {
            ScalarValue::Dictionary(_, inner) | ScalarValue::RunEndEncoded(_, _, inner) => {
                scalar = inner.as_ref();
            }
            other => return other,
        }
    }
}

/// Unpacks outer `Dictionary` and `RunEndEncoded` layers on `array` to its underlying leaf
/// `ArrayRef`, handling nested `Dictionary`/`RunEndEncoded` combinations and `Union` leaves.
///
/// Inner encodings are unpacked on the compact dictionary values / active run slice before
/// expanding outer indices so narrow `Int16` run-end indices never overflow `arrow_select::take`
/// when the outer logical length exceeds `i16::MAX`.
pub fn unpack_encoded_array(array: &ArrayRef) -> Result<ArrayRef> {
    let leaf = unwrap_dictionary_and_ree(array.data_type());
    if leaf == array.data_type() {
        return Ok(Arc::clone(array));
    }
    if array.is_empty() {
        return Ok(new_empty_array(leaf));
    }
    match array.data_type() {
        DataType::Dictionary(_, _) => downcast_dictionary_array! {
            array => {
                let values = unpack_encoded_array(array.values())?;
                let take_src =
                    make_take_safe(&values, array.keys().null_count() > 0, array.len())?;
                Ok(take(take_src.as_ref(), array.keys(), None)?)
            }
            other => Err(DataFusionError::Plan(format!(
                "Unsupported Dictionary key type: {other}"
            ))),
        },
        DataType::RunEndEncoded(src_re, _) => dispatch_run_end!(src_re.data_type(), |K| {
            let run_array = array
                .as_any()
                .downcast_ref::<RunArray<K>>()
                .ok_or_else(|| {
                    DataFusionError::Internal("Failed to downcast RunArray".to_string())
                })?;
            let active_values = run_array.values_slice();
            let values = unpack_encoded_array(&active_values)?;
            let take_src = make_take_safe(&values, false, run_array.len())?;
            let (_, indices) = scan_run_array_runs(run_array, None, true)?;
            let idx_array = Int32Array::from(indices.unwrap_or_default());
            Ok(take(take_src.as_ref(), &idx_array, None)?)
        }),
        _ => Ok(Arc::clone(array)),
    }
}

/// Unpacks outer `Dictionary` and `RunEndEncoded` layers on a [`ColumnarValue`].
pub fn unpack_encoded_columnar(arg: ColumnarValue) -> Result<ColumnarValue> {
    match arg {
        ColumnarValue::Scalar(s) => Ok(ColumnarValue::Scalar(unpack_encoded_scalar(s))),
        ColumnarValue::Array(a) => Ok(ColumnarValue::Array(unpack_encoded_array(&a)?)),
    }
}

/// Unpacks outer `Dictionary` and `RunEndEncoded` wrappers before materializing a [`ColumnarValue`]
/// to an `ArrayRef` of `num_rows` (preventing narrow `Int16` run-end overflow when `num_rows > i16::MAX`).
pub fn unpack_columnar_to_array(col: &ColumnarValue, num_rows: usize) -> Result<ArrayRef> {
    match col {
        ColumnarValue::Scalar(s) => unpack_encoded_scalar_ref(s).to_array_of_size(num_rows),
        ColumnarValue::Array(arr) => unpack_encoded_array(arr),
    }
}

fn invoke_lifted_array_masked<F>(
    array: &ArrayRef,
    active_mask: Option<&NullBuffer>,
    f: &mut F,
) -> Result<ArrayRef>
where
    F: FnMut(&ArrayRef) -> Result<ArrayRef>,
{
    match array.data_type() {
        DataType::Dictionary(_, _) => downcast_dictionary_array! {
            array => {
                if array.is_empty() {
                    let empty_values = new_empty_array(array.values().data_type());
                    return invoke_lifted_array_masked(&empty_values, None, f);
                }
                let has_null_keys = array.keys().null_count() > 0;
                if array.values().len() < array.len() {
                    let dict_mask = active_dictionary_mask(array, active_mask);
                    let mapped_values =
                        invoke_lifted_array_masked(array.values(), dict_mask.as_ref(), f)?;
                    let take_src = make_take_safe(&mapped_values, has_null_keys, array.len())?;
                    Ok(take(take_src.as_ref(), array.keys(), None)?)
                } else {
                    let take_src = make_take_safe(array.values(), has_null_keys, array.len())?;
                    let unpacked = take(take_src.as_ref(), array.keys(), None)?;
                    invoke_lifted_array_masked(&unpacked, active_mask, f)
                }
            }
            other => Err(DataFusionError::Plan(format!(
                "Unsupported Dictionary key type: {other}"
            ))),
        },
        DataType::RunEndEncoded(src_re, _) => dispatch_run_end!(src_re.data_type(), |K| {
            let run_array = array
                .as_any()
                .downcast_ref::<RunArray<K>>()
                .ok_or_else(|| {
                    DataFusionError::Internal("Failed to downcast RunArray".to_string())
                })?;
            if run_array.is_empty() {
                let empty_values = new_empty_array(run_array.values().data_type());
                return invoke_lifted_array_masked(&empty_values, None, f);
            }
            let active_values = run_array.values_slice();
            let (active_runs, expand_indices) = scan_run_array_runs(run_array, active_mask, true)?;
            let mapped_values =
                invoke_lifted_array_masked(&active_values, active_runs.as_ref(), f)?;
            let take_src = make_take_safe(&mapped_values, false, run_array.len())?;
            let idx_array = Int32Array::from(expand_indices.unwrap_or_default());
            Ok(take(take_src.as_ref(), &idx_array, None)?)
        }),
        _ => {
            if let Some(mask) = active_mask.filter(|m| m.null_count() > 0) {
                let masked = mask_inactive_slots(array, mask)?;
                f(&masked)
            } else {
                f(array)
            }
        }
    }
}

/// Evaluates unary array kernel `f` over an `ArrayRef` that may be wrapped in one or more layers
/// of `Dictionary` or `RunEndEncoded` encoding:
/// - Evaluates `f` in $O(|\text{dict}|)$ on active dictionary entries when `values.len() < len()`
///   (zero-copy masking unreferenced dictionary slots as `NULL` before invoking `f`).
/// - Evaluates `f` in $O(|\text{runs}|)$ on sliced `RunArray` physical runs before expanding.
pub fn invoke_lifted_array<F>(array: &ArrayRef, mut f: F) -> Result<ArrayRef>
where
    F: FnMut(&ArrayRef) -> Result<ArrayRef>,
{
    invoke_lifted_array_masked(array, None, &mut f)
}

/// Evaluates unary array kernel `f` over a [`ColumnarValue`] (`Scalar` in $O(1)$, `Dictionary` in
/// $O(|\text{dict}|)$, `RunEndEncoded` in $O(|\text{runs}|)$).
pub fn invoke_lifted_columnar<F>(
    col: &ColumnarValue,
    number_rows: usize,
    mut f: F,
) -> Result<ColumnarValue>
where
    F: FnMut(&ArrayRef) -> Result<ArrayRef>,
{
    match col {
        ColumnarValue::Scalar(scalar) => {
            let unpacked = unpack_encoded_scalar_ref(scalar);
            if number_rows == 0 {
                let empty = unpacked.to_array_of_size(0)?;
                return Ok(ColumnarValue::Array(f(&empty)?));
            }
            let single = unpacked.to_array_of_size(1)?;
            let out = f(&single)?;
            if out.is_empty() {
                return Err(DataFusionError::Internal(
                    "Lifted scalar kernel returned an empty array for 1-row scalar input"
                        .to_string(),
                ));
            }
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                out.as_ref(),
                0,
            )?))
        }
        ColumnarValue::Array(array) => Ok(ColumnarValue::Array(invoke_lifted_array_masked(
            array, None, &mut f,
        )?)),
    }
}
