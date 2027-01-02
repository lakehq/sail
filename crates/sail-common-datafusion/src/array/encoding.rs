// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BooleanBufferBuilder, DictionaryArray, FixedSizeListArray,
    Int32Array, PrimitiveArray, RunArray, StructArray, UnionArray, downcast_dictionary_array,
    make_array, new_empty_array,
};
use datafusion::arrow::buffer::{NullBuffer, ScalarBuffer};
use datafusion::arrow::compute::{CastOptions, cast_with_options, take};
use datafusion::arrow::datatypes::{
    ArrowDictionaryKeyType, ArrowNativeType, ArrowPrimitiveType, DataType, Field, RunEndIndexType,
};
use datafusion::arrow::error::ArrowError;
use datafusion_common::{DataFusionError, Result, ScalarValue};
use datafusion_expr::ColumnarValue;

use crate::array::container_walk::mask_inactive_slots;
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

pub(crate) fn unpack_run_array_typed<K: RunEndIndexType>(array: &ArrayRef) -> Result<ArrayRef>
where
    K::Native: Into<i64>,
{
    let run_array = array
        .as_any()
        .downcast_ref::<RunArray<K>>()
        .ok_or_else(|| DataFusionError::Internal("Failed to downcast RunArray".to_string()))?;
    let active_values = run_array.values_slice();
    if run_array.is_empty() {
        return Ok(new_empty_array(active_values.data_type()));
    }
    let (_, indices) = scan_run_array_runs(run_array, None, true)?;
    let idx_array = Int32Array::from(indices.unwrap_or_default());
    Ok(take(active_values.as_ref(), &idx_array, None)?)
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

pub(crate) fn make_take_null_safe(array: &ArrayRef) -> Result<ArrayRef> {
    if can_take_null_indices(array.data_type()) {
        return Ok(Arc::clone(array));
    }
    match array.data_type() {
        DataType::RunEndEncoded(src_re, _) => {
            let unpacked = dispatch_run_end!(src_re.data_type(), |K| {
                unpack_run_array_typed::<K>(array)
            })?;
            make_take_null_safe(&unpacked)
        }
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
                let safe_c = make_take_null_safe(c)?;
                let nf = if safe_c.data_type() == f.data_type() {
                    Arc::clone(f)
                } else {
                    Arc::new(
                        f.as_ref()
                            .clone()
                            .with_data_type(safe_c.data_type().clone()),
                    )
                };
                new_fields.push(nf);
                new_cols.push(safe_c);
            }
            Ok(Arc::new(StructArray::try_new_with_length(
                new_fields.into(),
                new_cols,
                s.nulls().cloned(),
                s.len(),
            )?))
        }
        DataType::FixedSizeList(field, len) if *len > 0 => {
            let fsl = array
                .as_any()
                .downcast_ref::<FixedSizeListArray>()
                .ok_or_else(|| {
                    DataFusionError::Internal("Failed to downcast FixedSizeListArray".to_string())
                })?;
            let safe_vals = make_take_null_safe(fsl.values())?;
            let nf = if safe_vals.data_type() == field.data_type() {
                Arc::clone(field)
            } else {
                Arc::new(
                    field
                        .as_ref()
                        .clone()
                        .with_data_type(safe_vals.data_type().clone()),
                )
            };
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
            let mut widened = false;
            let mut new_fields = Vec::with_capacity(fields.len());
            let mut new_children = Vec::with_capacity(fields.len());
            for (type_id, f) in fields.iter() {
                let child = u.child(type_id);
                if !widened {
                    widened = true;
                    let safe_child = make_take_null_safe(child)?;
                    let nf = Arc::new(
                        f.as_ref()
                            .clone()
                            .with_data_type(safe_child.data_type().clone())
                            .with_nullable(true),
                    );
                    new_fields.push((type_id, nf));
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
                let take_src = if array.keys().null_count() > 0
                    && !can_take_null_indices(values.data_type())
                {
                    make_take_null_safe(&values)?
                } else {
                    values
                };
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
            let (_, indices) = scan_run_array_runs(run_array, None, true)?;
            let idx_array = Int32Array::from(indices.unwrap_or_default());
            Ok(take(values.as_ref(), &idx_array, None)?)
        }),
        _ => Ok(Arc::clone(array)),
    }
}

fn has_outer_run_end_encoding(mut data_type: &DataType) -> bool {
    loop {
        match data_type {
            DataType::RunEndEncoded(_, _) => return true,
            DataType::Dictionary(_, values) => data_type = values.as_ref(),
            _ => return false,
        }
    }
}

fn prepare_union_take_source(array: ArrayRef, has_null_indices: bool) -> Result<ArrayRef> {
    let unpacked = if has_outer_run_end_encoding(array.data_type()) {
        unpack_encoded_array(&array)?
    } else {
        array
    };
    if has_null_indices && !can_take_null_indices(unpacked.data_type()) {
        make_take_null_safe(&unpacked)
    } else {
        Ok(unpacked)
    }
}

/// Extracts the single variant selected by Arrow's `union_extract_by_type` for `target_type`
/// from a `Union` (or `Dictionary`/`RunEndEncoded`-wrapped `Union`), recursing through nested
/// `Union` variants while preserving outer `Dictionary` null keys and `RunEndEncoded` runs.
pub fn extract_union_cast_array(array: &ArrayRef, target_type: &DataType) -> Result<ArrayRef> {
    match array.data_type() {
        DataType::Union(fields, _) => {
            let union_array = array.as_any().downcast_ref::<UnionArray>().ok_or_else(|| {
                DataFusionError::Internal(format!("Expected UnionArray, got {}", array.data_type()))
            })?;
            let (type_id, selected_field) =
                crate::data_type::resolve_union_cast_variant(fields, target_type).ok_or_else(
                    || {
                        DataFusionError::Execution(format!(
                            "Cannot cast Union {} to {target_type}",
                            array.data_type()
                        ))
                    },
                )?;
            let selected_child = union_array.child(type_id);
            let extracted_child = extract_union_cast_array(selected_child, target_type)?;
            let prepared_child = prepare_union_take_source(extracted_child, fields.len() > 1)?;
            if Arc::ptr_eq(&prepared_child, selected_child) {
                Ok(arrow_select::union_extract::union_extract_by_id(
                    union_array,
                    type_id,
                )?)
            } else {
                let mut new_fields = Vec::with_capacity(fields.len());
                let mut new_children = Vec::with_capacity(fields.len());
                for (id, f) in fields.iter() {
                    if id == type_id {
                        let nf = Arc::new(
                            selected_field
                                .as_ref()
                                .clone()
                                .with_data_type(prepared_child.data_type().clone())
                                .with_nullable(true),
                        );
                        new_fields.push((id, nf));
                        new_children.push(Arc::clone(&prepared_child));
                    } else {
                        new_fields.push((id, Arc::clone(f)));
                        new_children.push(Arc::clone(union_array.child(id)));
                    }
                }
                let safe_union = UnionArray::try_new(
                    new_fields.into_iter().collect(),
                    union_array.type_ids().clone(),
                    union_array.offsets().cloned(),
                    new_children,
                )?;
                Ok(arrow_select::union_extract::union_extract_by_id(
                    &safe_union,
                    type_id,
                )?)
            }
        }
        DataType::RunEndEncoded(src_re, values)
            if matches!(
                unwrap_dictionary_and_ree(values.data_type()),
                DataType::Union(_, _)
            ) =>
        {
            dispatch_run_end!(src_re.data_type(), |K| {
                let run_array = array
                    .as_any()
                    .downcast_ref::<RunArray<K>>()
                    .ok_or_else(|| {
                        DataFusionError::Internal("Failed to downcast RunArray".to_string())
                    })?;
                let active_values = run_array.values_slice();
                if run_array.is_empty() {
                    let empty = new_empty_array(active_values.data_type());
                    let extracted = extract_union_cast_array(&empty, target_type)?;
                    return prepare_union_take_source(extracted, false);
                }
                let extracted_values = extract_union_cast_array(&active_values, target_type)?;
                let take_src = prepare_union_take_source(extracted_values, false)?;
                let (_, indices) = scan_run_array_runs(run_array, None, true)?;
                let idx_array = Int32Array::from(indices.unwrap_or_default());
                Ok(take(take_src.as_ref(), &idx_array, None)?)
            })
        }
        DataType::Dictionary(_, values)
            if matches!(
                unwrap_dictionary_and_ree(values.as_ref()),
                DataType::Union(_, _)
            ) =>
        {
            downcast_dictionary_array! {
                array => {
                    let extracted_values = extract_union_cast_array(array.values(), target_type)?;
                    let take_src = prepare_union_take_source(
                        extracted_values,
                        array.keys().null_count() > 0,
                    )?;
                    Ok(take(take_src.as_ref(), array.keys(), None)?)
                }
                other => Err(DataFusionError::Plan(format!(
                    "Unsupported Dictionary key type: {other}"
                ))),
            }
        }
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
                    let take_src =
                        if has_null_keys && !can_take_null_indices(mapped_values.data_type()) {
                            make_take_null_safe(&mapped_values)?
                        } else {
                            mapped_values
                        };
                    Ok(take(take_src.as_ref(), array.keys(), None)?)
                } else {
                    let take_src = if has_null_keys
                        && !can_take_null_indices(array.values().data_type())
                    {
                        make_take_null_safe(array.values())?
                    } else {
                        Arc::clone(array.values())
                    };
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
            let idx_array = Int32Array::from(expand_indices.unwrap_or_default());
            Ok(take(mapped_values.as_ref(), &idx_array, None)?)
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
