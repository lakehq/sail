// SPDX-License-Identifier: Apache-2.0

use std::borrow::Cow;
use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BooleanBufferBuilder, FixedSizeListArray, GenericListArray,
    GenericListViewArray, Int32Array, MapArray, NullBufferBuilder, OffsetSizeTrait, PrimitiveArray,
    RunArray, StructArray, UnionArray, downcast_dictionary_array, make_array, new_empty_array,
    new_null_array,
};
use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
use datafusion::arrow::compute::{CastOptions, cast_with_options, concat, take};
use datafusion::arrow::datatypes::{
    ArrowTimestampType, DataType, Date32Type, Date64Type, Field, FieldRef, Fields, Int64Type,
    RunEndIndexType, TimeUnit, TimestampMicrosecondType, TimestampMillisecondType,
    TimestampNanosecondType, TimestampSecondType, UnionFields, UnionMode,
};
use datafusion::arrow::error::ArrowError;
use datafusion_common::{DataFusionError, Result};
use sail_common::datetime::calendar::{MILLIS_PER_DAY, unit_rank, unit_scale_factor};

use crate::array::encoding::{
    active_dictionary_mask, build_identity_dictionary_typed, build_run_array_for_end_type,
    dispatch_dict_key, dispatch_run_end, make_take_null_safe, rebuild_dictionary_keys,
    scan_run_array_runs,
};
use crate::array::relabel::relabel_array;
use crate::data_type::can_take_null_indices;

pub(crate) fn restore_nulls_after_mask(
    orig_nulls: Option<&NullBuffer>,
    out_nulls: Option<&NullBuffer>,
    active: &NullBuffer,
    len: usize,
) -> Option<NullBuffer> {
    let out_nulls = out_nulls?;
    if orig_nulls.is_none() && active.contains(out_nulls) {
        return None;
    }
    let expected = NullBuffer::union(Some(active), orig_nulls).map_or(0, |u| u.null_count());
    if out_nulls.null_count() == expected {
        return orig_nulls.cloned();
    }
    let mut builder = NullBufferBuilder::new(len);
    for i in 0..len {
        if active.is_valid(i) {
            builder.append(out_nulls.is_valid(i));
        } else {
            builder.append(orig_nulls.is_none_or(|n| n.is_valid(i)));
        }
    }
    builder.finish()
}

/// Masks inactive slots (where `active.is_null(i)`) as NULL on `array` via zero-copy `ArrayData`
/// null-buffer union, covering 100% of flat Arrow types and nullable containers.
pub fn mask_inactive_slots(array: &ArrayRef, active: &NullBuffer) -> Result<ArrayRef> {
    if active.null_count() == 0 || array.is_empty() {
        return Ok(Arc::clone(array));
    }
    if active.len() != array.len() {
        return Err(DataFusionError::Internal(format!(
            "Active mask length {} != array length {}",
            active.len(),
            array.len()
        )));
    }
    if matches!(
        array.data_type(),
        DataType::Null | DataType::Union(_, _) | DataType::RunEndEncoded(_, _)
    ) {
        return Ok(Arc::clone(array));
    }
    let combined = NullBuffer::union(Some(active), array.nulls());
    Ok(make_array(
        array.to_data().into_builder().nulls(combined).build()?,
    ))
}

/// Restores `source`'s original nullness on slots marked inactive in `active` after running a
/// leaf transform over [`mask_inactive_slots`].
pub fn restore_inactive_nulls_after_mask(
    source: &ArrayRef,
    output: ArrayRef,
    active: &NullBuffer,
) -> Result<ArrayRef> {
    if output.null_count() == 0
        || output.len() != source.len()
        || output.len() != active.len()
        || !output.to_data().child_data().is_empty()
        || matches!(output.data_type(), DataType::Null)
    {
        return Ok(output);
    }
    let restored = restore_nulls_after_mask(source.nulls(), output.nulls(), active, output.len());
    Ok(make_array(
        output.to_data().into_builder().nulls(restored).build()?,
    ))
}

fn strip_inactive_only_nulls_for_non_nullable_leaf(
    output: ArrayRef,
    active: &NullBuffer,
) -> Result<ArrayRef> {
    if output.null_count() == 0
        || output.len() != active.len()
        || !output.to_data().child_data().is_empty()
        || matches!(output.data_type(), DataType::Null)
    {
        return Ok(output);
    }
    if output.nulls().is_some_and(|n| active.contains(n)) {
        return Ok(make_array(
            output.to_data().into_builder().nulls(None).build()?,
        ));
    }
    Ok(output)
}

#[inline]
pub fn visible_offset_slice<O: OffsetSizeTrait>(
    offsets: &OffsetBuffer<O>,
    child: &ArrayRef,
) -> (OffsetBuffer<O>, ArrayRef) {
    let first = offsets.first();
    let first_usize = first.as_usize();
    let last_usize = offsets.last().as_usize();
    if first_usize == 0 && last_usize == child.len() {
        (offsets.clone(), Arc::clone(child))
    } else {
        (
            offsets.clone().subtract(first),
            child.slice(first_usize, last_usize.saturating_sub(first_usize)),
        )
    }
}

fn try_offsets_from_lengths<O: OffsetSizeTrait>(lengths: &[usize]) -> Result<OffsetBuffer<O>> {
    OffsetBuffer::<O>::try_from_lengths(lengths.iter().copied()).map_err(|e| {
        DataFusionError::ArrowError(
            Box::new(ArrowError::ArithmeticOverflow(e.to_string())),
            None,
        )
    })
}

/// Slices a list/map child array to its visible offset range and, when `needs_null_cleanup` is
/// set and any NULL parent row owns a non-empty child span, compacts active slices via `concat`.
pub fn prepare_list_values_and_offsets<O: OffsetSizeTrait>(
    offsets: &OffsetBuffer<O>,
    values: &ArrayRef,
    effective_nulls: Option<&NullBuffer>,
    needs_null_cleanup: bool,
) -> Result<(ArrayRef, OffsetBuffer<O>)> {
    let len = offsets.len().saturating_sub(1);
    if len == 0 {
        return Ok((
            new_empty_array(values.data_type()),
            OffsetBuffer::new_empty(),
        ));
    }
    let (rebased_offsets, visible_values) = visible_offset_slice(offsets, values);
    let has_non_empty_null_slice = needs_null_cleanup
        && effective_nulls.is_some_and(|n| n.null_count() > 0)
        && (0..len).any(|i| {
            effective_nulls.is_some_and(|n| n.is_null(i))
                && rebased_offsets
                    .get(i)
                    .zip(rebased_offsets.get(i + 1))
                    .is_some_and(|(&s, &e)| s < e)
        });
    if !has_non_empty_null_slice {
        return Ok((visible_values, rebased_offsets));
    }
    let mut lengths = Vec::with_capacity(len);
    let mut slice_ranges: Vec<(usize, usize)> = Vec::new();
    for i in 0..len {
        if effective_nulls.is_some_and(|n| n.is_null(i)) {
            lengths.push(0);
        } else {
            let s = rebased_offsets.get(i).map_or(0, |o| o.as_usize());
            let e = rebased_offsets.get(i + 1).map_or(s, |o| o.as_usize());
            let span = e.saturating_sub(s);
            lengths.push(span);
            if span > 0 {
                if let Some(last) = slice_ranges.last_mut()
                    && last.1 == s
                {
                    last.1 = e;
                } else {
                    slice_ranges.push((s, e));
                }
            }
        }
    }
    let new_offsets = try_offsets_from_lengths::<O>(&lengths)?;
    let compacted = if slice_ranges.is_empty() {
        new_empty_array(visible_values.data_type())
    } else {
        let owned: Vec<ArrayRef> = slice_ranges
            .into_iter()
            .map(|(s, e)| visible_values.slice(s, e.saturating_sub(s)))
            .collect();
        let refs: Vec<&dyn Array> = owned.iter().map(AsRef::as_ref).collect();
        concat(&refs)?
    };
    Ok((compacted, new_offsets))
}

#[inline]
const fn time_unit_downscale_divisor(from: TimeUnit, to: TimeUnit) -> Option<i64> {
    if unit_rank(from) > unit_rank(to) {
        Some(unit_scale_factor(from, to))
    } else {
        None
    }
}

fn downscale_ts<S: ArrowTimestampType, T: ArrowTimestampType>(
    src: &ArrayRef,
    divisor: i64,
    tz: Option<Arc<str>>,
) -> Result<ArrayRef> {
    let prim = src.as_primitive_opt::<S>().ok_or_else(|| {
        DataFusionError::Internal(format!(
            "Failed to downcast {} for Euclidean downscale",
            src.data_type()
        ))
    })?;
    Ok(Arc::new(
        prim.unary::<_, T>(|v| v.div_euclid(divisor))
            .with_timezone_opt(tz),
    ))
}

/// Euclidean floor downscaling strictly for epoch instants (`Timestamp` precision reduction within
/// the same `Some`/`None` timezone family, and `Date64 -> Date32`).
fn downscale_temporal_euclid(
    src: &ArrayRef,
    target_type: &DataType,
    safe: bool,
) -> Result<Option<ArrayRef>> {
    macro_rules! ts_pairs {
        ($u1:expr, $u2:expr, $d:expr, $tz:expr, $(($fu:pat, $tu:pat => $ft:ty, $tt:ty)),+ $(,)?) => {
            match ($u1, $u2) {
                $(($fu, $tu) => downscale_ts::<$ft, $tt>(src, $d, $tz)?,)+
                _ => return Ok(None),
            }
        };
    }
    match (src.data_type(), target_type) {
        (DataType::Timestamp(u1, tz1), DataType::Timestamp(u2, tz2))
            if tz1.is_some() == tz2.is_some() =>
        {
            let Some(d) = time_unit_downscale_divisor(*u1, *u2) else {
                return Ok(None);
            };
            let out = ts_pairs!(
                u1, u2, d, tz2.clone(),
                (TimeUnit::Nanosecond, TimeUnit::Microsecond => TimestampNanosecondType, TimestampMicrosecondType),
                (TimeUnit::Nanosecond, TimeUnit::Millisecond => TimestampNanosecondType, TimestampMillisecondType),
                (TimeUnit::Nanosecond, TimeUnit::Second => TimestampNanosecondType, TimestampSecondType),
                (TimeUnit::Microsecond, TimeUnit::Millisecond => TimestampMicrosecondType, TimestampMillisecondType),
                (TimeUnit::Microsecond, TimeUnit::Second => TimestampMicrosecondType, TimestampSecondType),
                (TimeUnit::Millisecond, TimeUnit::Second => TimestampMillisecondType, TimestampSecondType),
            );
            Ok(Some(out))
        }
        (DataType::Date64, DataType::Date32) => {
            let prim = src.as_primitive_opt::<Date64Type>().ok_or_else(|| {
                DataFusionError::Internal("Failed to downcast Date64Array".to_string())
            })?;
            let out: PrimitiveArray<Date32Type> = if safe {
                prim.unary_opt(|ms| i32::try_from(ms.div_euclid(MILLIS_PER_DAY)).ok())
            } else {
                prim.try_unary(|ms| {
                    i32::try_from(ms.div_euclid(MILLIS_PER_DAY)).map_err(|_| {
                        ArrowError::ArithmeticOverflow(format!(
                            "[DATETIME_OVERFLOW] Date64 value {ms} overflows Date32"
                        ))
                    })
                })?
            };
            Ok(Some(Arc::new(out)))
        }
        _ => Ok(None),
    }
}

fn cast_leaf_with_options_euclid(
    src: &ArrayRef,
    target_type: &DataType,
    cast_options: &CastOptions<'_>,
) -> Result<ArrayRef> {
    if src.data_type() == target_type {
        return Ok(Arc::clone(src));
    }
    if let Some(downscaled) = downscale_temporal_euclid(src, target_type, cast_options.safe)? {
        return Ok(downscaled);
    }
    Ok(cast_with_options(src, target_type, cast_options)?)
}

/// Casts `src` to `target_type` using `cast_options`, substituting Euclidean floor division for
/// `Timestamp` downscaling and `Date64 -> Date32`, and handling Arrow 60.2 `Dictionary` and
/// `RunEndEncoded` boundary casts without panics.
pub fn cast_with_options_euclid(
    src: &ArrayRef,
    target_type: &DataType,
    cast_options: &CastOptions,
) -> Result<ArrayRef> {
    if src.data_type() == target_type {
        return Ok(Arc::clone(src));
    }
    if matches!(
        src.data_type(),
        DataType::Dictionary(_, _) | DataType::RunEndEncoded(_, _)
    ) || matches!(
        target_type,
        DataType::Dictionary(_, _) | DataType::RunEndEncoded(_, _)
    ) {
        let src_field = Field::new("item", src.data_type().clone(), true);
        let dst_field = Field::new("item", target_type.clone(), true);
        return walk_arrow_array(
            src,
            &src_field,
            &dst_field,
            None,
            WalkConfig {
                cast_options,
                mask_inactive: false,
                struct_matching: StructMatchMode::Positional,
            },
            &mut |_, _, _, _| Ok(None),
        );
    }
    cast_leaf_with_options_euclid(src, target_type, cast_options)
}

/// Casts `Timestamp(u1, tz1) -> Timestamp(u2, tz2)` preserving raw epoch ticks across timezone
/// families (relaxed-timezone / Parquet storage cast) with Euclidean floor downscaling.
pub fn cast_timestamp_relaxed_tz_euclid(
    src: &ArrayRef,
    target_type: &DataType,
    cast_options: &CastOptions,
) -> Result<ArrayRef> {
    let (DataType::Timestamp(u1, _), DataType::Timestamp(u2, _)) = (src.data_type(), target_type)
    else {
        return cast_with_options_euclid(src, target_type, cast_options);
    };
    if u1 == u2 {
        return relabel_array(src, target_type);
    }
    let stripped = relabel_array(src, &DataType::Timestamp(*u1, None))?;
    let scaled =
        cast_with_options_euclid(&stripped, &DataType::Timestamp(*u2, None), cast_options)?;
    relabel_array(&scaled, target_type)
}

#[inline]
fn field_or_fallback<'a>(
    field: Option<&'a Field>,
    name: &str,
    dt: &DataType,
    nullable: bool,
) -> Cow<'a, Field> {
    match field {
        Some(f) => Cow::Borrowed(f),
        None => Cow::Owned(Field::new(name, dt.clone(), nullable)),
    }
}

fn source_list_elem(source_field: &Field) -> Option<&Field> {
    match source_field.data_type() {
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::FixedSizeList(f, _)
        | DataType::ListView(f)
        | DataType::LargeListView(f) => Some(f.as_ref()),
        _ => None,
    }
}

fn merge_outer_field_metadata(outer: &Field, inner: &Field) -> Option<Field> {
    if outer.metadata().is_empty() {
        return None;
    }
    let mut meta = inner.metadata().clone();
    meta.extend(outer.metadata().iter().map(|(k, v)| (k.clone(), v.clone())));
    Some(inner.clone().with_metadata(meta))
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum StructMatchMode {
    Positional,
    ByNameCaseInsensitive,
}

#[derive(Clone, Copy)]
pub(crate) struct WalkConfig<'a> {
    pub(crate) cast_options: &'a CastOptions<'a>,
    pub(crate) mask_inactive: bool,
    pub(crate) struct_matching: StructMatchMode,
}

/// Unified recursive Arrow container & encoding walker across all 10 Arrow container/encoding
/// types (`Struct`, `List`, `LargeList`, `FixedSizeList`, `ListView`, `LargeListView`, `Map`,
/// `Union`, `Dictionary`, `RunEndEncoded`).
pub fn transform_arrow_array_with_fields<F>(
    array: &ArrayRef,
    source_field: &Field,
    target_field: &Field,
    active_mask: Option<&NullBuffer>,
    cast_options: &CastOptions<'_>,
    mask_inactive: bool,
    leaf_fn: &mut F,
) -> Result<ArrayRef>
where
    F: FnMut(&ArrayRef, &Field, &Field, Option<&NullBuffer>) -> Result<Option<ArrayRef>>,
{
    walk_arrow_array(
        array,
        source_field,
        target_field,
        active_mask,
        WalkConfig {
            cast_options,
            mask_inactive,
            struct_matching: StructMatchMode::Positional,
        },
        leaf_fn,
    )
}

pub(crate) fn walk_arrow_array<F>(
    array: &ArrayRef,
    source_field: &Field,
    target_field: &Field,
    active_mask: Option<&NullBuffer>,
    cfg: WalkConfig<'_>,
    leaf_fn: &mut F,
) -> Result<ArrayRef>
where
    F: FnMut(&ArrayRef, &Field, &Field, Option<&NullBuffer>) -> Result<Option<ArrayRef>>,
{
    if let Some(mapped) = leaf_fn(array, source_field, target_field, active_mask)? {
        if cfg.mask_inactive
            && !target_field.is_nullable()
            && let Some(active) = active_mask.filter(|n| n.null_count() > 0)
        {
            return strip_inactive_only_nulls_for_non_nullable_leaf(mapped, active);
        }
        return Ok(mapped);
    }

    match (array.data_type(), target_field.data_type()) {
        (DataType::Struct(_), DataType::Struct(target_fields)) => walk_struct_array(
            array,
            source_field,
            target_fields,
            active_mask,
            cfg,
            leaf_fn,
        ),
        (DataType::List(_), DataType::List(tf)) => walk_generic_list::<i32, _>(
            array,
            source_list_elem(source_field),
            tf,
            active_mask,
            cfg,
            leaf_fn,
        ),
        (DataType::LargeList(_), DataType::LargeList(tf)) => walk_generic_list::<i64, _>(
            array,
            source_list_elem(source_field),
            tf,
            active_mask,
            cfg,
            leaf_fn,
        ),
        (DataType::ListView(_), DataType::List(tf)) => walk_list_view_to_list::<i32, _>(
            array,
            source_list_elem(source_field),
            tf,
            active_mask,
            cfg,
            leaf_fn,
        ),
        (DataType::LargeListView(_), DataType::LargeList(tf)) => walk_list_view_to_list::<i64, _>(
            array,
            source_list_elem(source_field),
            tf,
            active_mask,
            cfg,
            leaf_fn,
        ),
        (DataType::ListView(_), DataType::ListView(tf)) => walk_generic_list_view::<i32, _>(
            array,
            source_list_elem(source_field),
            tf,
            active_mask,
            cfg,
            leaf_fn,
        ),
        (DataType::LargeListView(_), DataType::LargeListView(tf)) => {
            walk_generic_list_view::<i64, _>(
                array,
                source_list_elem(source_field),
                tf,
                active_mask,
                cfg,
                leaf_fn,
            )
        }
        (DataType::FixedSizeList(_, src_sz), DataType::FixedSizeList(tf, dst_sz))
            if src_sz == dst_sz =>
        {
            let fsl = array
                .as_any()
                .downcast_ref::<FixedSizeListArray>()
                .ok_or_else(|| {
                    DataFusionError::Internal("Failed to downcast FixedSizeListArray".to_string())
                })?;
            if *dst_sz == 0 {
                return Ok(Arc::new(FixedSizeListArray::try_new_with_length(
                    Arc::clone(tf),
                    0,
                    new_empty_array(tf.data_type()),
                    fsl.nulls().cloned(),
                    fsl.len(),
                )?));
            }
            let elem_len = usize::try_from(*dst_sz).map_err(|_| {
                DataFusionError::Internal(format!("Negative FixedSizeList length: {dst_sz}"))
            })?;
            let eff = NullBuffer::union(active_mask, fsl.nulls());
            let expanded = eff
                .as_ref()
                .filter(|n| cfg.mask_inactive && n.null_count() > 0)
                .map(|n| n.expand(elem_len));
            let src_elem = field_or_fallback(
                source_list_elem(source_field),
                "item",
                fsl.values().data_type(),
                true,
            );
            let values =
                walk_arrow_array(fsl.values(), &src_elem, tf, expanded.as_ref(), cfg, leaf_fn)?;
            Ok(Arc::new(FixedSizeListArray::try_new_with_length(
                Arc::clone(tf),
                *dst_sz,
                values,
                fsl.nulls().cloned(),
                fsl.len(),
            )?))
        }
        (DataType::Map(_, _), DataType::Map(target_entries, sorted)) => {
            let source_entries = match source_field.data_type() {
                DataType::Map(entries, _) => Some(entries.as_ref()),
                _ => None,
            };
            walk_map_array(
                array,
                source_entries,
                target_entries,
                *sorted,
                active_mask,
                cfg,
                leaf_fn,
            )
        }
        (DataType::Union(sf, sm), DataType::Union(tf, tm))
            if sm == tm
                && sf.len() == tf.len()
                && sf.iter().zip(tf.iter()).all(|((l, _), (r, _))| l == r) =>
        {
            let source_union_fields = match source_field.data_type() {
                DataType::Union(fields, _) => Some(fields),
                _ => None,
            };
            walk_union_array(
                array,
                *sm,
                source_union_fields,
                tf,
                active_mask,
                cfg,
                leaf_fn,
            )
        }
        (DataType::Dictionary(sk, sv), DataType::Dictionary(dk, dv)) => {
            downcast_dictionary_array! {
                array => {
                    let val_target = Field::new("value", dv.as_ref().clone(), true)
                        .with_metadata(target_field.metadata().clone());
                    let val_dt = match source_field.data_type() {
                        DataType::Dictionary(_, v) => v.as_ref(),
                        _ => sv.as_ref(),
                    };
                    let val_source = Field::new("value", val_dt.clone(), source_field.is_nullable())
                        .with_metadata(source_field.metadata().clone());
                    let dict_mask = (cfg.mask_inactive
                        && !array.values().is_empty()
                        && (array.values().data_type() != dv.as_ref()
                            || source_field.metadata() != target_field.metadata()))
                    .then(|| active_dictionary_mask(array, active_mask))
                    .flatten();
                    let values = walk_arrow_array(
                        array.values(),
                        &val_source,
                        &val_target,
                        dict_mask.as_ref(),
                        cfg,
                        leaf_fn,
                    )?;
                    rebuild_dictionary_keys(array.keys(), sk, dk, values, cfg.cast_options)
                }
                other => Err(DataFusionError::Internal(format!("Not a DictionaryArray: {other}"))),
            }
        }
        (DataType::Dictionary(_, sv), dst) => {
            downcast_dictionary_array! {
                array => {
                    let val_dt = match source_field.data_type() {
                        DataType::Dictionary(_, v) => v.as_ref(),
                        _ => sv.as_ref(),
                    };
                    let val_source = Field::new("value", val_dt.clone(), source_field.is_nullable())
                        .with_metadata(source_field.metadata().clone());
                    let has_null_keys = array.keys().null_count() > 0;
                    let can_transform_values_first = array.values().len() < array.len()
                        && !matches!(dst, DataType::RunEndEncoded(_, _))
                        && (!has_null_keys || can_take_null_indices(dst))
                        && (cfg.mask_inactive
                            || cfg.cast_options.safe
                            || !matches!(val_dt, DataType::Date64));
                    if can_transform_values_first {
                        let dict_mask = cfg
                            .mask_inactive
                            .then(|| active_dictionary_mask(array, active_mask))
                            .flatten();
                        let values = walk_arrow_array(
                            array.values(),
                            &val_source,
                            target_field,
                            dict_mask.as_ref(),
                            cfg,
                            leaf_fn,
                        )?;
                        let take_src =
                            if has_null_keys && !can_take_null_indices(values.data_type()) {
                                make_take_null_safe(&values)?
                            } else {
                                values
                            };
                        let unpacked = take(take_src.as_ref(), array.keys(), None)?;
                        if cfg.mask_inactive
                            && !target_field.is_nullable()
                            && let Some(active) = active_mask.filter(|n| n.null_count() > 0)
                        {
                            return strip_inactive_only_nulls_for_non_nullable_leaf(unpacked, active);
                        }
                        Ok(unpacked)
                    } else {
                        let take_src = if has_null_keys
                            && !can_take_null_indices(array.values().data_type())
                        {
                            make_take_null_safe(array.values())?
                        } else {
                            Arc::clone(array.values())
                        };
                        let unpacked = take(take_src.as_ref(), array.keys(), None)?;
                        let unpacked_source = if unpacked.data_type() == val_source.data_type() {
                            val_source
                        } else {
                            val_source.with_data_type(unpacked.data_type().clone())
                        };
                        walk_arrow_array(
                            &unpacked,
                            &unpacked_source,
                            target_field,
                            active_mask,
                            cfg,
                            leaf_fn,
                        )
                    }
                }
                other => Err(DataFusionError::Internal(format!("Not a DictionaryArray: {other}"))),
            }
        }
        (DataType::RunEndEncoded(src_re, _), dst) => {
            let preserve_dst = match dst {
                DataType::RunEndEncoded(dst_re, dst_v) => Some((dst_re, dst_v)),
                _ => None,
            };
            dispatch_run_end!(src_re.data_type(), |K| {
                walk_run_array::<K, _>(
                    array,
                    source_field,
                    target_field,
                    preserve_dst,
                    active_mask,
                    cfg,
                    leaf_fn,
                )
            })
        }
        (_, DataType::Dictionary(dk, dv)) => {
            let val_target = Field::new("value", dv.as_ref().clone(), true)
                .with_metadata(target_field.metadata().clone());
            let values =
                walk_arrow_array(array, source_field, &val_target, active_mask, cfg, leaf_fn)?;
            dispatch_dict_key!(dk.as_ref(), |K| {
                build_identity_dictionary_typed::<K>(values)
            })
        }
        (_, DataType::RunEndEncoded(dst_re, dst_v)) => {
            let owned_target = merge_outer_field_metadata(target_field, dst_v.as_ref());
            let val_target = owned_target.as_ref().unwrap_or(dst_v.as_ref());
            let values =
                walk_arrow_array(array, source_field, val_target, active_mask, cfg, leaf_fn)?;
            build_run_array_for_end_type(None, &values, target_field.data_type(), dst_re, dst_v)
        }
        _ => {
            if cfg.mask_inactive
                && let Some(active) = active_mask.filter(|n| n.null_count() > 0)
            {
                let masked = mask_inactive_slots(array, active)?;
                let out = cast_leaf_with_options_euclid(
                    &masked,
                    target_field.data_type(),
                    cfg.cast_options,
                )?;
                let restored = restore_inactive_nulls_after_mask(array, out, active)?;
                if !target_field.is_nullable() {
                    strip_inactive_only_nulls_for_non_nullable_leaf(restored, active)
                } else {
                    Ok(restored)
                }
            } else {
                cast_leaf_with_options_euclid(array, target_field.data_type(), cfg.cast_options)
            }
        }
    }
}

fn walk_struct_array<F>(
    array: &ArrayRef,
    source_field: &Field,
    target_fields: &Fields,
    active_mask: Option<&NullBuffer>,
    cfg: WalkConfig<'_>,
    leaf_fn: &mut F,
) -> Result<ArrayRef>
where
    F: FnMut(&ArrayRef, &Field, &Field, Option<&NullBuffer>) -> Result<Option<ArrayRef>>,
{
    let s = array
        .as_struct_opt()
        .ok_or_else(|| DataFusionError::Internal("Failed to downcast StructArray".to_string()))?;
    if cfg.struct_matching == StructMatchMode::Positional && s.num_columns() != target_fields.len()
    {
        return Err(DataFusionError::Plan(format!(
            "Struct field count mismatch: expected {} fields but found {} fields",
            target_fields.len(),
            s.num_columns()
        )));
    }
    if target_fields.is_empty() {
        return Ok(Arc::new(StructArray::new_empty_fields(
            s.len(),
            s.nulls().cloned(),
        )));
    }
    let child_nulls = NullBuffer::union(active_mask, s.nulls());
    let source_fields = match source_field.data_type() {
        DataType::Struct(fields) => Some(fields),
        _ => None,
    };
    let children = target_fields
        .iter()
        .enumerate()
        .map(|(i, tf)| match cfg.struct_matching {
            StructMatchMode::Positional => {
                let c = s.columns().get(i).ok_or_else(|| {
                    DataFusionError::Internal(format!(
                        "Struct source column index {i} out of bounds for {} columns",
                        s.num_columns()
                    ))
                })?;
                let sf = field_or_fallback(
                    source_fields.and_then(|fields| fields.get(i).map(Arc::as_ref)),
                    tf.name(),
                    c.data_type(),
                    true,
                );
                walk_arrow_array(c, &sf, tf, child_nulls.as_ref(), cfg, leaf_fn)
            }
            StructMatchMode::ByNameCaseInsensitive => {
                let matched_idx = s
                    .fields()
                    .iter()
                    .position(|f| f.name() == tf.name())
                    .or_else(|| {
                        s.fields().iter().position(|f| {
                            sail_common::utils::string::spark_case_insensitive_name_eq(
                                f.name(),
                                tf.name(),
                            )
                        })
                    });
                if let Some(src_idx) = matched_idx
                    && let Some(c) = s.columns().get(src_idx)
                {
                    let sf = field_or_fallback(
                        source_fields.and_then(|fields| fields.get(src_idx).map(Arc::as_ref)),
                        tf.name(),
                        c.data_type(),
                        true,
                    );
                    walk_arrow_array(c, &sf, tf, child_nulls.as_ref(), cfg, leaf_fn)
                } else if tf.is_nullable() {
                    Ok(new_null_array(tf.data_type(), s.len()))
                } else {
                    Err(DataFusionError::Plan(format!(
                        "Missing required field '{}' in nested struct",
                        tf.name()
                    )))
                }
            }
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Arc::new(StructArray::try_new_with_length(
        target_fields.clone(),
        children,
        s.nulls().cloned(),
        s.len(),
    )?))
}

fn walk_generic_list<O: OffsetSizeTrait, F>(
    array: &ArrayRef,
    source_elem: Option<&Field>,
    target_elem: &FieldRef,
    active_mask: Option<&NullBuffer>,
    cfg: WalkConfig<'_>,
    leaf_fn: &mut F,
) -> Result<ArrayRef>
where
    F: FnMut(&ArrayRef, &Field, &Field, Option<&NullBuffer>) -> Result<Option<ArrayRef>>,
{
    let list = array
        .as_any()
        .downcast_ref::<GenericListArray<O>>()
        .ok_or_else(|| {
            DataFusionError::Internal(format!("Failed to downcast {}ListArray", O::PREFIX))
        })?;
    let eff = NullBuffer::union(active_mask, list.nulls());
    let (active_values, offsets) = prepare_list_values_and_offsets(
        list.offsets(),
        list.values(),
        eff.as_ref(),
        cfg.mask_inactive && list.values().data_type() != target_elem.data_type(),
    )?;
    let src_elem = field_or_fallback(source_elem, "item", active_values.data_type(), true);
    let converted = walk_arrow_array(&active_values, &src_elem, target_elem, None, cfg, leaf_fn)?;
    Ok(Arc::new(GenericListArray::<O>::try_new(
        Arc::clone(target_elem),
        offsets,
        converted,
        list.nulls().cloned(),
    )?))
}

fn walk_list_view_to_list<O: OffsetSizeTrait, F>(
    array: &ArrayRef,
    source_elem: Option<&Field>,
    target_elem: &FieldRef,
    active_mask: Option<&NullBuffer>,
    cfg: WalkConfig<'_>,
    leaf_fn: &mut F,
) -> Result<ArrayRef>
where
    F: FnMut(&ArrayRef, &Field, &Field, Option<&NullBuffer>) -> Result<Option<ArrayRef>>,
{
    let lv = array
        .as_any()
        .downcast_ref::<GenericListViewArray<O>>()
        .ok_or_else(|| {
            DataFusionError::Internal(format!("Failed to downcast {}ListViewArray", O::PREFIX))
        })?;
    if lv.is_empty() {
        return Ok(Arc::new(GenericListArray::<O>::try_new(
            Arc::clone(target_elem),
            OffsetBuffer::new_empty(),
            new_empty_array(target_elem.data_type()),
            lv.nulls().cloned(),
        )?));
    }
    let eff = NullBuffer::union(active_mask, lv.nulls());
    let lengths: Vec<usize> = (0..lv.len())
        .map(|i| {
            if eff.as_ref().is_some_and(|n| n.is_null(i)) {
                0
            } else {
                lv.value_size(i).as_usize()
            }
        })
        .collect();
    let new_offsets = try_offsets_from_lengths::<O>(&lengths)?;
    let values_len = lv.values().len();
    let mut gather_indices = Vec::with_capacity(new_offsets.last().as_usize());
    for i in 0..lv.len() {
        if eff.as_ref().is_none_or(|n| n.is_valid(i)) {
            let off = lv.value_offset(i).as_usize();
            let end = off
                .checked_add(lv.value_size(i).as_usize())
                .ok_or_else(|| {
                    DataFusionError::Internal("ListView offset + size overflow".to_string())
                })?;
            if end > values_len {
                return Err(DataFusionError::Internal(format!(
                    "ListView slice {off}..{end} exceeds values length {values_len}"
                )));
            }
            gather_indices.extend((off..end).map(|j| j as i64));
        }
    }
    let gathered = take(
        lv.values().as_ref(),
        &PrimitiveArray::<Int64Type>::from(gather_indices),
        None,
    )?;
    let src_elem = field_or_fallback(source_elem, "item", gathered.data_type(), true);
    let converted = walk_arrow_array(&gathered, &src_elem, target_elem, None, cfg, leaf_fn)?;
    Ok(Arc::new(GenericListArray::<O>::try_new(
        Arc::clone(target_elem),
        new_offsets,
        converted,
        lv.nulls().cloned(),
    )?))
}

fn walk_generic_list_view<O: OffsetSizeTrait, F>(
    array: &ArrayRef,
    source_elem: Option<&Field>,
    target_elem: &FieldRef,
    active_mask: Option<&NullBuffer>,
    cfg: WalkConfig<'_>,
    leaf_fn: &mut F,
) -> Result<ArrayRef>
where
    F: FnMut(&ArrayRef, &Field, &Field, Option<&NullBuffer>) -> Result<Option<ArrayRef>>,
{
    let lv = array
        .as_any()
        .downcast_ref::<GenericListViewArray<O>>()
        .ok_or_else(|| {
            DataFusionError::Internal(format!("Failed to downcast {}ListViewArray", O::PREFIX))
        })?;
    let (offsets, sizes, values) = (lv.offsets(), lv.sizes(), lv.values());
    let (mut start, mut end) = (usize::MAX, 0usize);
    for (offset, size) in offsets.iter().zip(sizes.iter()) {
        let sz = size.as_usize();
        if sz > 0 {
            let off = offset.as_usize();
            let slice_end = off.checked_add(sz).ok_or_else(|| {
                DataFusionError::Internal("ListView offset + size overflow".to_string())
            })?;
            if slice_end > values.len() {
                return Err(DataFusionError::Internal(format!(
                    "ListView slice {off}..{slice_end} exceeds values length {}",
                    values.len()
                )));
            }
            start = start.min(off);
            end = end.max(slice_end);
        }
    }
    if end == 0 {
        start = 0;
    }
    let (adj_offsets, sliced_values) = if start == 0 && end == values.len() {
        (offsets.clone(), Arc::clone(values))
    } else {
        let adjusted = offsets
            .iter()
            .zip(sizes.iter())
            .map(|(offset, size)| {
                if size.as_usize() > 0 {
                    let rel = offset.as_usize().checked_sub(start).ok_or_else(|| {
                        DataFusionError::Internal("ListView rebased offset underflow".to_string())
                    })?;
                    O::from_usize(rel).ok_or_else(|| {
                        DataFusionError::Internal("ListView rebased offset overflow".to_string())
                    })
                } else {
                    Ok(O::zero())
                }
            })
            .collect::<Result<ScalarBuffer<O>>>()?;
        (adjusted, values.slice(start, end.saturating_sub(start)))
    };
    let eff = NullBuffer::union(active_mask, lv.nulls());
    let child_mask = if cfg.mask_inactive
        && !sliced_values.is_empty()
        && sliced_values.data_type() != target_elem.data_type()
    {
        let mut active = BooleanBufferBuilder::new(sliced_values.len());
        active.append_n(sliced_values.len(), false);
        for (i, (offset, size)) in adj_offsets.iter().zip(sizes.iter()).enumerate() {
            if eff.as_ref().is_none_or(|n| n.is_valid(i)) {
                let off = offset.as_usize();
                let slice_end = off.saturating_add(size.as_usize()).min(sliced_values.len());
                for j in off..slice_end {
                    active.set_bit(j, true);
                }
            }
        }
        let mask = NullBuffer::new(active.finish());
        (mask.null_count() > 0).then_some(mask)
    } else {
        None
    };
    let src_elem = field_or_fallback(source_elem, "item", sliced_values.data_type(), true);
    let converted = walk_arrow_array(
        &sliced_values,
        &src_elem,
        target_elem,
        child_mask.as_ref(),
        cfg,
        leaf_fn,
    )?;
    Ok(Arc::new(GenericListViewArray::<O>::try_new(
        Arc::clone(target_elem),
        adj_offsets,
        sizes.clone(),
        converted,
        lv.nulls().cloned(),
    )?))
}

fn walk_map_array<F>(
    array: &ArrayRef,
    source_entries: Option<&Field>,
    target_entries: &FieldRef,
    target_sorted: bool,
    active_mask: Option<&NullBuffer>,
    cfg: WalkConfig<'_>,
    leaf_fn: &mut F,
) -> Result<ArrayRef>
where
    F: FnMut(&ArrayRef, &Field, &Field, Option<&NullBuffer>) -> Result<Option<ArrayRef>>,
{
    let map = array
        .as_map_opt()
        .ok_or_else(|| DataFusionError::Internal("Failed to downcast MapArray".to_string()))?;
    let entries_arr: ArrayRef = Arc::new(map.entries().clone());
    let eff = NullBuffer::union(active_mask, map.nulls());
    let (active_entries, offsets) = prepare_list_values_and_offsets(
        map.offsets(),
        &entries_arr,
        eff.as_ref(),
        cfg.mask_inactive && entries_arr.data_type() != target_entries.data_type(),
    )?;
    let src_entries =
        field_or_fallback(source_entries, "entries", active_entries.data_type(), false);
    let converted = if cfg.struct_matching == StructMatchMode::ByNameCaseInsensitive
        && let (DataType::Struct(src_kv), DataType::Struct(dst_kv)) =
            (src_entries.data_type(), target_entries.data_type())
        && src_kv.len() == 2
        && dst_kv.len() == 2
    {
        let entries_struct = active_entries.as_struct_opt().ok_or_else(|| {
            DataFusionError::Internal("Map entries must be StructArray".to_string())
        })?;
        let mut children = Vec::with_capacity(2);
        for (i, tf) in dst_kv.iter().enumerate() {
            let c = entries_struct.columns().get(i).ok_or_else(|| {
                DataFusionError::Internal(format!(
                    "Map entries column index {i} out of bounds for {} columns",
                    entries_struct.num_columns()
                ))
            })?;
            let sf = field_or_fallback(
                src_kv.get(i).map(Arc::as_ref),
                tf.name(),
                c.data_type(),
                true,
            );
            children.push(walk_arrow_array(c, &sf, tf, None, cfg, leaf_fn)?);
        }
        Arc::new(StructArray::try_new_with_length(
            dst_kv.clone(),
            children,
            entries_struct.nulls().cloned(),
            entries_struct.len(),
        )?) as ArrayRef
    } else {
        walk_arrow_array(
            &active_entries,
            &src_entries,
            target_entries,
            None,
            cfg,
            leaf_fn,
        )?
    };
    let struct_entries = converted
        .as_struct_opt()
        .ok_or_else(|| {
            DataFusionError::Internal("Map entries must be StructArray after transform".to_string())
        })?
        .clone();
    Ok(Arc::new(MapArray::try_new(
        Arc::clone(target_entries),
        offsets,
        struct_entries,
        map.nulls().cloned(),
        target_sorted,
    )?))
}

fn walk_union_array<F>(
    array: &ArrayRef,
    mode: UnionMode,
    source_fields: Option<&UnionFields>,
    target_fields: &UnionFields,
    active_mask: Option<&NullBuffer>,
    cfg: WalkConfig<'_>,
    leaf_fn: &mut F,
) -> Result<ArrayRef>
where
    F: FnMut(&ArrayRef, &Field, &Field, Option<&NullBuffer>) -> Result<Option<ArrayRef>>,
{
    let u = array
        .as_any()
        .downcast_ref::<UnionArray>()
        .ok_or_else(|| DataFusionError::Internal("Failed to downcast UnionArray".to_string()))?;
    let mut children = Vec::with_capacity(target_fields.len());
    for (type_id, tf) in target_fields.iter() {
        let child = u.child(type_id);
        let src_child = field_or_fallback(
            source_fields.and_then(|fields| {
                fields
                    .iter()
                    .find_map(|(sid, sf)| (sid == type_id).then_some(sf.as_ref()))
            }),
            tf.name(),
            child.data_type(),
            true,
        );
        let child_mask = if cfg.mask_inactive
            && !child.is_empty()
            && (child.data_type() != tf.data_type() || src_child.metadata() != tf.metadata())
        {
            match mode {
                UnionMode::Sparse if !u.is_empty() => {
                    let mask = NullBuffer::from_iter((0..u.len()).map(|i| {
                        u.type_id(i) == type_id && active_mask.is_none_or(|n| n.is_valid(i))
                    }));
                    (mask.null_count() > 0).then_some(mask)
                }
                UnionMode::Dense => {
                    let child_len = child.len();
                    let mut active = BooleanBufferBuilder::new(child_len);
                    active.append_n(child_len, false);
                    for i in 0..u.len() {
                        if active_mask.is_none_or(|n| n.is_valid(i)) && u.type_id(i) == type_id {
                            let off = u.value_offset(i);
                            if off < child_len {
                                active.set_bit(off, true);
                            }
                        }
                    }
                    let mask = NullBuffer::new(active.finish());
                    (mask.null_count() > 0).then_some(mask)
                }
                _ => None,
            }
        } else {
            None
        };
        children.push(walk_arrow_array(
            child,
            &src_child,
            tf,
            child_mask.as_ref(),
            cfg,
            leaf_fn,
        )?);
    }
    Ok(Arc::new(UnionArray::try_new(
        target_fields.clone(),
        u.type_ids().clone(),
        u.offsets().cloned(),
        children,
    )?))
}

fn walk_run_array<K: RunEndIndexType, F>(
    array: &ArrayRef,
    source_field: &Field,
    target_field: &Field,
    preserve_dst: Option<(&FieldRef, &FieldRef)>,
    active_mask: Option<&NullBuffer>,
    cfg: WalkConfig<'_>,
    leaf_fn: &mut F,
) -> Result<ArrayRef>
where
    K::Native: Into<i64>,
    F: FnMut(&ArrayRef, &Field, &Field, Option<&NullBuffer>) -> Result<Option<ArrayRef>>,
{
    let run_array = array
        .as_any()
        .downcast_ref::<RunArray<K>>()
        .ok_or_else(|| DataFusionError::Internal("Failed to downcast RunArray".to_string()))?;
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
    if logical_len == 0 && preserve_dst.is_none() {
        return Ok(new_empty_array(target_field.data_type()));
    }
    let active_values = run_array.values_slice();
    let track_active =
        cfg.mask_inactive && logical_len > 0 && active_mask.is_some_and(|n| n.null_count() > 0);
    let (active_runs, expand_indices) =
        scan_run_array_runs(run_array, active_mask, track_active, preserve_dst.is_none())?;
    let inner_sv = match source_field.data_type() {
        DataType::RunEndEncoded(_, v) => Some(v.as_ref()),
        _ => match array.data_type() {
            DataType::RunEndEncoded(_, v) => Some(v.as_ref()),
            _ => None,
        },
    };
    let owned_source = inner_sv.and_then(|v| merge_outer_field_metadata(source_field, v));
    let val_source = field_or_fallback(
        owned_source.as_ref().or(inner_sv),
        "values",
        active_values.data_type(),
        true,
    );
    let owned_target = preserve_dst
        .and_then(|(_, dst_v)| merge_outer_field_metadata(target_field, dst_v.as_ref()));
    let val_target: &Field = match preserve_dst {
        Some((_, dst_v)) => owned_target.as_ref().unwrap_or(dst_v.as_ref()),
        None => target_field,
    };
    let converted = walk_arrow_array(
        &active_values,
        &val_source,
        val_target,
        active_runs.as_ref(),
        cfg,
        leaf_fn,
    )?;

    if let Some((dst_re, dst_v)) = preserve_dst {
        let sliced_ends: ArrayRef = Arc::new(PrimitiveArray::<K>::from_iter_values(
            run_array.run_ends().sliced_values(),
        ));
        build_run_array_for_end_type(
            Some(&sliced_ends),
            &converted,
            target_field.data_type(),
            dst_re,
            dst_v,
        )
    } else {
        let idx_array = Int32Array::from(expand_indices.unwrap_or_default());
        let unpacked = take(converted.as_ref(), &idx_array, None)?;
        if cfg.mask_inactive
            && !target_field.is_nullable()
            && let Some(active) = active_mask.filter(|n| n.null_count() > 0)
        {
            return strip_inactive_only_nulls_for_non_nullable_leaf(unpacked, active);
        }
        Ok(unpacked)
    }
}
