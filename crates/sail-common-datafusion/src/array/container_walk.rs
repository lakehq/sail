// SPDX-License-Identifier: Apache-2.0

use std::borrow::Cow;
use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BooleanBufferBuilder, DictionaryArray, FixedSizeListArray,
    GenericListArray, GenericListViewArray, Int32Array, MapArray, NullBufferBuilder,
    OffsetSizeTrait, PrimitiveArray, RunArray, StructArray, UInt64Array, UnionArray,
    downcast_dictionary_array, make_array, new_empty_array,
};
use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
use datafusion::arrow::compute::{CastOptions, cast_with_options, concat, interleave, take};
use datafusion::arrow::datatypes::{
    ArrowDictionaryKeyType, ArrowNativeType, ArrowTimestampType, DataType, Date32Type, Date64Type,
    Field, FieldRef, Fields, Int64Type, RunEndIndexType, TimeUnit, TimestampMicrosecondType,
    TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType, UnionFields, UnionMode,
};
use datafusion::arrow::error::ArrowError;
use datafusion_common::{DataFusionError, Result};
use sail_common::datetime::calendar::{MILLIS_PER_DAY, unit_rank, unit_scale_factor};

use crate::array::encoding::{
    active_dictionary_mask, build_identity_dictionary_typed, build_run_array_for_end_type,
    dispatch_dict_key, dispatch_run_end, make_take_safe, rebuild_dictionary_keys,
    scan_run_array_runs, target_needs_narrow_ree_for_take, try_new_null_array,
};
use crate::array::placeholder::placeholder_array;
use crate::array::relabel::relabel_array;
use crate::data_type::{
    can_take_null_indices, has_aligned_field_names, has_unique_field_names, list_element_field,
    struct_names_same_unique_set,
};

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

fn fill_nulls_with_placeholder(array: ArrayRef) -> Result<ArrayRef> {
    if array.is_empty() || array.logical_null_count() == 0 {
        return Ok(array);
    }
    if matches!(array.data_type(), DataType::Null) {
        return Ok(array);
    }
    if array.to_data().child_data().is_empty() {
        return Ok(make_array(
            array.to_data().into_builder().nulls(None).build()?,
        ));
    }
    if let DataType::Dictionary(_, val_dt) = array.data_type() {
        let arr_ref: &ArrayRef = &array;
        return downcast_dictionary_array! {
            arr_ref => {
                let vals = if arr_ref.values().is_empty() {
                    placeholder_array(val_dt.as_ref(), 1)?
                } else {
                    fill_nulls_with_placeholder(Arc::clone(arr_ref.values()))?
                };
                let keys = arr_ref.keys();
                let new_keys = if keys.null_count() == 0 {
                    keys.clone()
                } else {
                    let filled: Vec<_> = (0..keys.len())
                        .map(|i| if keys.is_valid(i) { keys.value(i) } else { Default::default() })
                        .collect();
                    PrimitiveArray::new(ScalarBuffer::from(filled), None)
                };
                Ok(Arc::new(DictionaryArray::try_new(new_keys, vals)?) as ArrayRef)
            }
            other => Err(DataFusionError::Internal(format!("Not a DictionaryArray: {other}"))),
        };
    }
    let Some(ln) = array.logical_nulls() else {
        return Ok(array);
    };
    let placeholder = placeholder_array(array.data_type(), 1)?;
    let indices: Vec<(usize, usize)> = (0..array.len())
        .map(|i| if ln.is_valid(i) { (0, i) } else { (1, 0) })
        .collect();
    Ok(interleave(
        &[array.as_ref(), placeholder.as_ref()],
        &indices,
    )?)
}

fn concat_slice_ranges(values: &ArrayRef, slice_ranges: Vec<(usize, usize)>) -> Result<ArrayRef> {
    if slice_ranges.is_empty() {
        return Ok(new_empty_array(values.data_type()));
    }
    let owned: Vec<ArrayRef> = slice_ranges
        .into_iter()
        .map(|(s, e)| values.slice(s, e.saturating_sub(s)))
        .collect();
    let refs: Vec<&dyn Array> = owned.iter().map(AsRef::as_ref).collect();
    Ok(concat(&refs)?)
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
    let compacted = concat_slice_ranges(&visible_values, slice_ranges)?;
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
                compact_inactive_buffers: false,
                try_cast_bubble_up: false,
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
    list_element_field(source_field.data_type()).map(Arc::as_ref)
}

fn merge_outer_field_metadata(outer: &Field, inner: &Field) -> Option<Field> {
    if outer.metadata().is_empty() {
        return None;
    }
    let mut meta = inner.metadata().clone();
    meta.extend(outer.metadata().iter().map(|(k, v)| (k.clone(), v.clone())));
    Some(inner.clone().with_metadata(meta))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StructMatchMode {
    Positional,
    ByNameCaseInsensitive,
    ArrowCast,
    Coercion,
}

/// Returns `true` when two list container types use different Arrow list shells (e.g. `List` vs
/// `LargeList`, `ListView`, `LargeListView`, or `FixedSizeList`), in which case `arrow-cast`
/// handles nested struct conversions directly rather than DataFusion's `nested_struct::cast_column`.
pub fn is_cross_shell_list_pair(source: &DataType, target: &DataType) -> bool {
    !matches!(
        (source, target),
        (DataType::List(_), DataType::List(_))
            | (DataType::LargeList(_), DataType::LargeList(_))
            | (DataType::ListView(_), DataType::ListView(_))
            | (DataType::LargeListView(_), DataType::LargeListView(_))
            | (DataType::FixedSizeList(_, _), DataType::FixedSizeList(_, _))
    )
}

/// Returns `true` when `arrow-cast`'s unaligned positional struct fallback applies inside
/// `(source -> target)` (either inherited from an enclosing container or triggered by `Union`,
/// `RunEndEncoded`, or an asymmetric `Dictionary` boundary).
pub fn allows_arrow_positional_struct_fallback(
    source: &DataType,
    target: &DataType,
    inherited: bool,
) -> bool {
    inherited
        || matches!(
            source,
            DataType::RunEndEncoded(_, _) | DataType::Union(_, _)
        )
        || matches!(
            target,
            DataType::RunEndEncoded(_, _) | DataType::Union(_, _)
        )
        || (matches!(source, DataType::Dictionary(_, _))
            != matches!(target, DataType::Dictionary(_, _)))
}

impl StructMatchMode {
    /// Returns `true` when struct fields should be matched positionally rather than by name.
    ///
    /// For [`StructMatchMode::ArrowCast`], aligns with DataFusion's `nested_struct::cast_column`
    /// (by-name matching whenever unique field names overlap or source is empty), while keeping
    /// identical aligned field names (including duplicate aligned names) on the positional path.
    pub fn uses_positional(self, source_fields: &Fields, target_fields: &Fields) -> bool {
        match self {
            Self::Positional => true,
            Self::ByNameCaseInsensitive => false,
            Self::ArrowCast => {
                has_aligned_field_names(source_fields, target_fields)
                    || !(has_unique_field_names(source_fields)
                        && has_unique_field_names(target_fields)
                        && (source_fields.is_empty()
                            || source_fields
                                .iter()
                                .any(|sf| target_fields.iter().any(|tf| sf.name() == tf.name()))))
            }
            Self::Coercion => !struct_names_same_unique_set(source_fields, target_fields),
        }
    }

    pub(crate) fn find_source_field_index(
        self,
        source_fields: &Fields,
        target_name: &str,
    ) -> Option<usize> {
        source_fields
            .iter()
            .position(|f| f.name() == target_name)
            .or_else(|| {
                (self == Self::ByNameCaseInsensitive).then(|| {
                    source_fields.iter().position(|f| {
                        sail_common::utils::string::spark_case_insensitive_name_eq(
                            f.name(),
                            target_name,
                        )
                    })
                })?
            })
    }
}

/// Rejects casts that narrow any matched `Struct` field, `List` element, or `Map` key/value
/// (at top level or inside any Arrow container/encoding) from nullable, `DataType::Null` (for
/// struct fields), missing-from-source, unpacked `Dictionary`/`RunEndEncoded` inner nulls, or a
/// safe nullable-producing string cast (`TRY_CAST` / non-ANSI `CAST`) into a `NOT NULL` target
/// slot, matching Spark's `Cast.canAnsiCast` / `Cast.canCast` / `Cast.canTryCast` rules.
pub fn validate_nested_cast_nullability(
    source: &Field,
    target: &Field,
    safe: bool,
    struct_matching: StructMatchMode,
) -> Result<()> {
    validate_nested_cast_nullability_inner(source, target, safe, struct_matching, false)
}

#[derive(Clone, Copy)]
enum NestedNullabilitySlot {
    StructField,
    ListElement,
    MapKey,
    MapValue,
}

fn check_non_null_cast_field(
    s_child: &Field,
    t_child: &Field,
    safe: bool,
    slot: NestedNullabilitySlot,
) -> Result<()> {
    if t_child.is_nullable() {
        return Ok(());
    }
    let s_leaf = crate::data_type::unwrap_dictionary_and_ree(s_child.data_type());
    let unpacked_inner_nullable = !matches!(slot, NestedNullabilitySlot::MapKey)
        && !matches!(
            t_child.data_type(),
            DataType::Dictionary(..) | DataType::RunEndEncoded(..)
        )
        && crate::data_type::unpacked_values_nullable(s_child.data_type());
    let null_leaf_disallowed =
        matches!(slot, NestedNullabilitySlot::StructField) && s_leaf.is_null();
    if s_child.is_nullable() || null_leaf_disallowed || unpacked_inner_nullable {
        return match slot {
            NestedNullabilitySlot::StructField => datafusion_common::plan_err!(
                "[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION] Cannot cast nullable struct field '{}' to non-nullable field",
                t_child.name()
            ),
            NestedNullabilitySlot::ListElement => datafusion_common::plan_err!(
                "[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION] Cannot cast nullable array element to non-nullable element"
            ),
            NestedNullabilitySlot::MapKey => datafusion_common::plan_err!(
                "[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION] Cannot cast nullable map key to non-nullable key"
            ),
            NestedNullabilitySlot::MapValue => datafusion_common::plan_err!(
                "[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION] Cannot cast nullable map value to non-nullable value"
            ),
        };
    }
    if safe && crate::data_type::is_nullable_string_cast(s_child.data_type(), t_child.data_type()) {
        return match slot {
            NestedNullabilitySlot::StructField => datafusion_common::plan_err!(
                "[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION] Cannot cast struct field '{}' from {} to non-nullable {}",
                t_child.name(),
                s_child.data_type(),
                t_child.data_type()
            ),
            NestedNullabilitySlot::ListElement => datafusion_common::plan_err!(
                "[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION] Cannot cast array element from {} to non-nullable {}",
                s_child.data_type(),
                t_child.data_type()
            ),
            NestedNullabilitySlot::MapKey => datafusion_common::plan_err!(
                "[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION] Cannot cast map key from {} to non-nullable {}",
                s_child.data_type(),
                t_child.data_type()
            ),
            NestedNullabilitySlot::MapValue => datafusion_common::plan_err!(
                "[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION] Cannot cast map value from {} to non-nullable {}",
                s_child.data_type(),
                t_child.data_type()
            ),
        };
    }
    Ok(())
}

fn validate_nested_cast_nullability_inner(
    source: &Field,
    target: &Field,
    safe: bool,
    struct_matching: StructMatchMode,
    allow_arrow_positional_fallback: bool,
) -> Result<()> {
    if crate::schema::is_opaque_storage_field(source)
        || crate::schema::is_opaque_storage_field(target)
    {
        return Ok(());
    }
    let arrow_fallback = allows_arrow_positional_struct_fallback(
        source.data_type(),
        target.data_type(),
        allow_arrow_positional_fallback,
    );
    let source_leaf = crate::data_type::unwrap_encoded_field(source);
    let target_leaf = crate::data_type::unwrap_encoded_field(target);
    if crate::schema::is_opaque_storage_field(&source_leaf)
        || crate::schema::is_opaque_storage_field(&target_leaf)
    {
        return Ok(());
    }
    match (source_leaf.data_type(), target_leaf.data_type()) {
        (DataType::Struct(sf), DataType::Struct(tf)) => {
            let use_positional = struct_matching.uses_positional(sf, tf);
            if use_positional {
                if sf.len() != tf.len()
                    || (struct_matching == StructMatchMode::ArrowCast
                        && !arrow_fallback
                        && !has_aligned_field_names(sf, tf))
                {
                    return Ok(());
                }
                for (s_child, t_child) in sf.iter().zip(tf.iter()) {
                    check_non_null_cast_field(
                        s_child,
                        t_child,
                        safe,
                        NestedNullabilitySlot::StructField,
                    )?;
                    validate_nested_cast_nullability_inner(
                        s_child,
                        t_child,
                        safe,
                        struct_matching,
                        arrow_fallback,
                    )?;
                }
            } else {
                for t_child in tf {
                    if let Some(idx) = struct_matching.find_source_field_index(sf, t_child.name())
                        && let Some(s_child) = sf.get(idx)
                    {
                        check_non_null_cast_field(
                            s_child,
                            t_child,
                            safe,
                            NestedNullabilitySlot::StructField,
                        )?;
                        validate_nested_cast_nullability_inner(
                            s_child,
                            t_child,
                            safe,
                            struct_matching,
                            arrow_fallback,
                        )?;
                    } else if !t_child.is_nullable() {
                        return datafusion_common::plan_err!(
                            "[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION] Cannot cast missing struct field '{}' to non-nullable field",
                            t_child.name()
                        );
                    }
                }
            }
            Ok(())
        }
        (s_list, t_list)
            if let (Some(sf), Some(tf)) =
                (list_element_field(s_list), list_element_field(t_list)) =>
        {
            check_non_null_cast_field(sf, tf, safe, NestedNullabilitySlot::ListElement)?;
            validate_nested_cast_nullability_inner(
                sf,
                tf,
                safe,
                struct_matching,
                arrow_fallback || is_cross_shell_list_pair(s_list, t_list),
            )
        }
        (DataType::Map(se, _), DataType::Map(te, _)) => {
            if let (DataType::Struct(skv), DataType::Struct(tkv)) = (se.data_type(), te.data_type())
                && let ([sk, sv], [tk, tv]) = (skv.as_ref(), tkv.as_ref())
            {
                check_non_null_cast_field(sk, tk, safe, NestedNullabilitySlot::MapKey)?;
                validate_nested_cast_nullability_inner(
                    sk,
                    tk,
                    safe,
                    struct_matching,
                    arrow_fallback,
                )?;
                check_non_null_cast_field(sv, tv, safe, NestedNullabilitySlot::MapValue)?;
                validate_nested_cast_nullability_inner(
                    sv,
                    tv,
                    safe,
                    struct_matching,
                    arrow_fallback,
                )?;
            }
            Ok(())
        }
        (DataType::Union(sf, sm), DataType::Union(tf, tm))
            if sm == tm
                && sf.len() == tf.len()
                && sf
                    .iter()
                    .zip(tf.iter())
                    .all(|((lid, _), (rid, _))| lid == rid) =>
        {
            for ((_, sc), (_, tc)) in sf.iter().zip(tf.iter()) {
                validate_nested_cast_nullability_inner(sc, tc, safe, struct_matching, true)?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

#[derive(Clone, Copy)]
pub struct WalkConfig<'a> {
    pub cast_options: &'a CastOptions<'a>,
    pub mask_inactive: bool,
    pub compact_inactive_buffers: bool,
    pub try_cast_bubble_up: bool,
    pub struct_matching: StructMatchMode,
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
            compact_inactive_buffers: false,
            try_cast_bubble_up: false,
            struct_matching: StructMatchMode::Positional,
        },
        leaf_fn,
    )
}

fn compact_dictionary_for_mask<K: ArrowDictionaryKeyType>(
    array: &DictionaryArray<K>,
    mask: &NullBuffer,
    active_mask: Option<&NullBuffer>,
) -> Result<(PrimitiveArray<K>, ArrayRef)> {
    let keep_count = mask.len().saturating_sub(mask.null_count());
    let mut keep_indices = Vec::with_capacity(keep_count);
    let mut remap = vec![K::Native::default(); mask.len()];
    for old_idx in 0..mask.len() {
        if mask.is_valid(old_idx) {
            let new_idx = keep_indices.len();
            if let Some(slot) = remap.get_mut(old_idx) {
                *slot = K::Native::usize_as(new_idx);
            }
            keep_indices.push(old_idx as u64);
        }
    }
    let compacted_values = take(
        array.values().as_ref(),
        &UInt64Array::from(keep_indices),
        None,
    )?;
    let eff_key_nulls = NullBuffer::union(active_mask, array.keys().nulls());
    let mapped_keys = array
        .keys()
        .values()
        .iter()
        .enumerate()
        .map(|(i, k)| {
            if eff_key_nulls.as_ref().is_none_or(|n| n.is_valid(i)) {
                remap.get(k.as_usize()).copied().unwrap_or_default()
            } else {
                K::Native::default()
            }
        })
        .collect();
    Ok((
        PrimitiveArray::new(mapped_keys, eff_key_nulls),
        compacted_values,
    ))
}

pub fn walk_arrow_array<F>(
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
            && !cfg.compact_inactive_buffers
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
            walk_fixed_size_list(array, source_field, tf, *dst_sz, active_mask, cfg, leaf_fn)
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
                    let dict_mask = (cfg.mask_inactive && !array.values().is_empty())
                        .then(|| active_dictionary_mask(array, active_mask))
                        .flatten();
                    if cfg.compact_inactive_buffers
                        && let Some(mask) = dict_mask.as_ref()
                    {
                        let (new_keys, compacted_values) =
                            compact_dictionary_for_mask(array, mask, active_mask)?;
                        let values = walk_arrow_array(
                            &compacted_values,
                            &val_source,
                            &val_target,
                            None,
                            cfg,
                            leaf_fn,
                        )?;
                        return rebuild_dictionary_keys(
                            &new_keys,
                            sk,
                            dk,
                            values,
                            cfg.cast_options,
                        );
                    }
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
        (_, DataType::RunEndEncoded(dst_re, dst_v)) => {
            let owned_target = merge_outer_field_metadata(target_field, dst_v.as_ref());
            let val_target = owned_target.as_ref().unwrap_or(dst_v.as_ref());
            let mut values =
                walk_arrow_array(array, source_field, val_target, active_mask, cfg, leaf_fn)?;
            if !dst_v.is_nullable()
                && let Some(vn) = values.logical_nulls().filter(|n| n.null_count() > 0)
                && active_mask.is_some_and(|mask| mask.contains(&vn))
            {
                values = fill_nulls_with_placeholder(values)?;
            }
            build_run_array_for_end_type(None, &values, target_field.data_type(), dst_re, dst_v)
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
                        && (!has_null_keys || can_take_null_indices(dst))
                        && !target_needs_narrow_ree_for_take(
                            dst,
                            array.values().as_ref(),
                            array.len(),
                            cfg.struct_matching,
                        )
                        && (cfg.mask_inactive || (cfg.cast_options.safe && !dst.is_nested()));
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
                        let take_src = make_take_safe(&values, has_null_keys, array.len())?;
                        let unpacked = take(take_src.as_ref(), array.keys(), None)?;
                        if cfg.mask_inactive
                            && let Some(active) = active_mask.filter(|n| n.null_count() > 0)
                        {
                            if cfg.compact_inactive_buffers {
                                return mask_inactive_slots(&unpacked, active);
                            }
                            if !target_field.is_nullable() {
                                return strip_inactive_only_nulls_for_non_nullable_leaf(
                                    unpacked, active,
                                );
                            }
                        }
                        Ok(unpacked)
                    } else {
                        let take_src = make_take_safe(array.values(), has_null_keys, array.len())?;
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
        (_, DataType::Dictionary(dk, dv)) => {
            let val_target = Field::new("value", dv.as_ref().clone(), true)
                .with_metadata(target_field.metadata().clone());
            let values =
                walk_arrow_array(array, source_field, &val_target, active_mask, cfg, leaf_fn)?;
            dispatch_dict_key!(dk.as_ref(), |K| {
                build_identity_dictionary_typed::<K>(values)
            })
        }
        (src_dt, dst_dt)
            if let (Some(_), Some(tf)) =
                (list_element_field(src_dt), list_element_field(dst_dt)) =>
        {
            walk_cross_shell_list(
                array,
                source_field,
                target_field,
                tf,
                active_mask,
                cfg,
                leaf_fn,
            )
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
                if !cfg.compact_inactive_buffers && !target_field.is_nullable() {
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

fn walk_fixed_size_list<F>(
    array: &ArrayRef,
    source_field: &Field,
    tf: &FieldRef,
    dst_sz: i32,
    active_mask: Option<&NullBuffer>,
    cfg: WalkConfig<'_>,
    leaf_fn: &mut F,
) -> Result<ArrayRef>
where
    F: FnMut(&ArrayRef, &Field, &Field, Option<&NullBuffer>) -> Result<Option<ArrayRef>>,
{
    let fsl = array
        .as_any()
        .downcast_ref::<FixedSizeListArray>()
        .ok_or_else(|| {
            DataFusionError::Internal("Failed to downcast FixedSizeListArray".to_string())
        })?;
    if dst_sz == 0 {
        let src_elem = field_or_fallback(
            source_list_elem(source_field),
            "item",
            fsl.values().data_type(),
            true,
        );
        let empty_values = walk_arrow_array(
            &new_empty_array(fsl.values().data_type()),
            &src_elem,
            tf,
            None,
            cfg,
            leaf_fn,
        )?;
        let fsl_nulls = if cfg.compact_inactive_buffers {
            NullBuffer::union(active_mask, fsl.nulls())
        } else {
            fsl.nulls().cloned()
        };
        return Ok(Arc::new(FixedSizeListArray::try_new_with_length(
            Arc::clone(tf),
            0,
            empty_values,
            fsl_nulls,
            fsl.len(),
        )?));
    }
    let elem_len = usize::try_from(dst_sz).map_err(|_| {
        DataFusionError::Internal(format!("Negative FixedSizeList length: {dst_sz}"))
    })?;
    let eff = NullBuffer::union(active_mask, fsl.nulls());
    let expanded = eff
        .as_ref()
        .filter(|n| n.null_count() > 0)
        .map(|n| n.expand(elem_len));
    let src_elem = field_or_fallback(
        source_list_elem(source_field),
        "item",
        fsl.values().data_type(),
        true,
    );
    let mut values =
        walk_arrow_array(fsl.values(), &src_elem, tf, expanded.as_ref(), cfg, leaf_fn)?;
    let mut fsl_nulls = if cfg.compact_inactive_buffers {
        eff.clone()
    } else {
        fsl.nulls().cloned()
    };

    if cfg.mask_inactive
        && !tf.is_nullable()
        && let Some(vn) = values.logical_nulls().filter(|n| n.null_count() > 0)
    {
        let mut new_nulls = None::<NullBufferBuilder>;
        for i in 0..fsl.len() {
            let start = i * elem_len;
            let end = start + elem_len;
            let row_has_null = (start..end).any(|j| vn.is_null(j));
            if row_has_null && eff.as_ref().is_none_or(|n| n.is_valid(i)) {
                if !cfg.try_cast_bubble_up {
                    return Err(ArrowError::InvalidArgumentError(format!(
                        "Found unmasked nulls for non-nullable FixedSizeListArray field {:?}",
                        tf.name()
                    ))
                    .into());
                }
                let builder = new_nulls.get_or_insert_with(|| {
                    let mut b = NullBufferBuilder::new(fsl.len());
                    for k in 0..i {
                        b.append(fsl_nulls.as_ref().is_none_or(|n| n.is_valid(k)));
                    }
                    b
                });
                builder.append_null();
            } else if let Some(builder) = new_nulls.as_mut() {
                builder.append(fsl_nulls.as_ref().is_none_or(|n| n.is_valid(i)));
            }
        }
        if let Some(mut builder) = new_nulls {
            fsl_nulls = builder.finish();
        }
        let unmasked_by_self = match fsl_nulls.as_ref() {
            None => true,
            Some(fn_buf) => !fn_buf.expand(elem_len).contains(&vn),
        };
        if unmasked_by_self {
            values = fill_nulls_with_placeholder(values)?;
        }
    }

    Ok(Arc::new(FixedSizeListArray::try_new_with_length(
        Arc::clone(tf),
        dst_sz,
        values,
        fsl_nulls,
        fsl.len(),
    )?))
}

fn list_to_fixed_size_list_with_placeholder<O: OffsetSizeTrait>(
    list: &GenericListArray<O>,
    dst_tf: &FieldRef,
    dst_sz: i32,
    safe: bool,
) -> Result<ArrayRef> {
    let size_usize = usize::try_from(dst_sz).map_err(|_| {
        DataFusionError::ArrowError(
            Box::new(ArrowError::CastError(format!(
                "Cannot cast to FixedSizeList({dst_sz}): size must be non-negative"
            ))),
            None,
        )
    })?;
    let cap = list.len().checked_mul(size_usize).ok_or_else(|| {
        DataFusionError::ArrowError(
            Box::new(ArrowError::MemoryError(
                "fixed-size list capacity overflow".into(),
            )),
            None,
        )
    })?;
    let mut null_builder = NullBufferBuilder::new(list.len());
    let mut indices = Vec::with_capacity(cap);
    let offsets = list.offsets();
    for idx in 0..list.len() {
        let start = offsets.get(idx).map_or(0, |o| o.as_usize());
        let end = offsets.get(idx + 1).map_or(start, |o| o.as_usize());
        let len = end.saturating_sub(start);
        if list.is_null(idx) {
            null_builder.append_null();
            indices.extend(std::iter::repeat_n((1usize, 0usize), size_usize));
        } else if len != size_usize {
            if safe {
                null_builder.append_null();
                indices.extend(std::iter::repeat_n((1usize, 0usize), size_usize));
            } else {
                return Err(DataFusionError::ArrowError(
                    Box::new(ArrowError::CastError(format!(
                        "Cannot cast to FixedSizeList({dst_sz}): value at index {idx} has length {len}"
                    ))),
                    None,
                ));
            }
        } else {
            null_builder.append_non_null();
            indices.extend((start..end).map(|j| (0usize, j)));
        }
    }
    let values = if size_usize == 0 || list.is_empty() {
        new_empty_array(dst_tf.data_type())
    } else {
        let placeholder = placeholder_array(dst_tf.data_type(), 1)?;
        interleave(&[list.values().as_ref(), placeholder.as_ref()], &indices)?
    };
    Ok(Arc::new(FixedSizeListArray::try_new_with_length(
        Arc::clone(dst_tf),
        dst_sz,
        values,
        null_builder.finish(),
        list.len(),
    )?))
}

fn walk_cross_shell_list<F>(
    array: &ArrayRef,
    source_field: &Field,
    target_field: &Field,
    tf: &FieldRef,
    active_mask: Option<&NullBuffer>,
    cfg: WalkConfig<'_>,
    leaf_fn: &mut F,
) -> Result<ArrayRef>
where
    F: FnMut(&ArrayRef, &Field, &Field, Option<&NullBuffer>) -> Result<Option<ArrayRef>>,
{
    if let (DataType::FixedSizeList(_, src_sz), DataType::FixedSizeList(_, dst_sz)) =
        (array.data_type(), target_field.data_type())
        && src_sz != dst_sz
    {
        return Err(ArrowError::InvalidArgumentError(
            "cannot cast fixed-size-list to fixed-size-list with different size".into(),
        )
        .into());
    }

    let mut walked = match array.data_type() {
        DataType::ListView(_) => walk_list_view_to_list::<i32, _>(
            array,
            source_list_elem(source_field),
            tf,
            active_mask,
            cfg,
            leaf_fn,
        )?,
        DataType::LargeListView(_) => walk_list_view_to_list::<i64, _>(
            array,
            source_list_elem(source_field),
            tf,
            active_mask,
            cfg,
            leaf_fn,
        )?,
        DataType::List(_) => {
            let same = Field::new(
                target_field.name(),
                DataType::List(Arc::clone(tf)),
                target_field.is_nullable(),
            );
            walk_arrow_array(array, source_field, &same, active_mask, cfg, leaf_fn)?
        }
        DataType::LargeList(_) => {
            let same = Field::new(
                target_field.name(),
                DataType::LargeList(Arc::clone(tf)),
                target_field.is_nullable(),
            );
            walk_arrow_array(array, source_field, &same, active_mask, cfg, leaf_fn)?
        }
        DataType::FixedSizeList(_, src_sz) => {
            let same = Field::new(
                target_field.name(),
                DataType::FixedSizeList(Arc::clone(tf), *src_sz),
                target_field.is_nullable(),
            );
            walk_arrow_array(array, source_field, &same, active_mask, cfg, leaf_fn)?
        }
        other => {
            return Err(DataFusionError::Internal(format!(
                "Unexpected non-list source type in cross-shell list walk: {other}"
            )));
        }
    };

    if walked.data_type() == target_field.data_type() {
        return Ok(walked);
    }

    if let DataType::FixedSizeList(dst_tf, dst_sz) = target_field.data_type() {
        if cfg.mask_inactive
            && let Some(active) = active_mask.filter(|n| n.null_count() > 0)
        {
            walked = mask_inactive_slots(&walked, active)?;
        }
        if !can_take_null_indices(dst_tf.data_type()) {
            return match walked.data_type() {
                DataType::List(_) => {
                    let list = walked.as_list_opt::<i32>().ok_or_else(|| {
                        DataFusionError::Internal("Failed to downcast ListArray".to_string())
                    })?;
                    list_to_fixed_size_list_with_placeholder(
                        list,
                        dst_tf,
                        *dst_sz,
                        cfg.cast_options.safe,
                    )
                }
                DataType::LargeList(_) => {
                    let list = walked.as_list_opt::<i64>().ok_or_else(|| {
                        DataFusionError::Internal("Failed to downcast LargeListArray".to_string())
                    })?;
                    list_to_fixed_size_list_with_placeholder(
                        list,
                        dst_tf,
                        *dst_sz,
                        cfg.cast_options.safe,
                    )
                }
                _ => Ok(cast_with_options(
                    &walked,
                    target_field.data_type(),
                    cfg.cast_options,
                )?),
            };
        }
    }

    Ok(cast_with_options(
        &walked,
        target_field.data_type(),
        cfg.cast_options,
    )?)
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
    let source_fields = match source_field.data_type() {
        DataType::Struct(fields) if fields.len() == s.num_columns() => fields,
        _ => s.fields(),
    };

    let use_positional = cfg
        .struct_matching
        .uses_positional(source_fields, target_fields);

    if use_positional && s.num_columns() != target_fields.len() {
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

    let mut children = target_fields
        .iter()
        .enumerate()
        .map(|(i, tf)| {
            if use_positional {
                let c = s.columns().get(i).ok_or_else(|| {
                    DataFusionError::Internal(format!(
                        "Struct source column index {i} out of bounds for {} columns",
                        s.num_columns()
                    ))
                })?;
                let sf = field_or_fallback(
                    source_fields.get(i).map(Arc::as_ref),
                    tf.name(),
                    c.data_type(),
                    true,
                );
                walk_arrow_array(c, &sf, tf, child_nulls.as_ref(), cfg, leaf_fn)
            } else {
                let matched_idx = cfg
                    .struct_matching
                    .find_source_field_index(source_fields, tf.name());
                if let Some(src_idx) = matched_idx
                    && let Some(c) = s.columns().get(src_idx)
                {
                    let sf = field_or_fallback(
                        source_fields.get(src_idx).map(Arc::as_ref),
                        tf.name(),
                        c.data_type(),
                        true,
                    );
                    walk_arrow_array(c, &sf, tf, child_nulls.as_ref(), cfg, leaf_fn)
                } else if tf.is_nullable() {
                    try_new_null_array(tf.data_type(), s.len())
                } else {
                    Err(DataFusionError::Plan(format!(
                        "Missing required field '{}' in nested struct",
                        tf.name()
                    )))
                }
            }
        })
        .collect::<Result<Vec<_>>>()?;

    let mut struct_nulls = if cfg.compact_inactive_buffers {
        child_nulls.clone()
    } else {
        s.nulls().cloned()
    };
    if cfg.mask_inactive {
        for (tf, child) in target_fields.iter().zip(children.iter_mut()) {
            if !tf.is_nullable()
                && let Some(cn) = child.logical_nulls().filter(|n| n.null_count() > 0)
            {
                let has_active_nulls = match child_nulls.as_ref() {
                    None => true,
                    Some(eff) => !eff.contains(&cn),
                };
                if has_active_nulls {
                    if cfg.try_cast_bubble_up {
                        struct_nulls = NullBuffer::union(struct_nulls.as_ref(), Some(&cn));
                    } else {
                        return Err(ArrowError::InvalidArgumentError(format!(
                            "Found unmasked nulls for non-nullable StructArray field {:?}",
                            tf.name()
                        ))
                        .into());
                    }
                }
                let unmasked_by_self = match struct_nulls.as_ref() {
                    None => true,
                    Some(sn) => !sn.contains(&cn),
                };
                if unmasked_by_self {
                    *child = fill_nulls_with_placeholder(Arc::clone(child))?;
                }
            }
        }
    }

    Ok(Arc::new(StructArray::try_new_with_length(
        target_fields.clone(),
        children,
        struct_nulls,
        s.len(),
    )?))
}

fn compact_rows_with_child_nulls<O: OffsetSizeTrait>(
    len: usize,
    offsets: &OffsetBuffer<O>,
    parent_nulls: Option<&NullBuffer>,
    values: &ArrayRef,
    has_disallowed_null: impl Fn(usize) -> bool,
) -> Result<(ArrayRef, OffsetBuffer<O>, Option<NullBuffer>)> {
    let mut null_builder = NullBufferBuilder::new(len);
    let mut lengths = Vec::with_capacity(len);
    let mut slice_ranges: Vec<(usize, usize)> = Vec::new();
    for i in 0..len {
        if parent_nulls.is_some_and(|n| n.is_null(i)) {
            null_builder.append_null();
            lengths.push(0);
            continue;
        }
        let s = offsets.get(i).map_or(0, |o| o.as_usize());
        let e = offsets.get(i + 1).map_or(s, |o| o.as_usize());
        if (s..e).any(&has_disallowed_null) {
            null_builder.append_null();
            lengths.push(0);
        } else {
            null_builder.append_non_null();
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
    let compacted = concat_slice_ranges(values, slice_ranges)?;
    Ok((compacted, new_offsets, null_builder.finish()))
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
    let needs_null_cleanup =
        cfg.mask_inactive || (!target_elem.is_nullable() && list.values().data_type().is_null());
    let (active_values, mut offsets) = prepare_list_values_and_offsets(
        list.offsets(),
        list.values(),
        eff.as_ref(),
        needs_null_cleanup,
    )?;
    let src_elem = field_or_fallback(source_elem, "item", active_values.data_type(), true);
    let mut converted =
        walk_arrow_array(&active_values, &src_elem, target_elem, None, cfg, leaf_fn)?;
    let mut list_nulls = list.nulls().cloned();

    if cfg.try_cast_bubble_up
        && !target_elem.is_nullable()
        && let Some(cn) = converted.logical_nulls().filter(|n| n.null_count() > 0)
    {
        (converted, offsets, list_nulls) = compact_rows_with_child_nulls(
            list.len(),
            &offsets,
            list_nulls.as_ref(),
            &converted,
            |j| cn.is_null(j),
        )?;
    }

    Ok(Arc::new(GenericListArray::<O>::try_new(
        Arc::clone(target_elem),
        offsets,
        converted,
        list_nulls,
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
    let mut new_offsets = try_offsets_from_lengths::<O>(&lengths)?;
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
    let mut converted = walk_arrow_array(&gathered, &src_elem, target_elem, None, cfg, leaf_fn)?;
    let mut list_nulls = lv.nulls().cloned();

    if cfg.try_cast_bubble_up
        && !target_elem.is_nullable()
        && let Some(cn) = converted.logical_nulls().filter(|n| n.null_count() > 0)
    {
        (converted, new_offsets, list_nulls) = compact_rows_with_child_nulls(
            lv.len(),
            &new_offsets,
            list_nulls.as_ref(),
            &converted,
            |j| cn.is_null(j),
        )?;
    }

    Ok(Arc::new(GenericListArray::<O>::try_new(
        Arc::clone(target_elem),
        new_offsets,
        converted,
        list_nulls,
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
    let eff = NullBuffer::union(active_mask, lv.nulls());
    let (mut adj_offsets, mut out_sizes, sliced_values, child_mask) = if cfg
        .compact_inactive_buffers
    {
        let mut new_offsets = Vec::with_capacity(lv.len());
        let mut new_sizes = Vec::with_capacity(lv.len());
        let mut gather_indices = Vec::new();
        let values_len = values.len();
        for (i, (&offset, &size)) in offsets.iter().zip(sizes.iter()).enumerate() {
            if eff.as_ref().is_none_or(|n| n.is_valid(i)) {
                let off = offset.as_usize();
                let sz = size.as_usize();
                let cur = O::from_usize(gather_indices.len()).ok_or_else(|| {
                    DataFusionError::Internal("ListView compacted offset overflow".to_string())
                })?;
                let slice_end = off.checked_add(sz).ok_or_else(|| {
                    DataFusionError::Internal("ListView offset + size overflow".to_string())
                })?;
                if slice_end > values_len {
                    return Err(DataFusionError::Internal(format!(
                        "ListView slice {off}..{slice_end} exceeds values length {values_len}"
                    )));
                }
                new_offsets.push(cur);
                new_sizes.push(size);
                gather_indices.extend((off..slice_end).map(|j| j as u64));
            } else {
                new_offsets.push(O::zero());
                new_sizes.push(O::zero());
            }
        }
        let compacted = take(values.as_ref(), &UInt64Array::from(gather_indices), None)?;
        (
            ScalarBuffer::from(new_offsets),
            ScalarBuffer::from(new_sizes),
            compacted,
            None,
        )
    } else {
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
                            DataFusionError::Internal(
                                "ListView rebased offset underflow".to_string(),
                            )
                        })?;
                        O::from_usize(rel).ok_or_else(|| {
                            DataFusionError::Internal(
                                "ListView rebased offset overflow".to_string(),
                            )
                        })
                    } else {
                        Ok(O::zero())
                    }
                })
                .collect::<Result<ScalarBuffer<O>>>()?;
            (adjusted, values.slice(start, end.saturating_sub(start)))
        };
        let child_mask = if cfg.mask_inactive && !sliced_values.is_empty() {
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
        (adj_offsets, sizes.clone(), sliced_values, child_mask)
    };
    let src_elem = field_or_fallback(source_elem, "item", sliced_values.data_type(), true);
    let mut converted = walk_arrow_array(
        &sliced_values,
        &src_elem,
        target_elem,
        child_mask.as_ref(),
        cfg,
        leaf_fn,
    )?;
    let mut lv_nulls = lv.nulls().cloned();

    if cfg.mask_inactive
        && !target_elem.is_nullable()
        && let Some(cn) = converted.logical_nulls().filter(|n| n.null_count() > 0)
    {
        let mut null_builder = NullBufferBuilder::new(lv.len());
        let mut new_offsets_vec = Vec::with_capacity(lv.len());
        let mut new_sizes_vec = Vec::with_capacity(lv.len());
        let mut any_bubbled = false;
        for (i, (&off_o, &sz_o)) in adj_offsets.iter().zip(out_sizes.iter()).enumerate() {
            if lv_nulls.as_ref().is_some_and(|n| n.is_null(i)) {
                null_builder.append_null();
                new_offsets_vec.push(O::zero());
                new_sizes_vec.push(O::zero());
                continue;
            }
            let off = off_o.as_usize();
            let sz = sz_o.as_usize();
            let has_null = eff.as_ref().is_none_or(|n| n.is_valid(i))
                && (off..off.saturating_add(sz).min(converted.len())).any(|j| cn.is_null(j));
            if has_null {
                if !cfg.try_cast_bubble_up {
                    return Err(ArrowError::InvalidArgumentError(format!(
                        "Found unmasked nulls for non-nullable {}ListViewArray field {:?}",
                        O::PREFIX,
                        target_elem.name()
                    ))
                    .into());
                }
                any_bubbled = true;
                null_builder.append_null();
                new_offsets_vec.push(O::zero());
                new_sizes_vec.push(O::zero());
            } else {
                null_builder.append_non_null();
                new_offsets_vec.push(off_o);
                new_sizes_vec.push(sz_o);
            }
        }
        if any_bubbled {
            adj_offsets = ScalarBuffer::from(new_offsets_vec);
            out_sizes = ScalarBuffer::from(new_sizes_vec);
            lv_nulls = null_builder.finish();
        }
        converted = fill_nulls_with_placeholder(converted)?;
    }

    Ok(Arc::new(GenericListViewArray::<O>::try_new(
        Arc::clone(target_elem),
        adj_offsets,
        out_sizes,
        converted,
        lv_nulls,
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
    let needs_null_cleanup = cfg.mask_inactive
        || matches!(
            map.entries().data_type(),
            DataType::Struct(kv) if kv.first().is_some_and(|k| k.data_type().is_null())
        );
    let (active_entries, mut offsets) = prepare_list_values_and_offsets(
        map.offsets(),
        &entries_arr,
        eff.as_ref(),
        needs_null_cleanup,
    )?;
    let src_entries =
        field_or_fallback(source_entries, "entries", active_entries.data_type(), false);
    let mut map_nulls = map.nulls().cloned();

    let converted = if let (DataType::Struct(src_kv), DataType::Struct(dst_kv)) =
        (src_entries.data_type(), target_entries.data_type())
        && let ([src_k, src_v], [dst_k, dst_v]) = (src_kv.as_ref(), dst_kv.as_ref())
    {
        let entries_struct = active_entries.as_struct_opt().ok_or_else(|| {
            DataFusionError::Internal("Map entries must be StructArray".to_string())
        })?;
        let raw_k = entries_struct.columns().first().ok_or_else(|| {
            DataFusionError::Internal("Map entries missing key column".to_string())
        })?;
        let raw_v = entries_struct.columns().get(1).ok_or_else(|| {
            DataFusionError::Internal("Map entries missing value column".to_string())
        })?;
        let mut k_col = walk_arrow_array(raw_k, src_k, dst_k, None, cfg, leaf_fn)?;
        let mut v_col = walk_arrow_array(raw_v, src_v, dst_v, None, cfg, leaf_fn)?;

        let k_nulls = (!dst_k.is_nullable())
            .then(|| k_col.logical_nulls())
            .flatten()
            .filter(|n| n.null_count() > 0);
        let v_nulls = (!dst_v.is_nullable())
            .then(|| v_col.logical_nulls())
            .flatten()
            .filter(|n| n.null_count() > 0);
        if k_nulls.is_some() || v_nulls.is_some() {
            if cfg.try_cast_bubble_up {
                let mut null_builder = NullBufferBuilder::new(map.len());
                let mut lengths = Vec::with_capacity(map.len());
                let mut slice_ranges: Vec<(usize, usize)> = Vec::new();
                for i in 0..map.len() {
                    if map_nulls.as_ref().is_some_and(|n| n.is_null(i)) {
                        null_builder.append_null();
                        lengths.push(0);
                        continue;
                    }
                    let s = offsets.get(i).map_or(0, |o| o.as_usize());
                    let e = offsets.get(i + 1).map_or(s, |o| o.as_usize());
                    let bad = (s..e).any(|j| {
                        k_nulls.as_ref().is_some_and(|n| n.is_null(j))
                            || v_nulls.as_ref().is_some_and(|n| n.is_null(j))
                    });
                    if bad {
                        null_builder.append_null();
                        lengths.push(0);
                    } else {
                        null_builder.append_non_null();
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
                offsets = try_offsets_from_lengths::<i32>(&lengths)?;
                k_col = concat_slice_ranges(&k_col, slice_ranges.clone())?;
                v_col = concat_slice_ranges(&v_col, slice_ranges)?;
                map_nulls = null_builder.finish();
            } else if k_nulls.is_some() {
                return Err(DataFusionError::Execution(
                    "[NULL_MAP_KEY] Cannot use null as map key.".to_string(),
                ));
            }
        }

        let entry_len = k_col.len();
        Arc::new(StructArray::try_new_with_length(
            dst_kv.clone(),
            vec![k_col, v_col],
            None,
            entry_len,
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
        map_nulls,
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
        let child_mask = if cfg.mask_inactive && !child.is_empty() {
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
        let mut converted =
            walk_arrow_array(child, &src_child, tf, child_mask.as_ref(), cfg, leaf_fn)?;
        if cfg.mask_inactive
            && !tf.is_nullable()
            && let Some(cn) = converted.logical_nulls().filter(|n| n.null_count() > 0)
        {
            let has_active_nulls = match child_mask.as_ref() {
                None => true,
                Some(mask) => !mask.contains(&cn),
            };
            if has_active_nulls {
                return Err(ArrowError::InvalidArgumentError(format!(
                    "Found unmasked nulls for non-nullable UnionArray field {:?}",
                    tf.name()
                ))
                .into());
            }
            converted = fill_nulls_with_placeholder(converted)?;
        }
        children.push(converted);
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
    let (active_runs, expand_indices) =
        scan_run_array_runs(run_array, active_mask, preserve_dst.is_none())?;
    if logical_len == 0 && preserve_dst.is_none() {
        return Ok(new_empty_array(target_field.data_type()));
    }
    let active_values = run_array.values_slice();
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
    if preserve_dst.is_none()
        && target_needs_narrow_ree_for_take(
            target_field.data_type(),
            active_values.as_ref(),
            logical_len,
            cfg.struct_matching,
        )
    {
        let take_src = make_take_safe(&active_values, false, logical_len)?;
        let idx_array = Int32Array::from(expand_indices.unwrap_or_default());
        let unpacked = take(take_src.as_ref(), &idx_array, None)?;
        let unpacked_source = if unpacked.data_type() == val_source.data_type() {
            val_source
        } else {
            Cow::Owned(
                val_source
                    .into_owned()
                    .with_data_type(unpacked.data_type().clone()),
            )
        };
        return walk_arrow_array(
            &unpacked,
            &unpacked_source,
            target_field,
            active_mask,
            cfg,
            leaf_fn,
        );
    }
    let mut converted = walk_arrow_array(
        &active_values,
        &val_source,
        val_target,
        active_runs.as_ref(),
        cfg,
        leaf_fn,
    )?;

    if let Some((dst_re, dst_v)) = preserve_dst {
        if cfg.mask_inactive
            && !dst_v.is_nullable()
            && let Some(cn) = converted.logical_nulls().filter(|n| n.null_count() > 0)
        {
            let has_active_nulls = match active_runs.as_ref() {
                None => true,
                Some(mask) => !mask.contains(&cn),
            };
            if has_active_nulls {
                return Err(ArrowError::InvalidArgumentError(format!(
                    "Found unmasked nulls for non-nullable RunEndEncoded field {:?}",
                    dst_v.name()
                ))
                .into());
            }
            converted = fill_nulls_with_placeholder(converted)?;
        }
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
        let take_src = make_take_safe(&converted, false, logical_len)?;
        let idx_array = Int32Array::from(expand_indices.unwrap_or_default());
        let unpacked = take(take_src.as_ref(), &idx_array, None)?;
        if cfg.mask_inactive
            && let Some(active) = active_mask.filter(|n| n.null_count() > 0)
        {
            if cfg.compact_inactive_buffers {
                return mask_inactive_slots(&unpacked, active);
            }
            if !target_field.is_nullable() {
                return strip_inactive_only_nulls_for_non_nullable_leaf(unpacked, active);
            }
        }
        Ok(unpacked)
    }
}
