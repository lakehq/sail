// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayData, ArrayRef, AsArray, DictionaryArray, FixedSizeListArray, GenericListArray,
    GenericListViewArray, Int32Array, MapArray, NullBufferBuilder, OffsetSizeTrait, PrimitiveArray,
    RecordBatch, RecordBatchOptions, RunArray, StructArray, UnionArray, downcast_dictionary_array,
    make_array, new_empty_array,
};
use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
use datafusion::arrow::compute::{CastOptions, cast_with_options, take};
use datafusion::arrow::datatypes::{
    ArrowNativeType, ArrowPrimitiveType, ArrowTimestampType, DataType, Date32Type, Date64Type,
    DurationMicrosecondType, DurationMillisecondType, DurationNanosecondType, DurationSecondType,
    Field, FieldRef, Fields, Int16Type, Int32Type, Int64Type, IntervalDayTimeType, IntervalUnit,
    RunEndIndexType, Schema, Time64MicrosecondType, TimeUnit, TimestampMicrosecondType,
    TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType, UnionFields, UnionMode,
};
use datafusion::arrow::error::ArrowError;
use datafusion_common::{DataFusionError, Result};
use sail_common::datetime::timezone::SparkTimeZone;

/// Options controlling recursive container transformation in [`map_arrow_array`].
#[derive(Clone, Debug, Default)]
pub struct MapArrayOptions {
    pub cast_options: CastOptions<'static>,
    /// Mask inactive child slots before fallible leaf transformations.
    pub mask_inactive_slots: bool,
    /// Also mask inactive slots when a child's source and target `DataType` are identical.
    pub mask_same_type: bool,
    /// Match `Struct` fields by name when source and target share the same set of unique field
    /// names in a different order (falling back to positional matching otherwise). `Map` entry
    /// structs are always matched positionally (key at index 0, value at index 1).
    pub match_struct_fields_by_name: bool,
}

impl MapArrayOptions {
    pub fn strict_masked() -> Self {
        Self {
            cast_options: CastOptions {
                safe: false,
                ..Default::default()
            },
            mask_inactive_slots: true,
            mask_same_type: false,
            match_struct_fields_by_name: false,
        }
    }
}

/// Returns `Some(indices)` mapping each target struct field index `i` to its matching source
/// field index `indices[i]` when `source_fields` and `target_fields` have the same length and
/// contain the exact same set of unique field names in a different order (a non-identity
/// permutation).
///
/// Returns `None` when field names already align positionally, lengths differ, either struct has
/// duplicate field names, or the field-name sets do not match (such as explicit SQL
/// `CAST(struct<x, y> AS struct<a, b>)`). Callers fall back to positional matching whenever this
/// returns `None`.
pub fn match_reordered_struct_fields(
    source_fields: &[FieldRef],
    target_fields: &[FieldRef],
) -> Option<Vec<usize>> {
    if source_fields.len() != target_fields.len() || source_fields.len() < 2 {
        return None;
    }
    if source_fields
        .iter()
        .zip(target_fields.iter())
        .all(|(s, t)| s.name() == t.name())
    {
        return None;
    }
    let mut source_by_name: HashMap<&str, usize> = HashMap::with_capacity(source_fields.len());
    for (idx, field) in source_fields.iter().enumerate() {
        if source_by_name.insert(field.name().as_str(), idx).is_some() {
            return None;
        }
    }
    let mut seen_target: HashSet<&str> = HashSet::with_capacity(target_fields.len());
    let mut mapping = Vec::with_capacity(target_fields.len());
    for target in target_fields.iter() {
        let name = target.name().as_str();
        if !seen_target.insert(name) {
            return None;
        }
        let &src_idx = source_by_name.get(name)?;
        mapping.push(src_idx);
    }
    Some(mapping)
}

/// Returns `true` when `lhs` and `rhs` have equal physical Arrow types
/// ([`DataType::equals_datatype`]) and contain no nested `Struct` pair whose unique field names
/// are a non-identity permutation of each other ([`match_reordered_struct_fields`]).
///
/// `Map` entry structs are compared positionally (key at index 0, value at index 1) while structs
/// nested inside map keys or values are checked by name.
pub fn equals_datatype_aligned(lhs: &DataType, rhs: &DataType) -> bool {
    lhs.equals_datatype(rhs) && has_aligned_struct_fields(lhs, rhs)
}

fn has_aligned_struct_fields(lhs: &DataType, rhs: &DataType) -> bool {
    match (lhs, rhs) {
        (DataType::Struct(lf), DataType::Struct(rf)) => {
            match_reordered_struct_fields(lf, rf).is_none()
                && lf
                    .iter()
                    .zip(rf.iter())
                    .all(|(l, r)| has_aligned_struct_fields(l.data_type(), r.data_type()))
        }
        (DataType::List(l), DataType::List(r))
        | (DataType::LargeList(l), DataType::LargeList(r))
        | (DataType::FixedSizeList(l, _), DataType::FixedSizeList(r, _))
        | (DataType::ListView(l), DataType::ListView(r))
        | (DataType::LargeListView(l), DataType::LargeListView(r)) => {
            has_aligned_struct_fields(l.data_type(), r.data_type())
        }
        (DataType::Map(l, _), DataType::Map(r, _)) => match (l.data_type(), r.data_type()) {
            (DataType::Struct(lf), DataType::Struct(rf)) => {
                lf.len() == rf.len()
                    && lf
                        .iter()
                        .zip(rf.iter())
                        .all(|(l, r)| has_aligned_struct_fields(l.data_type(), r.data_type()))
            }
            (lt, rt) => has_aligned_struct_fields(lt, rt),
        },
        // Arrow cannot cast `Union -> Union` and Sail has no `(Union, Union)` coercion fallback,
        // so defer `Union` pairs to `DataType::equals_datatype`.
        (DataType::Union(_, _), DataType::Union(_, _)) => true,
        (DataType::Dictionary(_, lv), DataType::Dictionary(_, rv)) => {
            has_aligned_struct_fields(lv, rv)
        }
        (DataType::RunEndEncoded(_, lv), DataType::RunEndEncoded(_, rv)) => {
            has_aligned_struct_fields(lv.data_type(), rv.data_type())
        }
        _ => true,
    }
}

/// Direction for [`shift_timestamp_array_ticks`].
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum TimestampShiftDirection {
    UtcToLocal,
    LocalToUtc,
}

/// Returns `true` when `src` can be transformed to `dst` via zero-copy metadata/label
/// relabeling alone (never narrowing nullability or modifying any underlying data buffer).
pub fn can_relabel_zero_copy(src: &DataType, dst: &DataType) -> bool {
    if src == dst {
        return true;
    }
    let field_ok = |a: &FieldRef, b: &FieldRef| {
        (!a.is_nullable() || b.is_nullable()) && can_relabel_zero_copy(a.data_type(), b.data_type())
    };
    match (src, dst) {
        (DataType::Timestamp(u1, tz1), DataType::Timestamp(u2, tz2)) => {
            u1 == u2 && tz1.is_some() == tz2.is_some()
        }
        (DataType::List(a), DataType::List(b))
        | (DataType::LargeList(a), DataType::LargeList(b))
        | (DataType::ListView(a), DataType::ListView(b))
        | (DataType::LargeListView(a), DataType::LargeListView(b)) => field_ok(a, b),
        (DataType::FixedSizeList(a, s1), DataType::FixedSizeList(b, s2)) => {
            s1 == s2 && field_ok(a, b)
        }
        (DataType::Struct(a), DataType::Struct(b)) => {
            a.len() == b.len() && a.iter().zip(b.iter()).all(|(fa, fb)| field_ok(fa, fb))
        }
        (DataType::Map(a, s1), DataType::Map(b, s2)) => s1 == s2 && field_ok(a, b),
        (DataType::Union(a, m1), DataType::Union(b, m2)) => {
            m1 == m2
                && a.len() == b.len()
                && a.iter()
                    .zip(b.iter())
                    .all(|((id1, fa), (id2, fb))| id1 == id2 && field_ok(fa, fb))
        }
        (DataType::Dictionary(k1, v1), DataType::Dictionary(k2, v2)) => {
            k1 == k2 && can_relabel_zero_copy(v1, v2)
        }
        (DataType::RunEndEncoded(r1, v1), DataType::RunEndEncoded(r2, v2)) => {
            r1.data_type() == r2.data_type() && field_ok(v1, v2)
        }
        _ => false,
    }
}

/// Zero-copy recursive relabeling of an [`ArrayData`] to `target_type` across all 10 Arrow
/// container/encoding types.
pub fn relabel_array_data(data: ArrayData, target_type: DataType) -> Result<ArrayData> {
    if data.data_type() == &target_type {
        return Ok(data);
    }
    let child_targets: Vec<DataType> = match &target_type {
        DataType::Struct(fields) => fields.iter().map(|f| f.data_type().clone()).collect(),
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::FixedSizeList(f, _)
        | DataType::ListView(f)
        | DataType::LargeListView(f)
        | DataType::Map(f, _) => vec![f.data_type().clone()],
        DataType::Union(fields, _) => fields.iter().map(|(_, f)| f.data_type().clone()).collect(),
        DataType::Dictionary(_, v) => vec![v.as_ref().clone()],
        DataType::RunEndEncoded(re, v) => vec![re.data_type().clone(), v.data_type().clone()],
        _ => Vec::new(),
    };
    if data.child_data().len() != child_targets.len() {
        return Err(DataFusionError::Internal(format!(
            "Cannot relabel {} ({} children) to {} ({} children)",
            data.data_type(),
            data.child_data().len(),
            target_type,
            child_targets.len()
        )));
    }
    let children = data
        .child_data()
        .iter()
        .zip(child_targets)
        .map(|(child, dt)| relabel_array_data(child.clone(), dt))
        .collect::<Result<Vec<_>>>()?;
    Ok(data
        .into_builder()
        .data_type(target_type)
        .child_data(children)
        .build()?)
}

/// Zero-copy recursive relabeling of an [`ArrayRef`] to `target_type`.
pub fn relabel_array(array: &ArrayRef, target_type: &DataType) -> Result<ArrayRef> {
    if array.data_type() == target_type {
        return Ok(Arc::clone(array));
    }
    Ok(make_array(relabel_array_data(
        array.to_data(),
        target_type.clone(),
    )?))
}

/// Recursively relabels `DataType::Timestamp(unit, Some(_))` timezone strings to `tz` across all
/// 10 Arrow container/encoding types.
pub fn relabel_data_type_timestamps(data_type: &DataType, tz: &Arc<str>) -> DataType {
    let rf = |f: &FieldRef| relabel_field_timestamps(f, tz);
    match data_type {
        DataType::Timestamp(unit, Some(cur)) if cur.as_ref() != tz.as_ref() => {
            DataType::Timestamp(*unit, Some(Arc::clone(tz)))
        }
        DataType::List(f) => DataType::List(rf(f)),
        DataType::LargeList(f) => DataType::LargeList(rf(f)),
        DataType::FixedSizeList(f, size) => DataType::FixedSizeList(rf(f), *size),
        DataType::ListView(f) => DataType::ListView(rf(f)),
        DataType::LargeListView(f) => DataType::LargeListView(rf(f)),
        DataType::Struct(fields) => DataType::Struct(fields.iter().map(rf).collect()),
        DataType::Map(entries, sorted) => DataType::Map(rf(entries), *sorted),
        DataType::Dictionary(k, v) => {
            DataType::Dictionary(k.clone(), Box::new(relabel_data_type_timestamps(v, tz)))
        }
        DataType::RunEndEncoded(re, v) => DataType::RunEndEncoded(Arc::clone(re), rf(v)),
        DataType::Union(fields, mode) => {
            DataType::Union(fields.iter().map(|(id, f)| (id, rf(f))).collect(), *mode)
        }
        other => other.clone(),
    }
}

pub fn relabel_field_timestamps(field: &FieldRef, tz: &Arc<str>) -> FieldRef {
    let new_dt = relabel_data_type_timestamps(field.data_type(), tz);
    if &new_dt == field.data_type() {
        Arc::clone(field)
    } else {
        Arc::new(field.as_ref().clone().with_data_type(new_dt))
    }
}

pub fn relabel_schema_timestamps(schema: &Schema, tz: &Arc<str>) -> Schema {
    Schema::new_with_metadata(
        schema
            .fields()
            .iter()
            .map(|f| relabel_field_timestamps(f, tz))
            .collect::<Vec<_>>(),
        schema.metadata().clone(),
    )
}

pub fn relabel_array_timestamps(array: &ArrayRef, tz: &Arc<str>) -> Result<ArrayRef> {
    relabel_array(array, &relabel_data_type_timestamps(array.data_type(), tz))
}

pub fn relabel_record_batch_timestamps(batch: &RecordBatch, tz: &Arc<str>) -> Result<RecordBatch> {
    let new_schema = Arc::new(relabel_schema_timestamps(batch.schema().as_ref(), tz));
    if new_schema.as_ref() == batch.schema().as_ref() {
        return Ok(batch.clone());
    }
    let columns = batch
        .columns()
        .iter()
        .map(|col| relabel_array_timestamps(col, tz))
        .collect::<Result<Vec<_>>>()?;
    Ok(RecordBatch::try_new_with_options(
        new_schema,
        columns,
        &RecordBatchOptions::default().with_row_count(Some(batch.num_rows())),
    )?)
}

#[inline]
pub const fn time_unit_downscale_divisor(from: TimeUnit, to: TimeUnit) -> Option<i64> {
    match (from, to) {
        (TimeUnit::Nanosecond, TimeUnit::Microsecond)
        | (TimeUnit::Microsecond, TimeUnit::Millisecond)
        | (TimeUnit::Millisecond, TimeUnit::Second) => Some(1_000),
        (TimeUnit::Nanosecond, TimeUnit::Millisecond)
        | (TimeUnit::Microsecond, TimeUnit::Second) => Some(1_000_000),
        (TimeUnit::Nanosecond, TimeUnit::Second) => Some(1_000_000_000),
        _ => None,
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

#[inline]
fn needs_euclid_downscale(src: &DataType, dst: &DataType) -> bool {
    match (src, dst) {
        (DataType::Timestamp(u1, tz1), DataType::Timestamp(u2, tz2)) => {
            tz1.is_some() == tz2.is_some() && time_unit_downscale_divisor(*u1, *u2).is_some()
        }
        (DataType::Date64, DataType::Date32) => true,
        _ => false,
    }
}

/// Euclidean floor downscaling strictly for epoch instants (`Timestamp` precision reduction within
/// the same `Some`/`None` timezone family, and `Date64 -> Date32`).
///
/// `Duration` is deliberately NOT handled here: durations are signed intervals that truncate
/// toward zero per Spark and Arrow semantics, handled natively by `arrow::compute::cast_with_options`.
pub fn downscale_temporal_euclid(
    src: &ArrayRef,
    target_type: &DataType,
    safe: bool,
) -> Result<Option<ArrayRef>> {
    match (src.data_type(), target_type) {
        (DataType::Timestamp(u1, tz1), DataType::Timestamp(u2, tz2))
            if tz1.is_some() == tz2.is_some() =>
        {
            let Some(d) = time_unit_downscale_divisor(*u1, *u2) else {
                return Ok(None);
            };
            let tz = tz2.clone();
            let out = match (u1, u2) {
                (TimeUnit::Nanosecond, TimeUnit::Microsecond) => {
                    downscale_ts::<TimestampNanosecondType, TimestampMicrosecondType>(src, d, tz)?
                }
                (TimeUnit::Nanosecond, TimeUnit::Millisecond) => {
                    downscale_ts::<TimestampNanosecondType, TimestampMillisecondType>(src, d, tz)?
                }
                (TimeUnit::Nanosecond, TimeUnit::Second) => {
                    downscale_ts::<TimestampNanosecondType, TimestampSecondType>(src, d, tz)?
                }
                (TimeUnit::Microsecond, TimeUnit::Millisecond) => {
                    downscale_ts::<TimestampMicrosecondType, TimestampMillisecondType>(src, d, tz)?
                }
                (TimeUnit::Microsecond, TimeUnit::Second) => {
                    downscale_ts::<TimestampMicrosecondType, TimestampSecondType>(src, d, tz)?
                }
                (TimeUnit::Millisecond, TimeUnit::Second) => {
                    downscale_ts::<TimestampMillisecondType, TimestampSecondType>(src, d, tz)?
                }
                _ => return Ok(None),
            };
            Ok(Some(out))
        }
        (DataType::Date64, DataType::Date32) => {
            let prim = src.as_primitive_opt::<Date64Type>().ok_or_else(|| {
                DataFusionError::Internal("Failed to downcast Date64Array".to_string())
            })?;
            let out: PrimitiveArray<Date32Type> = if safe {
                prim.unary_opt(|ms| i32::try_from(ms.div_euclid(86_400_000)).ok())
            } else {
                prim.try_unary(|ms| {
                    i32::try_from(ms.div_euclid(86_400_000)).map_err(|_| {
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

/// Casts `src` to `target_type` using `cast_options`, substituting Euclidean floor division for
/// `Timestamp` downscaling and `Date64 -> Date32` (including when wrapped in `Dictionary`) while
/// delegating all other casts (including `Duration` truncation-toward-zero) to Arrow cast.
pub fn cast_with_options_euclid(
    src: &ArrayRef,
    target_type: &DataType,
    cast_options: &CastOptions,
) -> Result<ArrayRef> {
    if src.data_type() == target_type {
        return Ok(Arc::clone(src));
    }
    if let Some(downscaled) = downscale_temporal_euclid(src, target_type, cast_options.safe)? {
        return Ok(downscaled);
    }
    match (src.data_type(), target_type) {
        (DataType::Dictionary(sk, sv), DataType::Dictionary(dk, dv))
            if sk == dk && needs_euclid_downscale(sv, dv) =>
        {
            downcast_dictionary_array! {
                src => {
                    let vals = cast_with_options_euclid(src.values(), dv, cast_options)?;
                    Ok(Arc::new(DictionaryArray::try_new(src.keys().clone(), vals)?))
                }
                other => Err(DataFusionError::Internal(format!("Not a DictionaryArray: {other}"))),
            }
        }
        (DataType::Dictionary(_, sv), dst)
            if !matches!(dst, DataType::Dictionary(_, _)) && needs_euclid_downscale(sv, dst) =>
        {
            downcast_dictionary_array! {
                src => {
                    if matches!(sv.as_ref(), DataType::Date64) {
                        let unpacked = take(src.values().as_ref(), src.keys(), None)?;
                        cast_with_options_euclid(&unpacked, dst, cast_options)
                    } else {
                        let vals = cast_with_options_euclid(src.values(), dst, cast_options)?;
                        Ok(take(vals.as_ref(), src.keys(), None)?)
                    }
                }
                other => Err(DataFusionError::Internal(format!("Not a DictionaryArray: {other}"))),
            }
        }
        _ => Ok(cast_with_options(src, target_type, cast_options)?),
    }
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

fn shift_typed_timestamps<T: ArrowTimestampType>(
    array: &ArrayRef,
    tz: SparkTimeZone,
    direction: TimestampShiftDirection,
    target_tz: Option<Arc<str>>,
    null_on_overflow: bool,
    active_mask: Option<&NullBuffer>,
) -> Result<ArrayRef> {
    let prim = array.as_primitive_opt::<T>().ok_or_else(|| {
        DataFusionError::Internal(format!(
            "Failed to downcast timestamp {}",
            array.data_type()
        ))
    })?;
    let masked_storage;
    let (effective, active_mask_applied) = if let Some(mask) = active_mask
        && mask.null_count() > 0
    {
        if mask.len() != prim.len() {
            return Err(DataFusionError::Internal(format!(
                "Active mask length {} != array length {}",
                mask.len(),
                prim.len()
            )));
        }
        masked_storage = PrimitiveArray::<T>::new(
            prim.values().clone(),
            NullBuffer::union(Some(mask), prim.nulls()),
        );
        (&masked_storage, Some(mask))
    } else {
        (prim, None)
    };
    let shifted = match direction {
        TimestampShiftDirection::UtcToLocal => {
            tz.utc_to_local_ticks_array(effective, null_on_overflow)
        }
        TimestampShiftDirection::LocalToUtc => {
            tz.local_to_utc_ticks_array(effective, null_on_overflow)
        }
    }
    .map_err(|e| DataFusionError::Execution(e.to_string()))?;
    let restored = if let Some(mask) = active_mask_applied {
        let nulls = if shifted.null_count() == effective.null_count() {
            prim.nulls().cloned()
        } else {
            let mut builder = NullBufferBuilder::new(prim.len());
            for i in 0..prim.len() {
                if mask.is_valid(i) {
                    builder.append(shifted.is_valid(i));
                } else {
                    builder.append(prim.is_valid(i));
                }
            }
            builder.finish()
        };
        PrimitiveArray::<T>::new(shifted.values().clone(), nulls)
    } else {
        shifted
    };
    Ok(Arc::new(restored.with_timezone_opt(target_tz)))
}

/// Shifts a `DataType::Timestamp` array's ticks between UTC and wall-clock time in `tz`, using
/// span caching and Arrow's `PrimitiveArray::try_unary` / `unary_opt`.
pub fn shift_timestamp_array_ticks(
    array: &ArrayRef,
    tz: SparkTimeZone,
    direction: TimestampShiftDirection,
    target_tz: Option<Arc<str>>,
    null_on_overflow: bool,
) -> Result<ArrayRef> {
    shift_timestamp_array_ticks_masked(array, tz, direction, target_tz, null_on_overflow, None)
}

/// Shifts a `DataType::Timestamp` array's ticks between UTC and wall-clock time in `tz`, skipping
/// inactive container child slots masked by `active_mask` without mutating the child's own null
/// bitmap on inactive rows.
pub fn shift_timestamp_array_ticks_masked(
    array: &ArrayRef,
    tz: SparkTimeZone,
    direction: TimestampShiftDirection,
    target_tz: Option<Arc<str>>,
    null_on_overflow: bool,
    active_mask: Option<&NullBuffer>,
) -> Result<ArrayRef> {
    let DataType::Timestamp(unit, _) = array.data_type() else {
        return Err(DataFusionError::Internal(format!(
            "Expected Timestamp array for tick shift, got {}",
            array.data_type()
        )));
    };
    if tz.is_fixed_zero_offset() {
        return relabel_array(array, &DataType::Timestamp(*unit, target_tz));
    }
    macro_rules! dispatch {
        ($t:ty) => {
            shift_typed_timestamps::<$t>(
                array,
                tz,
                direction,
                target_tz,
                null_on_overflow,
                active_mask,
            )
        };
    }
    match unit {
        TimeUnit::Second => dispatch!(TimestampSecondType),
        TimeUnit::Millisecond => dispatch!(TimestampMillisecondType),
        TimeUnit::Microsecond => dispatch!(TimestampMicrosecondType),
        TimeUnit::Nanosecond => dispatch!(TimestampNanosecondType),
    }
}

fn zero_inactive_primitive<T: ArrowPrimitiveType>(
    array: &ArrayRef,
    active: &NullBuffer,
) -> Result<PrimitiveArray<T>>
where
    T::Native: Default,
{
    let prim = array.as_primitive_opt::<T>().ok_or_else(|| {
        DataFusionError::Internal(format!(
            "Failed to downcast {} while masking inactive slots",
            array.data_type()
        ))
    })?;
    let values: ScalarBuffer<T::Native> = prim
        .values()
        .iter()
        .enumerate()
        .map(|(i, &v)| {
            if active.is_valid(i) {
                v
            } else {
                T::Native::default()
            }
        })
        .collect();
    Ok(PrimitiveArray::<T>::new(values, prim.nulls().cloned()))
}

/// Replaces raw values in inactive slots (where `active.is_null(i)`) with `0` WITHOUT mutating
/// `array.nulls()`. Safe for both nullable and non-nullable `Struct`, `FixedSizeList`, and `Union`
/// children so fallible conversions never overflow on unreferenced garbage slots and never inject
/// nulls into non-nullable children.
pub fn mask_primitive_inactive_slots(array: &ArrayRef, active: &NullBuffer) -> Result<ArrayRef> {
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
    match array.data_type() {
        DataType::Date64 => Ok(Arc::new(zero_inactive_primitive::<Date64Type>(
            array, active,
        )?)),
        DataType::Time64(TimeUnit::Microsecond) => Ok(Arc::new(zero_inactive_primitive::<
            Time64MicrosecondType,
        >(array, active)?)),
        DataType::Timestamp(TimeUnit::Second, tz) => Ok(Arc::new(
            zero_inactive_primitive::<TimestampSecondType>(array, active)?
                .with_timezone_opt(tz.clone()),
        )),
        DataType::Timestamp(TimeUnit::Millisecond, tz) => Ok(Arc::new(
            zero_inactive_primitive::<TimestampMillisecondType>(array, active)?
                .with_timezone_opt(tz.clone()),
        )),
        DataType::Timestamp(TimeUnit::Microsecond, tz) => Ok(Arc::new(
            zero_inactive_primitive::<TimestampMicrosecondType>(array, active)?
                .with_timezone_opt(tz.clone()),
        )),
        DataType::Timestamp(TimeUnit::Nanosecond, tz) => Ok(Arc::new(
            zero_inactive_primitive::<TimestampNanosecondType>(array, active)?
                .with_timezone_opt(tz.clone()),
        )),
        DataType::Duration(TimeUnit::Second) => Ok(Arc::new(zero_inactive_primitive::<
            DurationSecondType,
        >(array, active)?)),
        DataType::Duration(TimeUnit::Millisecond) => Ok(Arc::new(zero_inactive_primitive::<
            DurationMillisecondType,
        >(array, active)?)),
        DataType::Duration(TimeUnit::Microsecond) => Ok(Arc::new(zero_inactive_primitive::<
            DurationMicrosecondType,
        >(array, active)?)),
        DataType::Duration(TimeUnit::Nanosecond) => Ok(Arc::new(zero_inactive_primitive::<
            DurationNanosecondType,
        >(array, active)?)),
        DataType::Interval(IntervalUnit::DayTime) => Ok(Arc::new(zero_inactive_primitive::<
            IntervalDayTimeType,
        >(array, active)?)),
        _ => Ok(Arc::clone(array)),
    }
}

/// Recursively transforms `array` to `target_field` across all 10 Arrow container and encoding
/// types (`Struct`, `List`, `LargeList`, `FixedSizeList`, `ListView`, `LargeListView`, `Map`,
/// `Union`, `Dictionary`, `RunEndEncoded`).
pub fn map_arrow_array<F>(
    array: &ArrayRef,
    target_field: &Field,
    options: &MapArrayOptions,
    leaf_fn: &F,
) -> Result<ArrayRef>
where
    F: Fn(&ArrayRef, &Field, Option<&NullBuffer>) -> Result<Option<ArrayRef>>,
{
    map_arrow_array_impl(
        array,
        None,
        target_field,
        None,
        options,
        &|arr, _, tf, nulls| leaf_fn(arr, tf, nulls),
    )
}

/// Recursively transforms `array` from `source_field` to `target_field` across all 10 Arrow
/// container and encoding types, threading both the matching source field (preserving outer
/// metadata across `Dictionary` and `RunEndEncoded` wrappers) and target field to `leaf_fn`.
pub fn map_arrow_array_with_fields<F>(
    array: &ArrayRef,
    source_field: &Field,
    target_field: &Field,
    inherited_nulls: Option<&NullBuffer>,
    options: &MapArrayOptions,
    leaf_fn: &F,
) -> Result<ArrayRef>
where
    F: Fn(&ArrayRef, &Field, &Field, Option<&NullBuffer>) -> Result<Option<ArrayRef>>,
{
    map_arrow_array_impl(
        array,
        Some(source_field),
        target_field,
        inherited_nulls,
        options,
        &|arr, sf, tf, nulls| match sf {
            Some(src) => leaf_fn(arr, src, tf, nulls),
            None => {
                let fallback = Field::new("", arr.data_type().clone(), true);
                leaf_fn(arr, &fallback, tf, nulls)
            }
        },
    )
}

fn source_list_elem(source_field: Option<&Field>) -> Option<&Field> {
    match source_field?.data_type() {
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::FixedSizeList(f, _)
        | DataType::ListView(f)
        | DataType::LargeListView(f) => Some(f.as_ref()),
        _ => None,
    }
}

fn source_dict_value_field(source_field: Option<&Field>, fallback_dt: &DataType) -> Option<Field> {
    let sf = source_field?;
    let val_dt = match sf.data_type() {
        DataType::Dictionary(_, v) => v.as_ref(),
        _ => fallback_dt,
    };
    Some(Field::new("value", val_dt.clone(), sf.is_nullable()).with_metadata(sf.metadata().clone()))
}

fn merge_outer_field_metadata(outer: &Field, inner: &Field) -> Option<Field> {
    if outer.metadata().is_empty() {
        return None;
    }
    let mut meta = inner.metadata().clone();
    meta.extend(outer.metadata().iter().map(|(k, v)| (k.clone(), v.clone())));
    Some(inner.clone().with_metadata(meta))
}

fn map_arrow_array_impl<F>(
    array: &ArrayRef,
    source_field: Option<&Field>,
    target_field: &Field,
    inherited_nulls: Option<&NullBuffer>,
    options: &MapArrayOptions,
    leaf_fn: &F,
) -> Result<ArrayRef>
where
    F: Fn(&ArrayRef, Option<&Field>, &Field, Option<&NullBuffer>) -> Result<Option<ArrayRef>>,
{
    if let Some(mapped) = leaf_fn(array, source_field, target_field, inherited_nulls)? {
        return Ok(mapped);
    }

    match (array.data_type(), target_field.data_type()) {
        (DataType::Struct(_), DataType::Struct(target_fields)) => map_struct_array(
            array,
            source_field,
            target_fields,
            inherited_nulls,
            options,
            leaf_fn,
            options.match_struct_fields_by_name,
        ),
        (DataType::List(_), DataType::List(tf)) => map_generic_list::<i32, _>(
            array,
            source_list_elem(source_field),
            tf,
            inherited_nulls,
            options,
            leaf_fn,
        ),
        (DataType::LargeList(_), DataType::LargeList(tf)) => map_generic_list::<i64, _>(
            array,
            source_list_elem(source_field),
            tf,
            inherited_nulls,
            options,
            leaf_fn,
        ),
        (DataType::ListView(_), DataType::List(tf)) => map_list_view_to_list::<i32, _>(
            array,
            source_list_elem(source_field),
            tf,
            inherited_nulls,
            options,
            leaf_fn,
        ),
        (DataType::LargeListView(_), DataType::LargeList(tf)) => map_list_view_to_list::<i64, _>(
            array,
            source_list_elem(source_field),
            tf,
            inherited_nulls,
            options,
            leaf_fn,
        ),
        (DataType::ListView(_), DataType::ListView(tf)) => map_generic_list_view::<i32, _>(
            array,
            source_list_elem(source_field),
            tf,
            inherited_nulls,
            options,
            leaf_fn,
        ),
        (DataType::LargeListView(_), DataType::LargeListView(tf)) => {
            map_generic_list_view::<i64, _>(
                array,
                source_list_elem(source_field),
                tf,
                inherited_nulls,
                options,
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
            let eff = NullBuffer::union(inherited_nulls, fsl.nulls());
            let expanded = eff
                .as_ref()
                .filter(|n| options.mask_inactive_slots && n.null_count() > 0)
                .map(|n| n.expand(elem_len));
            let values = map_arrow_array_impl(
                fsl.values(),
                source_list_elem(source_field),
                tf,
                expanded.as_ref(),
                options,
                leaf_fn,
            )?;
            Ok(Arc::new(FixedSizeListArray::try_new_with_length(
                Arc::clone(tf),
                *dst_sz,
                values,
                fsl.nulls().cloned(),
                fsl.len(),
            )?))
        }
        (DataType::Map(_, _), DataType::Map(target_entries, sorted)) => {
            let source_entries = source_field.and_then(|sf| match sf.data_type() {
                DataType::Map(entries, _) => Some(entries.as_ref()),
                _ => None,
            });
            map_map_array(
                array,
                source_entries,
                target_entries,
                *sorted,
                inherited_nulls,
                options,
                leaf_fn,
            )
        }
        (DataType::Union(sf, sm), DataType::Union(tf, tm))
            if sm == tm
                && sf.len() == tf.len()
                && sf.iter().zip(tf.iter()).all(|((l, _), (r, _))| l == r) =>
        {
            let source_union_fields = source_field.and_then(|f| match f.data_type() {
                DataType::Union(fields, _) => Some(fields),
                _ => None,
            });
            map_union_array(
                array,
                *sm,
                source_union_fields,
                tf,
                inherited_nulls,
                options,
                leaf_fn,
            )
        }
        (DataType::Dictionary(sk, sv), DataType::Dictionary(dk, dv)) if sk == dk => {
            downcast_dictionary_array! {
                array => {
                    let val_target = Field::new("value", dv.as_ref().clone(), true)
                        .with_metadata(target_field.metadata().clone());
                    let val_source = source_dict_value_field(source_field, sv.as_ref());
                    let active_vals = if options.mask_inactive_slots
                        && !array.values().is_empty()
                        && (options.mask_same_type || array.values().data_type() != dv.as_ref())
                    {
                        let mut active = vec![false; array.values().len()];
                        let keys = array.keys();
                        for (i, key) in keys.values().iter().enumerate() {
                            if keys.is_valid(i)
                                && inherited_nulls.is_none_or(|n| n.is_valid(i))
                                && let Some(slot) = active.get_mut(key.as_usize())
                            {
                                *slot = true;
                            }
                        }
                        let mask = NullBuffer::from(active);
                        (mask.null_count() > 0).then_some(mask)
                    } else {
                        None
                    };
                    let values = map_arrow_array_impl(
                        array.values(),
                        val_source.as_ref(),
                        &val_target,
                        active_vals.as_ref(),
                        options,
                        leaf_fn,
                    )?;
                    Ok(Arc::new(DictionaryArray::try_new(array.keys().clone(), values)?))
                }
                other => Err(DataFusionError::Internal(format!("Not a DictionaryArray: {other}"))),
            }
        }
        (DataType::Dictionary(_, sv), _) => {
            downcast_dictionary_array! {
                array => {
                    let val_source = source_dict_value_field(source_field, sv.as_ref());
                    if options.mask_inactive_slots || array.len() <= array.values().len() {
                        let unpacked = take(array.values().as_ref(), array.keys(), None)?;
                        map_arrow_array_impl(&unpacked, val_source.as_ref(), target_field, inherited_nulls, options, leaf_fn)
                    } else {
                        let values = map_arrow_array_impl(array.values(), val_source.as_ref(), target_field, None, options, leaf_fn)?;
                        Ok(take(values.as_ref(), array.keys(), None)?)
                    }
                }
                other => Err(DataFusionError::Internal(format!("Not a DictionaryArray: {other}"))),
            }
        }
        (DataType::RunEndEncoded(src_re, _), dst) => {
            let preserve_values = match dst {
                DataType::RunEndEncoded(dst_re, dst_v)
                    if src_re.data_type() == dst_re.data_type() =>
                {
                    Some(dst_v)
                }
                _ => None,
            };
            macro_rules! dispatch_ree {
                ($k:ty) => {
                    map_run_array::<$k, _>(
                        array,
                        source_field,
                        target_field,
                        preserve_values,
                        inherited_nulls,
                        options,
                        leaf_fn,
                    )
                };
            }
            match src_re.data_type() {
                DataType::Int16 => dispatch_ree!(Int16Type),
                DataType::Int32 => dispatch_ree!(Int32Type),
                DataType::Int64 => dispatch_ree!(Int64Type),
                other => Err(DataFusionError::Plan(format!(
                    "Unsupported RunEndEncoded run_ends type: {other}"
                ))),
            }
        }
        _ => {
            let masked_holder;
            let leaf = if options.mask_inactive_slots
                && let Some(active) = inherited_nulls
                && active.null_count() > 0
            {
                masked_holder = mask_primitive_inactive_slots(array, active)?;
                &masked_holder
            } else {
                array
            };
            cast_with_options_euclid(leaf, target_field.data_type(), &options.cast_options)
        }
    }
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

fn compact_offset_children<O: OffsetSizeTrait>(
    offsets: &OffsetBuffer<O>,
    values: &ArrayRef,
    effective_nulls: Option<&NullBuffer>,
    len: usize,
    mask_inactive: bool,
) -> Result<(OffsetBuffer<O>, ArrayRef)> {
    if len == 0 {
        return Ok((
            OffsetBuffer::new_empty(),
            new_empty_array(values.data_type()),
        ));
    }
    let has_non_empty_null_slice = mask_inactive
        && effective_nulls.is_some_and(|n| n.null_count() > 0)
        && (0..len).any(|i| {
            effective_nulls.is_some_and(|n| n.is_null(i))
                && offsets
                    .get(i)
                    .zip(offsets.get(i + 1))
                    .is_some_and(|(&s, &e)| s < e)
        });
    if !has_non_empty_null_slice {
        return Ok(visible_offset_slice(offsets, values));
    }
    let lengths: Vec<usize> = (0..len)
        .map(|i| {
            if effective_nulls.is_some_and(|n| n.is_null(i)) {
                0
            } else {
                let s = offsets.get(i).map_or(0, |o| o.as_usize());
                let e = offsets.get(i + 1).map_or(s, |o| o.as_usize());
                e.saturating_sub(s)
            }
        })
        .collect();
    let new_offsets = try_offsets_from_lengths::<O>(&lengths)?;
    let mut gather_indices = Vec::with_capacity(new_offsets.last().as_usize());
    for i in 0..len {
        if effective_nulls.is_none_or(|n| n.is_valid(i)) {
            let s = offsets.get(i).map_or(0, |o| o.as_usize());
            let e = offsets.get(i + 1).map_or(s, |o| o.as_usize());
            gather_indices.extend((s..e).map(|j| j as i64));
        }
    }
    let idx_arr = PrimitiveArray::<Int64Type>::from(gather_indices);
    Ok((new_offsets, take(values.as_ref(), &idx_arr, None)?))
}

fn map_generic_list<O: OffsetSizeTrait, F>(
    array: &ArrayRef,
    source_elem: Option<&Field>,
    target_elem: &FieldRef,
    inherited_nulls: Option<&NullBuffer>,
    options: &MapArrayOptions,
    leaf_fn: &F,
) -> Result<ArrayRef>
where
    F: Fn(&ArrayRef, Option<&Field>, &Field, Option<&NullBuffer>) -> Result<Option<ArrayRef>>,
{
    let list = array
        .as_any()
        .downcast_ref::<GenericListArray<O>>()
        .ok_or_else(|| {
            DataFusionError::Internal(format!("Failed to downcast {}ListArray", O::PREFIX))
        })?;
    let eff = NullBuffer::union(inherited_nulls, list.nulls());
    let (offsets, active_values) = compact_offset_children(
        list.offsets(),
        list.values(),
        eff.as_ref(),
        list.len(),
        options.mask_inactive_slots
            && (options.mask_same_type || list.values().data_type() != target_elem.data_type()),
    )?;
    let converted = map_arrow_array_impl(
        &active_values,
        source_elem,
        target_elem,
        None,
        options,
        leaf_fn,
    )?;
    Ok(Arc::new(GenericListArray::<O>::try_new(
        Arc::clone(target_elem),
        offsets,
        converted,
        list.nulls().cloned(),
    )?))
}

fn map_list_view_to_list<O: OffsetSizeTrait, F>(
    array: &ArrayRef,
    source_elem: Option<&Field>,
    target_elem: &FieldRef,
    inherited_nulls: Option<&NullBuffer>,
    options: &MapArrayOptions,
    leaf_fn: &F,
) -> Result<ArrayRef>
where
    F: Fn(&ArrayRef, Option<&Field>, &Field, Option<&NullBuffer>) -> Result<Option<ArrayRef>>,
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
    let eff = NullBuffer::union(inherited_nulls, lv.nulls());
    let lengths: Vec<usize> = (0..lv.len())
        .map(|i| {
            if eff.as_ref().is_some_and(|n| n.is_null(i)) {
                0
            } else {
                lv.value_size(i).as_usize()
            }
        })
        .collect();
    // Validate total element count against offset bounds BEFORE allocating gather indices.
    let new_offsets = try_offsets_from_lengths::<O>(&lengths)?;
    let values_len = lv.values().len();
    let mut gather_indices = Vec::with_capacity(new_offsets.last().as_usize());
    for i in 0..lv.len() {
        if eff.as_ref().is_none_or(|n| n.is_valid(i)) {
            let off = lv.value_offset(i).as_usize();
            let sz = lv.value_size(i).as_usize();
            let end = off.checked_add(sz).ok_or_else(|| {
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
    let idx_arr = PrimitiveArray::<Int64Type>::from(gather_indices);
    let gathered = take(lv.values().as_ref(), &idx_arr, None)?;
    let converted =
        map_arrow_array_impl(&gathered, source_elem, target_elem, None, options, leaf_fn)?;
    Ok(Arc::new(GenericListArray::<O>::try_new(
        Arc::clone(target_elem),
        new_offsets,
        converted,
        lv.nulls().cloned(),
    )?))
}

fn map_generic_list_view<O: OffsetSizeTrait, F>(
    array: &ArrayRef,
    source_elem: Option<&Field>,
    target_elem: &FieldRef,
    inherited_nulls: Option<&NullBuffer>,
    options: &MapArrayOptions,
    leaf_fn: &F,
) -> Result<ArrayRef>
where
    F: Fn(&ArrayRef, Option<&Field>, &Field, Option<&NullBuffer>) -> Result<Option<ArrayRef>>,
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

    let eff = NullBuffer::union(inherited_nulls, lv.nulls());
    let active_mask = if options.mask_inactive_slots
        && !sliced_values.is_empty()
        && (options.mask_same_type || sliced_values.data_type() != target_elem.data_type())
    {
        let mut active = vec![false; sliced_values.len()];
        for (i, (offset, size)) in adj_offsets.iter().zip(sizes.iter()).enumerate() {
            if eff.as_ref().is_none_or(|n| n.is_valid(i)) {
                let off = offset.as_usize();
                if let Some(slice) = active.get_mut(off..off.saturating_add(size.as_usize())) {
                    slice.fill(true);
                }
            }
        }
        let mask = NullBuffer::from(active);
        (mask.null_count() > 0).then_some(mask)
    } else {
        None
    };

    let converted = map_arrow_array_impl(
        &sliced_values,
        source_elem,
        target_elem,
        active_mask.as_ref(),
        options,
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

fn map_struct_array<F>(
    array: &ArrayRef,
    source_field: Option<&Field>,
    target_fields: &Fields,
    inherited_nulls: Option<&NullBuffer>,
    options: &MapArrayOptions,
    leaf_fn: &F,
    match_by_name: bool,
) -> Result<ArrayRef>
where
    F: Fn(&ArrayRef, Option<&Field>, &Field, Option<&NullBuffer>) -> Result<Option<ArrayRef>>,
{
    let s = array
        .as_struct_opt()
        .ok_or_else(|| DataFusionError::Internal("Failed to downcast StructArray".to_string()))?;
    if s.num_columns() != target_fields.len() {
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
    let child_nulls = NullBuffer::union(inherited_nulls, s.nulls());
    let source_fields = source_field.and_then(|sf| match sf.data_type() {
        DataType::Struct(fields) => Some(fields),
        _ => None,
    });
    let reorder = match_by_name
        .then(|| match_reordered_struct_fields(s.fields(), target_fields))
        .flatten();
    let children = target_fields
        .iter()
        .enumerate()
        .map(|(tgt_i, tf)| {
            let src_i = reorder
                .as_ref()
                .and_then(|map| map.get(tgt_i).copied())
                .unwrap_or(tgt_i);
            let c = s.columns().get(src_i).ok_or_else(|| {
                DataFusionError::Internal(format!(
                    "Struct source column index {src_i} out of bounds for {} columns",
                    s.num_columns()
                ))
            })?;
            let sf = source_fields.and_then(|fields| fields.get(src_i).map(Arc::as_ref));
            map_arrow_array_impl(c, sf, tf, child_nulls.as_ref(), options, leaf_fn)
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Arc::new(StructArray::try_new_with_length(
        target_fields.clone(),
        children,
        s.nulls().cloned(),
        s.len(),
    )?))
}

fn map_map_array<F>(
    array: &ArrayRef,
    source_entries: Option<&Field>,
    target_entries: &FieldRef,
    target_sorted: bool,
    inherited_nulls: Option<&NullBuffer>,
    options: &MapArrayOptions,
    leaf_fn: &F,
) -> Result<ArrayRef>
where
    F: Fn(&ArrayRef, Option<&Field>, &Field, Option<&NullBuffer>) -> Result<Option<ArrayRef>>,
{
    let map = array
        .as_map_opt()
        .ok_or_else(|| DataFusionError::Internal("Failed to downcast MapArray".to_string()))?;
    let entries_arr: ArrayRef = Arc::new(map.entries().clone());
    let eff = NullBuffer::union(inherited_nulls, map.nulls());
    let (offsets, active_entries) = compact_offset_children(
        map.offsets(),
        &entries_arr,
        eff.as_ref(),
        map.len(),
        options.mask_inactive_slots
            && (options.mask_same_type || entries_arr.data_type() != target_entries.data_type()),
    )?;
    let converted =
        if let Some(mapped) = leaf_fn(&active_entries, source_entries, target_entries, None)? {
            mapped
        } else if let DataType::Struct(target_fields) = target_entries.data_type() {
            // Map entries are always positional (key at 0, value at 1), never matched by name,
            // while structs nested inside keys/values still honor `options.match_struct_fields_by_name`.
            map_struct_array(
                &active_entries,
                source_entries,
                target_fields,
                None,
                options,
                leaf_fn,
                false,
            )?
        } else {
            map_arrow_array_impl(
                &active_entries,
                source_entries,
                target_entries,
                None,
                options,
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

fn map_union_array<F>(
    array: &ArrayRef,
    mode: UnionMode,
    source_fields: Option<&UnionFields>,
    target_fields: &UnionFields,
    inherited_nulls: Option<&NullBuffer>,
    options: &MapArrayOptions,
    leaf_fn: &F,
) -> Result<ArrayRef>
where
    F: Fn(&ArrayRef, Option<&Field>, &Field, Option<&NullBuffer>) -> Result<Option<ArrayRef>>,
{
    let u = array
        .as_any()
        .downcast_ref::<UnionArray>()
        .ok_or_else(|| DataFusionError::Internal("Failed to downcast UnionArray".to_string()))?;
    let mut children = Vec::with_capacity(target_fields.len());
    for (type_id, tf) in target_fields.iter() {
        let child = u.child(type_id);
        let src_child = source_fields.and_then(|fields| {
            fields
                .iter()
                .find_map(|(sid, sf)| (sid == type_id).then_some(sf.as_ref()))
        });
        let child_mask = if options.mask_inactive_slots
            && !child.is_empty()
            && (options.mask_same_type || child.data_type() != tf.data_type())
        {
            match mode {
                UnionMode::Sparse if !u.is_empty() => {
                    let mask = NullBuffer::from_iter((0..u.len()).map(|i| {
                        u.type_id(i) == type_id && inherited_nulls.is_none_or(|n| n.is_valid(i))
                    }));
                    (mask.null_count() > 0).then_some(mask)
                }
                UnionMode::Dense => {
                    let mut active = vec![false; child.len()];
                    for i in 0..u.len() {
                        if inherited_nulls.is_none_or(|n| n.is_valid(i))
                            && u.type_id(i) == type_id
                            && let Some(slot) = active.get_mut(u.value_offset(i))
                        {
                            *slot = true;
                        }
                    }
                    let mask = NullBuffer::from(active);
                    (mask.null_count() > 0).then_some(mask)
                }
                _ => None,
            }
        } else {
            None
        };
        children.push(map_arrow_array_impl(
            child,
            src_child,
            tf,
            child_mask.as_ref(),
            options,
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

fn map_run_array<K: RunEndIndexType, F>(
    array: &ArrayRef,
    source_field: Option<&Field>,
    target_field: &Field,
    preserve_values: Option<&FieldRef>,
    inherited_nulls: Option<&NullBuffer>,
    options: &MapArrayOptions,
    leaf_fn: &F,
) -> Result<ArrayRef>
where
    K::Native: Into<i64>,
    F: Fn(&ArrayRef, Option<&Field>, &Field, Option<&NullBuffer>) -> Result<Option<ArrayRef>>,
{
    let run_array = array
        .as_any()
        .downcast_ref::<RunArray<K>>()
        .ok_or_else(|| DataFusionError::Internal("Failed to downcast RunArray".to_string()))?;
    let logical_len = run_array.len();
    if logical_len == 0 && preserve_values.is_none() {
        return Ok(new_empty_array(target_field.data_type()));
    }
    let active_values = run_array.values_slice();
    let track_active = options.mask_inactive_slots
        && logical_len > 0
        && inherited_nulls.is_some_and(|n| n.null_count() > 0);
    let mut expand_indices = preserve_values
        .is_none()
        .then(|| Vec::with_capacity(logical_len));
    let mut active_runs_vec = None;

    if logical_len > 0 && (track_active || expand_indices.is_some()) {
        let start_phys = run_array.get_start_physical_index();
        let end_phys = run_array.get_end_physical_index();
        let offset = run_array.offset();
        let run_ends = run_array.run_ends().values();
        let mut runs =
            track_active.then(|| Vec::with_capacity(end_phys.saturating_sub(start_phys) + 1));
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
            if let (Some(active), Some(parent_nulls)) = (runs.as_mut(), inherited_nulls) {
                active.push((prev_logical_end..logical_end).any(|i| parent_nulls.is_valid(i)));
            }
            if let Some(indices) = expand_indices.as_mut() {
                let rel_i32 = i32::try_from(rel_idx).map_err(|_| {
                    DataFusionError::Execution(
                        "RunArray active runs exceed i32 indices".to_string(),
                    )
                })?;
                indices.extend(std::iter::repeat_n(rel_i32, span));
            }
            prev_logical_end = logical_end;
        }
        active_runs_vec = runs;
    }

    let active_runs = active_runs_vec
        .map(NullBuffer::from)
        .filter(|m| m.null_count() > 0);
    let inner_sv = source_field
        .and_then(|sf| match sf.data_type() {
            DataType::RunEndEncoded(_, v) => Some(v.as_ref()),
            _ => None,
        })
        .or_else(|| match array.data_type() {
            DataType::RunEndEncoded(_, v) => Some(v.as_ref()),
            _ => None,
        });
    let owned_source = source_field
        .zip(inner_sv)
        .and_then(|(sf, v)| merge_outer_field_metadata(sf, v));
    let val_source = source_field.and_then(|_| owned_source.as_ref().or(inner_sv));
    let owned_target =
        preserve_values.and_then(|dst_v| merge_outer_field_metadata(target_field, dst_v.as_ref()));
    let val_target: &Field = match preserve_values {
        Some(dst_v) => owned_target.as_ref().unwrap_or(dst_v.as_ref()),
        None => target_field,
    };
    let converted = map_arrow_array_impl(
        &active_values,
        val_source,
        val_target,
        active_runs.as_ref(),
        options,
        leaf_fn,
    )?;

    if let Some(target_values) = preserve_values {
        if !target_values.is_nullable() && converted.logical_null_count() > 0 {
            return Err(ArrowError::InvalidArgumentError(format!(
                "Found nulls for non-nullable RunEndEncoded field {:?}",
                target_values.name()
            ))
            .into());
        }
        let run_ends = PrimitiveArray::<K>::from_iter_values(run_array.run_ends().sliced_values());
        let new_run = RunArray::<K>::try_new(&run_ends, converted.as_ref())?;
        if new_run.data_type() == target_field.data_type() {
            Ok(Arc::new(new_run))
        } else {
            let data = new_run
                .into_data()
                .into_builder()
                .data_type(target_field.data_type().clone())
                .build()?;
            Ok(make_array(data))
        }
    } else {
        let idx_array = Int32Array::from(expand_indices.unwrap_or_default());
        Ok(take(converted.as_ref(), &idx_array, None)?)
    }
}
