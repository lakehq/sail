// SPDX-License-Identifier: Apache-2.0

use std::borrow::Cow;
use std::cell::Cell;
use std::io::Cursor;
use std::sync::{Arc, OnceLock};

use arrow_schema::extension::{EXTENSION_TYPE_METADATA_KEY, EXTENSION_TYPE_NAME_KEY};
use datafusion::arrow::array::{
    Array, ArrayData, ArrayRef, AsArray, BooleanBufferBuilder, DictionaryArray, FixedSizeListArray,
    GenericListArray, GenericListViewArray, Int32Array, LargeListArray, ListArray, MapArray,
    NullBufferBuilder, OffsetSizeTrait, PrimitiveArray, RecordBatch, RecordBatchOptions, RunArray,
    StructArray, UnionArray, downcast_dictionary_array, make_array, new_empty_array,
    new_null_array,
};
use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
use datafusion::arrow::compute::{CastOptions, cast, cast_with_options, concat, take};
use datafusion::arrow::datatypes::{
    ArrowDictionaryKeyType, ArrowNativeType, ArrowPrimitiveType, ArrowTimestampType, DataType,
    Date32Type, Date64Type, Field, FieldRef, Fields, Int8Type, Int16Type, Int32Type, Int64Type,
    RunEndIndexType, Schema, SchemaRef, TimeUnit, TimestampMicrosecondType,
    TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType, UInt8Type, UInt16Type,
    UInt32Type, UInt64Type, UnionFields, UnionMode,
};
use datafusion::arrow::error::ArrowError;
use datafusion::arrow::ipc::reader::StreamReader;
use datafusion::arrow::ipc::writer::StreamWriter;
use datafusion_common::{DataFusionError, Result};
use sail_common::datetime::calendar::{MILLIS_PER_DAY, ticks_per_second, unit_rank};
use sail_common::datetime::timezone::{LocalSafeSpan, SparkTimeZone, UtcSpan};

use crate::data_type::can_take_null_indices;
use crate::metadata::TYPE_METADATA_KEYS;
use crate::uuid::UUID_EXTENSION_NAME;

fn utc_tz() -> &'static Arc<str> {
    static UTC: OnceLock<Arc<str>> = OnceLock::new();
    UTC.get_or_init(|| Arc::from("UTC"))
}

macro_rules! dispatch_dict_key {
    ($dt:expr, |$k:ident| { $($body:tt)* }) => {
        match $dt {
            DataType::Int8 => { type $k = Int8Type; $($body)* }
            DataType::Int16 => { type $k = Int16Type; $($body)* }
            DataType::Int32 => { type $k = Int32Type; $($body)* }
            DataType::Int64 => { type $k = Int64Type; $($body)* }
            DataType::UInt8 => { type $k = UInt8Type; $($body)* }
            DataType::UInt16 => { type $k = UInt16Type; $($body)* }
            DataType::UInt32 => { type $k = UInt32Type; $($body)* }
            DataType::UInt64 => { type $k = UInt64Type; $($body)* }
            other => Err(DataFusionError::Plan(format!(
                "Unsupported Dictionary key type: {other}"
            ))),
        }
    };
}

macro_rules! dispatch_run_end {
    ($dt:expr, |$k:ident| { $($body:tt)* }) => {
        match $dt {
            DataType::Int16 => { type $k = Int16Type; $($body)* }
            DataType::Int32 => { type $k = Int32Type; $($body)* }
            DataType::Int64 => { type $k = Int64Type; $($body)* }
            other => Err(DataFusionError::Plan(format!(
                "Unsupported RunEndEncoded run_ends type: {other}"
            ))),
        }
    };
}

/// Direction for [`shift_timestamp_array_ticks`].
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum TimestampShiftDirection {
    UtcToLocal,
    LocalToUtc,
}

#[inline]
const fn offset_ticks_i64(offset_secs: i32, unit: TimeUnit) -> i64 {
    (offset_secs as i64) * ticks_per_second(unit)
}

fn map_timestamp_array<T: ArrowTimestampType>(
    array: &PrimitiveArray<T>,
    null_on_overflow: bool,
    err_detail: &str,
    f: impl Fn(i64) -> Option<i64>,
) -> Result<PrimitiveArray<T>> {
    if array.is_empty() || array.null_count() == array.len() {
        return Ok(PrimitiveArray::<T>::new(
            array.values().clone(),
            array.nulls().cloned(),
        ));
    }
    if null_on_overflow {
        return Ok(array.unary_opt::<_, T>(f));
    }
    array
        .try_unary::<_, T, _>(|v| {
            f(v).ok_or_else(|| {
                ArrowError::ArithmeticOverflow(format!(
                    "[DATETIME_OVERFLOW] Datetime operation overflow: {err_detail}; long overflow."
                ))
            })
        })
        .map_err(|_| {
            DataFusionError::Execution(format!(
                "[DATETIME_OVERFLOW] Datetime operation overflow: {err_detail}; long overflow."
            ))
        })
}

/// Converts a UTC timestamp array's ticks to local wall-clock ticks in `tz` using a `UtcSpan` cache.
pub fn utc_to_local_ticks_array<T: ArrowTimestampType>(
    tz: SparkTimeZone,
    array: &PrimitiveArray<T>,
    null_on_overflow: bool,
) -> Result<PrimitiveArray<T>> {
    if let Some(fixed_secs) = tz.fixed_offset_secs() {
        if fixed_secs == 0 {
            return Ok(PrimitiveArray::<T>::new(
                array.values().clone(),
                array.nulls().cloned(),
            ));
        }
        let off = offset_ticks_i64(fixed_secs, T::UNIT);
        return map_timestamp_array(array, null_on_overflow, "timestamp local conversion", |v| {
            v.checked_add(off)
        });
    }
    let cache = Cell::new(None::<UtcSpan>);
    map_timestamp_array(array, null_on_overflow, "timestamp local conversion", |v| {
        let prev = cache.get();
        let mut span = prev;
        let off = tz.offset_secs_at_utc_ticks_with_span(v, T::UNIT, &mut span);
        if span != prev {
            cache.set(span);
        }
        v.checked_add(offset_ticks_i64(off, T::UNIT))
    })
}

/// Converts a local wall-clock timestamp array's ticks to UTC ticks in `tz` using a `LocalSafeSpan` cache.
pub fn local_to_utc_ticks_array<T: ArrowTimestampType>(
    tz: SparkTimeZone,
    array: &PrimitiveArray<T>,
    null_on_overflow: bool,
) -> Result<PrimitiveArray<T>> {
    if let Some(fixed_secs) = tz.fixed_offset_secs() {
        if fixed_secs == 0 {
            return Ok(PrimitiveArray::<T>::new(
                array.values().clone(),
                array.nulls().cloned(),
            ));
        }
        let off = offset_ticks_i64(fixed_secs, T::UNIT);
        return map_timestamp_array(array, null_on_overflow, "timestamp UTC conversion", |v| {
            v.checked_sub(off)
        });
    }
    let cache = Cell::new(None::<LocalSafeSpan>);
    map_timestamp_array(array, null_on_overflow, "timestamp UTC conversion", |v| {
        let prev = cache.get();
        let mut span = prev;
        let out = tz.local_to_utc_ticks_with_span(v, T::UNIT, &mut span);
        if span.map(|s| s.start_local_micros) != prev.map(|s| s.start_local_micros) {
            cache.set(span);
        }
        out
    })
}

fn restore_nulls_after_mask(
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
    let (effective, applied_mask) = if let Some(mask) = active_mask.filter(|m| m.null_count() > 0) {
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
            utc_to_local_ticks_array(tz, effective, null_on_overflow)?
        }
        TimestampShiftDirection::LocalToUtc => {
            local_to_utc_ticks_array(tz, effective, null_on_overflow)?
        }
    };
    let restored = match applied_mask {
        Some(mask) => PrimitiveArray::<T>::new(
            shifted.values().clone(),
            restore_nulls_after_mask(prim.nulls(), shifted.nulls(), mask, prim.len()),
        ),
        None => shifted,
    };
    Ok(Arc::new(restored.with_timezone_opt(target_tz)))
}

/// Shifts a `DataType::Timestamp` array's ticks between UTC and wall-clock time in `tz`.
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
    match unit {
        TimeUnit::Second => shift_typed_timestamps::<TimestampSecondType>(
            array,
            tz,
            direction,
            target_tz,
            null_on_overflow,
            active_mask,
        ),
        TimeUnit::Millisecond => shift_typed_timestamps::<TimestampMillisecondType>(
            array,
            tz,
            direction,
            target_tz,
            null_on_overflow,
            active_mask,
        ),
        TimeUnit::Microsecond => shift_typed_timestamps::<TimestampMicrosecondType>(
            array,
            tz,
            direction,
            target_tz,
            null_on_overflow,
            active_mask,
        ),
        TimeUnit::Nanosecond => shift_typed_timestamps::<TimestampNanosecondType>(
            array,
            tz,
            direction,
            target_tz,
            null_on_overflow,
            active_mask,
        ),
    }
}

/// Converts a `DataType::Timestamp` array across `TIMESTAMP_NTZ <-> TIMESTAMP_LTZ`
/// (using `spark_timezone`) and/or across `TimeUnit`s:
/// - Narrowing (`unit_rank(from) > unit_rank(to)`): downscales with Euclidean floor BEFORE
///   shifting timezone so integer-second shifts cannot spuriously overflow fine-grained ticks.
/// - Equal or widening (`unit_rank(from) <= unit_rank(to)`): shifts timezone BEFORE upscaling,
///   masking inactive container slots via `active_mask` before fallible upscaling.
pub fn cast_timestamp_array_tz_and_unit_masked(
    source: &ArrayRef,
    target_type: &DataType,
    spark_timezone: SparkTimeZone,
    null_on_overflow: bool,
    active_mask: Option<&NullBuffer>,
) -> Result<ArrayRef> {
    let (DataType::Timestamp(from_unit, from_tz), DataType::Timestamp(to_unit, to_tz)) =
        (source.data_type(), target_type)
    else {
        return Err(DataFusionError::Internal(format!(
            "Expected Timestamp source and target, got {} -> {}",
            source.data_type(),
            target_type
        )));
    };
    let cast_options = CastOptions {
        safe: null_on_overflow,
        ..Default::default()
    };
    if from_tz.is_some() == to_tz.is_some() {
        if from_unit == to_unit {
            return relabel_array(source, target_type);
        }
        if unit_rank(*from_unit) < unit_rank(*to_unit)
            && let Some(active) = active_mask.filter(|n| n.null_count() > 0)
        {
            let masked = mask_inactive_slots(source, active)?;
            let out = cast_timestamp_relaxed_tz_euclid(&masked, target_type, &cast_options)?;
            return restore_inactive_nulls_after_mask(source, out, active);
        }
        return cast_timestamp_relaxed_tz_euclid(source, target_type, &cast_options);
    }

    let direction = if to_tz.is_some() {
        TimestampShiftDirection::LocalToUtc
    } else {
        TimestampShiftDirection::UtcToLocal
    };
    if unit_rank(*from_unit) > unit_rank(*to_unit) {
        let downscaled = cast_with_options_euclid(
            source,
            &DataType::Timestamp(*to_unit, from_tz.clone()),
            &cast_options,
        )?;
        shift_timestamp_array_ticks_masked(
            &downscaled,
            spark_timezone,
            direction,
            to_tz.clone(),
            null_on_overflow,
            active_mask,
        )
    } else {
        let shifted = shift_timestamp_array_ticks_masked(
            source,
            spark_timezone,
            direction,
            to_tz.clone(),
            null_on_overflow,
            active_mask,
        )?;
        if from_unit == to_unit {
            return Ok(shifted);
        }
        if let Some(active) = active_mask.filter(|n| n.null_count() > 0) {
            let masked = mask_inactive_slots(&shifted, active)?;
            let out = cast_with_options_euclid(&masked, target_type, &cast_options)?;
            restore_inactive_nulls_after_mask(&shifted, out, active)
        } else {
            cast_with_options_euclid(&shifted, target_type, &cast_options)
        }
    }
}

fn field_type_metadata_matches(src: &Field, dst: &Field, allow_uuid_strip: bool) -> bool {
    let strip_uuid = allow_uuid_strip
        && src.extension_type_name() == Some(UUID_EXTENSION_NAME)
        && dst.extension_type_name().is_none();
    TYPE_METADATA_KEYS.iter().all(|&key| {
        (strip_uuid && (key == EXTENSION_TYPE_NAME_KEY || key == EXTENSION_TYPE_METADATA_KEY))
            || src.metadata().get(key) == dst.metadata().get(key)
    })
}

fn can_relabel_zero_copy_inner(src: &DataType, dst: &DataType, allow_uuid_strip: bool) -> bool {
    if src == dst {
        return true;
    }
    let field_ok = |a: &FieldRef, b: &FieldRef| {
        (!a.is_nullable() || b.is_nullable())
            && field_type_metadata_matches(a, b, allow_uuid_strip)
            && can_relabel_zero_copy_inner(a.data_type(), b.data_type(), allow_uuid_strip)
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
        (DataType::Map(a, s1), DataType::Map(b, s2)) => {
            s1 == s2
                && !b.is_nullable()
                && field_ok(a, b)
                && matches!(
                    (a.data_type(), b.data_type()),
                    (DataType::Struct(_), DataType::Struct(bf))
                        if bf.len() == 2 && bf.first().is_some_and(|k| !k.is_nullable())
                )
        }
        (DataType::Union(a, m1), DataType::Union(b, m2)) => {
            m1 == m2
                && a.len() == b.len()
                && a.iter()
                    .zip(b.iter())
                    .all(|((id1, fa), (id2, fb))| id1 == id2 && field_ok(fa, fb))
        }
        (DataType::Dictionary(k1, v1), DataType::Dictionary(k2, v2)) => {
            k1 == k2 && can_relabel_zero_copy_inner(v1, v2, allow_uuid_strip)
        }
        (DataType::RunEndEncoded(r1, v1), DataType::RunEndEncoded(r2, v2)) => {
            r1.data_type() == r2.data_type() && !r2.is_nullable() && field_ok(v1, v2)
        }
        _ => false,
    }
}

/// Returns `true` when `src` can be transformed to `dst` via zero-copy metadata/label relabeling
/// alone (enforcing exact `TYPE_METADATA_KEYS` equality, no nullability narrowing, and strict
/// `Map` / `RunEndEncoded` non-null invariants).
pub fn can_relabel_zero_copy(src: &DataType, dst: &DataType) -> bool {
    can_relabel_zero_copy_inner(src, dst, false)
}

/// Variant of [`can_relabel_zero_copy`] permitting zero-copy removal of the `arrow.uuid`
/// extension marker on the PySpark Arrow wire boundary.
pub(crate) fn can_relabel_zero_copy_allowing_uuid_strip(src: &DataType, dst: &DataType) -> bool {
    can_relabel_zero_copy_inner(src, dst, true)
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

fn data_type_needs_timestamp_relabel(data_type: &DataType, tz: &str) -> bool {
    match data_type {
        DataType::Timestamp(_, Some(cur)) => cur.as_ref() != tz,
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::FixedSizeList(f, _)
        | DataType::ListView(f)
        | DataType::LargeListView(f)
        | DataType::Map(f, _)
        | DataType::RunEndEncoded(_, f) => data_type_needs_timestamp_relabel(f.data_type(), tz),
        DataType::Struct(fields) => fields
            .iter()
            .any(|f| data_type_needs_timestamp_relabel(f.data_type(), tz)),
        DataType::Dictionary(_, v) => data_type_needs_timestamp_relabel(v, tz),
        DataType::Union(fields, _) => fields
            .iter()
            .any(|(_, f)| data_type_needs_timestamp_relabel(f.data_type(), tz)),
        _ => false,
    }
}

fn relabel_field_timestamps_inner(field: &FieldRef, tz: &Arc<str>) -> FieldRef {
    let new_dt = relabel_data_type_timestamps_inner(field.data_type(), tz);
    if &new_dt == field.data_type() {
        Arc::clone(field)
    } else {
        Arc::new(field.as_ref().clone().with_data_type(new_dt))
    }
}

fn relabel_data_type_timestamps_inner(data_type: &DataType, tz: &Arc<str>) -> DataType {
    let rf = |f: &FieldRef| relabel_field_timestamps_inner(f, tz);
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
        DataType::Dictionary(k, v) => DataType::Dictionary(
            k.clone(),
            Box::new(relabel_data_type_timestamps_inner(v, tz)),
        ),
        DataType::RunEndEncoded(re, v) => DataType::RunEndEncoded(Arc::clone(re), rf(v)),
        DataType::Union(fields, mode) => {
            DataType::Union(fields.iter().map(|(id, f)| (id, rf(f))).collect(), *mode)
        }
        other => other.clone(),
    }
}

/// Recursively relabels `DataType::Timestamp(unit, Some(_))` timezone strings to `tz` across all
/// 10 Arrow container/encoding types.
pub fn relabel_data_type_timestamps(data_type: &DataType, tz: &Arc<str>) -> DataType {
    if !data_type_needs_timestamp_relabel(data_type, tz) {
        return data_type.clone();
    }
    relabel_data_type_timestamps_inner(data_type, tz)
}

pub fn relabel_field_timestamps(field: &FieldRef, tz: &Arc<str>) -> FieldRef {
    if !data_type_needs_timestamp_relabel(field.data_type(), tz) {
        return Arc::clone(field);
    }
    relabel_field_timestamps_inner(field, tz)
}

pub fn relabel_schema_timestamps(schema: &Schema, tz: &Arc<str>) -> Schema {
    if !schema
        .fields()
        .iter()
        .any(|f| data_type_needs_timestamp_relabel(f.data_type(), tz))
    {
        return schema.clone();
    }
    Schema::new_with_metadata(
        schema
            .fields()
            .iter()
            .map(|f| relabel_field_timestamps_inner(f, tz))
            .collect::<Vec<_>>(),
        schema.metadata().clone(),
    )
}

pub fn relabel_array_timestamps(array: &ArrayRef, tz: &Arc<str>) -> Result<ArrayRef> {
    if !data_type_needs_timestamp_relabel(array.data_type(), tz) {
        return Ok(Arc::clone(array));
    }
    relabel_array(
        array,
        &relabel_data_type_timestamps_inner(array.data_type(), tz),
    )
}

pub fn relabel_record_batch_timestamps(batch: &RecordBatch, tz: &Arc<str>) -> Result<RecordBatch> {
    if !batch
        .schema()
        .fields()
        .iter()
        .any(|f| data_type_needs_timestamp_relabel(f.data_type(), tz))
    {
        return Ok(batch.clone());
    }
    let new_schema = Arc::new(relabel_schema_timestamps(batch.schema().as_ref(), tz));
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

fn build_identity_dictionary_typed<K: ArrowDictionaryKeyType>(values: ArrayRef) -> Result<ArrayRef>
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

fn scan_run_array_runs<K: RunEndIndexType>(
    run_array: &RunArray<K>,
    active_mask: Option<&NullBuffer>,
    track_active: bool,
    build_expand: bool,
) -> Result<(Option<NullBuffer>, Option<Vec<i32>>)>
where
    K::Native: Into<i64>,
{
    let logical_len = run_array.len();
    if logical_len == 0 || (!track_active && !build_expand) {
        return Ok((None, build_expand.then(Vec::new)));
    }
    let start_phys = run_array.get_start_physical_index();
    let end_phys = run_array.get_end_physical_index();
    let offset = run_array.offset();
    let run_ends = run_array.run_ends().values();
    let mut runs =
        track_active.then(|| BooleanBufferBuilder::new(end_phys.saturating_sub(start_phys) + 1));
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
        if let (Some(active), Some(parent_nulls)) = (runs.as_mut(), active_mask) {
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

fn unpack_run_array_typed<K: RunEndIndexType>(array: &ArrayRef) -> Result<ArrayRef>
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
    let (_, indices) = scan_run_array_runs(run_array, None, false, true)?;
    let idx_array = Int32Array::from(indices.unwrap_or_default());
    Ok(take(active_values.as_ref(), &idx_array, None)?)
}

fn build_run_array_for_end_type(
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

fn make_take_null_safe(array: &ArrayRef) -> Result<ArrayRef> {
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
    if let Some(downscaled) = downscale_temporal_euclid(src, target_type, cast_options.safe)? {
        return Ok(downscaled);
    }
    match (src.data_type(), target_type) {
        (DataType::Dictionary(sk, _), DataType::Dictionary(dk, dv)) => {
            downcast_dictionary_array! {
                src => {
                    let vals = cast_with_options_euclid(src.values(), dv, cast_options)?;
                    if sk == dk {
                        Ok(Arc::new(DictionaryArray::try_new(src.keys().clone(), vals)?))
                    } else {
                        let keys_ref: ArrayRef = Arc::new(src.keys().clone());
                        let cast_keys = cast_with_options(&keys_ref, dk, cast_options)?;
                        dispatch_dict_key!(dk.as_ref(), |K| {
                            let prim = cast_keys.as_primitive_opt::<K>().ok_or_else(|| {
                                DataFusionError::Internal(format!(
                                    "Failed to downcast dictionary keys to {dk}"
                                ))
                            })?;
                            Ok(Arc::new(DictionaryArray::<K>::try_new(prim.clone(), vals)?))
                        })
                    }
                }
                other => Err(DataFusionError::Internal(format!("Not a DictionaryArray: {other}"))),
            }
        }
        (DataType::Dictionary(_, sv), dst) => {
            downcast_dictionary_array! {
                src => {
                    let needs_take_null_fix =
                        src.keys().null_count() > 0 && !can_take_null_indices(sv);
                    if matches!(sv.as_ref(), DataType::Dictionary(_, _) | DataType::RunEndEncoded(_, _))
                        || matches!(dst, DataType::RunEndEncoded(_, _))
                        || needs_take_null_fix
                        || (needs_euclid_downscale(sv, dst) && matches!(sv.as_ref(), DataType::Date64))
                    {
                        let safe_values = if needs_take_null_fix {
                            make_take_null_safe(src.values())?
                        } else {
                            Arc::clone(src.values())
                        };
                        let unpacked = take(safe_values.as_ref(), src.keys(), None)?;
                        cast_with_options_euclid(&unpacked, dst, cast_options)
                    } else if needs_euclid_downscale(sv, dst) {
                        let vals = cast_with_options_euclid(src.values(), dst, cast_options)?;
                        Ok(take(vals.as_ref(), src.keys(), None)?)
                    } else {
                        Ok(cast_with_options(src, dst, cast_options)?)
                    }
                }
                other => Err(DataFusionError::Internal(format!("Not a DictionaryArray: {other}"))),
            }
        }
        (DataType::RunEndEncoded(src_re, _), DataType::RunEndEncoded(dst_re, dst_v)) => {
            dispatch_run_end!(src_re.data_type(), |K| {
                let run_array = src.as_any().downcast_ref::<RunArray<K>>().ok_or_else(|| {
                    DataFusionError::Internal("Failed to downcast RunArray".to_string())
                })?;
                let cast_values = cast_with_options_euclid(
                    &run_array.values_slice(),
                    dst_v.data_type(),
                    cast_options,
                )?;
                let sliced_ends: ArrayRef = Arc::new(PrimitiveArray::<K>::from_iter_values(
                    run_array.run_ends().sliced_values(),
                ));
                build_run_array_for_end_type(
                    Some(&sliced_ends),
                    &cast_values,
                    target_type,
                    dst_re,
                    dst_v,
                )
            })
        }
        (DataType::RunEndEncoded(src_re, _), dst) => {
            let unpacked =
                dispatch_run_end!(src_re.data_type(), |K| { unpack_run_array_typed::<K>(src) })?;
            cast_with_options_euclid(&unpacked, dst, cast_options)
        }
        (_, DataType::Dictionary(dk, dv)) => {
            let vals = cast_with_options_euclid(src, dv, cast_options)?;
            dispatch_dict_key!(dk.as_ref(), |K| {
                build_identity_dictionary_typed::<K>(vals)
            })
        }
        (_, DataType::RunEndEncoded(dst_re, dst_v)) => {
            let vals = cast_with_options_euclid(src, dst_v.data_type(), cast_options)?;
            build_run_array_for_end_type(None, &vals, target_type, dst_re, dst_v)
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

fn restore_inactive_nulls_after_mask(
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

fn active_dictionary_mask<K: ArrowDictionaryKeyType>(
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
    for (i, key) in keys.values().iter().enumerate() {
        if keys.is_valid(i) && active_mask.is_none_or(|n| n.is_valid(i)) {
            let idx = key.as_usize();
            if idx < dict_len {
                active.set_bit(idx, true);
            }
        }
    }
    let mask = NullBuffer::new(active.finish());
    (mask.null_count() > 0).then_some(mask)
}

#[derive(Clone, Copy)]
struct WalkConfig<'a> {
    cast_options: &'a CastOptions<'a>,
    mask_inactive: bool,
}

/// Unified recursive Arrow container & encoding walker across all 10 Arrow container/encoding
/// types (`Struct`, `List`, `LargeList`, `FixedSizeList`, `ListView`, `LargeListView`, `Map`,
/// `Union`, `Dictionary`, `RunEndEncoded`).
///
/// - Uses pure positional `Struct` matching (matching Apache Spark).
/// - Uses an $O(|\text{dict}|)$ active-dictionary bitset for both `Dictionary -> Dictionary` and
///   low-cardinality `Dictionary -> non-Dictionary` transforms (`values.len() < array.len()`).
/// - Uses SIMD `NullBuffer::slice(...).null_count()` for `RunEndEncoded` active-run filtering.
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
        },
        leaf_fn,
    )
}

fn walk_arrow_array<F>(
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
                    if sk == dk {
                        Ok(Arc::new(DictionaryArray::try_new(array.keys().clone(), values)?))
                    } else {
                        let keys_ref: ArrayRef = Arc::new(array.keys().clone());
                        let cast_keys = cast_with_options(&keys_ref, dk, cfg.cast_options)?;
                        dispatch_dict_key!(dk.as_ref(), |K| {
                            let prim = cast_keys.as_primitive_opt::<K>().ok_or_else(|| {
                                DataFusionError::Internal(format!(
                                    "Failed to downcast dictionary keys to {dk}"
                                ))
                            })?;
                            Ok(Arc::new(DictionaryArray::<K>::try_new(prim.clone(), values)?))
                        })
                    }
                }
                other => Err(DataFusionError::Internal(format!("Not a DictionaryArray: {other}"))),
            }
        }
        (DataType::Dictionary(_, sv), _) => {
            downcast_dictionary_array! {
                array => {
                    let val_dt = match source_field.data_type() {
                        DataType::Dictionary(_, v) => v.as_ref(),
                        _ => sv.as_ref(),
                    };
                    let val_source = Field::new("value", val_dt.clone(), source_field.is_nullable())
                        .with_metadata(source_field.metadata().clone());
                    let needs_values_first = array.values().len() < array.len()
                        || (array.keys().null_count() > 0
                            && !can_take_null_indices(array.values().data_type()));
                    if needs_values_first {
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
                        let unpacked = take(values.as_ref(), array.keys(), None)?;
                        if cfg.mask_inactive
                            && !target_field.is_nullable()
                            && let Some(active) = active_mask.filter(|n| n.null_count() > 0)
                        {
                            return strip_inactive_only_nulls_for_non_nullable_leaf(unpacked, active);
                        }
                        Ok(unpacked)
                    } else {
                        let unpacked = take(array.values().as_ref(), array.keys(), None)?;
                        walk_arrow_array(&unpacked, &val_source, target_field, active_mask, cfg, leaf_fn)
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
        _ => {
            if cfg.mask_inactive
                && let Some(active) = active_mask.filter(|n| n.null_count() > 0)
            {
                let masked = mask_inactive_slots(array, active)?;
                let out =
                    cast_with_options_euclid(&masked, target_field.data_type(), cfg.cast_options)?;
                let restored = restore_inactive_nulls_after_mask(array, out, active)?;
                if !target_field.is_nullable() {
                    strip_inactive_only_nulls_for_non_nullable_leaf(restored, active)
                } else {
                    Ok(restored)
                }
            } else {
                cast_with_options_euclid(array, target_field.data_type(), cfg.cast_options)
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
    let child_nulls = NullBuffer::union(active_mask, s.nulls());
    let source_fields = match source_field.data_type() {
        DataType::Struct(fields) => Some(fields),
        _ => None,
    };
    let children = target_fields
        .iter()
        .enumerate()
        .map(|(i, tf)| {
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
    let converted = walk_arrow_array(
        &active_entries,
        &src_entries,
        target_entries,
        None,
        cfg,
        leaf_fn,
    )?;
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

pub fn cast_record_batch_positionally(
    batch: RecordBatch,
    schema: SchemaRef,
) -> Result<RecordBatch> {
    let fields = schema.fields();
    let columns = batch.columns();
    let columns = fields
        .iter()
        .zip(columns)
        .map(|(field, column)| cast_array_positionally_recursively(column, field.data_type()))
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

pub fn normalize_field_timestamps_to_utc(field: &FieldRef) -> FieldRef {
    relabel_field_timestamps(field, utc_tz())
}

pub fn normalize_schema_timestamps_to_utc(schema: &Schema) -> Schema {
    relabel_schema_timestamps(schema, utc_tz())
}

/// Zero-copy recursive re-labelling of `DataType::Timestamp(unit, Some(_))` to `Some("UTC")`
/// across all Arrow containers.
pub fn normalize_array_timestamps_to_utc(array: &ArrayRef) -> Result<ArrayRef> {
    relabel_array_timestamps(array, utc_tz())
}

/// Zero-copy recursive re-labelling of `DataType::Timestamp(unit, Some(_))` to `Some("UTC")`
/// on a `RecordBatch`.
pub fn normalize_record_batch_timestamps_to_utc(batch: &RecordBatch) -> Result<RecordBatch> {
    relabel_record_batch_timestamps(batch, utc_tz())
}

pub fn cast_array_recursively(src: &ArrayRef, target_type: &DataType) -> Result<ArrayRef> {
    let src_type = src.data_type();
    if src_type == target_type {
        return Ok(Arc::clone(src));
    }

    let cast_options = CastOptions::default();
    if matches!(
        (src_type, target_type),
        (DataType::Timestamp(_, _), DataType::Timestamp(_, _))
    ) {
        return cast_timestamp_relaxed_tz_euclid(src, target_type, &cast_options);
    }

    match (src_type, target_type) {
        (DataType::Struct(_), DataType::Struct(target_fields)) => {
            cast_struct_array(src, target_fields)
        }
        (DataType::List(_), DataType::List(target_field)) => cast_list_array(src, target_field),
        (DataType::LargeList(_), DataType::LargeList(target_field)) => {
            cast_large_list_array(src, target_field)
        }
        (DataType::Map(_, _), DataType::Map(target_field, sorted)) => {
            cast_map_array(src, target_field, *sorted)
        }
        _ => {
            if let Some(scaled) = downscale_temporal_euclid(src, target_type, cast_options.safe)? {
                return Ok(scaled);
            }
            Ok(cast(src, target_type)?)
        }
    }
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
            if let Some(scaled) = downscale_temporal_euclid(arr, tf.data_type(), cast_options.safe)?
            {
                return Ok(Some(scaled));
            }
            Ok(None)
        },
    )
}

fn cast_struct_array(src: &ArrayRef, target_fields: &Fields) -> Result<ArrayRef> {
    let struct_array = src.as_any().downcast_ref::<StructArray>().ok_or_else(|| {
        DataFusionError::Internal("Failed to downcast array to StructArray".to_string())
    })?;

    let mut new_children: Vec<ArrayRef> = Vec::with_capacity(target_fields.len());
    for target_field in target_fields.iter() {
        let child = struct_array
            .column_by_name(target_field.name())
            .or_else(|| {
                struct_array
                    .fields()
                    .iter()
                    .position(|f| {
                        sail_common::utils::string::spark_case_insensitive_name_eq(
                            f.name(),
                            target_field.name(),
                        )
                    })
                    .and_then(|idx| struct_array.columns().get(idx))
            });
        if let Some(child) = child {
            new_children.push(cast_array_recursively(child, target_field.data_type())?);
        } else if target_field.is_nullable() {
            new_children.push(new_null_array(target_field.data_type(), struct_array.len()));
        } else {
            return Err(DataFusionError::Plan(format!(
                "Missing required field '{}' in nested struct",
                target_field.name()
            )));
        }
    }

    let new_struct = StructArray::try_new(
        target_fields.clone(),
        new_children,
        struct_array.nulls().cloned(),
    )?;
    Ok(Arc::new(new_struct))
}

fn cast_list_array(src: &ArrayRef, target_field: &FieldRef) -> Result<ArrayRef> {
    let list_array = src.as_any().downcast_ref::<ListArray>().ok_or_else(|| {
        DataFusionError::Internal("Failed to downcast array to ListArray".to_string())
    })?;

    let values = cast_array_recursively(list_array.values(), target_field.data_type())?;
    let new_list = ListArray::try_new(
        target_field.clone(),
        list_array.offsets().clone(),
        values,
        list_array.nulls().cloned(),
    )?;
    Ok(Arc::new(new_list))
}

fn cast_large_list_array(src: &ArrayRef, target_field: &FieldRef) -> Result<ArrayRef> {
    let list_array = src
        .as_any()
        .downcast_ref::<LargeListArray>()
        .ok_or_else(|| {
            DataFusionError::Internal("Failed to downcast array to LargeListArray".to_string())
        })?;

    let values = cast_array_recursively(list_array.values(), target_field.data_type())?;
    let new_list = LargeListArray::try_new(
        target_field.clone(),
        list_array.offsets().clone(),
        values,
        list_array.nulls().cloned(),
    )?;
    Ok(Arc::new(new_list))
}

fn cast_map_array(src: &ArrayRef, target_field: &FieldRef, sorted: bool) -> Result<ArrayRef> {
    let map_array = src.as_any().downcast_ref::<MapArray>().ok_or_else(|| {
        DataFusionError::Internal("Failed to downcast array to MapArray".to_string())
    })?;
    let entries: ArrayRef = Arc::new(map_array.entries().clone());
    let cast_entries = cast_array_recursively(&entries, target_field.data_type())?;
    let struct_entries = cast_entries
        .as_any()
        .downcast_ref::<StructArray>()
        .ok_or_else(|| {
            DataFusionError::Internal("Map entries must be struct arrays after casting".to_string())
        })?
        .clone();
    let new_map = MapArray::try_new(
        target_field.clone(),
        map_array.offsets().clone(),
        struct_entries,
        map_array.nulls().cloned(),
        sorted,
    )?;
    Ok(Arc::new(new_map))
}

pub fn read_record_batches(data: &[u8]) -> Result<Vec<RecordBatch>> {
    let cursor = Cursor::new(data);
    let reader = StreamReader::try_new(cursor, None)?;
    let mut batches = Vec::new();
    for batch in reader {
        batches.push(batch?);
    }
    Ok(batches)
}

pub fn write_record_batches(batches: &[RecordBatch], schema: &Schema) -> Result<Vec<u8>> {
    let mut output = Vec::new();
    let mut writer = StreamWriter::try_new(&mut output, schema)?;
    for batch in batches {
        writer.write(batch)?;
    }
    writer.finish()?;
    Ok(output)
}

pub fn record_batch_with_schema(batch: RecordBatch, schema: &SchemaRef) -> Result<RecordBatch> {
    Ok(RecordBatch::try_new_with_options(
        schema.clone(),
        batch.columns().to_vec(),
        &RecordBatchOptions::default().with_row_count(Some(batch.num_rows())),
    )?)
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::arrow::array::{
        ArrayRef, DictionaryArray, FixedSizeListArray, Int32Array, RunArray, StructArray,
        UnionArray,
    };
    use datafusion::arrow::buffer::OffsetBuffer;
    use datafusion::arrow::datatypes::{Field, Fields, UnionFields};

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

        // Map with non-null values cast to nullable values, and sliced reverse direction.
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

        // Sliced List with hidden leading null narrows to non-nullable element cleanly.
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

        // Sliced ListView with hidden leading null narrows to non-nullable element cleanly.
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

        // Degenerate FixedSizeList(Struct, 0) preserves length.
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

        // Dictionary, RunEndEncoded, and Union wrapping Struct cast positionally.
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

        // Non-nullable struct target still rejects unmasked nulls.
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
