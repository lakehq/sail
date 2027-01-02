// SPDX-License-Identifier: Apache-2.0

use std::sync::{Arc, OnceLock};

use arrow_schema::extension::{EXTENSION_TYPE_METADATA_KEY, EXTENSION_TYPE_NAME_KEY};
use datafusion::arrow::array::{
    Array, ArrayData, ArrayRef, AsArray, RecordBatch, RecordBatchOptions, make_array,
};
use datafusion::arrow::datatypes::{
    ArrowTimestampType, DataType, Field, FieldRef, Schema, TimeUnit, TimestampMicrosecondType,
    TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType,
};
use datafusion_common::{DataFusionError, Result, ScalarValue};

use crate::metadata::TYPE_METADATA_KEYS;
use crate::utils::scalar::scalar_from_array;
use crate::uuid::UUID_EXTENSION_NAME;

pub(crate) fn utc_tz() -> &'static Arc<str> {
    static UTC: OnceLock<Arc<str>> = OnceLock::new();
    UTC.get_or_init(|| Arc::from("UTC"))
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum RelabelMetaPolicy {
    Exact,
    AllowUuidStrip,
    AllowDropped,
}

fn field_type_metadata_matches(src: &Field, dst: &Field, policy: RelabelMetaPolicy) -> bool {
    match policy {
        RelabelMetaPolicy::AllowDropped => TYPE_METADATA_KEYS.iter().all(|&key| {
            let actual_val = src.metadata().get(key);
            actual_val.is_none() || actual_val == dst.metadata().get(key)
        }),
        RelabelMetaPolicy::Exact | RelabelMetaPolicy::AllowUuidStrip => {
            let strip_uuid = policy == RelabelMetaPolicy::AllowUuidStrip
                && src.extension_type_name() == Some(UUID_EXTENSION_NAME)
                && dst.extension_type_name().is_none();
            TYPE_METADATA_KEYS.iter().all(|&key| {
                (strip_uuid
                    && (key == EXTENSION_TYPE_NAME_KEY || key == EXTENSION_TYPE_METADATA_KEY))
                    || src.metadata().get(key) == dst.metadata().get(key)
            })
        }
    }
}

fn can_relabel_zero_copy_inner(src: &DataType, dst: &DataType, policy: RelabelMetaPolicy) -> bool {
    if src == dst {
        return true;
    }
    let field_ok = |a: &FieldRef, b: &FieldRef| {
        (!a.is_nullable() || b.is_nullable())
            && field_type_metadata_matches(a, b, policy)
            && can_relabel_zero_copy_inner(a.data_type(), b.data_type(), policy)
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
            k1 == k2 && can_relabel_zero_copy_inner(v1, v2, policy)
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
    can_relabel_zero_copy_inner(src, dst, RelabelMetaPolicy::Exact)
}

/// Variant of [`can_relabel_zero_copy`] permitting zero-copy removal of the `arrow.uuid`
/// extension marker on the PySpark Arrow wire boundary.
pub fn can_relabel_zero_copy_allowing_uuid_strip(src: &DataType, dst: &DataType) -> bool {
    can_relabel_zero_copy_inner(src, dst, RelabelMetaPolicy::AllowUuidStrip)
}

/// Variant of [`can_relabel_zero_copy`] permitting `src` to have dropped (never conflicted on)
/// logical-type metadata keys in [`TYPE_METADATA_KEYS`] relative to `dst` (for restoring
/// constant-folded nested literals after `SimplifyExpressions`).
pub fn can_relabel_allowing_dropped_type_metadata(src: &DataType, dst: &DataType) -> bool {
    can_relabel_zero_copy_inner(src, dst, RelabelMetaPolicy::AllowDropped)
}

/// Zero-copy recursive relabeling of an [`ArrayData`] to `target_type` across all 10 Arrow
/// container/encoding types.
fn relabel_array_data(data: ArrayData, target_type: DataType) -> Result<ArrayData> {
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

fn relabel_flat_timestamp<T: ArrowTimestampType>(
    array: &ArrayRef,
    dst_tz: Option<Arc<str>>,
) -> Result<ArrayRef> {
    let prim = array.as_primitive_opt::<T>().ok_or_else(|| {
        DataFusionError::Internal(format!(
            "Failed to downcast timestamp array: {}",
            array.data_type()
        ))
    })?;
    Ok(Arc::new(prim.clone().with_timezone_opt(dst_tz)))
}

/// Zero-copy recursive relabeling of an [`ArrayRef`] to `target_type` (with an $O(1)$
/// `with_timezone_opt` fast path on flat `Timestamp` arrays).
pub fn relabel_array(array: &ArrayRef, target_type: &DataType) -> Result<ArrayRef> {
    if array.data_type() == target_type {
        return Ok(Arc::clone(array));
    }
    if let (DataType::Timestamp(u1, _), DataType::Timestamp(u2, dst_tz)) =
        (array.data_type(), target_type)
        && u1 == u2
    {
        return match u1 {
            TimeUnit::Second => {
                relabel_flat_timestamp::<TimestampSecondType>(array, dst_tz.clone())
            }
            TimeUnit::Millisecond => {
                relabel_flat_timestamp::<TimestampMillisecondType>(array, dst_tz.clone())
            }
            TimeUnit::Microsecond => {
                relabel_flat_timestamp::<TimestampMicrosecondType>(array, dst_tz.clone())
            }
            TimeUnit::Nanosecond => {
                relabel_flat_timestamp::<TimestampNanosecondType>(array, dst_tz.clone())
            }
        };
    }
    Ok(make_array(relabel_array_data(
        array.to_data(),
        target_type.clone(),
    )?))
}

/// Zero-copy recursive relabeling of a [`ScalarValue`] to `target_type` (preserving nested list
/// child fields via [`scalar_from_array`]).
pub fn relabel_scalar(scalar: &ScalarValue, target_type: &DataType) -> Result<ScalarValue> {
    if &scalar.data_type() == target_type {
        return Ok(scalar.clone());
    }
    let arr = scalar.to_array_of_size(1)?;
    let relabeled = relabel_array(&arr, target_type)?;
    scalar_from_array(&relabeled, 0)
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
