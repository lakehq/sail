// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayData, ArrayRef, AsArray, make_array};
use datafusion::arrow::datatypes::{
    ArrowTimestampType, DataType, Field, FieldRef, TimeUnit, TimestampMicrosecondType,
    TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType,
};
use datafusion_common::{DataFusionError, Result};

use crate::metadata::TYPE_METADATA_KEYS;

fn field_type_metadata_matches(src: &Field, dst: &Field) -> bool {
    TYPE_METADATA_KEYS
        .iter()
        .all(|&key| src.metadata().get(key) == dst.metadata().get(key))
}

/// Returns `true` when `src` can be transformed to `dst` via zero-copy metadata/label relabeling
/// alone (enforcing exact `TYPE_METADATA_KEYS` equality, no nullability narrowing, and strict
/// `Map` / `RunEndEncoded` non-null invariants).
pub fn can_relabel_zero_copy(src: &DataType, dst: &DataType) -> bool {
    if src == dst {
        return true;
    }
    let field_ok = |a: &FieldRef, b: &FieldRef| {
        (!a.is_nullable() || b.is_nullable())
            && field_type_metadata_matches(a, b)
            && can_relabel_zero_copy(a.data_type(), b.data_type())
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
            k1 == k2 && can_relabel_zero_copy(v1, v2)
        }
        (DataType::RunEndEncoded(r1, v1), DataType::RunEndEncoded(r2, v2)) => {
            r1.data_type() == r2.data_type() && !r2.is_nullable() && field_ok(v1, v2)
        }
        _ => false,
    }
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
