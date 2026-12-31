// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema};
use sail_common_datafusion::utils::datetime::arrow_timezone_label;

use crate::error::{PlanBackendError, PlanBackendResult};

/// Relabels all timezone-aware `Timestamp(unit, Some(_))` types in `schema` (including nested
/// containers) to use the Arrow timezone label of `session_timezone`.
pub fn relabel_schema_timestamps(schema: &Schema, session_timezone: &str) -> Schema {
    let tz_label: Arc<str> = Arc::from(arrow_timezone_label(session_timezone).as_ref());
    let fields: Vec<Arc<Field>> = schema
        .fields()
        .iter()
        .map(|field| Arc::new(relabel_field_timestamps(field, &tz_label)))
        .collect();
    Schema::new_with_metadata(fields, schema.metadata().clone())
}

/// Returns `true` when `from` and `to` differ only in the timezone label of timezone-aware
/// `Timestamp(unit, Some(_))` types (a zero-cost metadata-only Arrow cast).
pub(crate) fn is_timestamp_relabel_only(from: &DataType, to: &DataType) -> bool {
    if from == to {
        return false;
    }
    match (from, to) {
        (DataType::Timestamp(u1, Some(_)), DataType::Timestamp(u2, Some(_))) => u1 == u2,
        (DataType::List(a), DataType::List(b))
        | (DataType::LargeList(a), DataType::LargeList(b)) => {
            is_timestamp_relabel_only(a.data_type(), b.data_type())
        }
        (DataType::FixedSizeList(a, la), DataType::FixedSizeList(b, lb)) => {
            la == lb && is_timestamp_relabel_only(a.data_type(), b.data_type())
        }
        (DataType::Struct(a), DataType::Struct(b)) => {
            a.len() == b.len()
                && a.iter().zip(b.iter()).all(|(fa, fb)| {
                    fa.name() == fb.name()
                        && (fa.data_type() == fb.data_type()
                            || is_timestamp_relabel_only(fa.data_type(), fb.data_type()))
                })
        }
        (DataType::Map(a, sa), DataType::Map(b, sb)) => {
            sa == sb && is_timestamp_relabel_only(a.data_type(), b.data_type())
        }
        _ => false,
    }
}

/// Verifies that `actual` matches `expected` by field position, name (including duplicate names),
/// data type, nullability, field metadata, and schema metadata.
pub fn validate_arrow_schema_match(actual: &Schema, expected: &Schema) -> PlanBackendResult<()> {
    if actual.fields().len() != expected.fields().len() {
        return Err(PlanBackendError::SchemaMismatch(format!(
            "expected {} fields, got {}",
            expected.fields().len(),
            actual.fields().len()
        )));
    }
    for (i, (actual_field, expected_field)) in actual
        .fields()
        .iter()
        .zip(expected.fields().iter())
        .enumerate()
    {
        if actual_field.name() != expected_field.name()
            || !arrow_types_admission_compatible(
                actual_field.data_type(),
                expected_field.data_type(),
            )
            || actual_field.is_nullable() != expected_field.is_nullable()
            || actual_field.metadata() != expected_field.metadata()
        {
            return Err(PlanBackendError::SchemaMismatch(format!(
                "field mismatch at position {i}: expected {expected_field:?}, got {actual_field:?}"
            )));
        }
    }
    if actual.metadata() != expected.metadata() {
        return Err(PlanBackendError::SchemaMismatch(format!(
            "schema metadata mismatch: expected {:?}, got {:?}",
            expected.metadata(),
            actual.metadata()
        )));
    }
    Ok(())
}

fn relabel_field_timestamps(field: &Field, tz_label: &Arc<str>) -> Field {
    let dt = relabel_data_type_timestamps(field.data_type(), tz_label);
    field.clone().with_data_type(dt)
}

fn relabel_data_type_timestamps(dt: &DataType, tz_label: &Arc<str>) -> DataType {
    match dt {
        DataType::Timestamp(unit, Some(_)) => {
            DataType::Timestamp(*unit, Some(Arc::clone(tz_label)))
        }
        DataType::List(field) => {
            DataType::List(Arc::new(relabel_field_timestamps(field, tz_label)))
        }
        DataType::LargeList(field) => {
            DataType::LargeList(Arc::new(relabel_field_timestamps(field, tz_label)))
        }
        DataType::FixedSizeList(field, len) => {
            DataType::FixedSizeList(Arc::new(relabel_field_timestamps(field, tz_label)), *len)
        }
        DataType::Struct(fields) => DataType::Struct(
            fields
                .iter()
                .map(|f| Arc::new(relabel_field_timestamps(f, tz_label)))
                .collect(),
        ),
        DataType::Map(field, sorted) => {
            DataType::Map(Arc::new(relabel_field_timestamps(field, tz_label)), *sorted)
        }
        other => other.clone(),
    }
}

fn arrow_types_admission_compatible(actual: &DataType, expected: &DataType) -> bool {
    if actual == expected {
        return true;
    }
    match (actual, expected) {
        (DataType::Decimal32(p1, s1), DataType::Decimal128(p2, s2))
        | (DataType::Decimal64(p1, s1), DataType::Decimal128(p2, s2)) => p1 == p2 && s1 == s2,
        (DataType::ListView(a), DataType::List(e))
        | (DataType::LargeListView(a), DataType::LargeList(e))
        | (DataType::List(a), DataType::List(e))
        | (DataType::LargeList(a), DataType::LargeList(e)) => {
            a.is_nullable() == e.is_nullable()
                && arrow_types_admission_compatible(a.data_type(), e.data_type())
        }
        (DataType::FixedSizeList(a, sa), DataType::FixedSizeList(e, se)) => {
            sa == se
                && a.is_nullable() == e.is_nullable()
                && arrow_types_admission_compatible(a.data_type(), e.data_type())
        }
        (DataType::Struct(af), DataType::Struct(ef)) if af.len() == ef.len() => {
            af.iter().zip(ef.iter()).all(|(a, e)| {
                a.name() == e.name()
                    && a.is_nullable() == e.is_nullable()
                    && arrow_types_admission_compatible(a.data_type(), e.data_type())
            })
        }
        (DataType::Map(a, sa), DataType::Map(e, se)) => {
            sa == se
                && a.is_nullable() == e.is_nullable()
                && arrow_types_admission_compatible(a.data_type(), e.data_type())
        }
        _ => false,
    }
}
