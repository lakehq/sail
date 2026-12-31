// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow_schema::{DataType, FieldRef};
use datafusion_expr::type_coercion::functions::fields_with_udf;
use datafusion_expr::{AggregateUDF, Operator, ScalarUDF, WindowUDF};
use datafusion_expr_common::type_coercion::binary::{
    BinaryTypeCoercer, comparison_coercion_with_session_timezone,
};

use crate::error::{PlanFunctionError, PlanFunctionResult};

pub(crate) fn coerce_scalar_udf_fields(
    udf: &ScalarUDF,
    raw_fields: &[FieldRef],
) -> PlanFunctionResult<Vec<FieldRef>> {
    fields_with_udf(raw_fields, udf)
        .map(|coerced| restore_unchanged_field_metadata(raw_fields, coerced))
        .map_err(PlanFunctionError::DataFusionError)
}

pub(crate) fn coerce_aggregate_udf_fields(
    udf: &AggregateUDF,
    raw_fields: &[FieldRef],
) -> PlanFunctionResult<Vec<FieldRef>> {
    fields_with_udf(raw_fields, udf)
        .map(|coerced| restore_unchanged_field_metadata(raw_fields, coerced))
        .map_err(PlanFunctionError::DataFusionError)
}

pub(crate) fn coerce_window_udf_fields(
    udf: &WindowUDF,
    raw_fields: &[FieldRef],
) -> PlanFunctionResult<Vec<FieldRef>> {
    fields_with_udf(raw_fields, udf)
        .map(|coerced| restore_unchanged_field_metadata(raw_fields, coerced))
        .map_err(PlanFunctionError::DataFusionError)
}

pub(crate) fn binary_result_type(
    left: &DataType,
    op: Operator,
    right: &DataType,
    session_timezone: &str,
) -> PlanFunctionResult<DataType> {
    if matches!(
        op,
        Operator::Eq
            | Operator::NotEq
            | Operator::Lt
            | Operator::LtEq
            | Operator::Gt
            | Operator::GtEq
            | Operator::IsDistinctFrom
            | Operator::IsNotDistinctFrom
            | Operator::And
            | Operator::Or
            | Operator::RegexMatch
            | Operator::RegexIMatch
            | Operator::RegexNotMatch
            | Operator::RegexNotIMatch
    ) {
        return Ok(DataType::Boolean);
    }
    if op == Operator::StringConcat {
        return Ok(
            if matches!(left, DataType::LargeUtf8) || matches!(right, DataType::LargeUtf8) {
                DataType::LargeUtf8
            } else {
                DataType::Utf8
            },
        );
    }
    let norm_left;
    let norm_right;
    let (eff_left, eff_right) = if type_contains_list_view(left) || type_contains_list_view(right) {
        norm_left = normalize_list_view_type(left);
        norm_right = normalize_list_view_type(right);
        (&norm_left, &norm_right)
    } else {
        (left, right)
    };
    let mut coercer = BinaryTypeCoercer::new(eff_left, &op, eff_right);
    if !session_timezone.is_empty() {
        coercer = coercer.with_session_time_zone(Some(session_timezone));
    }
    coercer
        .get_result_type()
        .map_err(PlanFunctionError::DataFusionError)
}

fn normalize_list_view_type(dt: &DataType) -> DataType {
    match dt {
        DataType::ListView(f) => DataType::List(Arc::new(
            f.as_ref()
                .clone()
                .with_data_type(normalize_list_view_type(f.data_type())),
        )),
        DataType::LargeListView(f) => DataType::LargeList(Arc::new(
            f.as_ref()
                .clone()
                .with_data_type(normalize_list_view_type(f.data_type())),
        )),
        DataType::List(f) => DataType::List(Arc::new(
            f.as_ref()
                .clone()
                .with_data_type(normalize_list_view_type(f.data_type())),
        )),
        DataType::LargeList(f) => DataType::LargeList(Arc::new(
            f.as_ref()
                .clone()
                .with_data_type(normalize_list_view_type(f.data_type())),
        )),
        DataType::FixedSizeList(f, n) => DataType::FixedSizeList(
            Arc::new(
                f.as_ref()
                    .clone()
                    .with_data_type(normalize_list_view_type(f.data_type())),
            ),
            *n,
        ),
        DataType::Map(f, sorted) => DataType::Map(
            Arc::new(
                f.as_ref()
                    .clone()
                    .with_data_type(normalize_list_view_type(f.data_type())),
            ),
            *sorted,
        ),
        DataType::Struct(fields) => DataType::Struct(
            fields
                .iter()
                .map(|f| {
                    Arc::new(
                        f.as_ref()
                            .clone()
                            .with_data_type(normalize_list_view_type(f.data_type())),
                    )
                })
                .collect(),
        ),
        other => other.clone(),
    }
}

fn type_contains_list_view(dt: &DataType) -> bool {
    match dt {
        DataType::ListView(_) | DataType::LargeListView(_) => true,
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::FixedSizeList(f, _)
        | DataType::Map(f, _) => type_contains_list_view(f.data_type()),
        DataType::Struct(fields) => fields
            .iter()
            .any(|f| type_contains_list_view(f.data_type())),
        _ => false,
    }
}

pub(crate) fn binary_coercion_targets(
    left_dt: &DataType,
    op: Operator,
    right_dt: &DataType,
    session_timezone: &str,
) -> PlanFunctionResult<(DataType, DataType)> {
    if matches!(op, Operator::And | Operator::Or) {
        return Ok((DataType::Boolean, DataType::Boolean));
    }
    let norm_left;
    let norm_right;
    let (eff_left, eff_right) =
        if type_contains_list_view(left_dt) || type_contains_list_view(right_dt) {
            norm_left = normalize_list_view_type(left_dt);
            norm_right = normalize_list_view_type(right_dt);
            (&norm_left, &norm_right)
        } else {
            (left_dt, right_dt)
        };
    let mut coercer = BinaryTypeCoercer::new(eff_left, &op, eff_right);
    if !session_timezone.is_empty() {
        coercer = coercer.with_session_time_zone(Some(session_timezone));
    }
    coercer
        .get_input_types()
        .map_err(PlanFunctionError::DataFusionError)
}

pub(crate) fn common_branch_type(
    fields: &[FieldRef],
    session_timezone: &str,
) -> PlanFunctionResult<DataType> {
    let tz: Option<&str> = (!session_timezone.is_empty()).then_some(session_timezone);
    let mut acc: Option<DataType> = None;
    for f in fields {
        let dt = f.data_type();
        if matches!(dt, DataType::Null) {
            continue;
        }
        acc = Some(match acc {
            None => dt.clone(),
            Some(prev) if prev == *dt => prev,
            Some(prev) => match comparison_coercion_with_session_timezone(&prev, dt, tz) {
                Some(common) => common,
                None if same_data_type_ignoring_inner_field_flags(&prev, dt) => prev,
                None => {
                    return Err(PlanFunctionError::invalid(format!(
                        "cannot coerce branch types {prev} and {dt} to a common type"
                    )));
                }
            },
        });
    }
    Ok(acc.unwrap_or(DataType::Null))
}

/// Returns `true` when `a` and `b` represent the same semantic Arrow data type, differing only
/// in nested container field names or element nullability flags (such as DataFusion normalizing
/// `List(non-null T)` to `List(nullable T)` during UDF field coercion).
pub(crate) fn same_data_type_ignoring_inner_field_flags(a: &DataType, b: &DataType) -> bool {
    match (a, b) {
        (DataType::List(fa), DataType::List(fb))
        | (DataType::LargeList(fa), DataType::LargeList(fb))
        | (DataType::ListView(fa), DataType::ListView(fb))
        | (DataType::LargeListView(fa), DataType::LargeListView(fb)) => {
            same_data_type_ignoring_inner_field_flags(fa.data_type(), fb.data_type())
        }
        (DataType::FixedSizeList(fa, la), DataType::FixedSizeList(fb, lb)) => {
            la == lb && same_data_type_ignoring_inner_field_flags(fa.data_type(), fb.data_type())
        }
        (DataType::Map(fa, sa), DataType::Map(fb, sb)) => {
            sa == sb && same_data_type_ignoring_inner_field_flags(fa.data_type(), fb.data_type())
        }
        (DataType::Struct(fa), DataType::Struct(fb)) => {
            fa.len() == fb.len()
                && fa.iter().zip(fb.iter()).all(|(a, b)| {
                    a.name() == b.name()
                        && same_data_type_ignoring_inner_field_flags(a.data_type(), b.data_type())
                })
        }
        _ => a == b,
    }
}

fn restore_unchanged_field_metadata(
    raw_fields: &[FieldRef],
    coerced: Vec<FieldRef>,
) -> Vec<FieldRef> {
    raw_fields
        .iter()
        .zip(coerced)
        .map(|(raw, out)| {
            if out.data_type() == raw.data_type()
                && out.metadata().is_empty()
                && !raw.metadata().is_empty()
            {
                Arc::new(out.as_ref().clone().with_metadata(raw.metadata().clone()))
            } else {
                out
            }
        })
        .collect()
}
