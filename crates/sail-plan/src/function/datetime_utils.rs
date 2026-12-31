// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Fields, IntervalUnit, TimeUnit};
use datafusion_common::{DFSchema, Result as DataFusionResult, ScalarValue};
use datafusion_expr::{ExprSchemable, Operator, ScalarUDF, cast, expr, lit};
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common_datafusion::data_type::{
    has_unique_field_names, list_element_field, struct_fields_by_name,
    struct_names_same_unique_set, unwrap_dictionary_and_ree, unwrap_encoded_field,
};
use sail_common_datafusion::metadata::{
    cast_output_nullable, coerced_type_field, data_type_contains_time, explicit_cast_target_field,
    field_time_precision, field_with_type_metadata, fields_have_same_logical_type,
    overlay_type_metadata, sync_top_level_type_metadata, unwrap_time_encodings,
};
use sail_common_datafusion::session::plan::PlanFormatter;
use sail_common_datafusion::time_truncate::truncate_time_expr_for_coercion_if_needed;
use sail_common_datafusion::type_coercion::binary_type_coercion::comparison_coercion_with_session_timezone;
use sail_function::scalar::datetime::timestamp_add_interval::TimestampAddInterval;
use sail_function::scalar::datetime::timestamp_cast::{
    cast_local_to_ltz_bijective, cast_timestamp_ntz_to_ltz, session_wall_clock,
};
use sail_function::scalar::r#struct::struct_rename::{
    can_cast_struct_for_coercion, cast_struct_for_coercion, cast_struct_for_coercion_to_field,
};
use sail_logical_optimizer::type_coercion::coerce_expr_to_target_field;

use crate::config::PlanConfig;
use crate::error::{PlanError, PlanResult};
use crate::function::common::ScalarFunctionInput;

/// Spark's TIMESTAMP +/- INTERVAL, which adds the months and days of the interval to the
/// wall-clock time in the session time zone (`DateTimeUtils.timestampAddInterval`). Arrow adds a
/// day-time interval as a duration, and the months and days of other intervals in the time zone of
/// the label. Returns `None` when they agree, or when the operands are not a TIMESTAMP and an
/// interval.
pub(crate) fn session_timestamp_interval_arithmetic(
    left: &expr::Expr,
    left_type: &DataType,
    op: Operator,
    right: &expr::Expr,
    right_type: &DataType,
    session_timezone: &Arc<str>,
) -> Option<expr::Expr> {
    let (timestamp, label, interval, interval_type) = match (op, left_type, right_type) {
        (
            Operator::Plus | Operator::Minus,
            DataType::Timestamp(TimeUnit::Microsecond, Some(label)),
            _,
        ) if is_interval(right_type) => (left, label, right, right_type),
        (Operator::Plus, _, DataType::Timestamp(TimeUnit::Microsecond, Some(label)))
            if is_interval(left_type) =>
        {
            (right, label, left, left_type)
        }
        _ => return None,
    };
    // Without DST changes, days are 24 hours, and months agree in the same time zone.
    if has_constant_offset(session_timezone)
        && (matches!(interval_type, DataType::Duration(_)) || label == session_timezone)
    {
        return None;
    }
    let session_label =
        sail_common_datafusion::utils::datetime::arrow_timezone_label(session_timezone);
    // The result is labelled with the session time zone, which functions such as `hour` read it in.
    let timestamp = if label.as_ref() == session_label.as_ref() {
        timestamp.clone()
    } else {
        cast(
            timestamp.clone(),
            DataType::Timestamp(
                TimeUnit::Microsecond,
                Some(Arc::from(session_label.as_ref())),
            ),
        )
    };
    // A day-time interval shorter than a day only adds to the instant.
    if let expr::Expr::Literal(ScalarValue::DurationMicrosecond(Some(micros)), _) = interval
        && micros.unsigned_abs() < 86_400_000_000
    {
        return Some(if op == Operator::Minus {
            timestamp - interval.clone()
        } else {
            timestamp + interval.clone()
        });
    }
    Some(add_interval_in_session_timezone(
        timestamp,
        interval.clone(),
        op == Operator::Minus,
        session_timezone,
    ))
}

/// Adds an interval to a TIMESTAMP like Spark: the months and then the days on the wall-clock time
/// in the session time zone, and the rest on the instant. A day-time interval adds its whole days
/// as days. The result keeps the zone label of the TIMESTAMP.
pub(crate) fn add_interval_in_session_timezone(
    timestamp: expr::Expr,
    interval: expr::Expr,
    negated: bool,
    session_timezone: &Arc<str>,
) -> expr::Expr {
    ScalarUDF::from(TimestampAddInterval::new()).call(vec![
        timestamp,
        interval,
        lit(session_timezone.as_ref()),
        lit(negated),
    ])
}

/// Spark's TIMESTAMP - TIMESTAMP, which subtracts the wall-clock times in the session time zone
/// (`DateTimeUtils.subtractTimestamps`). Arrow subtracts the instants. Returns `None` when they
/// agree, or when the operands are not both TIMESTAMP.
pub(crate) fn session_timestamp_subtraction(
    left: &expr::Expr,
    left_type: &DataType,
    right: &expr::Expr,
    right_type: &DataType,
    session_timezone: &Arc<str>,
) -> Option<expr::Expr> {
    match (left_type, right_type) {
        (
            DataType::Timestamp(TimeUnit::Microsecond, Some(_)),
            DataType::Timestamp(TimeUnit::Microsecond, Some(_)),
        ) if !has_constant_offset(session_timezone) => {
            let timestamp_ntz = DataType::Timestamp(TimeUnit::Microsecond, None);
            Some(
                session_wall_clock(left.clone(), &timestamp_ntz, session_timezone)
                    - session_wall_clock(right.clone(), &timestamp_ntz, session_timezone),
            )
        }
        _ => None,
    }
}

/// Whether a time zone label is UTC or a fixed offset, in which days are 24 hours. Spark's short IDs
/// EST, MST and HST are fixed offsets (`java.time.ZoneId.SHORT_IDS`), unlike the zones of the same
/// names in the time zone database.
pub(crate) fn has_constant_offset(timezone: &str) -> bool {
    matches!(
        SparkTimeZone::parse(timezone),
        Ok(SparkTimeZone::FixedOffset(_))
    )
}

pub(super) fn is_interval(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Duration(TimeUnit::Microsecond)
            | DataType::Interval(IntervalUnit::YearMonth | IntervalUnit::MonthDayNano)
    )
}

/// Spark's common type for TIMESTAMP_NTZ and TIMESTAMP values is TIMESTAMP, which Sail labels with
/// the session time zone. DataFusion would read TIMESTAMP_NTZ values as UTC and keep the TIMESTAMP
/// values' own zone label, which other functions read them in.
pub(crate) fn coerce_timestamp_ntz_values(
    values: Vec<expr::Expr>,
    schema: &DFSchema,
    session_timezone: &Arc<str>,
) -> PlanResult<Vec<expr::Expr>> {
    let types = values
        .iter()
        .map(|value| value.get_type(schema))
        .collect::<Result<Vec<_>, _>>()?;
    if is_timestamp_ntz_mix(&types) {
        return Ok(values
            .into_iter()
            .zip(types)
            .map(|(value, data_type)| {
                cast_to_session_timestamp(value, &data_type, session_timezone)
            })
            .collect());
    }
    // Nested values mix TIMESTAMP_NTZ and TIMESTAMP in the same position.
    let mut common = None::<(DataType, bool)>;
    for data_type in types.iter().filter(|data_type| !data_type.is_null()) {
        common = Some(match common {
            None => (data_type.clone(), false),
            Some((common, mixed)) => {
                let Some((common, other)) =
                    common_timestamp_type(&common, data_type, session_timezone)
                else {
                    return Ok(cast_session_timestamps(values, &types, session_timezone));
                };
                (common, mixed || other)
            }
        });
    }
    let Some((target, true)) = common else {
        return Ok(values);
    };
    Ok(values
        .into_iter()
        .zip(types)
        .map(|(value, data_type)| {
            cast_to_common_timestamp_type(value, &data_type, &target, session_timezone)
        })
        .collect())
}

/// Whether the types mix TIMESTAMP_NTZ with TIMESTAMP.
pub(crate) fn is_timestamp_ntz_mix(types: &[DataType]) -> bool {
    types.iter().any(|data_type| {
        matches!(
            unwrap_dictionary_and_ree(data_type),
            DataType::Timestamp(_, None)
        )
    }) && types.iter().any(|data_type| {
        matches!(
            unwrap_dictionary_and_ree(data_type),
            DataType::Timestamp(_, Some(_))
        )
    })
}

/// Casts DATE values to TIMESTAMP or TIMESTAMP_NTZ when combined with timestamp values and no
/// string values are present.
///
/// Spark casts a DATE to TIMESTAMP at the start of its day in the session time zone, whatever
/// zone labels the other values, and labels the result with the session time zone.
pub(crate) fn coerce_date_timestamp_values(
    values: Vec<expr::Expr>,
    schema: &DFSchema,
    session_timezone: &Arc<str>,
) -> PlanResult<Vec<expr::Expr>> {
    let data_types = values
        .iter()
        .map(|value| value.get_type(schema))
        .collect::<Result<Vec<_>, _>>()?;
    let is_date = |dt: &DataType| {
        matches!(
            unwrap_dictionary_and_ree(dt),
            DataType::Date32 | DataType::Date64
        )
    };
    let is_string = |dt: &DataType| unwrap_dictionary_and_ree(dt).is_string();
    if data_types.iter().any(is_string) || !data_types.iter().any(is_date) {
        return Ok(values);
    }
    let local = if data_types.iter().any(|dt| {
        matches!(
            unwrap_dictionary_and_ree(dt),
            DataType::Timestamp(_, Some(_))
        )
    }) {
        true
    } else if data_types
        .iter()
        .any(|dt| matches!(unwrap_dictionary_and_ree(dt), DataType::Timestamp(_, None)))
    {
        false
    } else {
        return Ok(values);
    };
    Ok(values
        .into_iter()
        .zip(data_types)
        .map(|(value, data_type)| {
            if local {
                cast_to_session_timestamp(value, &data_type, session_timezone)
            } else if is_date(&data_type) {
                cast(value, DataType::Timestamp(TimeUnit::Microsecond, None))
            } else {
                value
            }
        })
        .collect())
}

/// Casts a DATE, TIMESTAMP_NTZ, or TIMESTAMP value to TIMESTAMP in the session time zone, leaving
/// other values to type coercion.
pub(crate) fn cast_to_session_timestamp(
    value: expr::Expr,
    data_type: &DataType,
    session_timezone: &Arc<str>,
) -> expr::Expr {
    let target = session_timestamp_type(session_timezone);
    match unwrap_dictionary_and_ree(data_type) {
        DataType::Date32 | DataType::Date64 => {
            cast_local_to_ltz_bijective(value, session_timezone, false)
        }
        DataType::Timestamp(_, None) => cast_timestamp_ntz_to_ltz(value, session_timezone, false),
        DataType::Timestamp(_, Some(_)) if data_type != &target => cast(value, target),
        _ => value,
    }
}

fn session_timestamp_type(session_timezone: &str) -> DataType {
    let label = sail_common_datafusion::utils::datetime::arrow_timezone_label(session_timezone);
    DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from(label.as_ref())))
}

/// A variadic function whose DATE, TIMESTAMP_NTZ, and TIMESTAMP arguments are cast to their common
/// type without string promotion.
pub(crate) fn with_timestamp_ntz_coercion<F>(
    f: F,
) -> impl Fn(ScalarFunctionInput) -> PlanResult<expr::Expr> + Send + Sync + 'static
where
    F: Fn(Vec<expr::Expr>) -> expr::Expr + Send + Sync + 'static,
{
    move |ScalarFunctionInput {
              arguments,
              function_context,
          }| {
        let timezone = &function_context.plan_config.session_timezone;
        let arguments = coerce_date_timestamp_values(arguments, function_context.schema, timezone)?;
        Ok(f(coerce_timestamp_ntz_values(
            arguments,
            function_context.schema,
            timezone,
        )?))
    }
}

/// Spark's common type for TIMESTAMP_NTZ and TIMESTAMP values in the same position of two types,
/// such as the elements of two arrays, which is TIMESTAMP in the session time zone. Returns `None`
/// when no position mixes them.
pub(crate) fn common_timestamp_ntz_type(
    left: &DataType,
    right: &DataType,
    session_timezone: &Arc<str>,
) -> Option<DataType> {
    match common_timestamp_type(left, right, session_timezone)? {
        (data_type, true) => Some(data_type),
        (_, false) => None,
    }
}

/// The common type of two types whose TIMESTAMP values are in the session time zone, and whether
/// a position mixes TIMESTAMP_NTZ and TIMESTAMP.
fn common_timestamp_type(
    left: &DataType,
    right: &DataType,
    session_timezone: &Arc<str>,
) -> Option<(DataType, bool)> {
    let field = |left: &FieldRef, right: &FieldRef| {
        let (data_type, mixed) =
            common_timestamp_type(left.data_type(), right.data_type(), session_timezone)?;
        let target = Field::new(
            left.name(),
            data_type,
            left.is_nullable() || right.is_nullable(),
        );
        let merged = coerced_type_field(&target, &[left.as_ref(), right.as_ref()]).ok()?;
        Some((
            Arc::new(overlay_type_metadata(left.as_ref(), &merged)),
            mixed,
        ))
    };
    if left == right {
        return Some((left.clone(), false));
    }
    match (
        unwrap_dictionary_and_ree(left),
        unwrap_dictionary_and_ree(right),
    ) {
        (DataType::Timestamp(_, None), DataType::Timestamp(_, Some(_)))
        | (DataType::Timestamp(_, Some(_)), DataType::Timestamp(_, None)) => {
            Some((session_timestamp_type(session_timezone), true))
        }
        (DataType::Timestamp(_, Some(_)), DataType::Timestamp(_, Some(_))) => {
            Some((session_timestamp_type(session_timezone), false))
        }
        (DataType::List(left), DataType::List(right)) => {
            field(left, right).map(|(field, mixed)| (DataType::List(field), mixed))
        }
        (DataType::LargeList(left), DataType::LargeList(right)) => {
            field(left, right).map(|(field, mixed)| (DataType::LargeList(field), mixed))
        }
        (DataType::FixedSizeList(left, size), DataType::FixedSizeList(right, right_size))
            if size == right_size =>
        {
            field(left, right).map(|(field, mixed)| (DataType::FixedSizeList(field, *size), mixed))
        }
        (DataType::Map(left, sorted), DataType::Map(right, _)) => {
            field(left, right).map(|(field, mixed)| (DataType::Map(field, *sorted), mixed))
        }
        (DataType::Struct(left), DataType::Struct(right)) if left.len() == right.len() => {
            let fields = if struct_names_same_unique_set(left, right) {
                let right_by_name: BTreeMap<&str, &FieldRef> =
                    right.iter().map(|f| (f.name().as_str(), f)).collect();
                left.iter()
                    .map(|left| field(left, right_by_name.get(left.name().as_str()).copied()?))
                    .collect::<Option<Vec<_>>>()?
            } else {
                left.iter()
                    .zip(right.iter())
                    .map(|(left, right)| field(left, right))
                    .collect::<Option<Vec<_>>>()?
            };
            let mixed = fields.iter().any(|(_, mixed)| *mixed);
            Some((
                DataType::Struct(
                    fields
                        .into_iter()
                        .map(|(field, _)| field)
                        .collect::<Fields>(),
                ),
                mixed,
            ))
        }
        _ => None,
    }
}

/// The types to cast two values to so that they agree on the TIMESTAMP_NTZ and TIMESTAMP values in
/// the same positions: their common type, or, when other positions differ too, the types with
/// their TIMESTAMP_NTZ and TIMESTAMP values in the session time zone, which leaves the other
/// positions to type coercion. Returns `None` when no position mixes them.
pub(crate) fn session_timestamp_targets(
    left: &DataType,
    right: &DataType,
    session_timezone: &Arc<str>,
) -> Option<(DataType, DataType)> {
    match common_timestamp_ntz_type(left, right, session_timezone) {
        Some(target) => Some((target.clone(), target)),
        None if mixes_timestamp_ntz(left, right) => Some((
            with_session_timestamps(left, &[right], session_timezone),
            with_session_timestamps(right, &[left], session_timezone),
        )),
        None => None,
    }
}

/// Casts the TIMESTAMP_NTZ and TIMESTAMP values of values that mix them in the same position to
/// TIMESTAMP in the session time zone, leaving the other positions to type coercion.
fn cast_session_timestamps(
    values: Vec<expr::Expr>,
    types: &[DataType],
    session_timezone: &Arc<str>,
) -> Vec<expr::Expr> {
    let mixed = types.iter().enumerate().any(|(i, left)| {
        types[i + 1..]
            .iter()
            .any(|right| mixes_timestamp_ntz(left, right))
    });
    if !mixed {
        return values;
    }
    values
        .into_iter()
        .zip(types)
        .enumerate()
        .map(|(i, (value, data_type))| {
            let others = types
                .iter()
                .enumerate()
                .filter_map(|(j, other)| (j != i).then_some(other))
                .collect::<Vec<_>>();
            let target = with_session_timestamps(data_type, &others, session_timezone);
            if &target == data_type {
                value
            } else {
                cast_struct_for_coercion(value, data_type, &target, false)
            }
        })
        .collect()
}

/// Whether two types mix TIMESTAMP_NTZ and TIMESTAMP values in the same position, whatever their
/// other positions are.
fn mixes_timestamp_ntz(left: &DataType, right: &DataType) -> bool {
    match (
        unwrap_dictionary_and_ree(left),
        unwrap_dictionary_and_ree(right),
    ) {
        (DataType::Timestamp(_, None), DataType::Timestamp(_, Some(_)))
        | (DataType::Timestamp(_, Some(_)), DataType::Timestamp(_, None)) => true,
        (
            DataType::List(left) | DataType::LargeList(left) | DataType::FixedSizeList(left, _),
            DataType::List(right) | DataType::LargeList(right) | DataType::FixedSizeList(right, _),
        )
        | (DataType::Map(left, _), DataType::Map(right, _)) => {
            mixes_timestamp_ntz(left.data_type(), right.data_type())
        }
        (DataType::Struct(left), DataType::Struct(right)) if left.len() == right.len() => {
            if struct_names_same_unique_set(left, right) {
                let right_by_name: BTreeMap<&str, &FieldRef> =
                    right.iter().map(|f| (f.name().as_str(), f)).collect();
                left.iter().any(|left| {
                    right_by_name
                        .get(left.name().as_str())
                        .is_some_and(|right| {
                            mixes_timestamp_ntz(left.data_type(), right.data_type())
                        })
                })
            } else {
                left.iter()
                    .zip(right.iter())
                    .any(|(left, right)| mixes_timestamp_ntz(left.data_type(), right.data_type()))
            }
        }
        _ => false,
    }
}

/// The type with its TIMESTAMP values, and the TIMESTAMP_NTZ values in the positions where another
/// type has TIMESTAMP values, as TIMESTAMP in the session time zone.
fn with_session_timestamps(
    data_type: &DataType,
    others: &[&DataType],
    session_timezone: &Arc<str>,
) -> DataType {
    let field = |field: &FieldRef, others: &[&DataType]| {
        Arc::new(
            field
                .as_ref()
                .clone()
                .with_data_type(with_session_timestamps(
                    field.data_type(),
                    others,
                    session_timezone,
                )),
        )
    };
    fn elements<'a>(others: &[&'a DataType]) -> Vec<&'a DataType> {
        others
            .iter()
            .filter_map(|other| match unwrap_dictionary_and_ree(other) {
                DataType::List(inner)
                | DataType::LargeList(inner)
                | DataType::FixedSizeList(inner, _)
                | DataType::Map(inner, _) => Some(inner.data_type()),
                _ => None,
            })
            .collect()
    }
    match unwrap_dictionary_and_ree(data_type) {
        DataType::Timestamp(_, Some(_)) => session_timestamp_type(session_timezone),
        DataType::Timestamp(_, None)
            if others.iter().any(|other| {
                matches!(
                    unwrap_dictionary_and_ree(other),
                    DataType::Timestamp(_, Some(_))
                )
            }) =>
        {
            session_timestamp_type(session_timezone)
        }
        DataType::List(inner) => DataType::List(field(inner, &elements(others))),
        DataType::LargeList(inner) => DataType::LargeList(field(inner, &elements(others))),
        DataType::FixedSizeList(inner, size) => {
            DataType::FixedSizeList(field(inner, &elements(others)), *size)
        }
        DataType::Map(inner, sorted) => DataType::Map(field(inner, &elements(others)), *sorted),
        DataType::Struct(fields) => DataType::Struct(
            fields
                .iter()
                .enumerate()
                .map(|(i, inner)| {
                    let others = others
                        .iter()
                        .filter_map(|other| match unwrap_dictionary_and_ree(other) {
                            DataType::Struct(other)
                                if struct_names_same_unique_set(fields, other) =>
                            {
                                other
                                    .iter()
                                    .find(|other| other.name() == inner.name())
                                    .map(|other| other.data_type())
                            }
                            DataType::Struct(other) if other.len() == fields.len() => {
                                other.get(i).map(|other| other.data_type())
                            }
                            _ => None,
                        })
                        .collect::<Vec<_>>();
                    field(inner, &others)
                })
                .collect(),
        ),
        _ => data_type.clone(),
    }
}

/// Casts a value to its common type with TIMESTAMP_NTZ and TIMESTAMP values.
pub(crate) fn cast_to_common_timestamp_type(
    value: expr::Expr,
    data_type: &DataType,
    target: &DataType,
    session_timezone: &Arc<str>,
) -> expr::Expr {
    match unwrap_dictionary_and_ree(data_type) {
        DataType::Timestamp(_, _) => cast_to_session_timestamp(value, data_type, session_timezone),
        DataType::Date32 | DataType::Date64
            if matches!(target, DataType::Timestamp(_, Some(_))) =>
        {
            cast_to_session_timestamp(value, data_type, session_timezone)
        }
        _ if data_type == target => value,
        _ => cast_struct_for_coercion(value, data_type, target, false),
    }
}

/// Casts a column/field expression to its common type with TIMESTAMP_NTZ and TIMESTAMP values,
/// preserving non-type metadata from `field`.
pub(crate) fn cast_to_common_timestamp_type_with_field(
    value: expr::Expr,
    field: &Field,
    target: &DataType,
    session_timezone: &Arc<str>,
) -> expr::Expr {
    let data_type = field.data_type();
    if data_type == target {
        return value;
    }
    let preserved_meta = sync_top_level_type_metadata(field.metadata(), &Default::default());
    let target_field = |metadata| {
        explicit_cast_target_field(
            target.clone(),
            cast_output_nullable(field, target),
            metadata,
        )
    };
    match (unwrap_dictionary_and_ree(data_type), target) {
        (DataType::Timestamp(_, _), _)
        | (DataType::Date32 | DataType::Date64, DataType::Timestamp(_, Some(_))) => {
            let converted = cast_to_session_timestamp(value, data_type, session_timezone);
            if preserved_meta.is_empty() {
                converted
            } else {
                expr::Expr::Cast(expr::Cast::new_from_field(
                    Box::new(converted),
                    target_field(preserved_meta),
                ))
            }
        }
        _ if preserved_meta.is_empty() => cast_struct_for_coercion(value, data_type, target, false),
        _ => {
            cast_struct_for_coercion_to_field(value, data_type, target_field(preserved_meta), false)
        }
    }
}

/// Casts two arrays whose elements mix TIMESTAMP_NTZ and TIMESTAMP values to their common type.
pub(crate) fn coerce_timestamp_ntz_arrays(
    left: expr::Expr,
    right: expr::Expr,
    schema: &DFSchema,
    session_timezone: &Arc<str>,
) -> PlanResult<(expr::Expr, expr::Expr)> {
    let (left_type, right_type) = (left.get_type(schema)?, right.get_type(schema)?);
    let Some((left_target, right_target)) =
        session_timestamp_targets(&left_type, &right_type, session_timezone)
    else {
        return Ok((left, right));
    };
    Ok((
        cast_to_common_timestamp_type(left, &left_type, &left_target, session_timezone),
        cast_to_common_timestamp_type(right, &right_type, &right_target, session_timezone),
    ))
}

/// Casts an array and an element that mix TIMESTAMP_NTZ and TIMESTAMP values to their common type.
pub(crate) fn coerce_timestamp_ntz_array_element(
    array: expr::Expr,
    element: expr::Expr,
    schema: &DFSchema,
    session_timezone: &Arc<str>,
) -> PlanResult<(expr::Expr, expr::Expr)> {
    let array_type = array.get_type(schema)?;
    let (DataType::List(field) | DataType::LargeList(field) | DataType::FixedSizeList(field, _)) =
        unwrap_dictionary_and_ree(&array_type)
    else {
        return Ok((array, element));
    };
    let element_type = element.get_type(schema)?;
    let Some((target, element_target)) =
        session_timestamp_targets(field.data_type(), &element_type, session_timezone)
    else {
        return Ok((array, element));
    };
    let field = Arc::new(field.as_ref().clone().with_data_type(target));
    let array_target = match unwrap_dictionary_and_ree(&array_type) {
        DataType::LargeList(_) => DataType::LargeList(field),
        DataType::FixedSizeList(_, size) => DataType::FixedSizeList(field, *size),
        _ => DataType::List(field),
    };
    Ok((
        cast_struct_for_coercion(array, &array_type, &array_target, false),
        cast_to_common_timestamp_type(element, &element_type, &element_target, session_timezone),
    ))
}

/// Labels a TIMESTAMP value with the session time zone, in which Spark reads its fields.
pub(crate) fn with_session_timezone_label(
    value: expr::Expr,
    schema: &DFSchema,
    session_timezone: &Arc<str>,
) -> PlanResult<expr::Expr> {
    Ok(match value.get_type(schema)? {
        DataType::Timestamp(unit, Some(timezone)) if timezone != *session_timezone => cast(
            value,
            DataType::Timestamp(unit, Some(Arc::clone(session_timezone))),
        ),
        _ => value,
    })
}

/// Coerces two comparison operands (including inside `NULLIF` and binary predicates) to their
/// common `TIME(p)` type, handling reordered unique-field structs by name, duplicate-field or
/// renamed structs positionally, non-ANSI string `TRY_CAST`, and sub-precision `TIME(p)` truncation.
pub(crate) fn coerce_time_comparison_operands(
    left: expr::Expr,
    right: expr::Expr,
    schema: &DFSchema,
    ansi_mode: bool,
    session_timezone_label: Option<&str>,
) -> DataFusionResult<(expr::Expr, expr::Expr)> {
    let (left, right, _, _) = coerce_time_comparison_operands_with_schemas(
        left,
        schema,
        right,
        schema,
        ansi_mode,
        session_timezone_label,
    )?;
    Ok((left, right))
}

/// Two-schema variant of [`coerce_time_comparison_operands`] for `IN` subqueries whose left and
/// right operands belong to separate logical plans, returning whether each side changed.
pub(crate) fn coerce_time_comparison_operands_with_schemas(
    left: expr::Expr,
    left_schema: &DFSchema,
    right: expr::Expr,
    right_schema: &DFSchema,
    ansi_mode: bool,
    session_timezone_label: Option<&str>,
) -> DataFusionResult<(expr::Expr, expr::Expr, bool, bool)> {
    let (_, left_field) = left.to_field(left_schema)?;
    let (_, right_field) = right.to_field(right_schema)?;
    let left_dt = left_field.data_type();
    let right_dt = right_field.data_type();
    if (!data_type_contains_time(left_dt) && !data_type_contains_time(right_dt))
        || left_dt == right_dt
    {
        return Ok((left, right, false, false));
    }
    let Some(common_dt) =
        comparison_coercion_with_session_timezone(left_dt, right_dt, session_timezone_label)
    else {
        return Ok((left, right, false, false));
    };
    if !data_type_contains_time(&common_dt)
        || !can_cast_struct_for_coercion(left_dt, &common_dt)
        || !can_cast_struct_for_coercion(right_dt, &common_dt)
    {
        return Ok((left, right, false, false));
    }
    let coerced_target = coerced_type_field(
        &Field::new("cmp", common_dt, true),
        &[left_field.as_ref(), right_field.as_ref()],
    )?;
    let coerce_side = |operand: expr::Expr,
                       src_field: &Field,
                       side_schema: &DFSchema|
     -> DataFusionResult<(expr::Expr, bool)> {
        if fields_have_same_logical_type(src_field, &coerced_target) {
            return Ok((operand, false));
        }
        if !ansi_mode && unwrap_dictionary_and_ree(src_field.data_type()).is_string() {
            let field = Arc::new(field_with_type_metadata("cast", &coerced_target, true));
            let casted =
                expr::Expr::TryCast(expr::TryCast::new_from_field(Box::new(operand), field));
            return Ok((
                truncate_time_expr_for_coercion_if_needed(casted, Some(src_field), &coerced_target),
                true,
            ));
        }
        let coerced =
            coerce_expr_to_target_field(operand, src_field, &coerced_target, side_schema)?;
        Ok((coerced, true))
    };
    let (left, left_changed) = coerce_side(left, left_field.as_ref(), left_schema)?;
    let (right, right_changed) = coerce_side(right, right_field.as_ref(), right_schema)?;
    Ok((left, right, left_changed, right_changed))
}

fn field_has_ansi_time_precision_narrowing(from: &Field, to: &Field) -> bool {
    let from_leaf = unwrap_encoded_field(from);
    let to_leaf = unwrap_encoded_field(to);
    if let (Some(fp), Some(tp)) = (
        field_time_precision(&from_leaf),
        field_time_precision(&to_leaf),
    ) {
        return fp > tp;
    }
    if sail_common_datafusion::schema::is_opaque_storage_field(from)
        || sail_common_datafusion::schema::is_opaque_storage_field(to)
    {
        return false;
    }
    match (from_leaf.data_type(), to_leaf.data_type()) {
        (
            DataType::List(f)
            | DataType::LargeList(f)
            | DataType::FixedSizeList(f, _)
            | DataType::ListView(f)
            | DataType::LargeListView(f),
            DataType::List(t)
            | DataType::LargeList(t)
            | DataType::FixedSizeList(t, _)
            | DataType::ListView(t)
            | DataType::LargeListView(t),
        ) => field_has_ansi_time_precision_narrowing(f, t),
        (DataType::Map(fe, _), DataType::Map(te, _)) => {
            field_has_ansi_time_precision_narrowing(fe, te)
        }
        (DataType::Struct(ff), DataType::Struct(tf)) if ff.len() == tf.len() => {
            if let Some(by_name) = struct_fields_by_name(tf, ff, has_unique_field_names(tf)) {
                tf.iter().any(|t| {
                    by_name
                        .get(t.name().as_str())
                        .is_some_and(|f| field_has_ansi_time_precision_narrowing(f, t))
                })
            } else {
                ff.iter()
                    .zip(tf.iter())
                    .any(|(f, t)| field_has_ansi_time_precision_narrowing(f, t))
            }
        }
        _ => false,
    }
}

/// Coerces a map subscript lookup key expression (`m[k]`) to the map's `TIME(p)` key field
/// following Spark's `GetMapValue` rules: rejects narrowing `TIME(q) -> TIME(p)` (`q > p`) in
/// ANSI mode with `[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE]`, and truncates extra fractional
/// digits to precision `p` in non-ANSI mode (or when casting from `STRING`).
pub(crate) fn coerce_map_lookup_key(
    map_type: &DataType,
    key_expr: expr::Expr,
    expr_display: &str,
    key_display: &str,
    schema: &DFSchema,
    config: &PlanConfig,
    formatter: &dyn PlanFormatter,
) -> PlanResult<expr::Expr> {
    let DataType::Map(entries, _) = map_type else {
        return Ok(key_expr);
    };
    let DataType::Struct(kv) = entries.data_type() else {
        return Ok(key_expr);
    };
    let [map_key_field, _] = kv.as_ref() else {
        return Ok(key_expr);
    };
    let (_, lookup_field) = key_expr.to_field(schema)?;
    if !data_type_contains_time(map_key_field.data_type())
        && !data_type_contains_time(lookup_field.data_type())
    {
        return Ok(key_expr);
    }
    if config.ansi_mode
        && field_has_ansi_time_precision_narrowing(lookup_field.as_ref(), map_key_field.as_ref())
    {
        let req_ty = formatter
            .field_to_simple_string(map_key_field.as_ref())?
            .to_ascii_uppercase();
        let got_ty = formatter
            .field_to_simple_string(lookup_field.as_ref())?
            .to_ascii_uppercase();
        return Err(PlanError::AnalysisError(format!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"{expr_display}\" due to \
             data type mismatch: The second parameter requires the \"{req_ty}\" type, however \
             \"{key_display}\" has the type \"{got_ty}\"."
        )));
    }
    let tz_label = config.session_timezone_label();
    if !data_type_contains_time(map_key_field.data_type())
        || comparison_coercion_with_session_timezone(
            map_key_field.data_type(),
            lookup_field.data_type(),
            Some(tz_label.as_ref()),
        )
        .is_none()
        || !can_cast_struct_for_coercion(lookup_field.data_type(), map_key_field.data_type())
    {
        return Ok(key_expr);
    }
    let nullable = lookup_field.is_nullable()
        || cast_output_nullable(lookup_field.as_ref(), map_key_field.data_type());
    let target_key_field = map_key_field.as_ref().clone().with_nullable(nullable);
    if fields_have_same_logical_type(lookup_field.as_ref(), &target_key_field) {
        return Ok(key_expr);
    }
    if !config.ansi_mode && unwrap_dictionary_and_ree(lookup_field.data_type()).is_string() {
        let field = Arc::new(field_with_type_metadata("cast", &target_key_field, true));
        let casted = expr::Expr::TryCast(expr::TryCast::new_from_field(Box::new(key_expr), field));
        return Ok(truncate_time_expr_for_coercion_if_needed(
            casted,
            Some(lookup_field.as_ref()),
            &target_key_field,
        ));
    }
    Ok(coerce_expr_to_target_field(
        key_expr,
        lookup_field.as_ref(),
        &target_key_field,
        schema,
    )?)
}

fn has_string_to_time_promotion(lhs: &DataType, rhs: &DataType) -> bool {
    let l = unwrap_dictionary_and_ree(lhs);
    let r = unwrap_dictionary_and_ree(rhs);
    let is_time = |dt: &DataType| matches!(dt, DataType::Time32(_) | DataType::Time64(_));
    if (l.is_string() && is_time(r)) || (r.is_string() && is_time(l)) {
        return true;
    }
    if let (Some(le), Some(re)) = (list_element_field(l), list_element_field(r)) {
        return has_string_to_time_promotion(le.data_type(), re.data_type());
    }
    match (l, r) {
        (DataType::Map(le, _), DataType::Map(re, _)) => {
            has_string_to_time_promotion(le.data_type(), re.data_type())
        }
        (DataType::Struct(lf), DataType::Struct(rf)) if lf.len() == rf.len() => {
            if let Some(by_name) = struct_fields_by_name(lf, rf, has_unique_field_names(lf)) {
                lf.iter().any(|f| {
                    by_name.get(f.name().as_str()).is_some_and(|rf| {
                        has_string_to_time_promotion(f.data_type(), rf.data_type())
                    })
                })
            } else {
                lf.iter()
                    .zip(rf.iter())
                    .any(|(f, rf)| has_string_to_time_promotion(f.data_type(), rf.data_type()))
            }
        }
        _ => false,
    }
}

/// Coerces a map and lookup key (`element_at` / `try_element_at`) to their common `TIME(p)` key
/// field, widening mixed `TIME(p)` precisions and truncating sub-precision `STRING` lookup keys.
pub(crate) fn coerce_time_map_element(
    map: expr::Expr,
    key: expr::Expr,
    schema: &DFSchema,
    session_timezone_label: Option<&str>,
) -> PlanResult<(expr::Expr, expr::Expr)> {
    let (_, map_field) = map.to_field(schema)?;
    let (_, key_field) = key.to_field(schema)?;
    if key_field.data_type().is_null() {
        return Ok((map, key));
    }
    let unwrapped_map_dt = unwrap_time_encodings(unwrap_dictionary_and_ree(map_field.data_type()));
    let DataType::Map(entries, sorted) = &unwrapped_map_dt else {
        return Ok((map, key));
    };
    let DataType::Struct(kv) = entries.data_type() else {
        return Ok((map, key));
    };
    let [map_key_field, map_val_field] = kv.as_ref() else {
        return Ok((map, key));
    };
    if !data_type_contains_time(map_key_field.data_type())
        && !data_type_contains_time(key_field.data_type())
    {
        return Ok((map, key));
    }
    let unwrapped_key_dt = unwrap_time_encodings(key_field.data_type());
    let common_key_dt = if map_key_field.data_type().is_null() {
        unwrapped_key_dt
    } else {
        let Some(dt) = comparison_coercion_with_session_timezone(
            map_key_field.data_type(),
            &unwrapped_key_dt,
            session_timezone_label,
        ) else {
            return Ok((map, key));
        };
        dt
    };
    if !data_type_contains_time(&common_key_dt)
        || !can_cast_struct_for_coercion(map_key_field.data_type(), &common_key_dt)
        || !can_cast_struct_for_coercion(key_field.data_type(), &common_key_dt)
    {
        return Ok((map, key));
    }
    let coerced_key_field = coerced_type_field(
        &Field::new(map_key_field.name(), common_key_dt, true),
        &[map_key_field.as_ref(), key_field.as_ref()],
    )?;
    let target_map_key = Arc::new(
        coerced_key_field
            .clone()
            .with_nullable(map_key_field.is_nullable()),
    );
    let target_entries = Arc::new(entries.as_ref().clone().with_data_type(DataType::Struct(
        vec![target_map_key, Arc::clone(map_val_field)].into(),
    )));
    let target_map_field = map_field
        .as_ref()
        .clone()
        .with_data_type(DataType::Map(target_entries, *sorted));
    let map = coerce_expr_to_target_field(map, map_field.as_ref(), &target_map_field, schema)?;
    let key = coerce_expr_to_target_field(key, key_field.as_ref(), &coerced_key_field, schema)?;
    Ok((map, key))
}

/// Coerces an array and element to their common `TIME(p)` element field.
/// When `allow_string_coercion` is `false`, `STRING` is not promoted to `TIME(p)`.
pub(crate) fn coerce_time_array_element(
    array: expr::Expr,
    element: expr::Expr,
    allow_string_coercion: bool,
    schema: &DFSchema,
    session_timezone_label: Option<&str>,
) -> PlanResult<(expr::Expr, expr::Expr)> {
    let (_, array_field) = array.to_field(schema)?;
    let (_, elem_field) = element.to_field(schema)?;
    if elem_field.data_type().is_null() {
        return Ok((array, element));
    }
    let unwrapped_array_dt =
        unwrap_time_encodings(unwrap_dictionary_and_ree(array_field.data_type()));
    let Some(arr_elem_field) = list_element_field(&unwrapped_array_dt) else {
        return Ok((array, element));
    };
    if !data_type_contains_time(arr_elem_field.data_type())
        && !data_type_contains_time(elem_field.data_type())
    {
        return Ok((array, element));
    }
    if !allow_string_coercion
        && has_string_to_time_promotion(arr_elem_field.data_type(), elem_field.data_type())
    {
        return Ok((array, element));
    }
    let unwrapped_elem_dt = unwrap_time_encodings(elem_field.data_type());
    let common_elem_dt = if arr_elem_field.data_type().is_null() {
        unwrapped_elem_dt
    } else {
        let Some(dt) = comparison_coercion_with_session_timezone(
            arr_elem_field.data_type(),
            &unwrapped_elem_dt,
            session_timezone_label,
        ) else {
            return Ok((array, element));
        };
        dt
    };
    if !data_type_contains_time(&common_elem_dt)
        || !can_cast_struct_for_coercion(arr_elem_field.data_type(), &common_elem_dt)
        || !can_cast_struct_for_coercion(elem_field.data_type(), &common_elem_dt)
    {
        return Ok((array, element));
    }
    let coerced_elem_field = coerced_type_field(
        &Field::new(arr_elem_field.name(), common_elem_dt, true),
        &[arr_elem_field.as_ref(), elem_field.as_ref()],
    )?;
    let target_item = Arc::new(
        coerced_elem_field
            .clone()
            .with_nullable(arr_elem_field.is_nullable()),
    );
    let target_array_dt = match &unwrapped_array_dt {
        DataType::LargeList(_) | DataType::LargeListView(_) => DataType::LargeList(target_item),
        DataType::FixedSizeList(_, size) if !arr_elem_field.data_type().is_null() => {
            DataType::FixedSizeList(target_item, *size)
        }
        _ => DataType::List(target_item),
    };
    let target_array_field = array_field.as_ref().clone().with_data_type(target_array_dt);
    let array =
        coerce_expr_to_target_field(array, array_field.as_ref(), &target_array_field, schema)?;
    let element =
        coerce_expr_to_target_field(element, elem_field.as_ref(), &coerced_elem_field, schema)?;
    Ok((array, element))
}

/// Coerces two arrays (`array_union`, `array_intersect`, `array_except`) whose elements contain
/// `TIME(p)` (without `STRING -> TIME` promotion) to their common `TIME(p)` element precision
/// while preserving each side's element nullability.
pub(crate) fn coerce_time_arrays(
    left: expr::Expr,
    right: expr::Expr,
    schema: &DFSchema,
    session_timezone_label: Option<&str>,
) -> PlanResult<(expr::Expr, expr::Expr)> {
    let (_, left_field) = left.to_field(schema)?;
    let (_, right_field) = right.to_field(schema)?;
    if left_field.data_type().is_null() || right_field.data_type().is_null() {
        return Ok((left, right));
    }
    if (!data_type_contains_time(left_field.data_type())
        && !data_type_contains_time(right_field.data_type()))
        || has_string_to_time_promotion(left_field.data_type(), right_field.data_type())
    {
        return Ok((left, right));
    }
    let left_unwrapped = unwrap_time_encodings(unwrap_dictionary_and_ree(left_field.data_type()));
    let right_unwrapped = unwrap_time_encodings(unwrap_dictionary_and_ree(right_field.data_type()));
    let (Some(left_elem), Some(right_elem)) = (
        list_element_field(&left_unwrapped),
        list_element_field(&right_unwrapped),
    ) else {
        return Ok((left, right));
    };
    let Some(common_array_dt) = comparison_coercion_with_session_timezone(
        &left_unwrapped,
        &right_unwrapped,
        session_timezone_label,
    ) else {
        return Ok((left, right));
    };
    if !data_type_contains_time(&common_array_dt)
        || !can_cast_struct_for_coercion(&left_unwrapped, &common_array_dt)
        || !can_cast_struct_for_coercion(&right_unwrapped, &common_array_dt)
    {
        return Ok((left, right));
    }
    let coerced_array = coerced_type_field(
        &Field::new("array", common_array_dt, true),
        &[left_field.as_ref(), right_field.as_ref()],
    )?;
    let Some(coerced_elem) = list_element_field(coerced_array.data_type()) else {
        return Ok((left, right));
    };
    let use_large = matches!(
        coerced_array.data_type(),
        DataType::LargeList(_) | DataType::LargeListView(_)
    );
    let make_side_dt = |nullable: bool| {
        let item = Arc::new(coerced_elem.as_ref().clone().with_nullable(nullable));
        if use_large {
            DataType::LargeList(item)
        } else {
            DataType::List(item)
        }
    };
    let left_target = left_field
        .as_ref()
        .clone()
        .with_data_type(make_side_dt(left_elem.is_nullable()));
    let right_target = right_field
        .as_ref()
        .clone()
        .with_data_type(make_side_dt(right_elem.is_nullable()));
    let left = coerce_expr_to_target_field(left, left_field.as_ref(), &left_target, schema)?;
    let right = coerce_expr_to_target_field(right, right_field.as_ref(), &right_target, schema)?;
    Ok((left, right))
}
