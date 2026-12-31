// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, FieldRef, Fields, IntervalUnit, TimeUnit};
use datafusion_common::ScalarValue;
use datafusion_expr::{Operator, ScalarUDF};
use sail_common::utils::datetime::is_fixed_zero_offset_timezone;
use sail_function::scalar::datetime::convert_tz::ConvertTz;
use sail_function::scalar::datetime::timestamp_add_interval::TimestampAddInterval;

use crate::builtin::common::ScalarFunctionInput;
use crate::error::PlanFunctionResult;
use crate::kernel::{BoundExpr, call_udf, cast, lit, private_cast};

/// Spark cast of TIMESTAMP_NTZ to TIMESTAMP, which reads the value as a wall-clock time in
/// `timezone` and resolves DST gaps and overlaps like Spark.
pub(crate) fn cast_timestamp_ntz_to_ltz(
    expression: BoundExpr,
    timezone: &Arc<str>,
    is_try: bool,
) -> BoundExpr {
    let label: Arc<str> =
        Arc::from(sail_common_datafusion::utils::datetime::arrow_timezone_label(timezone).as_ref());
    if is_fixed_zero_offset_timezone(timezone) {
        let micros = private_cast(
            private_cast(expression, DataType::Timestamp(TimeUnit::Microsecond, None)),
            DataType::Int64,
        );
        return private_cast(
            micros,
            DataType::Timestamp(TimeUnit::Microsecond, Some(label)),
        );
    }
    call_udf(
        ScalarUDF::from(ConvertTz::cast(is_try).with_output_timezone(Some(label))),
        vec![
            lit(timezone.to_string()),
            lit("UTC"),
            private_cast(expression, DataType::Timestamp(TimeUnit::Microsecond, None)),
        ],
    )
}

/// Spark cast of TIMESTAMP to TIMESTAMP_NTZ, which takes the wall-clock time of the value in
/// `timezone`. Arrow would take the wall-clock time in UTC.
pub(crate) fn cast_timestamp_ltz_to_ntz(
    expression: BoundExpr,
    timezone: &str,
    is_try: bool,
) -> BoundExpr {
    let utc = private_cast(expression, DataType::Timestamp(TimeUnit::Microsecond, None));
    if is_fixed_zero_offset_timezone(timezone) {
        return utc;
    }
    call_udf(
        ScalarUDF::from(ConvertTz::cast(is_try)),
        vec![lit("UTC"), lit(timezone), utc],
    )
}

/// Spark cast of TIMESTAMP to TIMESTAMP_NTZ `data_type`, which takes the wall-clock time of the
/// value in the session time zone.
pub(crate) fn session_wall_clock(
    expr: BoundExpr,
    data_type: &DataType,
    timezone: &str,
) -> BoundExpr {
    let wall = cast_timestamp_ltz_to_ntz(expr, timezone, false);
    if *data_type == DataType::Timestamp(TimeUnit::Microsecond, None) {
        wall
    } else {
        cast(wall, data_type.clone())
    }
}

/// Spark TIMESTAMP +/- INTERVAL, which adds the months and days of the interval to the
/// wall-clock time in the session time zone (`DateTimeUtils.timestampAddInterval`).
pub(crate) fn session_timestamp_interval_arithmetic(
    left: &BoundExpr,
    left_type: &DataType,
    op: Operator,
    right: &BoundExpr,
    right_type: &DataType,
    session_timezone: &Arc<str>,
) -> Option<BoundExpr> {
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
    if has_constant_offset(session_timezone)
        && (matches!(interval_type, DataType::Duration(_)) || label == session_timezone)
    {
        return None;
    }
    let timestamp = if label == session_timezone {
        timestamp.clone()
    } else {
        cast(
            timestamp.clone(),
            DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::clone(session_timezone))),
        )
    };
    if let Some(ScalarValue::DurationMicrosecond(Some(micros))) = interval.as_literal()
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

/// Adds an interval to a TIMESTAMP like Spark.
pub(crate) fn add_interval_in_session_timezone(
    timestamp: BoundExpr,
    interval: BoundExpr,
    negated: bool,
    session_timezone: &Arc<str>,
) -> BoundExpr {
    call_udf(
        ScalarUDF::from(TimestampAddInterval::new()),
        vec![
            timestamp,
            interval,
            lit(session_timezone.as_ref()),
            lit(negated),
        ],
    )
}

/// Spark TIMESTAMP - TIMESTAMP and TIMESTAMP - TIMESTAMP_NTZ, which subtract wall-clock times
/// in the session time zone.
pub(crate) fn session_timestamp_subtraction(
    left: &BoundExpr,
    left_type: &DataType,
    right: &BoundExpr,
    right_type: &DataType,
    session_timezone: &Arc<str>,
) -> Option<BoundExpr> {
    let timestamp_ntz = DataType::Timestamp(TimeUnit::Microsecond, None);
    match (left_type, right_type) {
        (
            DataType::Timestamp(TimeUnit::Microsecond, Some(_)),
            DataType::Timestamp(TimeUnit::Microsecond, Some(_)),
        ) if !has_constant_offset(session_timezone) => Some(
            session_wall_clock(left.clone(), &timestamp_ntz, session_timezone)
                - session_wall_clock(right.clone(), &timestamp_ntz, session_timezone),
        ),
        (DataType::Timestamp(_, Some(_)), DataType::Timestamp(right_unit, None)) => {
            let right = if *right_unit == TimeUnit::Microsecond {
                right.clone()
            } else {
                private_cast(right.clone(), timestamp_ntz.clone())
            };
            Some(session_wall_clock(left.clone(), &timestamp_ntz, session_timezone) - right)
        }
        (DataType::Timestamp(left_unit, None), DataType::Timestamp(_, Some(_))) => {
            let left = if *left_unit == TimeUnit::Microsecond {
                left.clone()
            } else {
                private_cast(left.clone(), timestamp_ntz.clone())
            };
            Some(left - session_wall_clock(right.clone(), &timestamp_ntz, session_timezone))
        }
        _ => None,
    }
}

/// Whether a time zone label is UTC or a fixed offset, in which days are 24 hours.
pub(crate) fn has_constant_offset(timezone: &str) -> bool {
    is_fixed_zero_offset_timezone(timezone)
        || timezone.starts_with(['+', '-'])
        || matches!(timezone, "EST" | "MST" | "HST")
}

pub(crate) fn is_interval(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Duration(TimeUnit::Microsecond)
            | DataType::Interval(IntervalUnit::YearMonth | IntervalUnit::MonthDayNano)
    )
}

/// Coerces mixed TIMESTAMP_NTZ and TIMESTAMP values to TIMESTAMP in the session time zone.
pub(crate) fn coerce_timestamp_ntz_values(
    values: Vec<BoundExpr>,
    session_timezone: &Arc<str>,
) -> PlanFunctionResult<Vec<BoundExpr>> {
    let types = values
        .iter()
        .map(BoundExpr::data_type)
        .collect::<PlanFunctionResult<Vec<_>>>()?;
    if is_timestamp_ntz_mix(&types) {
        return Ok(values
            .into_iter()
            .zip(types)
            .map(|(value, data_type)| {
                cast_to_session_timestamp(value, &data_type, session_timezone)
            })
            .collect());
    }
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
    types
        .iter()
        .any(|data_type| matches!(data_type, DataType::Timestamp(_, None)))
        && types
            .iter()
            .any(|data_type| matches!(data_type, DataType::Timestamp(_, Some(_))))
}

/// Casts a TIMESTAMP_NTZ or TIMESTAMP value to TIMESTAMP in the session time zone.
pub(crate) fn cast_to_session_timestamp(
    value: BoundExpr,
    data_type: &DataType,
    session_timezone: &Arc<str>,
) -> BoundExpr {
    let target = session_timestamp_type(session_timezone);
    match data_type {
        DataType::Timestamp(_, None) => cast_timestamp_ntz_to_ltz(value, session_timezone, false),
        DataType::Timestamp(_, Some(_)) if data_type != &target => cast(value, target),
        _ => value,
    }
}

fn session_timestamp_type(session_timezone: &str) -> DataType {
    let label = sail_common_datafusion::utils::datetime::arrow_timezone_label(session_timezone);
    DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from(label.as_ref())))
}

/// A variadic function whose TIMESTAMP_NTZ and TIMESTAMP arguments are cast to their common type.
pub(crate) fn with_timestamp_ntz_coercion<F>(
    f: F,
) -> impl Fn(ScalarFunctionInput) -> PlanFunctionResult<BoundExpr> + Send + Sync + 'static
where
    F: Fn(Vec<BoundExpr>) -> BoundExpr + Send + Sync + 'static,
{
    move |ScalarFunctionInput {
              arguments,
              function_context,
          }| {
        let arguments = crate::builtin::common::coerce_ansi_integral_float_values(
            arguments,
            &function_context,
        )?;
        Ok(f(coerce_timestamp_ntz_values(
            arguments,
            &function_context.plan_config.session_timezone,
        )?))
    }
}

/// Spark common type for TIMESTAMP_NTZ and TIMESTAMP values in the same position of two types.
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

fn common_timestamp_type(
    left: &DataType,
    right: &DataType,
    session_timezone: &Arc<str>,
) -> Option<(DataType, bool)> {
    let field = |left: &FieldRef, right: &FieldRef| {
        common_timestamp_type(left.data_type(), right.data_type(), session_timezone).map(
            |(data_type, mixed)| {
                (
                    Arc::new(
                        left.as_ref()
                            .clone()
                            .with_data_type(data_type)
                            .with_nullable(left.is_nullable() || right.is_nullable()),
                    ),
                    mixed,
                )
            },
        )
    };
    match (left, right) {
        _ if left == right => Some((left.clone(), false)),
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
        (DataType::Map(left, sorted), DataType::Map(right, _)) => {
            field(left, right).map(|(field, mixed)| (DataType::Map(field, *sorted), mixed))
        }
        (DataType::Struct(left), DataType::Struct(right)) if left.len() == right.len() => {
            let fields = left
                .iter()
                .zip(right.iter())
                .map(|(left, right)| (left.name() == right.name()).then(|| field(left, right))?)
                .collect::<Option<Vec<_>>>()?;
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

fn cast_session_timestamps(
    values: Vec<BoundExpr>,
    types: &[DataType],
    session_timezone: &Arc<str>,
) -> Vec<BoundExpr> {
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
                cast_nested_session_timestamp(value, data_type, &target, session_timezone)
            }
        })
        .collect()
}

fn mixes_timestamp_ntz(left: &DataType, right: &DataType) -> bool {
    match (left, right) {
        (DataType::Timestamp(_, None), DataType::Timestamp(_, Some(_)))
        | (DataType::Timestamp(_, Some(_)), DataType::Timestamp(_, None)) => true,
        (
            DataType::List(left) | DataType::LargeList(left),
            DataType::List(right) | DataType::LargeList(right),
        )
        | (DataType::Map(left, _), DataType::Map(right, _)) => {
            mixes_timestamp_ntz(left.data_type(), right.data_type())
        }
        (DataType::Struct(left), DataType::Struct(right)) if left.len() == right.len() => {
            left.iter().zip(right.iter()).any(|(left, right)| {
                left.name() == right.name()
                    && mixes_timestamp_ntz(left.data_type(), right.data_type())
            })
        }
        _ => false,
    }
}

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
            .filter_map(|other| match other {
                DataType::List(inner) | DataType::LargeList(inner) | DataType::Map(inner, _) => {
                    Some(inner.data_type())
                }
                _ => None,
            })
            .collect()
    }
    match data_type {
        DataType::Timestamp(_, Some(_)) => session_timestamp_type(session_timezone),
        DataType::Timestamp(_, None)
            if others
                .iter()
                .any(|other| matches!(other, DataType::Timestamp(_, Some(_)))) =>
        {
            session_timestamp_type(session_timezone)
        }
        DataType::List(inner) => DataType::List(field(inner, &elements(others))),
        DataType::LargeList(inner) => DataType::LargeList(field(inner, &elements(others))),
        DataType::Map(inner, sorted) => DataType::Map(field(inner, &elements(others)), *sorted),
        DataType::Struct(fields) => DataType::Struct(
            fields
                .iter()
                .enumerate()
                .map(|(i, inner)| {
                    let others = others
                        .iter()
                        .filter_map(|other| match other {
                            DataType::Struct(other) => other
                                .get(i)
                                .filter(|other| other.name() == inner.name())
                                .map(|other| other.data_type()),
                            _ => None,
                        })
                        .collect::<Vec<_>>();
                    field(inner, &others)
                })
                .collect(),
        ),
        other => other.clone(),
    }
}

struct NestedSessionCastTypes {
    timestamp_ntz: DataType,
    converted: bool,
    timestamp_is_target: bool,
}

fn nested_session_cast_types(
    from: &DataType,
    to: &DataType,
    target_label: &str,
) -> Option<NestedSessionCastTypes> {
    let with_type = |field: &FieldRef, data_type: DataType| {
        Arc::new(field.as_ref().clone().with_data_type(data_type))
    };
    let nested = |from: &FieldRef, to: &FieldRef, f: &dyn Fn(FieldRef) -> DataType| {
        let types = nested_session_cast_types(from.data_type(), to.data_type(), target_label)?;
        Some(NestedSessionCastTypes {
            timestamp_ntz: f(with_type(to, types.timestamp_ntz)),
            converted: types.converted,
            timestamp_is_target: types.timestamp_is_target,
        })
    };
    match (from, to) {
        (DataType::Timestamp(_, None), DataType::Timestamp(unit, Some(label)))
            if label.as_ref() == target_label =>
        {
            Some(NestedSessionCastTypes {
                timestamp_ntz: DataType::Timestamp(TimeUnit::Microsecond, None),
                converted: true,
                timestamp_is_target: *unit == TimeUnit::Microsecond,
            })
        }
        (DataType::Timestamp(from_unit, None), DataType::Timestamp(to_unit, None))
            if from_unit == to_unit =>
        {
            Some(NestedSessionCastTypes {
                timestamp_ntz: DataType::Int64,
                converted: false,
                timestamp_is_target: false,
            })
        }
        (DataType::List(from), DataType::List(to)) => nested(from, to, &DataType::List),
        (DataType::LargeList(from), DataType::LargeList(to)) => {
            nested(from, to, &DataType::LargeList)
        }
        (DataType::FixedSizeList(from, size), DataType::FixedSizeList(to, to_size))
            if size == to_size =>
        {
            nested(from, to, &|field| DataType::FixedSizeList(field, *size))
        }
        (DataType::Map(from, _), DataType::Map(to, sorted)) => {
            nested(from, to, &|field| DataType::Map(field, *sorted))
        }
        (DataType::Struct(from), DataType::Struct(to)) if from.len() == to.len() => {
            let fields = from
                .iter()
                .zip(to.iter())
                .map(|(from, to)| {
                    nested_session_cast_types(from.data_type(), to.data_type(), target_label)
                        .map(|types| (to, types))
                })
                .collect::<Option<Vec<_>>>()?;
            let struct_type = DataType::Struct(
                fields
                    .iter()
                    .map(|(to, types)| with_type(to, types.timestamp_ntz.clone()))
                    .collect(),
            );
            Some(NestedSessionCastTypes {
                timestamp_ntz: struct_type,
                converted: fields.iter().any(|(_, types)| types.converted),
                timestamp_is_target: fields.iter().all(|(_, types)| types.timestamp_is_target),
            })
        }
        (_, to) if sail_function::scalar::datetime::convert_tz::has_timestamp_ntz(to) => None,
        (_, to) => Some(NestedSessionCastTypes {
            timestamp_ntz: to.clone(),
            converted: false,
            timestamp_is_target: true,
        }),
    }
}

pub(crate) fn cast_nested_session_timestamp(
    value: BoundExpr,
    from: &DataType,
    to: &DataType,
    session_timezone: &Arc<str>,
) -> BoundExpr {
    if from == to {
        return value;
    }
    if is_fixed_zero_offset_timezone(session_timezone) {
        return private_cast(value, to.clone());
    }
    let label: Arc<str> = Arc::from(
        sail_common_datafusion::utils::datetime::arrow_timezone_label(session_timezone).as_ref(),
    );
    if let Some(types) = nested_session_cast_types(from, to, label.as_ref())
        && types.converted
    {
        let prepared = if from == &types.timestamp_ntz {
            value
        } else {
            private_cast(value, types.timestamp_ntz)
        };
        let instant = call_udf(
            ScalarUDF::from(ConvertTz::cast(false).with_output_timezone(Some(label))),
            vec![lit(session_timezone.to_string()), lit("UTC"), prepared],
        );
        if types.timestamp_is_target {
            instant
        } else {
            private_cast(instant, to.clone())
        }
    } else {
        private_cast(value, to.clone())
    }
}

pub(crate) fn cast_to_common_timestamp_type(
    value: BoundExpr,
    data_type: &DataType,
    target: &DataType,
    session_timezone: &Arc<str>,
) -> BoundExpr {
    match data_type {
        DataType::Timestamp(_, _) => cast_to_session_timestamp(value, data_type, session_timezone),
        _ if data_type == target => value,
        _ => cast_nested_session_timestamp(value, data_type, target, session_timezone),
    }
}

pub(crate) fn coerce_timestamp_ntz_arrays(
    left: BoundExpr,
    right: BoundExpr,
    session_timezone: &Arc<str>,
) -> PlanFunctionResult<(BoundExpr, BoundExpr)> {
    let (left_type, right_type) = (left.data_type()?, right.data_type()?);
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

pub(crate) fn coerce_timestamp_ntz_array_element(
    array: BoundExpr,
    element: BoundExpr,
    session_timezone: &Arc<str>,
) -> PlanFunctionResult<(BoundExpr, BoundExpr)> {
    let array_type = array.data_type()?;
    let (DataType::List(field) | DataType::LargeList(field)) = &array_type else {
        return Ok((array, element));
    };
    let element_type = element.data_type()?;
    let Some((target, element_target)) =
        session_timestamp_targets(field.data_type(), &element_type, session_timezone)
    else {
        return Ok((array, element));
    };
    let field = Arc::new(field.as_ref().clone().with_data_type(target));
    let array_target = match array_type {
        DataType::LargeList(_) => DataType::LargeList(field),
        _ => DataType::List(field),
    };
    Ok((
        cast_nested_session_timestamp(array, &array_type, &array_target, session_timezone),
        cast_to_common_timestamp_type(element, &element_type, &element_target, session_timezone),
    ))
}

/// Labels a TIMESTAMP value with the session time zone, in which Spark reads its fields.
pub(crate) fn with_session_timezone_label(
    value: BoundExpr,
    session_timezone: &Arc<str>,
) -> PlanFunctionResult<BoundExpr> {
    Ok(match value.data_type()? {
        DataType::Timestamp(unit, Some(timezone)) if timezone != *session_timezone => cast(
            value,
            DataType::Timestamp(unit, Some(Arc::clone(session_timezone))),
        ),
        _ => value,
    })
}
