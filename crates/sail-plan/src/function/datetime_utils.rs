// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::{
    DataType, FieldRef, Fields, IntervalUnit, TimeUnit, UnionFields,
};
use datafusion_common::{DFSchema, ScalarValue};
use datafusion_expr::{ExprSchemable, Operator, ScalarUDF, cast, expr, lit};
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;
use sail_function::scalar::datetime::timestamp_add_interval::TimestampAddInterval;
use sail_function::scalar::datetime::timestamp_cast::{
    TimestampUnitDownscale, cast_timestamp_ntz_to_ltz, session_wall_clock,
};

use crate::error::PlanResult;
use crate::function::common::ScalarFunctionInput;

fn canonical_utc_timestamp_type(unit: TimeUnit) -> DataType {
    DataType::Timestamp(unit, Some(Arc::from("UTC")))
}

fn scale_timestamp_expr(
    value: expr::Expr,
    from_unit: TimeUnit,
    to_unit: TimeUnit,
    is_ltz: bool,
) -> expr::Expr {
    if from_unit == to_unit {
        return value;
    }
    let is_downscale = matches!(
        (from_unit, to_unit),
        (TimeUnit::Nanosecond, _)
            | (
                TimeUnit::Microsecond,
                TimeUnit::Millisecond | TimeUnit::Second
            )
            | (TimeUnit::Millisecond, TimeUnit::Second)
    );
    if is_downscale {
        ScalarUDF::from(TimestampUnitDownscale::new(to_unit, is_ltz)).call(vec![value])
    } else {
        let tz = is_ltz.then(|| Arc::from("UTC"));
        cast(value, DataType::Timestamp(to_unit, tz))
    }
}

/// Spark's TIMESTAMP +/- INTERVAL, which adds the months and days of the interval to the
/// wall-clock time in the session time zone (`DateTimeUtils.timestampAddInterval`).
pub(crate) fn session_timestamp_interval_arithmetic(
    left: &expr::Expr,
    left_type: &DataType,
    op: Operator,
    right: &expr::Expr,
    right_type: &DataType,
    session_timezone: &Arc<str>,
    spark_timezone: &SparkTimeZone,
) -> Option<expr::Expr> {
    let left_raw = unwrap_dictionary_and_ree(left_type);
    let right_raw = unwrap_dictionary_and_ree(right_type);
    let (timestamp, unit, ts_outer, interval, interval_raw, int_outer) =
        match (op, left_raw, right_raw) {
            (Operator::Plus | Operator::Minus, DataType::Timestamp(unit, Some(_)), _)
                if is_interval(right_raw) =>
            {
                (left, *unit, left_type, right, right_raw, right_type)
            }
            (Operator::Plus, _, DataType::Timestamp(unit, Some(_))) if is_interval(left_raw) => {
                (right, *unit, right_type, left, left_raw, left_type)
            }
            _ => return None,
        };

    let has_encoded_wrapper = !matches!(ts_outer, DataType::Timestamp(..))
        || matches!(
            int_outer,
            DataType::Dictionary(..) | DataType::RunEndEncoded(..)
        );

    // In UTC / zero fixed-offset zones, Arrow's Timestamp(Microsecond, Some("UTC")) +/- interval
    // already operates on UTC calendar months/days and instant durations.
    if !has_encoded_wrapper
        && unit == TimeUnit::Microsecond
        && (spark_timezone.is_fixed_zero_offset()
            || (matches!(spark_timezone, SparkTimeZone::FixedOffset(_))
                && matches!(interval_raw, DataType::Duration(TimeUnit::Microsecond))))
        && matches!(
            interval_raw,
            DataType::Duration(TimeUnit::Microsecond)
                | DataType::Interval(IntervalUnit::YearMonth | IntervalUnit::MonthDayNano)
        )
    {
        return None;
    }

    let ts_raw = unwrap_dictionary_and_ree(ts_outer);
    let ts_base = if ts_outer == ts_raw {
        timestamp.clone()
    } else {
        cast(timestamp.clone(), ts_raw.clone())
    };
    let target_unit = match unit {
        TimeUnit::Nanosecond => TimeUnit::Nanosecond,
        TimeUnit::Second | TimeUnit::Millisecond | TimeUnit::Microsecond => TimeUnit::Microsecond,
    };
    let target_ts_type = canonical_utc_timestamp_type(target_unit);
    let timestamp = if ts_raw == &target_ts_type {
        ts_base
    } else {
        cast(ts_base, target_ts_type)
    };

    let interval_expr = if int_outer == interval_raw {
        interval.clone()
    } else {
        cast(interval.clone(), interval_raw.clone())
    };

    // A sub-day day-time interval literal only shifts the instant.
    if target_unit == TimeUnit::Microsecond
        && let expr::Expr::Literal(ScalarValue::DurationMicrosecond(Some(micros)), _) =
            &interval_expr
        && micros.unsigned_abs() < 86_400_000_000
    {
        return Some(if op == Operator::Minus {
            timestamp - interval_expr
        } else {
            timestamp + interval_expr
        });
    }

    Some(add_interval_in_session_timezone(
        timestamp,
        interval_expr,
        op == Operator::Minus,
        session_timezone,
    ))
}

/// Adds an interval to a TIMESTAMP like Spark: the months and then the days on the wall-clock time
/// in the session time zone, and the rest on the instant.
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

/// Spark's `SubtractTimestamps` (`TIMESTAMP - TIMESTAMP`, `TIMESTAMP - DATE`, `TIMESTAMP - STRING`),
/// which subtracts microsecond wall-clock times in the session time zone for LTZ pairs and unifies
/// cross-family LTZ/NTZ pairs in NTZ, returning `Duration(TimeUnit::Microsecond)`.
pub(crate) fn session_timestamp_subtraction(
    left: &expr::Expr,
    left_type: &DataType,
    right: &expr::Expr,
    right_type: &DataType,
    session_timezone: &Arc<str>,
    spark_timezone: &SparkTimeZone,
) -> Option<expr::Expr> {
    let left_raw = unwrap_dictionary_and_ree(left_type);
    let right_raw = unwrap_dictionary_and_ree(right_type);
    let ntz_micros = DataType::Timestamp(TimeUnit::Microsecond, None);
    let ltz_micros = canonical_utc_timestamp_type(TimeUnit::Microsecond);

    let unwrap_expr = |e: &expr::Expr, outer: &DataType, inner: &DataType| {
        if outer == inner {
            e.clone()
        } else {
            cast(e.clone(), inner.clone())
        }
    };

    match (left_raw, right_raw) {
        (DataType::Timestamp(u1, Some(_)), DataType::Timestamp(u2, Some(_))) => {
            if matches!(spark_timezone, SparkTimeZone::FixedOffset(_))
                && *u1 == TimeUnit::Microsecond
                && *u2 == TimeUnit::Microsecond
                && left_type == left_raw
                && right_type == right_raw
            {
                return None;
            }
            let l = unwrap_expr(left, left_type, left_raw);
            let r = unwrap_expr(right, right_type, right_raw);
            Some(
                session_wall_clock(l, *u1, &ntz_micros, session_timezone)
                    - session_wall_clock(r, *u2, &ntz_micros, session_timezone),
            )
        }
        (DataType::Timestamp(u1, Some(_)), DataType::Timestamp(u2, None)) => {
            let l = unwrap_expr(left, left_type, left_raw);
            let r = unwrap_expr(right, right_type, right_raw);
            Some(
                session_wall_clock(l, *u1, &ntz_micros, session_timezone)
                    - scale_timestamp_expr(r, *u2, TimeUnit::Microsecond, false),
            )
        }
        (DataType::Timestamp(u1, None), DataType::Timestamp(u2, Some(_))) => {
            let l = unwrap_expr(left, left_type, left_raw);
            let r = unwrap_expr(right, right_type, right_raw);
            Some(
                scale_timestamp_expr(l, *u1, TimeUnit::Microsecond, false)
                    - session_wall_clock(r, *u2, &ntz_micros, session_timezone),
            )
        }
        (DataType::Timestamp(u1, None), DataType::Timestamp(u2, None)) => {
            if *u1 == TimeUnit::Microsecond
                && *u2 == TimeUnit::Microsecond
                && left_type == left_raw
                && right_type == right_raw
            {
                return None;
            }
            let l = unwrap_expr(left, left_type, left_raw);
            let r = unwrap_expr(right, right_type, right_raw);
            Some(
                scale_timestamp_expr(l, *u1, TimeUnit::Microsecond, false)
                    - scale_timestamp_expr(r, *u2, TimeUnit::Microsecond, false),
            )
        }
        (DataType::Timestamp(u1, Some(_)), DataType::Date32 | DataType::Date64) => {
            let l = unwrap_expr(left, left_type, left_raw);
            let r_ltz = cast(right.clone(), ltz_micros);
            Some(
                session_wall_clock(l, *u1, &ntz_micros, session_timezone)
                    - session_wall_clock(
                        r_ltz,
                        TimeUnit::Microsecond,
                        &ntz_micros,
                        session_timezone,
                    ),
            )
        }
        (DataType::Date32 | DataType::Date64, DataType::Timestamp(u2, Some(_))) => {
            let l_ltz = cast(left.clone(), ltz_micros);
            let r = unwrap_expr(right, right_type, right_raw);
            Some(
                session_wall_clock(l_ltz, TimeUnit::Microsecond, &ntz_micros, session_timezone)
                    - session_wall_clock(r, *u2, &ntz_micros, session_timezone),
            )
        }
        (DataType::Timestamp(u1, None), DataType::Date32 | DataType::Date64) => {
            let l = unwrap_expr(left, left_type, left_raw);
            let r_ntz = cast(right.clone(), ntz_micros);
            Some(scale_timestamp_expr(l, *u1, TimeUnit::Microsecond, false) - r_ntz)
        }
        (DataType::Date32 | DataType::Date64, DataType::Timestamp(u2, None)) => {
            let l_ntz = cast(left.clone(), ntz_micros);
            let r = unwrap_expr(right, right_type, right_raw);
            Some(l_ntz - scale_timestamp_expr(r, *u2, TimeUnit::Microsecond, false))
        }
        (DataType::Timestamp(u1, Some(_)), other) if other.is_string() => {
            let l = unwrap_expr(left, left_type, left_raw);
            let r_ltz = cast(right.clone(), ltz_micros);
            if matches!(spark_timezone, SparkTimeZone::FixedOffset(_))
                && *u1 == TimeUnit::Microsecond
            {
                Some(l - r_ltz)
            } else {
                Some(
                    session_wall_clock(l, *u1, &ntz_micros, session_timezone)
                        - session_wall_clock(
                            r_ltz,
                            TimeUnit::Microsecond,
                            &ntz_micros,
                            session_timezone,
                        ),
                )
            }
        }
        (other, DataType::Timestamp(u2, Some(_))) if other.is_string() => {
            let l_ltz = cast(left.clone(), ltz_micros);
            let r = unwrap_expr(right, right_type, right_raw);
            if matches!(spark_timezone, SparkTimeZone::FixedOffset(_))
                && *u2 == TimeUnit::Microsecond
            {
                Some(l_ltz - r)
            } else {
                Some(
                    session_wall_clock(l_ltz, TimeUnit::Microsecond, &ntz_micros, session_timezone)
                        - session_wall_clock(r, *u2, &ntz_micros, session_timezone),
                )
            }
        }
        (DataType::Timestamp(u1, None), other) if other.is_string() => {
            let l = unwrap_expr(left, left_type, left_raw);
            let r_ntz = cast(right.clone(), ntz_micros);
            Some(scale_timestamp_expr(l, *u1, TimeUnit::Microsecond, false) - r_ntz)
        }
        (other, DataType::Timestamp(u2, None)) if other.is_string() => {
            let l_ntz = cast(left.clone(), ntz_micros);
            let r = unwrap_expr(right, right_type, right_raw);
            Some(l_ntz - scale_timestamp_expr(r, *u2, TimeUnit::Microsecond, false))
        }
        _ => None,
    }
}

pub(super) fn is_interval(data_type: &DataType) -> bool {
    matches!(
        unwrap_dictionary_and_ree(data_type),
        DataType::Duration(_) | DataType::Interval(_)
    )
}

/// Coerces mixed `TIMESTAMP_NTZ` and `TIMESTAMP` arguments to canonical `Timestamp(unit, Some("UTC"))`
/// using the session time zone for `NTZ -> LTZ` wall-clock interpretation.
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
        let max_unit =
            types.iter().fold(
                TimeUnit::Microsecond,
                |acc, dt| match unwrap_dictionary_and_ree(dt) {
                    DataType::Timestamp(u, _) => acc.max(*u),
                    _ => acc,
                },
            );
        return Ok(values
            .into_iter()
            .zip(types)
            .map(|(value, data_type)| {
                cast_to_session_timestamp_unit(value, &data_type, max_unit, session_timezone)
            })
            .collect());
    }
    let mut common = None::<(DataType, bool)>;
    for data_type in types.iter().filter(|data_type| !data_type.is_null()) {
        common = Some(match common {
            None => (data_type.clone(), false),
            Some((common, mixed)) => {
                let Some((common, other)) = common_timestamp_type(&common, data_type) else {
                    return Ok(cast_session_timestamps(values, &types));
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

/// Whether the types mix `TIMESTAMP_NTZ` with `TIMESTAMP`.
pub(crate) fn is_timestamp_ntz_mix(types: &[DataType]) -> bool {
    types
        .iter()
        .any(|dt| matches!(unwrap_dictionary_and_ree(dt), DataType::Timestamp(_, None)))
        && types.iter().any(|dt| {
            matches!(
                unwrap_dictionary_and_ree(dt),
                DataType::Timestamp(_, Some(_))
            )
        })
}

/// Casts a `TIMESTAMP_NTZ` or `TIMESTAMP` value to canonical `Timestamp(Microsecond+, Some("UTC"))`
/// in the session time zone.
pub(crate) fn cast_to_session_timestamp(
    value: expr::Expr,
    data_type: &DataType,
    session_timezone: &Arc<str>,
) -> expr::Expr {
    let unit = match unwrap_dictionary_and_ree(data_type) {
        DataType::Timestamp(u, _) => (*u).max(TimeUnit::Microsecond),
        _ => TimeUnit::Microsecond,
    };
    cast_to_session_timestamp_unit(value, data_type, unit, session_timezone)
}

fn cast_to_session_timestamp_unit(
    value: expr::Expr,
    data_type: &DataType,
    target_unit: TimeUnit,
    session_timezone: &Arc<str>,
) -> expr::Expr {
    let raw = unwrap_dictionary_and_ree(data_type);
    let target = canonical_utc_timestamp_type(target_unit);
    match raw {
        DataType::Timestamp(from_unit, None) => {
            let unwrapped = if data_type == raw {
                value
            } else {
                cast(value, raw.clone())
            };
            let ltz = cast_timestamp_ntz_to_ltz(unwrapped, session_timezone, false);
            scale_timestamp_expr(ltz, *from_unit, target_unit, true)
        }
        DataType::Timestamp(from_unit, Some(_)) => {
            if data_type == &target {
                value
            } else {
                let unwrapped = if data_type == raw {
                    value
                } else {
                    cast(value, raw.clone())
                };
                let scaled = scale_timestamp_expr(unwrapped, *from_unit, target_unit, true);
                if *from_unit == target_unit && raw != &target {
                    cast(scaled, target)
                } else {
                    scaled
                }
            }
        }
        _ => value,
    }
}

/// A variadic function whose `TIMESTAMP_NTZ` and `TIMESTAMP` arguments are cast to their common type.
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
        Ok(f(coerce_timestamp_ntz_values(
            arguments,
            function_context.schema,
            &function_context.plan_config.session_timezone,
        )?))
    }
}

/// Spark's common type for `TIMESTAMP_NTZ` and `TIMESTAMP` values in the same position of two types.
pub(crate) fn common_timestamp_ntz_type(left: &DataType, right: &DataType) -> Option<DataType> {
    match common_timestamp_type(left, right)? {
        (data_type, true) => Some(data_type),
        (_, false) => None,
    }
}

fn common_timestamp_type(left: &DataType, right: &DataType) -> Option<(DataType, bool)> {
    let field = |left: &FieldRef, right: &FieldRef| {
        common_timestamp_type(left.data_type(), right.data_type()).map(|(data_type, mixed)| {
            (
                Arc::new(
                    left.as_ref()
                        .clone()
                        .with_data_type(data_type)
                        .with_nullable(left.is_nullable() || right.is_nullable()),
                ),
                mixed,
            )
        })
    };
    let left_raw = unwrap_dictionary_and_ree(left);
    let right_raw = unwrap_dictionary_and_ree(right);
    if left != left_raw || right != right_raw {
        return common_timestamp_type(left_raw, right_raw);
    }
    match (left_raw, right_raw) {
        _ if left_raw == right_raw => Some((left_raw.clone(), false)),
        (DataType::Timestamp(u1, None), DataType::Timestamp(u2, Some(_)))
        | (DataType::Timestamp(u1, Some(_)), DataType::Timestamp(u2, None)) => {
            let unit = (*u1).max(*u2).max(TimeUnit::Microsecond);
            Some((canonical_utc_timestamp_type(unit), true))
        }
        (DataType::Timestamp(u1, Some(_)), DataType::Timestamp(u2, Some(_))) => {
            let unit = (*u1).max(*u2).max(TimeUnit::Microsecond);
            Some((canonical_utc_timestamp_type(unit), false))
        }
        (DataType::List(l), DataType::List(r)) => {
            field(l, r).map(|(f, mixed)| (DataType::List(f), mixed))
        }
        (DataType::LargeList(l), DataType::LargeList(r)) => {
            field(l, r).map(|(f, mixed)| (DataType::LargeList(f), mixed))
        }
        (DataType::FixedSizeList(l, s1), DataType::FixedSizeList(r, s2)) if s1 == s2 => {
            field(l, r).map(|(f, mixed)| (DataType::FixedSizeList(f, *s1), mixed))
        }
        (DataType::ListView(l), DataType::ListView(r)) => {
            field(l, r).map(|(f, mixed)| (DataType::ListView(f), mixed))
        }
        (DataType::LargeListView(l), DataType::LargeListView(r)) => {
            field(l, r).map(|(f, mixed)| (DataType::LargeListView(f), mixed))
        }
        (DataType::Map(l, sorted), DataType::Map(r, _)) => {
            field(l, r).map(|(f, mixed)| (DataType::Map(f, *sorted), mixed))
        }
        (DataType::Struct(l), DataType::Struct(r)) if l.len() == r.len() => {
            let fields = l
                .iter()
                .zip(r.iter())
                .map(|(lf, rf)| (lf.name() == rf.name()).then(|| field(lf, rf))?)
                .collect::<Option<Vec<_>>>()?;
            let mixed = fields.iter().any(|(_, mixed)| *mixed);
            Some((
                DataType::Struct(fields.into_iter().map(|(f, _)| f).collect::<Fields>()),
                mixed,
            ))
        }
        (DataType::Union(lf, mode1), DataType::Union(rf, mode2))
            if mode1 == mode2 && lf.len() == rf.len() =>
        {
            let mut mixed_any = false;
            let mut new_fields = Vec::with_capacity(lf.len());
            for ((id1, f1), (id2, f2)) in lf.iter().zip(rf.iter()) {
                if id1 != id2 || f1.name() != f2.name() {
                    return None;
                }
                let (nf, mixed) = field(f1, f2)?;
                mixed_any |= mixed;
                new_fields.push((id1, nf));
            }
            let (ids, fields): (Vec<_>, Vec<_>) = new_fields.into_iter().unzip();
            let union_fields = UnionFields::try_new(ids, fields).ok()?;
            Some((DataType::Union(union_fields, *mode1), mixed_any))
        }
        _ => None,
    }
}

pub(crate) fn session_timestamp_targets(
    left: &DataType,
    right: &DataType,
) -> Option<(DataType, DataType)> {
    match common_timestamp_ntz_type(left, right) {
        Some(target) => Some((target.clone(), target)),
        None if mixes_timestamp_ntz(left, right) => Some((
            with_session_timestamps(left, &[right]),
            with_session_timestamps(right, &[left]),
        )),
        None => None,
    }
}

fn cast_session_timestamps(values: Vec<expr::Expr>, types: &[DataType]) -> Vec<expr::Expr> {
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
            let target = with_session_timestamps(data_type, &others);
            if &target == data_type {
                value
            } else {
                cast(value, target)
            }
        })
        .collect()
}

fn mixes_timestamp_ntz(left: &DataType, right: &DataType) -> bool {
    let left_raw = unwrap_dictionary_and_ree(left);
    let right_raw = unwrap_dictionary_and_ree(right);
    match (left_raw, right_raw) {
        (DataType::Timestamp(_, None), DataType::Timestamp(_, Some(_)))
        | (DataType::Timestamp(_, Some(_)), DataType::Timestamp(_, None)) => true,
        (
            DataType::List(l)
            | DataType::LargeList(l)
            | DataType::FixedSizeList(l, _)
            | DataType::ListView(l)
            | DataType::LargeListView(l),
            DataType::List(r)
            | DataType::LargeList(r)
            | DataType::FixedSizeList(r, _)
            | DataType::ListView(r)
            | DataType::LargeListView(r),
        )
        | (DataType::Map(l, _), DataType::Map(r, _)) => {
            mixes_timestamp_ntz(l.data_type(), r.data_type())
        }
        (DataType::Struct(l), DataType::Struct(r)) if l.len() == r.len() => {
            l.iter().zip(r.iter()).any(|(lf, rf)| {
                lf.name() == rf.name() && mixes_timestamp_ntz(lf.data_type(), rf.data_type())
            })
        }
        (DataType::Union(lf, m1), DataType::Union(rf, m2)) if m1 == m2 && lf.len() == rf.len() => {
            lf.iter().zip(rf.iter()).any(|((id1, f1), (id2, f2))| {
                id1 == id2
                    && f1.name() == f2.name()
                    && mixes_timestamp_ntz(f1.data_type(), f2.data_type())
            })
        }
        _ => false,
    }
}

fn with_session_timestamps(data_type: &DataType, others: &[&DataType]) -> DataType {
    let field = |field: &FieldRef, others: &[&DataType]| {
        Arc::new(
            field
                .as_ref()
                .clone()
                .with_data_type(with_session_timestamps(field.data_type(), others)),
        )
    };
    fn elements<'a>(others: &[&'a DataType]) -> Vec<&'a DataType> {
        others
            .iter()
            .filter_map(|other| match unwrap_dictionary_and_ree(other) {
                DataType::List(inner)
                | DataType::LargeList(inner)
                | DataType::FixedSizeList(inner, _)
                | DataType::ListView(inner)
                | DataType::LargeListView(inner)
                | DataType::Map(inner, _) => Some(inner.data_type()),
                _ => None,
            })
            .collect()
    }
    let raw = unwrap_dictionary_and_ree(data_type);
    if raw != data_type {
        return with_session_timestamps(raw, others);
    }
    match raw {
        DataType::Timestamp(u, Some(_)) => {
            let max_unit = others
                .iter()
                .fold(
                    (*u).max(TimeUnit::Microsecond),
                    |acc, other| match unwrap_dictionary_and_ree(other) {
                        DataType::Timestamp(ou, _) => acc.max(*ou),
                        _ => acc,
                    },
                );
            canonical_utc_timestamp_type(max_unit)
        }
        DataType::Timestamp(u, None)
            if others.iter().any(|other| {
                matches!(
                    unwrap_dictionary_and_ree(other),
                    DataType::Timestamp(_, Some(_))
                )
            }) =>
        {
            let max_unit = others
                .iter()
                .fold(
                    (*u).max(TimeUnit::Microsecond),
                    |acc, other| match unwrap_dictionary_and_ree(other) {
                        DataType::Timestamp(ou, _) => acc.max(*ou),
                        _ => acc,
                    },
                );
            canonical_utc_timestamp_type(max_unit)
        }
        DataType::List(inner) => DataType::List(field(inner, &elements(others))),
        DataType::LargeList(inner) => DataType::LargeList(field(inner, &elements(others))),
        DataType::FixedSizeList(inner, size) => {
            DataType::FixedSizeList(field(inner, &elements(others)), *size)
        }
        DataType::ListView(inner) => DataType::ListView(field(inner, &elements(others))),
        DataType::LargeListView(inner) => DataType::LargeListView(field(inner, &elements(others))),
        DataType::Map(inner, sorted) => DataType::Map(field(inner, &elements(others)), *sorted),
        DataType::Struct(fields) => DataType::Struct(
            fields
                .iter()
                .enumerate()
                .map(|(i, inner)| {
                    let others = others
                        .iter()
                        .filter_map(|other| match unwrap_dictionary_and_ree(other) {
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
        DataType::Union(fields, mode) => {
            let new_fields: Vec<_> = fields
                .iter()
                .enumerate()
                .map(|(i, (type_id, inner))| {
                    let others = others
                        .iter()
                        .filter_map(|other| match unwrap_dictionary_and_ree(other) {
                            DataType::Union(other_fields, _) => other_fields
                                .iter()
                                .nth(i)
                                .filter(|(oid, of)| *oid == type_id && of.name() == inner.name())
                                .map(|(_, of)| of.data_type()),
                            _ => None,
                        })
                        .collect::<Vec<_>>();
                    (type_id, field(inner, &others))
                })
                .collect();
            let (ids, fields): (Vec<_>, Vec<_>) = new_fields.into_iter().unzip();
            match UnionFields::try_new(ids, fields) {
                Ok(uf) => DataType::Union(uf, *mode),
                Err(_) => raw.clone(),
            }
        }
        other => other.clone(),
    }
}

/// Casts a value to its common type with `TIMESTAMP_NTZ` and `TIMESTAMP` values.
pub(crate) fn cast_to_common_timestamp_type(
    value: expr::Expr,
    data_type: &DataType,
    target: &DataType,
    session_timezone: &Arc<str>,
) -> expr::Expr {
    match (unwrap_dictionary_and_ree(data_type), target) {
        (DataType::Timestamp(_, _), DataType::Timestamp(target_unit, Some(_))) => {
            cast_to_session_timestamp_unit(value, data_type, *target_unit, session_timezone)
        }
        _ if data_type == target => value,
        _ => cast(value, target.clone()),
    }
}

/// Casts two arrays whose elements mix `TIMESTAMP_NTZ` and `TIMESTAMP` values to their common type.
pub(crate) fn coerce_timestamp_ntz_arrays(
    left: expr::Expr,
    right: expr::Expr,
    schema: &DFSchema,
    session_timezone: &Arc<str>,
) -> PlanResult<(expr::Expr, expr::Expr)> {
    let (left_type, right_type) = (left.get_type(schema)?, right.get_type(schema)?);
    let Some((left_target, right_target)) = session_timestamp_targets(&left_type, &right_type)
    else {
        return Ok((left, right));
    };
    Ok((
        cast_to_common_timestamp_type(left, &left_type, &left_target, session_timezone),
        cast_to_common_timestamp_type(right, &right_type, &right_target, session_timezone),
    ))
}

/// Casts an array and an element that mix `TIMESTAMP_NTZ` and `TIMESTAMP` values to their common type.
pub(crate) fn coerce_timestamp_ntz_array_element(
    array: expr::Expr,
    element: expr::Expr,
    schema: &DFSchema,
    session_timezone: &Arc<str>,
) -> PlanResult<(expr::Expr, expr::Expr)> {
    let array_type = array.get_type(schema)?;
    let array_raw = unwrap_dictionary_and_ree(&array_type);
    let field = match array_raw {
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::FixedSizeList(field, _)
        | DataType::ListView(field)
        | DataType::LargeListView(field) => field,
        _ => return Ok((array, element)),
    };
    let element_type = element.get_type(schema)?;
    let Some((target, element_target)) =
        session_timestamp_targets(field.data_type(), &element_type)
    else {
        return Ok((array, element));
    };
    let field = Arc::new(field.as_ref().clone().with_data_type(target));
    let array_target = match array_raw {
        DataType::LargeList(_) => DataType::LargeList(field),
        DataType::FixedSizeList(_, size) => DataType::FixedSizeList(field, *size),
        DataType::ListView(_) => DataType::ListView(field),
        DataType::LargeListView(_) => DataType::LargeListView(field),
        _ => DataType::List(field),
    };
    Ok((
        cast(array, array_target),
        cast_to_common_timestamp_type(element, &element_type, &element_target, session_timezone),
    ))
}
