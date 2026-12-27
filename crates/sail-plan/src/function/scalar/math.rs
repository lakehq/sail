// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, IntervalUnit, TimeUnit, i256};
use datafusion::arrow::error::ArrowError;
use datafusion::functions::expr_fn;
use datafusion_common::{DFSchemaRef, ScalarValue};
use datafusion_expr::{
    BinaryExpr, Expr, ExprSchemable, Operator, ScalarUDF, cast, expr, lit, try_cast, when,
};
use datafusion_spark::function::math::expr_fn as math_fn;
use half::f16;
use sail_common::datetime::calendar::MICROS_PER_DAY;
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common::spec::{
    DayTimeIntervalField, SAIL_SPARK_INTERVAL_METADATA_KEY, SparkIntervalMetadata,
};
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;
use sail_common_datafusion::metadata::{
    cast_with_type_metadata, coerced_type_field, field_spark_interval_metadata,
    field_time_precision, widen_mixed_time_arguments,
};
use sail_common_datafusion::type_coercion::binary_type_coercion::comparison_coercion;
use sail_common_datafusion::udf::{MetadataPreservingScalarUdf, MetadataShape};
use sail_common_datafusion::utils::items::ItemTaker;
use sail_function::error::generic_exec_err;
use sail_function::scalar::conversion::to_string::{ToLargeUtf8, ToUtf8, ToUtf8View};
use sail_function::scalar::datetime::date::Date;
use sail_function::scalar::datetime::negate_duration::NegateDuration;
use sail_function::scalar::datetime::time::{TimeAddInterval, compute_time_add_precision};
use sail_function::scalar::datetime::time_diff::TimeDiff;
use sail_function::scalar::datetime::timestamp::Timestamp;
use sail_function::scalar::datetime::timestamp::numeric::{EpochConvert, EpochConvertKind};
use sail_function::scalar::datetime::timestamp_add_interval::{
    DateAddInterval, TimestampAddInterval, TimestampDiff,
};
use sail_function::scalar::datetime::timestamp_cast::{
    cast_timestamp_ltz_to_ntz, cast_timestamp_ntz_to_ltz,
};
use sail_function::scalar::math::abs::Abs;
use sail_function::scalar::math::bin::Bin;
use sail_function::scalar::math::bround::BRound;
use sail_function::scalar::math::ceil_floor::{Ceil, Floor};
use sail_function::scalar::math::conv::Conv;
use sail_function::scalar::math::div::Div;
use sail_function::scalar::math::negative::Negative;
use sail_function::scalar::math::pmod::Pmod;
use sail_function::scalar::math::rand_poisson::RandPoisson;
use sail_function::scalar::math::randn::Randn;
use sail_function::scalar::math::random::Random;
use sail_function::scalar::math::signum::Signum;
use sail_function::scalar::math::sqrt::Sqrt;
use sail_function::scalar::math::try_add::TryAdd;
use sail_function::scalar::math::try_div::TryDiv;
use sail_function::scalar::math::try_mod::TryMod;
use sail_function::scalar::math::try_mult::TryMult;
use sail_function::scalar::math::try_subtract::TrySubtract;
use sail_function::scalar::math::unhex::UnHex;
use sail_function::scalar::math::uniform::Uniform;
use sail_function::scalar::misc::raise_error::RaiseError;

use crate::error::{PlanError, PlanResult};
use crate::function::common::{FunctionContextInput, ScalarFunction, ScalarFunctionInput};
use crate::function::datetime_utils::coerce_timestamp_ntz_values;

fn utc_epoch_zero() -> Expr {
    Expr::Literal(
        ScalarValue::TimestampMicrosecond(Some(0), Some(Arc::from("UTC"))),
        None,
    )
}

fn duration_micros_to_i64(dur: Expr) -> Expr {
    ScalarUDF::from(EpochConvert::new(EpochConvertKind::UnixMicros))
        .call(vec![utc_epoch_zero() + dur])
}

fn i64_micros_to_duration(micros: Expr) -> Expr {
    ScalarUDF::from(EpochConvert::new(EpochConvertKind::TimestampMicros)).call(vec![micros])
        - utc_epoch_zero()
}

fn day_time_interval_field(
    start_field: DayTimeIntervalField,
    end_field: DayTimeIntervalField,
) -> PlanResult<Field> {
    let meta = SparkIntervalMetadata::DayTime {
        start_field,
        end_field,
    }
    .to_json()?;
    Ok(
        Field::new("interval", DataType::Duration(TimeUnit::Microsecond), true).with_metadata(
            HashMap::from([(SAIL_SPARK_INTERVAL_METADATA_KEY.to_string(), meta)]),
        ),
    )
}

fn with_day_time_interval_metadata(
    expr: Expr,
    start_field: DayTimeIntervalField,
    end_field: DayTimeIntervalField,
) -> PlanResult<Expr> {
    let field = day_time_interval_field(start_field, end_field)?;
    Ok(cast_with_type_metadata(expr, &field))
}

fn is_interval(data_type: &DataType) -> bool {
    matches!(
        unwrap_dictionary_and_ree(data_type),
        DataType::Duration(_) | DataType::Interval(_)
    )
}

fn timestamp_add_interval_udf(
    timestamp: Expr,
    interval: Expr,
    is_sub: bool,
    is_try: bool,
    is_ltz: bool,
    session_timezone: &Arc<str>,
    ansi_mode: bool,
) -> Expr {
    let tz_opt = is_ltz.then(|| Arc::clone(session_timezone));
    let udf = if is_try {
        TimestampAddInterval::try_variant().with_timezone(tz_opt)
    } else {
        TimestampAddInterval::new()
            .with_ansi_mode(ansi_mode)
            .with_timezone(tz_opt)
    };
    ScalarUDF::from(udf).call(vec![timestamp, interval, lit(is_sub)])
}

fn unwrap_encoded_expr(expr: Expr, outer: &DataType, raw: &DataType) -> Expr {
    if outer == raw {
        expr
    } else {
        cast(expr, raw.clone())
    }
}

fn is_time_data_type(dt: &DataType) -> bool {
    matches!(dt, DataType::Time32(_) | DataType::Time64(_))
}

fn is_date_data_type(dt: &DataType) -> bool {
    matches!(dt, DataType::Date32 | DataType::Date64)
}

fn add_interval_to_string(
    string: Expr,
    interval: Expr,
    string_type: &DataType,
    interval_outer: &DataType,
    is_sub: bool,
    is_try: bool,
    context: &FunctionContextInput<'_>,
) -> PlanResult<Expr> {
    let string_raw = unwrap_dictionary_and_ree(string_type);
    let interval_raw = unwrap_dictionary_and_ree(interval_outer);
    let session_timezone = Arc::clone(&context.plan_config.session_timezone);
    let tz_label = context.plan_config.session_timezone_label();
    let ansi_mode = context.plan_config.ansi_mode;
    let unpacked_str = unwrap_encoded_expr(string, string_type, string_raw);
    let parsed = ScalarUDF::from(Timestamp::try_new(
        Some(Arc::clone(&session_timezone)),
        ansi_mode && !is_try,
        is_try,
    )?)
    .call(vec![unpacked_str]);
    let timestamp = if matches!(interval_raw, DataType::Duration(TimeUnit::Nanosecond)) {
        let target_ts = DataType::Timestamp(TimeUnit::Nanosecond, Some(tz_label));
        if is_try {
            try_cast(parsed, target_ts)
        } else {
            cast(parsed, target_ts)
        }
    } else {
        parsed
    };
    let interval = unwrap_encoded_expr(interval, interval_outer, interval_raw);
    let shifted = timestamp_add_interval_udf(
        timestamp,
        interval,
        is_sub,
        is_try,
        true,
        &session_timezone,
        ansi_mode,
    );
    let tz_opt = Some(session_timezone);
    match string_raw {
        DataType::Utf8 => {
            Ok(ScalarUDF::from(ToUtf8::new().with_timezone(tz_opt)).call(vec![shifted]))
        }
        DataType::LargeUtf8 => {
            Ok(ScalarUDF::from(ToLargeUtf8::new().with_timezone(tz_opt)).call(vec![shifted]))
        }
        DataType::Utf8View => {
            Ok(ScalarUDF::from(ToUtf8View::new().with_timezone(tz_opt)).call(vec![shifted]))
        }
        data_type => Err(PlanError::internal(format!(
            "expected string type for interval arithmetic, got {data_type}"
        ))),
    }
}

fn timestamp_operand_to_wall_micros(
    expr: Expr,
    outer_type: &DataType,
    target_is_ltz: bool,
    use_ltz_micros: bool,
    is_try: bool,
    context: &FunctionContextInput<'_>,
) -> PlanResult<Expr> {
    let raw_type = unwrap_dictionary_and_ree(outer_type);
    let session_timezone = &context.plan_config.session_timezone;
    let tz_label = context.plan_config.session_timezone_label();
    let ansi_mode = context.plan_config.ansi_mode;
    let ntz_micros = DataType::Timestamp(TimeUnit::Microsecond, None);
    let ltz_micros = DataType::Timestamp(TimeUnit::Microsecond, Some(tz_label.clone()));
    let target_wall = if use_ltz_micros {
        ltz_micros.clone()
    } else {
        ntz_micros.clone()
    };
    let cast_or_try = |e: Expr, dt: DataType| if is_try { try_cast(e, dt) } else { cast(e, dt) };
    match raw_type {
        DataType::Timestamp(unit, tz) => {
            let unpacked = unwrap_encoded_expr(expr, outer_type, raw_type);
            if tz.is_some() {
                if use_ltz_micros {
                    if *unit == TimeUnit::Microsecond && tz.as_ref() == Some(&tz_label) {
                        Ok(unpacked)
                    } else {
                        Ok(cast_or_try(unpacked, ltz_micros))
                    }
                } else {
                    Ok(cast_timestamp_ltz_to_ntz(
                        unpacked,
                        session_timezone,
                        is_try,
                    ))
                }
            } else if *unit == TimeUnit::Microsecond {
                Ok(unpacked)
            } else {
                Ok(cast_or_try(unpacked, ntz_micros))
            }
        }
        DataType::Date32 | DataType::Date64 => {
            let unpacked = unwrap_encoded_expr(expr, outer_type, raw_type);
            if target_is_ltz {
                let as_ltz = cast_timestamp_ntz_to_ltz(unpacked, session_timezone, is_try);
                if use_ltz_micros {
                    Ok(as_ltz)
                } else {
                    Ok(cast_timestamp_ltz_to_ntz(as_ltz, session_timezone, is_try))
                }
            } else {
                Ok(cast_or_try(unpacked, ntz_micros))
            }
        }
        d if d.is_string() => {
            let unpacked = unwrap_encoded_expr(expr, outer_type, raw_type);
            let tz_opt = target_is_ltz.then(|| Arc::clone(session_timezone));
            let parsed = ScalarUDF::from(Timestamp::try_new(tz_opt, ansi_mode && !is_try, is_try)?)
                .call(vec![unpacked]);
            if target_is_ltz && !use_ltz_micros {
                Ok(cast_timestamp_ltz_to_ntz(parsed, session_timezone, is_try))
            } else {
                Ok(parsed)
            }
        }
        DataType::Null => Ok(cast(expr, target_wall)),
        other => Err(PlanError::internal(format!(
            "unexpected SubtractTimestamps operand type: {other:?}"
        ))),
    }
}

fn resolve_temporal_add_sub(
    left: &Expr,
    right: &Expr,
    is_sub: bool,
    is_try: bool,
    context: &FunctionContextInput<'_>,
) -> PlanResult<Option<Expr>> {
    let (Ok((_, left_field)), Ok((_, right_field))) = (
        left.to_field(context.schema),
        right.to_field(context.schema),
    ) else {
        return Ok(None);
    };
    let left_type = left_field.data_type();
    let right_type = right_field.data_type();
    let left_raw = unwrap_dictionary_and_ree(left_type);
    let right_raw = unwrap_dictionary_and_ree(right_type);
    let session_tz = &context.plan_config.session_timezone;
    let tz_label = context.plan_config.session_timezone_label();
    let spark_tz = &context.plan_config.spark_timezone;
    let ansi_mode = context.plan_config.ansi_mode;

    // 1. TIMESTAMP +/- Interval (and commuted Interval + TIMESTAMP, or TIMESTAMP + NULL)
    let ts_interval_match = match (left_raw, right_raw) {
        (DataType::Timestamp(unit, tz), r) if is_interval(r) || (!is_sub && r.is_null()) => {
            Some((left, left_type, *unit, tz, right, right_type, r))
        }
        (l, DataType::Timestamp(unit, tz)) if !is_sub && (is_interval(l) || l.is_null()) => {
            Some((right, right_type, *unit, tz, left, left_type, l))
        }
        _ => None,
    };
    if let Some((ts_e, ts_outer, unit, tz, iv_e, iv_outer, iv_raw)) = ts_interval_match {
        let (iv_coerced_e, iv_coerced_outer, iv_coerced_raw) = if iv_raw.is_null() {
            let dt = DataType::Duration(TimeUnit::Microsecond);
            (cast(iv_e.clone(), dt.clone()), dt.clone(), dt)
        } else {
            (iv_e.clone(), iv_outer.clone(), iv_raw.clone())
        };
        let is_ltz = tz.is_some();
        let ts_raw = unwrap_dictionary_and_ree(ts_outer);
        let has_encoded_wrapper = ts_outer != ts_raw || iv_coerced_outer != iv_coerced_raw;
        let arrow_tz_safe =
            !is_ltz || tz.as_ref() == Some(&tz_label) || tz.as_deref() == Some("UTC");
        let arrow_native_iv =
            matches!(iv_coerced_raw, DataType::Duration(TimeUnit::Microsecond)) && !is_sub;
        if !is_try && !has_encoded_wrapper && unit == TimeUnit::Microsecond && arrow_native_iv {
            let direct_arrow_ok = arrow_tz_safe
                && (!is_ltz
                    || spark_tz.is_fixed_zero_offset()
                    || matches!(spark_tz, SparkTimeZone::FixedOffset(_)));
            if direct_arrow_ok {
                if iv_raw.is_null() {
                    return Ok(Some(ts_e.clone() + iv_coerced_e));
                }
                return Ok(None);
            }
        }
        let target_unit = if unit == TimeUnit::Nanosecond
            || matches!(iv_coerced_raw, DataType::Duration(TimeUnit::Nanosecond))
        {
            TimeUnit::Nanosecond
        } else {
            TimeUnit::Microsecond
        };
        let ts_unwrapped = unwrap_encoded_expr(ts_e.clone(), ts_outer, ts_raw);
        let target_tz = is_ltz.then(|| tz.clone().unwrap_or_else(|| tz_label.clone()));
        let target_ts_type = DataType::Timestamp(target_unit, target_tz);
        let timestamp = if ts_raw == &target_ts_type {
            ts_unwrapped
        } else {
            cast(ts_unwrapped, target_ts_type)
        };
        let interval = unwrap_encoded_expr(iv_coerced_e, &iv_coerced_outer, &iv_coerced_raw);
        if !is_try
            && is_ltz
            && arrow_tz_safe
            && target_unit == TimeUnit::Microsecond
            && let Expr::Literal(ScalarValue::DurationMicrosecond(Some(micros)), _) = &interval
            && micros.unsigned_abs() < 86_400_000_000
        {
            return Ok(Some(if is_sub {
                timestamp - interval
            } else {
                timestamp + interval
            }));
        }
        return Ok(Some(timestamp_add_interval_udf(
            timestamp, interval, is_sub, is_try, is_ltz, session_tz, ansi_mode,
        )));
    }

    // 2. DATE +/- Interval | Duration (and commuted Interval | Duration + DATE, or DATE + NULL)
    let date_interval_match = match (left_raw, right_raw) {
        (d, r) if is_date_data_type(d) && (is_interval(r) || (!is_sub && r.is_null())) => {
            Some((left, left_type, d, right, right_field.as_ref(), r))
        }
        (l, d) if !is_sub && is_date_data_type(d) && (is_interval(l) || l.is_null()) => {
            Some((right, right_type, d, left, left_field.as_ref(), l))
        }
        _ => None,
    };
    if let Some((date_e, date_outer, date_raw, iv_e, iv_field, iv_raw)) = date_interval_match {
        match iv_raw {
            DataType::Duration(_) | DataType::Interval(IntervalUnit::DayTime) | DataType::Null => {
                let meta = field_spark_interval_metadata(iv_field)?;
                let is_day_only = matches!(
                    meta,
                    Some(SparkIntervalMetadata::DayTime {
                        start_field: DayTimeIntervalField::Day,
                        end_field: DayTimeIntervalField::Day,
                    })
                );
                if is_day_only {
                    return Ok(Some(
                        ScalarUDF::from(DateAddInterval::new(
                            Arc::clone(session_tz),
                            is_sub,
                            ansi_mode,
                            is_try,
                        ))
                        .call(vec![date_e.clone(), iv_e.clone()]),
                    ));
                }
                let unpacked_date = unwrap_encoded_expr(date_e.clone(), date_outer, date_raw);
                let date_ltz = cast_timestamp_ntz_to_ltz(unpacked_date, session_tz, is_try);
                let date_as_ltz = if matches!(iv_raw, DataType::Duration(TimeUnit::Nanosecond)) {
                    let target_ts = DataType::Timestamp(TimeUnit::Nanosecond, Some(tz_label));
                    if is_try {
                        try_cast(date_ltz, target_ts)
                    } else {
                        cast(date_ltz, target_ts)
                    }
                } else {
                    date_ltz
                };
                let iv_arg = if iv_raw.is_null() {
                    cast(iv_e.clone(), DataType::Duration(TimeUnit::Microsecond))
                } else {
                    unwrap_encoded_expr(iv_e.clone(), iv_field.data_type(), iv_raw)
                };
                return Ok(Some(timestamp_add_interval_udf(
                    date_as_ltz,
                    iv_arg,
                    is_sub,
                    is_try,
                    true,
                    session_tz,
                    ansi_mode,
                )));
            }
            DataType::Interval(IntervalUnit::MonthDayNano | IntervalUnit::YearMonth) => {
                return Ok(Some(
                    ScalarUDF::from(DateAddInterval::new(
                        Arc::clone(session_tz),
                        is_sub,
                        ansi_mode,
                        is_try,
                    ))
                    .call(vec![date_e.clone(), iv_e.clone()]),
                ));
            }
            _ => {}
        }
    }

    // 3. TIME +/- DayTimeInterval (and commuted DayTimeInterval + TIME, or TIME + NULL)
    let is_dt_iv = |dt: &DataType| {
        matches!(
            dt,
            DataType::Duration(_) | DataType::Interval(IntervalUnit::DayTime)
        )
    };
    let time_interval_match = match (left_raw, right_raw) {
        (t, r) if is_time_data_type(t) && (is_dt_iv(r) || (!is_sub && r.is_null())) => {
            Some((left, left_field.as_ref(), right, right_field.as_ref(), r))
        }
        (l, t) if !is_sub && is_time_data_type(t) && (is_dt_iv(l) || l.is_null()) => {
            Some((right, right_field.as_ref(), left, left_field.as_ref(), l))
        }
        _ => None,
    };
    if let Some((time_e, time_field, iv_e, iv_field, iv_raw)) = time_interval_match {
        let target_precision = compute_time_add_precision(time_field, iv_field)?;
        let iv_arg = if iv_raw.is_null() {
            cast(iv_e.clone(), DataType::Duration(TimeUnit::Microsecond))
        } else {
            iv_e.clone()
        };
        return Ok(Some(
            ScalarUDF::from(TimeAddInterval::new(is_sub, is_try, target_precision))
                .call(vec![time_e.clone(), iv_arg]),
        ));
    }

    // 4. STRING +/- (DayTimeInterval | CalendarInterval) (and commuted +)
    let is_str_iv = |dt: &DataType| {
        matches!(
            dt,
            DataType::Duration(_)
                | DataType::Interval(IntervalUnit::DayTime | IntervalUnit::MonthDayNano)
        )
    };
    match (left_raw, right_raw) {
        (s, iv) if s.is_string() && is_str_iv(iv) => {
            return Ok(Some(add_interval_to_string(
                left.clone(),
                right.clone(),
                left_type,
                right_type,
                is_sub,
                is_try,
                context,
            )?));
        }
        (iv, s) if !is_sub && s.is_string() && is_str_iv(iv) => {
            return Ok(Some(add_interval_to_string(
                right.clone(),
                left.clone(),
                right_type,
                left_type,
                false,
                is_try,
                context,
            )?));
        }
        _ => {}
    }

    if is_sub {
        // 5. SubtractTimestamps: (Timestamp, Timestamp | Date | String | Null) and commuted
        let is_ts_peer = |dt: &DataType| {
            matches!(dt, DataType::Timestamp(..) | DataType::Null)
                || is_date_data_type(dt)
                || dt.is_string()
        };
        if (matches!(left_raw, DataType::Timestamp(..)) && is_ts_peer(right_raw))
            || (matches!(right_raw, DataType::Timestamp(..)) && is_ts_peer(left_raw))
        {
            let has_ltz = matches!(left_raw, DataType::Timestamp(_, Some(_)))
                || matches!(right_raw, DataType::Timestamp(_, Some(_)));
            let has_ntz = matches!(left_raw, DataType::Timestamp(_, None))
                || matches!(right_raw, DataType::Timestamp(_, None));
            let use_ltz_micros = has_ltz && !has_ntz && spark_tz.is_fixed_zero_offset();
            let l_wall = timestamp_operand_to_wall_micros(
                left.clone(),
                left_type,
                has_ltz,
                use_ltz_micros,
                is_try,
                context,
            )?;
            let r_wall = timestamp_operand_to_wall_micros(
                right.clone(),
                right_type,
                has_ltz,
                use_ltz_micros,
                is_try,
                context,
            )?;
            let diff = if is_try {
                let l_us = ScalarUDF::from(EpochConvert::new(EpochConvertKind::UnixMicros))
                    .call(vec![l_wall]);
                let r_us = ScalarUDF::from(EpochConvert::new(EpochConvertKind::UnixMicros))
                    .call(vec![r_wall]);
                let diff_us = ScalarUDF::from(TrySubtract::new()).call(vec![l_us, r_us]);
                i64_micros_to_duration(diff_us)
            } else {
                l_wall - r_wall
            };
            return Ok(Some(with_day_time_interval_metadata(
                diff,
                DayTimeIntervalField::Day,
                DayTimeIntervalField::Second,
            )?));
        }

        // 6. SubtractDates: (Date, Date | String | Null) and (String | Null, Date)
        let is_date_peer = |dt: &DataType| is_date_data_type(dt) || dt.is_string() || dt.is_null();
        if (is_date_data_type(left_raw) && is_date_peer(right_raw))
            || (is_date_data_type(right_raw) && is_date_peer(left_raw))
        {
            let coerce_to_date32 = |e: Expr, outer: &DataType, raw: &DataType| -> Expr {
                match raw {
                    DataType::Date32 => unwrap_encoded_expr(e, outer, raw),
                    DataType::Date64 => {
                        let unpacked = unwrap_encoded_expr(e, outer, raw);
                        if is_try {
                            try_cast(unpacked, DataType::Date32)
                        } else {
                            cast(unpacked, DataType::Date32)
                        }
                    }
                    s if s.is_string() => {
                        let unpacked = unwrap_encoded_expr(e, outer, raw);
                        ScalarUDF::from(Date::new(is_try || !ansi_mode)).call(vec![unpacked])
                    }
                    _ => cast(e, DataType::Date32),
                }
            };
            let l_d = coerce_to_date32(left.clone(), left_type, left_raw);
            let r_d = coerce_to_date32(right.clone(), right_type, right_raw);
            let day_field =
                day_time_interval_field(DayTimeIntervalField::Day, DayTimeIntervalField::Day)?;
            let diff_us = if is_try {
                let diff_days = cast(cast(l_d, DataType::Int32), DataType::Int64)
                    - cast(cast(r_d, DataType::Int32), DataType::Int64);
                ScalarUDF::from(TryMult::new()).call(vec![diff_days, lit(MICROS_PER_DAY)])
            } else {
                ScalarUDF::from(TimestampDiff::new(Arc::clone(session_tz))).call(vec![
                    lit("MICROSECOND"),
                    r_d,
                    l_d,
                ])
            };
            return Ok(Some(cast_with_type_metadata(
                i64_micros_to_duration(diff_us),
                &day_field,
            )));
        }

        // 7. SubtractTimes: (Time, Time | String | Null) and (String | Null, Time)
        let is_time_peer = |dt: &DataType| is_time_data_type(dt) || dt.is_string() || dt.is_null();
        if (is_time_data_type(left_raw) && is_time_peer(right_raw))
            || (is_time_data_type(right_raw) && is_time_peer(left_raw))
        {
            let (target_dt, peer_precision) = if is_time_data_type(left_raw) {
                (
                    left_raw.clone(),
                    field_time_precision(left_field.as_ref())
                        .unwrap_or(6)
                        .min(9),
                )
            } else {
                (
                    right_raw.clone(),
                    field_time_precision(right_field.as_ref())
                        .unwrap_or(6)
                        .min(9),
                )
            };
            let coerce_to_time = |e: Expr, outer: &DataType, raw: &DataType| -> Expr {
                if is_time_data_type(raw) {
                    unwrap_encoded_expr(e, outer, raw)
                } else if raw.is_string() {
                    let unpacked = unwrap_encoded_expr(e, outer, raw);
                    let parsed_ns = if is_try || !ansi_mode {
                        try_cast(unpacked, DataType::Time64(TimeUnit::Nanosecond))
                    } else {
                        cast(unpacked, DataType::Time64(TimeUnit::Nanosecond))
                    };
                    if peer_precision == 9 {
                        parsed_ns
                    } else if peer_precision >= 7 {
                        let step = 10_i64.pow(9 - u32::from(peer_precision));
                        cast(
                            (cast(parsed_ns, DataType::Int64) / lit(step)) * lit(step),
                            DataType::Time64(TimeUnit::Nanosecond),
                        )
                    } else if peer_precision == 6 {
                        cast(
                            cast(parsed_ns, DataType::Int64) / lit(1_000_i64),
                            DataType::Time64(TimeUnit::Microsecond),
                        )
                    } else {
                        let step_ns = 10_i64.pow(9 - u32::from(peer_precision));
                        let scale_us = 10_i64.pow(6 - u32::from(peer_precision));
                        cast(
                            (cast(parsed_ns, DataType::Int64) / lit(step_ns)) * lit(scale_us),
                            DataType::Time64(TimeUnit::Microsecond),
                        )
                    }
                } else {
                    cast(e, target_dt.clone())
                }
            };
            let l_t = coerce_to_time(left.clone(), left_type, left_raw);
            let r_t = coerce_to_time(right.clone(), right_type, right_raw);
            let diff_us = ScalarUDF::from(TimeDiff::new()).call(vec![lit("MICROSECOND"), r_t, l_t]);
            return Ok(Some(with_day_time_interval_metadata(
                i64_micros_to_duration(diff_us),
                DayTimeIntervalField::Hour,
                DayTimeIntervalField::Second,
            )?));
        }
    }

    Ok(None)
}

fn coerce_numeric_for_date_add(expr: Expr, ty: &DataType) -> Expr {
    match unwrap_dictionary_and_ree(ty) {
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32 => expr,
        _ => cast(expr, DataType::Int32),
    }
}

fn try_interval_arithmetic(input: ScalarFunctionInput, subtract: bool) -> PlanResult<Expr> {
    let (left, right) = input.arguments.two()?;
    if let Some(expr) =
        resolve_temporal_add_sub(&left, &right, subtract, true, &input.function_context)?
    {
        return Ok(expr);
    }
    let udf = if subtract {
        ScalarUDF::from(TrySubtract::new())
    } else {
        ScalarUDF::from(TryAdd::new())
    };
    Ok(udf.call(vec![left, right]))
}

/// Arguments:
///   - left: A numeric, STRING, DATE, TIMESTAMP, or INTERVAL expression.
///   - right: If left is a numeric right must be numeric expression, or an INTERVAL otherwise.
///
/// Returns:
///   - If left is a numeric, the common maximum type of the arguments.
///   - If one expression is a STRING and the other is a day-time interval, the result is a STRING.
///   - If left is a DATE and right is a day-time interval the result is a TIMESTAMP.
///   - If both expressions are interval they must be of the same class.
///   - Otherwise, the result type matches left.
///
/// Most of the above conditions are handled by DataFusion. Spark-specific coercion differences are
/// rewritten here before constructing the DataFusion expression. For DataFusion's rules, see:
///   https://github.com/apache/datafusion/blob/a28f2834c6969a0c0eb26165031f8baa1e1156a5/datafusion/expr-common/src/type_coercion/binary.rs#L194
fn spark_plus(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;
    if arguments.len() < 2 {
        Ok(arguments.one()?)
    } else {
        let (left, right) = arguments.two()?;
        if let Some(expr) =
            resolve_temporal_add_sub(&left, &right, false, false, &function_context)?
        {
            return Ok(expr);
        }
        let (left_type, right_type) = (
            left.get_type(function_context.schema),
            right.get_type(function_context.schema),
        );
        Ok(match (left_type, right_type) {
            (Ok(left_type), Ok(right_type))
                if is_date_data_type(unwrap_dictionary_and_ree(&right_type))
                    && unwrap_dictionary_and_ree(&left_type).is_numeric() =>
            {
                ScalarUDF::from(DateAddInterval::new(
                    Arc::clone(&function_context.plan_config.session_timezone),
                    false,
                    function_context.plan_config.ansi_mode,
                    false,
                ))
                .call(vec![right, coerce_numeric_for_date_add(left, &left_type)])
            }
            (Ok(left_type), Ok(right_type))
                if is_date_data_type(unwrap_dictionary_and_ree(&left_type))
                    && unwrap_dictionary_and_ree(&right_type).is_numeric() =>
            {
                ScalarUDF::from(DateAddInterval::new(
                    Arc::clone(&function_context.plan_config.session_timezone),
                    false,
                    function_context.plan_config.ansi_mode,
                    false,
                ))
                .call(vec![left, coerce_numeric_for_date_add(right, &right_type)])
            }
            // TODO: In case getting the type fails, we don't want to fail the query.
            //  Future work is needed here, ideally we create something like `Operator::SparkPlus`.
            (Ok(_), Ok(_)) | (Err(_), _) | (_, Err(_)) => left + right,
        })
    }
}

/// Arguments:
///   - left: A numeric, DATE, TIMESTAMP, or INTERVAL expression.
///   - right: The accepted type depends on the type of expr:
///     - If left is a numeric right must be numeric expression.
///     - If left is a year-month or day-time interval, right must be the same class.
///     - Otherwise right must be a DATE or TIMESTAMP.
///
/// Returns:
///   - If left is a numeric, the result is common maximum type of the arguments.
///   - If left is a DATE and right is a day-time interval the result is a TIMESTAMP.
///   - If left is a TIMESTAMP and right is an interval the result is a TIMESTAMP.
///   - If left and right are DATEs the result is an INTERVAL DAYS.
///   - If left or right are TIMESTAMP the result is an INTERVAL DAY TO SECOND.
///   - If both expressions are interval they must be of the same class.
///   - Otherwise, the result type matches left.
///
/// All of the above conditions should be handled by the DataFusion.
/// If there is a discrepancy in parity, check the link below and adjust Sail's logic accordingly:
///   https://github.com/apache/datafusion/blob/a28f2834c6969a0c0eb26165031f8baa1e1156a5/datafusion/expr-common/src/type_coercion/binary.rs#L194
fn spark_minus(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;
    if arguments.len() < 2 {
        let arg = arguments.one()?;
        Ok(spark_unary_negate(
            arg,
            function_context.plan_config.ansi_mode,
            function_context.schema,
        ))
    } else {
        let (left, right) = arguments.two()?;
        if let Some(expr) = resolve_temporal_add_sub(&left, &right, true, false, &function_context)?
        {
            return Ok(expr);
        }
        let (left_type, right_type) = (
            left.get_type(function_context.schema),
            right.get_type(function_context.schema),
        );
        Ok(match (left_type, right_type) {
            (Ok(left_type), Ok(right_type))
                if is_date_data_type(unwrap_dictionary_and_ree(&left_type))
                    && unwrap_dictionary_and_ree(&right_type).is_numeric() =>
            {
                ScalarUDF::from(DateAddInterval::new(
                    Arc::clone(&function_context.plan_config.session_timezone),
                    true,
                    function_context.plan_config.ansi_mode,
                    false,
                ))
                .call(vec![left, coerce_numeric_for_date_add(right, &right_type)])
            }
            // TODO: In case getting the type fails, we don't want to fail the query.
            //  Future work is needed here, ideally we create something like `Operator::SparkMinus`.
            (Ok(_), Ok(_)) | (Err(_), _) | (_, Err(_)) => left - right,
        })
    }
}

/// Arguments:
///   - left: A numeric or INTERVAL expression.
///   - right: A numeric expression or INTERVAL expression.
///
/// You may not specify an INTERVAL for both arguments.
///
/// Returns:
///   - If both left and right are DECIMAL, the result is DECIMAL.
///   - If left or right is an INTERVAL, the result is of the same type.
///   - If both left and right are integral numeric types, the result is the larger of the two types.
///   - In all other cases the result is a DOUBLE.
///
/// All of the above conditions should be handled by the DataFusion.
/// If there is a discrepancy in parity, check the link below and adjust Sail's logic accordingly:
///   https://github.com/apache/datafusion/blob/a28f2834c6969a0c0eb26165031f8baa1e1156a5/datafusion/expr-common/src/type_coercion/binary.rs#L194
fn spark_multiply(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;

    let (left, right) = arguments.two()?;
    let (left_type, right_type) = (
        left.get_type(function_context.schema),
        right.get_type(function_context.schema),
    );
    Ok(match (left_type, right_type) {
        // TODO: Casting DataType::Interval(_) to DataType::Int64 is not supported yet.
        //  Seems to be a bug in DataFusion.
        (Ok(DataType::Duration(TimeUnit::Microsecond)), Ok(_)) => {
            // Match duration because we cast Spark's DayTime interval to Duration.
            i64_micros_to_duration(cast(duration_micros_to_i64(left) * right, DataType::Int64))
        }
        (Ok(_), Ok(DataType::Duration(TimeUnit::Microsecond))) => {
            // Match duration because we cast Spark's DayTime interval to Duration.
            i64_micros_to_duration(cast(left * duration_micros_to_i64(right), DataType::Int64))
        }
        // TODO: In case getting the type fails, we don't want to fail the query.
        //  Future work is needed here, ideally we create something like `Operator::SparkMultiply`.
        (Ok(_), Ok(_)) | (Err(_), _) | (_, Err(_)) => left * right,
    })
}

/// Check if an expression represents a zero literal value.
/// Handles both direct literals and CAST expressions wrapping literals.
fn is_zero_literal(expr: &Expr) -> bool {
    // Helper to check if a ScalarValue is zero
    fn is_scalar_zero(scalar: &ScalarValue) -> bool {
        match scalar {
            ScalarValue::Int8(Some(0))
            | ScalarValue::Int16(Some(0))
            | ScalarValue::Int32(Some(0))
            | ScalarValue::Int64(Some(0))
            | ScalarValue::UInt8(Some(0))
            | ScalarValue::UInt16(Some(0))
            | ScalarValue::UInt32(Some(0))
            | ScalarValue::UInt64(Some(0))
            | ScalarValue::Decimal128(Some(0), _, _) => true,
            ScalarValue::Float32(Some(v)) if *v == 0.0 => true,
            ScalarValue::Float64(Some(v)) if *v == 0.0 => true,
            ScalarValue::Float16(Some(f)) if *f == f16::from_f32(0.0) => true,
            ScalarValue::Decimal256(Some(v), _, _) if *v == i256::ZERO => true,
            _ => false,
        }
    }

    match expr {
        // Direct literal
        Expr::Literal(scalar, _) => is_scalar_zero(scalar),
        // CAST(literal AS type) - unwrap the cast and check the inner literal
        Expr::Cast(cast_expr) => {
            if let Expr::Literal(scalar, _) = cast_expr.expr.as_ref() {
                is_scalar_zero(scalar)
            } else {
                false
            }
        }
        // TryCast is similar to Cast
        Expr::TryCast(try_cast_expr) => {
            if let Expr::Literal(scalar, _) = try_cast_expr.expr.as_ref() {
                is_scalar_zero(scalar)
            } else {
                false
            }
        }
        _ => false,
    }
}

/// Returns a guarded divisor expression that handles division by zero at runtime.
///
/// In non-ANSI mode: returns `nullif(divisor, 0)` — evaluates to NULL when divisor is zero.
/// In ANSI mode: returns `CASE WHEN divisor = 0 THEN raise_error(msg) ELSE divisor END`.
///
/// This wraps the divisor itself (not the entire division expression) to avoid
/// duplicating complex divisor expressions (e.g., window functions) in the plan.
fn make_safe_divisor(
    divisor: Expr,
    divisor_type: &DataType,
    ansi_mode: bool,
    error_message: &str,
) -> Expr {
    // Skip wrapping for Interval/Duration types (cannot be compared to lit(0)).
    if matches!(
        unwrap_dictionary_and_ree(divisor_type),
        DataType::Interval(_) | DataType::Duration(_)
    ) {
        return divisor;
    }

    if ansi_mode {
        let zero_check = divisor.clone().eq(lit(0));
        let raise = Expr::ScalarFunction(expr::ScalarFunction {
            func: Arc::new(ScalarUDF::from(RaiseError::new())),
            args: vec![lit(error_message)],
        });
        Expr::Case(expr::Case {
            expr: None,
            when_then_expr: vec![(Box::new(zero_check), Box::new(raise))],
            else_expr: Some(Box::new(divisor)),
        })
    } else {
        expr_fn::nullif(divisor, lit(0))
    }
}

/// Arguments:
///   - dividend: A numeric or INTERVAL expression.
///   - divisor: A numeric expression.
///
/// Returns:
///   - If both dividend and divisor are DECIMAL, the result is DECIMAL.
///   - If dividend is a year-month interval, the result is an INTERVAL YEAR TO MONTH.
///   - If dividend is a day-time interval, the result is an INTERVAL DAY TO SECOND.
///   - In all other cases, a DOUBLE.
///
/// All of the above conditions should be handled by the DataFusion.
/// If there is a discrepancy in parity, check the link below and adjust Sail's logic accordingly:
///   https://github.com/apache/datafusion/blob/a28f2834c6969a0c0eb26165031f8baa1e1156a5/datafusion/expr-common/src/type_coercion/binary.rs#L194
fn spark_divide(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;

    let (dividend, divisor) = arguments.two()?;

    // Plan-time check for literal zero divisors (fast path, better error UX).
    if is_zero_literal(&divisor) {
        if function_context.plan_config.ansi_mode {
            return Err(PlanError::ArrowError(ArrowError::DivideByZero));
        } else {
            return Ok(Expr::Literal(ScalarValue::Null, None));
        }
    }

    let ansi_mode = function_context.plan_config.ansi_mode;
    let dividend_type = dividend.get_type(function_context.schema);
    let divisor_type = divisor.get_type(function_context.schema);

    // Apply runtime zero-divisor guard to the divisor before building the division expression.
    let effective_divisor_type = divisor_type.as_ref().cloned().unwrap_or(DataType::Int32);
    let divisor = make_safe_divisor(
        divisor,
        &effective_divisor_type,
        ansi_mode,
        "Division by zero",
    );

    let div_expr = match (&dividend_type, &divisor_type) {
        // TODO: Casting DataType::Interval(_) to DataType::Int64 is not supported yet.
        //  Seems to be a bug in DataFusion.
        // TODO: Cast the precision and scale that matches the Spark's behavior after the division.
        //  See `test_divide` in python/pysail/tests/spark/test_math.py
        (Ok(DataType::Decimal128(_, _)), Ok(_))
        | (Ok(_), Ok(DataType::Decimal128(_, _)))
        | (Ok(DataType::Decimal256(_, _)), Ok(_))
        | (Ok(_), Ok(DataType::Decimal256(_, _)))
        | (Ok(DataType::Interval(IntervalUnit::YearMonth)), Ok(_))
        | (Ok(DataType::Interval(IntervalUnit::DayTime)), Ok(_)) => dividend / divisor,
        (Ok(DataType::Duration(TimeUnit::Microsecond)), Ok(_)) => {
            // Match duration because we cast Spark's DayTime interval to Duration.
            i64_micros_to_duration(cast(
                duration_micros_to_i64(dividend) / divisor,
                DataType::Int64,
            ))
        }
        (Ok(_), Ok(_)) => cast(dividend, DataType::Float64) / cast(divisor, DataType::Float64),
        // TODO: In case getting the type fails, we don't want to fail the query.
        //  Future work is needed here, ideally we create something like `Operator::SparkDivide`.
        (Err(_), _) | (_, Err(_)) => dividend / divisor,
    };

    Ok(div_expr)
}

/// Returns the integral part of the division of dividend by divisor.
///
/// Arguments:
///   - dividend: An expression that evaluates to a numeric or interval.
///   - divisor: A matching interval type if dividend is an interval, a numeric otherwise.
///
/// Returns:
///   A BIGINT
///
fn spark_div(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;

    let (dividend, divisor) = arguments.two()?;

    // Plan-time check for literal zero divisors.
    if is_zero_literal(&divisor) {
        if function_context.plan_config.ansi_mode {
            return Err(PlanError::ArrowError(ArrowError::DivideByZero));
        } else {
            return Ok(Expr::Literal(ScalarValue::Null, None));
        }
    }

    let ansi_mode = function_context.plan_config.ansi_mode;
    let dividend_type = dividend.get_type(function_context.schema);
    let divisor_type = divisor.get_type(function_context.schema);

    // Apply runtime zero-divisor guard to the divisor before building the division expression.
    let effective_divisor_type = divisor_type.as_ref().cloned().unwrap_or(DataType::Int32);
    let divisor = make_safe_divisor(
        divisor,
        &effective_divisor_type,
        ansi_mode,
        "Division by zero",
    );

    let div_expr = match (&dividend_type, &divisor_type) {
        // TODO: Casting DataType::Interval(_) to DataType::Int64 is not supported yet.
        //  Seems to be a bug in DataFusion.
        (Ok(DataType::Duration(_)), Ok(DataType::Duration(_))) => {
            // Match duration because we cast Spark's DayTime interval to Duration.
            cast(dividend, DataType::Int64) / cast(divisor, DataType::Int64)
        }
        // Keep the original operands intact through grouping and aggregate extraction.
        // Div's normal argument coercion handles resolved numeric and interval types.
        _ => ScalarUDF::from(Div::new()).call(vec![dividend, divisor]),
    };

    Ok(cast(div_expr, DataType::Int64))
}

fn power(base: Expr, exponent: Expr) -> Expr {
    cast(expr_fn::power(base, exponent), DataType::Float64)
}

fn hypot(expr1: Expr, expr2: Expr) -> Expr {
    let sum_squared = expr1.clone() * expr1 + expr2.clone() * expr2;
    cast(expr_fn::sqrt(sum_squared), DataType::Float64)
}

fn positive(expr: Expr) -> Expr {
    expr
}

fn rint(expr: Expr) -> Expr {
    cast(expr_fn::round(vec![expr]), DataType::Float64)
}

fn positive_or_null(expr: Expr) -> Expr {
    Expr::Case(expr::Case {
        expr: None,
        when_then_expr: vec![(Box::new(expr.clone().gt(lit(0_f64))), Box::new(expr))],
        else_expr: None,
    })
}

#[inline]
fn eulers_constant() -> Expr {
    lit(std::f64::consts::E)
}

fn ceil_floor(input: ScalarFunctionInput, name: &str) -> PlanResult<Expr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;
    let ansi_mode = function_context.plan_config.ansi_mode;
    // DataFusion bug: `ReturnTypeArgs.scalar_arguments` is None if scalar argument is nested
    let arguments = if arguments.len() == 2 {
        let (arg, target_scale) = arguments.two()?;
        let target_scale = match target_scale {
            Expr::Literal(_, _) => Ok(target_scale),
            Expr::Negative(negative) => {
                if let Expr::Literal(scalar, metadata) = *negative {
                    match scalar {
                        ScalarValue::Int8(v) => Ok(Expr::Literal(
                            ScalarValue::Int32(v.map(|v| -v as i32)),
                            metadata,
                        )),
                        ScalarValue::Int16(v) => Ok(Expr::Literal(
                            ScalarValue::Int32(v.map(|v| -v as i32)),
                            metadata,
                        )),
                        ScalarValue::Int32(v) => {
                            Ok(Expr::Literal(ScalarValue::Int32(v.map(|v| -v)), metadata))
                        }
                        ScalarValue::Int64(v) => Ok(Expr::Literal(
                            ScalarValue::Int32(v.map(|v| -(v as i32))),
                            metadata,
                        )),
                        ScalarValue::UInt8(v) => Ok(Expr::Literal(
                            ScalarValue::Int32(v.map(|v| -(v as i32))),
                            metadata,
                        )),
                        ScalarValue::UInt16(v) => Ok(Expr::Literal(
                            ScalarValue::Int32(v.map(|v| -(v as i32))),
                            metadata,
                        )),
                        ScalarValue::UInt32(v) => Ok(Expr::Literal(
                            ScalarValue::Int32(v.map(|v| -(v as i32))),
                            metadata,
                        )),
                        ScalarValue::UInt64(v) => Ok(Expr::Literal(
                            ScalarValue::Int32(v.map(|v| -(v as i32))),
                            metadata,
                        )),
                        other => Err(generic_exec_err(
                            "ceil",
                            format!("Target scale must be Integer literal, got {other}").as_str(),
                        )),
                    }
                } else {
                    Err(generic_exec_err(
                        "ceil",
                        format!("Target scale must be Integer literal, got {negative}").as_str(),
                    ))
                }
            }
            _ => Err(generic_exec_err(
                "ceil",
                format!("Target scale must be Integer literal, got {target_scale}").as_str(),
            )),
        }?;
        vec![arg, target_scale]
    } else {
        arguments
    };
    let func = if matches!(name.to_lowercase().trim(), "ceil") {
        Arc::new(ScalarUDF::from(Ceil::new(ansi_mode)))
    } else {
        Arc::new(ScalarUDF::from(Floor::new(ansi_mode)))
    };
    Ok(Expr::ScalarFunction(expr::ScalarFunction {
        func,
        args: arguments,
    }))
}

fn ln(expr: Expr) -> Expr {
    expr_fn::ln(positive_or_null(expr))
}

fn log(base: Expr, num: Expr) -> Expr {
    expr_fn::log(base, positive_or_null(num))
}

fn log10(expr: Expr) -> Expr {
    expr_fn::log10(positive_or_null(expr))
}

fn log1p(expr: Expr) -> Expr {
    expr_fn::ln(positive_or_null(expr + lit(1.0_f64)))
}

fn log2(expr: Expr) -> Expr {
    expr_fn::log2(positive_or_null(expr))
}

fn double(func: impl Fn(Expr) -> Expr) -> impl Fn(Expr) -> Expr {
    move |arg: Expr| func(cast(arg, DataType::Float64))
}

fn double2(func: impl Fn(Expr, Expr) -> Expr) -> impl Fn(Expr, Expr) -> Expr {
    move |arg1: Expr, arg2| func(cast(arg1, DataType::Float64), cast(arg2, DataType::Float64))
}

fn spark_sqrt(arg: Expr) -> Expr {
    ScalarUDF::from(Sqrt::new()).call(vec![cast(arg, DataType::Float64)])
}

/// Modulo operation with division-by-zero handling.
///
/// In ANSI mode: raises error for integral/decimal modulo by zero.
/// In non-ANSI mode: returns NULL for modulo by zero.
/// Float/double modulo by zero returns NaN (IEEE 754).
fn spark_modulo(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;

    let (dividend, divisor) = arguments.two()?;

    // Plan-time check for literal zero divisors.
    if is_zero_literal(&divisor) {
        if function_context.plan_config.ansi_mode {
            return Err(PlanError::ArrowError(ArrowError::ArithmeticOverflow(
                "Remainder by zero".to_string(),
            )));
        } else {
            return Ok(Expr::Literal(ScalarValue::Null, None));
        }
    }

    let ansi_mode = function_context.plan_config.ansi_mode;
    let divisor_type = divisor.get_type(function_context.schema);

    // Apply runtime zero-divisor guard to the divisor before building the modulo expression.
    let effective_divisor_type = divisor_type.unwrap_or(DataType::Int32);
    let divisor = make_safe_divisor(
        divisor,
        &effective_divisor_type,
        ansi_mode,
        "Remainder by zero",
    );

    Ok(Expr::BinaryExpr(BinaryExpr {
        left: Box::new(dividend),
        op: Operator::Modulo,
        right: Box::new(divisor),
    }))
}

fn spark_abs(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let ansi_mode = input.function_context.plan_config.ansi_mode;
    let udf = ScalarUDF::from(Abs::new(ansi_mode));
    Ok(udf.call(input.arguments))
}

fn spark_bin(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let ansi_mode = input.function_context.plan_config.ansi_mode;
    let udf = ScalarUDF::from(Bin::new(ansi_mode));
    Ok(udf.call(input.arguments))
}

fn spark_pmod(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let ansi_mode = input.function_context.plan_config.ansi_mode;
    let udf = ScalarUDF::from(Pmod::new(ansi_mode));
    Ok(udf.call(input.arguments))
}

/// Negate a numeric literal at planning time so a constant operand stays a
/// literal (some functions, e.g. `ceil`/`floor` target scale, require a literal
/// argument and run before the optimizer would fold a `Negative` call).
/// Returns `None` when the value is not a foldable numeric literal or the
/// negation overflows (e.g. `-INT_MIN`), leaving such cases to the runtime UDF.
fn negate_literal(arg: &Expr) -> Option<Expr> {
    let Expr::Literal(value, _) = arg else {
        return None;
    };
    let negated = match value {
        ScalarValue::Int8(Some(v)) => ScalarValue::Int8(Some(v.checked_neg()?)),
        ScalarValue::Int16(Some(v)) => ScalarValue::Int16(Some(v.checked_neg()?)),
        ScalarValue::Int32(Some(v)) => ScalarValue::Int32(Some(v.checked_neg()?)),
        ScalarValue::Int64(Some(v)) => ScalarValue::Int64(Some(v.checked_neg()?)),
        ScalarValue::Float32(Some(v)) => ScalarValue::Float32(Some(-v)),
        ScalarValue::Float64(Some(v)) => ScalarValue::Float64(Some(-v)),
        _ => return None,
    };
    Some(lit(negated))
}

fn string_to_double(arg: Expr, ansi_mode: bool) -> Expr {
    if ansi_mode {
        cast(arg, DataType::Float64)
    } else {
        try_cast(arg, DataType::Float64)
    }
}

// TODO: Spark rounds a DOUBLE via `BigDecimal(d).setScale(scale, HALF_UP)` on the shortest
//  decimal representation, while DataFusion computes `(x * 10^scale).round() / 10^scale`,
//  so inexact binary ties differ (e.g. `round('1.005', 2)` is 1.01 in Spark but 1.0 in Sail).
fn spark_round(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let ScalarFunctionInput {
        mut arguments,
        function_context,
    } = input;
    let scale = arguments.get(1).cloned().unwrap_or_else(|| lit(0));
    // TODO: A SQL parameter marker (`:p` or `?`) is resolved as an untyped placeholder whose
    //  value is bound after planning, so a STRING parameter is not cast here and `round(:p)`
    //  still fails to plan, while Spark binds parameters before analysis.
    // TODO: The common type of mixed CASE branches does not yet follow Spark's ANSI rules.
    if let Some(value) = arguments.first_mut()
        && matches!(
            value.get_type(function_context.schema),
            Ok(DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View)
        )
    {
        // Guard the string before casting so a NULL scale skips malformed literals too.
        // TODO: Shared expression resolution raises literal division-by-zero errors before
        //  this guard; defer those errors so a NULL scale can skip the entire value.
        let guarded =
            when(scale.is_null(), lit(ScalarValue::Utf8(None))).otherwise(value.clone())?;
        // Preserve Spark's nullable result; the inner ANSI cast still propagates errors.
        *value = try_cast(
            string_to_double(guarded, function_context.plan_config.ansi_mode),
            DataType::Float64,
        );
    }
    Ok(expr_fn::round(arguments))
}

/// Spark unary minus / `negative(x)`. Duration negation goes through
/// `NegateDuration`; everything else uses `Negative`, which honors the ANSI
/// overflow semantics with `ansi_mode` baked at planning time.
fn spark_unary_negate(arg: Expr, ansi_mode: bool, schema: &DFSchemaRef) -> Expr {
    match arg
        .get_type(schema)
        .map(|dt| unwrap_dictionary_and_ree(&dt).clone())
    {
        // DataFusion's `Negative` doesn't support Duration types, so route those
        // to the dedicated UDF.
        Ok(DataType::Duration(_)) => ScalarUDF::from(NegateDuration::new()).call(vec![arg]),
        // Spark's unary minus coerces strings to DOUBLE before negating. The
        // cast honors ANSI mode: an invalid string is NULL under ANSI off and
        // errors under ANSI on. (Without this, the `Negative` signature
        // would coerce the string to an interval instead.)
        Ok(DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View) => {
            ScalarUDF::from(Negative::new(ansi_mode)).call(vec![string_to_double(arg, ansi_mode)])
        }
        // Floating-point negation never overflows and is identical in both ANSI
        // modes, so use the native (vectorized, foldable) operator.
        Ok(DataType::Float16 | DataType::Float32 | DataType::Float64) => {
            Expr::Negative(Box::new(arg))
        }
        // A negated numeric literal folds to a literal so constant-arg functions
        // (e.g. `ceil`/`floor` target scale) still see a constant; overflow
        // (`-INT_MIN`) can't fold and falls through to the runtime UDF.
        _ => match negate_literal(&arg) {
            Some(folded) => folded,
            None => ScalarUDF::from(Negative::new(ansi_mode)).call(vec![arg]),
        },
    }
}

fn spark_negative(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;
    let arg = arguments.one()?;
    Ok(spark_unary_negate(
        arg,
        function_context.plan_config.ansi_mode,
        function_context.schema,
    ))
}

fn spark_greatest_or_least(input: ScalarFunctionInput, udf: Arc<ScalarUDF>) -> PlanResult<Expr> {
    let schema = input.function_context.schema;
    let arguments = coerce_timestamp_ntz_values(
        input.arguments,
        schema,
        &input.function_context.plan_config.session_timezone,
    )?;
    let arguments = widen_mixed_time_arguments(arguments, schema);
    let is_null_arg = |e: &Expr| {
        matches!(e, Expr::Literal(ScalarValue::Null, _))
            || e.get_type(schema.as_ref()).is_ok_and(|dt| dt.is_null())
    };
    let arguments = if arguments.iter().any(is_null_arg) {
        let non_null_fields = arguments
            .iter()
            .filter(|e| !is_null_arg(e))
            .filter_map(|e| e.to_field(schema.as_ref()).ok().map(|(_, f)| f))
            .filter(|f| !f.data_type().is_null())
            .collect::<Vec<_>>();
        let mut common_dt: Option<DataType> = None;
        for f in &non_null_fields {
            common_dt = match common_dt {
                None => Some(f.data_type().clone()),
                Some(acc) => comparison_coercion(&acc, f.data_type()),
            };
        }
        if let Some(common_dt) = common_dt
            && matches!(common_dt, DataType::Time32(_) | DataType::Time64(_))
        {
            let refs = non_null_fields
                .iter()
                .map(AsRef::as_ref)
                .collect::<Vec<_>>();
            let merged = coerced_type_field(&Field::new("", common_dt, true), &refs)?;
            arguments
                .into_iter()
                .map(|arg| {
                    if is_null_arg(&arg) {
                        cast_with_type_metadata(arg, &merged)
                    } else {
                        arg
                    }
                })
                .collect()
        } else {
            arguments
        }
    } else {
        arguments
    };
    Ok(MetadataPreservingScalarUdf::wrap(udf, MetadataShape::DirectAll).call(arguments))
}

pub(super) fn list_built_in_math_functions() -> Vec<(&'static str, ScalarFunction)> {
    use crate::function::common::ScalarFunctionBuilder as F;

    vec![
        ("%", F::custom(spark_modulo)),
        ("*", F::custom(spark_multiply)),
        ("+", F::custom(spark_plus)),
        ("-", F::custom(spark_minus)),
        ("/", F::custom(spark_divide)),
        ("abs", F::custom(spark_abs)),
        ("acos", F::unary(double(expr_fn::acos))),
        ("acosh", F::unary(double(expr_fn::acosh))),
        ("asin", F::unary(double(expr_fn::asin))),
        ("asinh", F::unary(double(expr_fn::asinh))),
        ("atan", F::unary(double(expr_fn::atan))),
        ("atan2", F::binary(double2(expr_fn::atan2))),
        ("atanh", F::unary(double(expr_fn::atanh))),
        ("bin", F::custom(spark_bin)),
        ("bround", F::udf(BRound::new())),
        ("cbrt", F::unary(double(expr_fn::cbrt))),
        ("ceil", F::custom(|arg| ceil_floor(arg, "ceil"))),
        ("ceiling", F::custom(|arg| ceil_floor(arg, "ceil"))),
        ("conv", F::udf(Conv::new())),
        ("cos", F::unary(double(expr_fn::cos))),
        ("cosh", F::unary(double(expr_fn::cosh))),
        ("cot", F::unary(double(expr_fn::cot))),
        ("csc", F::unary(double(|arg| lit(1.0) / expr_fn::sin(arg)))),
        ("degrees", F::unary(double(expr_fn::degrees))),
        ("div", F::custom(spark_div)),
        ("e", F::nullary(eulers_constant)),
        ("exp", F::unary(double(expr_fn::exp))),
        ("expm1", F::unary(math_fn::expm1)),
        ("factorial", F::unary(expr_fn::factorial)),
        ("floor", F::custom(|arg| ceil_floor(arg, "floor"))),
        (
            "greatest",
            F::custom(|input| {
                spark_greatest_or_least(input, datafusion::functions::core::greatest())
            }),
        ),
        ("hex", F::unary(math_fn::hex)),
        ("hypot", F::binary(hypot)),
        (
            "least",
            F::custom(|input| spark_greatest_or_least(input, datafusion::functions::core::least())),
        ),
        ("ln", F::unary(double(ln))),
        ("log", F::binary(double2(log))),
        ("log10", F::unary(double(log10))),
        ("log1p", F::unary(double(log1p))),
        ("log2", F::unary(double(log2))),
        ("mod", F::custom(spark_modulo)),
        ("negative", F::custom(spark_negative)),
        ("pi", F::nullary(expr_fn::pi)),
        ("pmod", F::custom(spark_pmod)),
        ("positive", F::unary(positive)),
        ("pow", F::binary(power)),
        ("power", F::binary(power)),
        ("radians", F::unary(double(expr_fn::radians))),
        ("rand", F::udf(Random::new())),
        ("random_poisson", F::udf(RandPoisson::new())),
        ("randn", F::udf(Randn::new())),
        ("random", F::udf(Random::new())),
        ("rint", F::unary(rint)),
        ("round", F::custom(spark_round)),
        ("sec", F::unary(double(|arg| lit(1.0) / expr_fn::cos(arg)))),
        ("sign", F::udf(Signum::new())),
        ("signum", F::udf(Signum::new())),
        ("sin", F::unary(double(expr_fn::sin))),
        ("sinh", F::unary(double(expr_fn::sinh))),
        ("sqrt", F::unary(spark_sqrt)),
        ("tan", F::unary(double(expr_fn::tan))),
        ("tanh", F::unary(double(expr_fn::tanh))),
        (
            "try_add",
            F::custom(|input| try_interval_arithmetic(input, false)),
        ),
        ("try_divide", F::udf(TryDiv::new())),
        ("try_multiply", F::udf(TryMult::new())),
        ("try_mod", F::udf(TryMod::new())),
        (
            "try_subtract",
            F::custom(|input| try_interval_arithmetic(input, true)),
        ),
        ("unhex", F::udf(UnHex::new())),
        ("uniform", F::udf(Uniform::new())),
        ("width_bucket", F::quaternary(math_fn::width_bucket)),
    ]
}
