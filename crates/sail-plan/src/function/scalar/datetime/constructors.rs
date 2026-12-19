// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::functions::expr_fn;
use datafusion_common::ScalarValue;
use datafusion_expr::expr::Expr;
use datafusion_expr::{ScalarUDF, lit};
use sail_function::scalar::datetime::make_dt_interval::SparkMakeDtInterval;
use sail_function::scalar::datetime::make_interval::SparkMakeInterval;
use sail_function::scalar::datetime::make_time::MakeTime;
use sail_function::scalar::datetime::make_timestamp_ntz::MakeTimestampNtz;
use sail_function::scalar::datetime::make_ym_interval::MakeYmInterval;
use sail_function::scalar::datetime::timestamp_cast::{
    cast_timestamp_ltz_to_ntz, cast_timestamp_ntz_to_ltz,
};

use crate::config::DefaultTimestampType;
use crate::error::{PlanError, PlanResult};
use crate::function::common::{ScalarFunction, ScalarFunctionBuilder as F, ScalarFunctionInput};

fn make_date(year: Expr, month: Expr, day: Expr) -> Expr {
    match (&year, &month, &day) {
        (Expr::Literal(ScalarValue::Null, metadata), _, _)
        | (_, Expr::Literal(ScalarValue::Null, metadata), _)
        | (_, _, Expr::Literal(ScalarValue::Null, metadata)) => {
            Expr::Literal(ScalarValue::Null, metadata.clone())
        }
        _ => expr_fn::make_date(year, month, day),
    }
}

fn make_timestamp_ltz_with_mode(
    args: Vec<Expr>,
    session_tz: &Arc<str>,
    ansi_mode: bool,
    is_try: bool,
) -> PlanResult<Expr> {
    let n = args.len();
    let soft = is_try || !ansi_mode;
    match n {
        2 | 6 => {
            let ntz_ts = ScalarUDF::from(MakeTimestampNtz::new(soft)).call(args);
            Ok(cast_timestamp_ntz_to_ltz(ntz_ts, session_tz, soft))
        }
        3 | 7 => Ok(ScalarUDF::from(MakeTimestampNtz::new(soft)).call(args)),
        _ => Err(PlanError::invalid(format!(
            "{} expects 2, 3, 6, or 7 arguments, got {n}",
            if is_try {
                "try_make_timestamp_ltz"
            } else {
                "make_timestamp_ltz"
            }
        ))),
    }
}

fn make_timestamp_ntz(args: Vec<Expr>, is_try: bool) -> PlanResult<Expr> {
    if args.len() == 2 || args.len() == 6 {
        Ok(ScalarUDF::from(MakeTimestampNtz::new(is_try)).call(args))
    } else {
        Err(PlanError::invalid(format!(
            "{}make_timestamp_ntz requires 2 or 6 arguments, got {:?}",
            if is_try { "try_" } else { "" },
            args
        )))
    }
}

fn make_timestamp(input: ScalarFunctionInput, is_try: bool) -> PlanResult<Expr> {
    let session_tz = &input.function_context.plan_config.session_timezone;
    let ansi_mode = input.function_context.plan_config.ansi_mode;
    let mut args = input.arguments;
    if args.len() == 1 {
        args.push(lit(ScalarValue::Time64Microsecond(Some(0))));
    }
    match input.function_context.plan_config.default_timestamp_type {
        DefaultTimestampType::TimestampLtz => {
            make_timestamp_ltz_with_mode(args, session_tz, ansi_mode, is_try)
        }
        DefaultTimestampType::TimestampNtz => {
            if args.len() == 3 || args.len() == 7 {
                let ltz = make_timestamp_ltz_with_mode(args, session_tz, ansi_mode, is_try)?;
                Ok(cast_timestamp_ltz_to_ntz(
                    ltz,
                    session_tz,
                    is_try || !ansi_mode,
                ))
            } else {
                make_timestamp_ntz(args, is_try || !ansi_mode)
            }
        }
    }
}

pub(super) fn list_functions() -> Vec<(&'static str, ScalarFunction)> {
    vec![
        ("make_date", F::ternary(make_date)),
        (
            "make_dt_interval",
            F::custom(|input| {
                let ansi = input.function_context.plan_config.ansi_mode;
                Ok(
                    ScalarUDF::from(SparkMakeDtInterval::new().with_ansi_mode(ansi))
                        .call(input.arguments),
                )
            }),
        ),
        (
            "make_interval",
            F::custom(|input| {
                let ansi = input.function_context.plan_config.ansi_mode;
                Ok(ScalarUDF::from(SparkMakeInterval::from_parts(ansi, false))
                    .call(input.arguments))
            }),
        ),
        ("make_time", F::udf(MakeTime::new())),
        (
            "make_timestamp",
            F::custom(|input| make_timestamp(input, false)),
        ),
        (
            "make_timestamp_ltz",
            F::custom(|input| {
                make_timestamp_ltz_with_mode(
                    input.arguments,
                    &input.function_context.plan_config.session_timezone,
                    input.function_context.plan_config.ansi_mode,
                    false,
                )
            }),
        ),
        (
            "make_timestamp_ntz",
            F::custom(|input| {
                make_timestamp_ntz(
                    input.arguments,
                    !input.function_context.plan_config.ansi_mode,
                )
            }),
        ),
        (
            "make_ym_interval",
            F::custom(|input| {
                let ansi = input.function_context.plan_config.ansi_mode;
                Ok(ScalarUDF::from(MakeYmInterval::new().with_ansi_mode(ansi))
                    .call(input.arguments))
            }),
        ),
        (
            "try_make_interval",
            F::custom(|input| {
                let ansi = input.function_context.plan_config.ansi_mode;
                Ok(
                    ScalarUDF::from(SparkMakeInterval::from_parts(ansi, true))
                        .call(input.arguments),
                )
            }),
        ),
        (
            "try_make_timestamp",
            F::custom(|input| make_timestamp(input, true)),
        ),
        (
            "try_make_timestamp_ltz",
            F::custom(|input| {
                make_timestamp_ltz_with_mode(
                    input.arguments,
                    &input.function_context.plan_config.session_timezone,
                    input.function_context.plan_config.ansi_mode,
                    true,
                )
            }),
        ),
        (
            "try_make_timestamp_ntz",
            F::custom(|input| make_timestamp_ntz(input.arguments, true)),
        ),
    ]
}
