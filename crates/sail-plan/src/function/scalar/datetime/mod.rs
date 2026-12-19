// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion_expr::expr::Expr;
use datafusion_expr::{ExprSchemable, ScalarUDF, cast};
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;
use sail_function::scalar::datetime::date::Date;
use sail_function::scalar::datetime::timestamp::Timestamp;
use sail_function::scalar::datetime::timestamp_cast::{
    TimestampUnitDownscale, cast_timestamp_ntz_to_ltz,
};

use crate::error::PlanResult;
use crate::function::common::{FunctionContextInput, ScalarFunction};

mod arithmetic_window;
mod constructors;
mod epoch_now;
pub(super) mod parse_format;
mod timezone;
mod trunc_extract;

pub(super) use parse_format::date_format;

/// Spark implicitly casts strings, dates, and wall-clock timestamps to canonical `TIMESTAMP`
/// (`Timestamp(Microsecond, Some("UTC"))`) using the session time zone.
pub(super) fn session_timestamp(value: Expr, context: &FunctionContextInput) -> PlanResult<Expr> {
    let zone = &context.plan_config.session_timezone;
    let ansi_mode = context.plan_config.ansi_mode;
    let dt = value.get_type(context.schema)?;
    let raw = unwrap_dictionary_and_ree(&dt);
    match raw {
        DataType::Timestamp(TimeUnit::Microsecond, Some(_)) if &dt == raw => Ok(value),
        DataType::Timestamp(unit, Some(_)) => {
            let unpacked = if &dt == raw {
                value
            } else {
                cast(value, raw.clone())
            };
            match unit {
                TimeUnit::Microsecond => Ok(cast(
                    unpacked,
                    DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
                )),
                TimeUnit::Second | TimeUnit::Millisecond => Ok(cast(
                    unpacked,
                    DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
                )),
                TimeUnit::Nanosecond => Ok(ScalarUDF::from(TimestampUnitDownscale::new(
                    TimeUnit::Microsecond,
                    true,
                ))
                .call(vec![unpacked])),
            }
        }
        DataType::Timestamp(unit, None) => {
            let unpacked = if &dt == raw {
                value
            } else {
                cast(value, raw.clone())
            };
            let ltz = cast_timestamp_ntz_to_ltz(unpacked, zone, false);
            match unit {
                TimeUnit::Microsecond => Ok(ltz),
                TimeUnit::Second | TimeUnit::Millisecond => Ok(cast(
                    ltz,
                    DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
                )),
                TimeUnit::Nanosecond => Ok(ScalarUDF::from(TimestampUnitDownscale::new(
                    TimeUnit::Microsecond,
                    true,
                ))
                .call(vec![ltz])),
            }
        }
        DataType::Date32 | DataType::Date64 => Ok(ScalarUDF::from(
            Timestamp::try_new(Some(Arc::clone(zone)), ansi_mode, false)?.with_is_ltz(true),
        )
        .call(vec![value])),
        ty if ty.is_string() => Ok(ScalarUDF::from(
            Timestamp::try_new(Some(Arc::clone(zone)), ansi_mode, false)?.with_is_ltz(true),
        )
        .call(vec![value])),
        _ => Ok(cast(
            value,
            DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
        )),
    }
}

/// A string implicitly cast to `DATE` contributes its written calendar date (or resolves special
/// literals such as `'today'` in the session time zone).
pub(super) fn calendar_date_argument(
    value: Expr,
    context: &FunctionContextInput,
) -> PlanResult<Expr> {
    let dt = value.get_type(context.schema)?;
    if unwrap_dictionary_and_ree(&dt).is_string() {
        let ansi_mode = context.plan_config.ansi_mode;
        let zone = Arc::clone(&context.plan_config.session_timezone);
        Ok(
            ScalarUDF::from(Date::with_timezone(!ansi_mode, Some(zone)).with_ansi_mode(ansi_mode))
                .call(vec![value]),
        )
    } else {
        Ok(value)
    }
}

pub(super) fn list_built_in_datetime_functions() -> Vec<(&'static str, ScalarFunction)> {
    let mut functions = Vec::with_capacity(96);
    functions.extend(timezone::list_functions());
    functions.extend(parse_format::list_functions());
    functions.extend(epoch_now::list_functions());
    functions.extend(trunc_extract::list_functions());
    functions.extend(constructors::list_functions());
    functions.extend(arithmetic_window::list_functions());
    functions
}
