// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, TimeUnit};
use datafusion_common::DFSchemaRef;
use datafusion_expr::expr::Expr;
use datafusion_expr::{ExprSchemable, ScalarUDF, cast, lit, try_cast};
use sail_common::spec::SAIL_SPARK_INTERVAL_METADATA_KEY;
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;
use sail_common_datafusion::utils::items::ItemTaker;
use sail_common_datafusion::variant::is_variant_storage_field;
use sail_function::scalar::conversion::to_string::ToUtf8;
use sail_function::scalar::datetime::date::Date;
use sail_function::scalar::datetime::date_format::DateFormat;
use sail_function::scalar::datetime::epoch_time::FromUnixTime;
use sail_function::scalar::datetime::time::Time;
use sail_function::scalar::datetime::timestamp::Timestamp;
use sail_function::scalar::datetime::timestamp_cast::cast_timestamp_ntz_to_ltz;
use sail_function::scalar::datetime::timestamp_now::TimestampNow;
use sail_function::scalar::datetime::unix_timestamp::UnixTimestamp;
use sail_function::scalar::string::make_valid_utf8::MakeValidUtf8;
use sail_function::scalar::variant::variant_get::VariantGet;

use super::session_timestamp;
use crate::config::DefaultTimestampType;
use crate::error::{PlanError, PlanResult};
use crate::function::common::{
    FunctionContextInput, ScalarFunction, ScalarFunctionBuilder as F, ScalarFunctionInput,
};
use crate::resolver::expression::cast::{
    spark_legacy_string_to_int64_expr, spark_trim_control_and_whitespace,
};

fn is_numeric_or_decimal(dt: &DataType) -> bool {
    dt.is_numeric()
        || matches!(
            dt,
            DataType::Decimal32(..)
                | DataType::Decimal64(..)
                | DataType::Decimal128(..)
                | DataType::Decimal256(..)
        )
}

fn coerce_atomic_to_utf8(
    expr: Expr,
    field: &Field,
    session_timezone: &Arc<str>,
) -> PlanResult<Expr> {
    let dt = field.data_type();
    let raw = unwrap_dictionary_and_ree(dt);
    if raw.is_string() || raw.is_null() {
        return Ok(expr);
    }
    if matches!(
        raw,
        DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView
            | DataType::FixedSizeBinary(_)
    ) {
        let unpacked = if dt == raw {
            expr
        } else {
            cast(expr, raw.clone())
        };
        return Ok(ScalarUDF::from(MakeValidUtf8::preserving_nullability()).call(vec![unpacked]));
    }
    let mut args = vec![expr];
    if let Some(interval) = field.metadata().get(SAIL_SPARK_INTERVAL_METADATA_KEY) {
        args.push(lit(interval.clone()));
    }
    Ok(ScalarUDF::from(ToUtf8::new().with_timezone(Some(Arc::clone(session_timezone)))).call(args))
}

fn coerce_datetime_format(
    function_name: &str,
    format: Expr,
    schema: &DFSchemaRef,
    session_timezone: &Arc<str>,
) -> PlanResult<Expr> {
    let (_, field) = format.to_field(schema)?;
    if is_variant_storage_field(field.as_ref()) {
        return Ok(
            ScalarUDF::from(VariantGet::new(false, Arc::clone(session_timezone))).call(vec![
                format,
                lit("$"),
                lit("string"),
            ]),
        );
    }
    let data_type = field.data_type();
    let raw = unwrap_dictionary_and_ree(data_type);
    if raw.is_nested() {
        Err(PlanError::invalid(format!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] `{function_name}` format argument must be a string, got {data_type}"
        )))
    } else if raw.is_string() || raw.is_null() {
        Ok(format)
    } else {
        coerce_atomic_to_utf8(format, field.as_ref(), session_timezone)
    }
}

pub(in crate::function::scalar) fn date_format(
    value: Expr,
    format: Expr,
    context: &FunctionContextInput,
) -> PlanResult<Expr> {
    let timezone = &context.plan_config.session_timezone;
    let schema = context.schema;
    let format = coerce_datetime_format("date_format", format, schema, timezone)?;
    let (_, val_field) = value.to_field(schema)?;
    let value = if is_variant_storage_field(val_field.as_ref()) {
        ScalarUDF::from(VariantGet::new(false, Arc::clone(timezone))).call(vec![
            value,
            lit("$"),
            lit("timestamp"),
        ])
    } else {
        let dt = val_field.data_type();
        let raw = unwrap_dictionary_and_ree(dt);
        match raw {
            DataType::Timestamp(_, Some(_))
            | DataType::Time32(_)
            | DataType::Time64(_)
            | DataType::Null => value,
            DataType::Timestamp(_, None) => {
                let unpacked = if dt == raw {
                    value
                } else {
                    cast(value, raw.clone())
                };
                cast_timestamp_ntz_to_ltz(unpacked, timezone, false)
            }
            DataType::Date32 | DataType::Date64 => session_timestamp(value, context)?,
            ty if ty.is_string() => session_timestamp(value, context)?,
            other => {
                return Err(PlanError::invalid(format!(
                    "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] `date_format` requires TIMESTAMP, DATE, TIME, or STRING input, got {other}"
                )));
            }
        }
    };
    Ok(ScalarUDF::from(DateFormat::new(Arc::clone(timezone))).call(vec![value, format]))
}

fn to_date(input: ScalarFunctionInput) -> PlanResult<Expr> {
    date_with_try(input, false)
}

fn try_to_date(input: ScalarFunctionInput) -> PlanResult<Expr> {
    date_with_try(input, true)
}

fn date_with_try(input: ScalarFunctionInput, is_try: bool) -> PlanResult<Expr> {
    let fn_name = if is_try { "try_to_date" } else { "to_date" };
    let ansi_mode = input.function_context.plan_config.ansi_mode;
    let session_tz = Arc::clone(&input.function_context.plan_config.session_timezone);
    let schema = input.function_context.schema;
    let udf = ScalarUDF::from(Date::from_parts(
        is_try,
        Some(Arc::clone(&session_tz)),
        ansi_mode,
        false,
        false,
    ));

    let coerce_arg1 = |arg1: Expr| -> PlanResult<Expr> {
        let (_, field1) = arg1.to_field(schema)?;
        if is_variant_storage_field(field1.as_ref()) {
            return Ok(
                ScalarUDF::from(VariantGet::new(false, Arc::clone(&session_tz))).call(vec![
                    arg1,
                    lit("$"),
                    lit("string"),
                ]),
            );
        }
        let raw1 = unwrap_dictionary_and_ree(field1.data_type());
        if raw1.is_nested() {
            return Err(PlanError::invalid(format!(
                "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] `{fn_name}` does not support {}",
                field1.data_type()
            )));
        }
        if matches!(
            raw1,
            DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, _) | DataType::Null
        ) || raw1.is_string()
        {
            Ok(arg1)
        } else {
            coerce_atomic_to_utf8(arg1, field1.as_ref(), &session_tz)
        }
    };

    if input.arguments.len() == 1 {
        let arg1 = coerce_arg1(input.arguments.one()?)?;
        Ok(udf.call(vec![arg1]))
    } else if input.arguments.len() == 2 {
        let (arg1, format) = input.arguments.two()?;
        let arg1 = coerce_arg1(arg1)?;
        let format = coerce_datetime_format(fn_name, format, schema, &session_tz)?;
        Ok(udf.call(vec![arg1, format]))
    } else {
        Err(PlanError::invalid(format!(
            "{fn_name} requires 1 or 2 arguments"
        )))
    }
}

fn coerce_unix_timestamp_arg1(
    fn_name: &str,
    expr: Expr,
    schema: &DFSchemaRef,
    session_timezone: &Arc<str>,
) -> PlanResult<Expr> {
    let (_, field) = expr.to_field(schema)?;
    if is_variant_storage_field(field.as_ref()) {
        return Ok(
            ScalarUDF::from(VariantGet::new(false, Arc::clone(session_timezone))).call(vec![
                expr,
                lit("$"),
                lit("string"),
            ]),
        );
    }
    let dt = field.data_type();
    let raw = unwrap_dictionary_and_ree(dt);
    if raw.is_string()
        || matches!(
            raw,
            DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, _) | DataType::Null
        )
    {
        Ok(expr)
    } else {
        Err(PlanError::invalid(format!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve `{fn_name}` due to data type mismatch: The first parameter requires the \"STRING\", \"DATE\", \"TIMESTAMP\", or \"TIMESTAMP_NTZ\" type, however got \"{dt}\"."
        )))
    }
}

fn coerce_unix_timestamp_format(
    fn_name: &str,
    format: Expr,
    schema: &DFSchemaRef,
    session_timezone: &Arc<str>,
) -> PlanResult<Expr> {
    let (_, field) = format.to_field(schema)?;
    if is_variant_storage_field(field.as_ref()) {
        return Ok(
            ScalarUDF::from(VariantGet::new(false, Arc::clone(session_timezone))).call(vec![
                format,
                lit("$"),
                lit("string"),
            ]),
        );
    }
    let dt = field.data_type();
    let raw = unwrap_dictionary_and_ree(dt);
    if raw.is_string() || raw.is_null() {
        Ok(format)
    } else {
        Err(PlanError::invalid(format!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] `{fn_name}` format argument must be a string, got {dt}"
        )))
    }
}

fn unix_timestamp_with_name(input: ScalarFunctionInput, fn_name: &str) -> PlanResult<Expr> {
    let timezone = Arc::clone(&input.function_context.plan_config.session_timezone);
    let ansi_mode = input.function_context.plan_config.ansi_mode;
    let schema = input.function_context.schema;
    if input.arguments.is_empty() {
        let expr = ScalarUDF::from(TimestampNow::new(timezone, TimeUnit::Second)).call(vec![]);
        Ok(cast(expr, DataType::Int64))
    } else if input.arguments.len() == 1 {
        let arg1 = coerce_unix_timestamp_arg1(fn_name, input.arguments.one()?, schema, &timezone)?;
        Ok(ScalarUDF::from(UnixTimestamp::new(timezone, ansi_mode)).call(vec![arg1]))
    } else if input.arguments.len() == 2 {
        let (expr, format) = input.arguments.two()?;
        let arg1 = coerce_unix_timestamp_arg1(fn_name, expr, schema, &timezone)?;
        let format = coerce_unix_timestamp_format(fn_name, format, schema, &timezone)?;
        Ok(ScalarUDF::from(UnixTimestamp::new(timezone, ansi_mode)).call(vec![arg1, format]))
    } else {
        Err(PlanError::invalid(format!(
            "{fn_name} requires 0, 1, or 2 arguments"
        )))
    }
}

fn unix_timestamp(input: ScalarFunctionInput) -> PlanResult<Expr> {
    unix_timestamp_with_name(input, "unix_timestamp")
}

fn to_unix_timestamp(input: ScalarFunctionInput) -> PlanResult<Expr> {
    if !(1..=2).contains(&input.arguments.len()) {
        Err(PlanError::invalid(
            "to_unix_timestamp requires 1 or 2 arguments",
        ))
    } else {
        unix_timestamp_with_name(input, "to_unix_timestamp")
    }
}

pub(in crate::function::scalar) fn to_timestamp(
    input: ScalarFunctionInput,
    timestamp_ntz: bool,
) -> PlanResult<Expr> {
    timestamp_with_try(input, timestamp_ntz, false)
}

fn try_to_timestamp(input: ScalarFunctionInput, timestamp_ntz: bool) -> PlanResult<Expr> {
    timestamp_with_try(input, timestamp_ntz, true)
}

fn timestamp_with_try(
    input: ScalarFunctionInput,
    timestamp_ntz: bool,
    is_try: bool,
) -> PlanResult<Expr> {
    let is_ltz = !timestamp_ntz;
    let fn_name = match (is_try, timestamp_ntz) {
        (false, false) => "to_timestamp",
        (false, true) => "to_timestamp_ntz",
        (true, _) => "try_to_timestamp",
    };
    let ansi_mode = input.function_context.plan_config.ansi_mode;
    let session_timezone = Arc::clone(&input.function_context.plan_config.session_timezone);
    let schema = input.function_context.schema;
    let num_args = input.arguments.len();
    let udf = ScalarUDF::from(
        Timestamp::try_new(Some(Arc::clone(&session_timezone)), ansi_mode, is_try)?
            .with_is_ltz(is_ltz),
    );

    let coerce_arg1 =
        |arg1: Expr| -> PlanResult<Expr> {
            let (_, field1) = arg1.to_field(schema)?;
            if is_variant_storage_field(field1.as_ref()) {
                return Ok(
                    ScalarUDF::from(VariantGet::new(false, Arc::clone(&session_timezone)))
                        .call(vec![arg1, lit("$"), lit("string")]),
                );
            }
            let raw1 = unwrap_dictionary_and_ree(field1.data_type());
            if raw1.is_nested() {
                return Err(PlanError::invalid(format!(
                    "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] `{fn_name}` does not support {}",
                    field1.data_type()
                )));
            }
            if matches!(
                raw1,
                DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, _) | DataType::Null
            ) || raw1.is_string()
                || (num_args == 1 && is_ltz && is_numeric_or_decimal(raw1))
            {
                Ok(arg1)
            } else {
                coerce_atomic_to_utf8(arg1, field1.as_ref(), &session_timezone)
            }
        };

    if num_args == 1 {
        let arg1 = coerce_arg1(input.arguments.one()?)?;
        Ok(udf.call(vec![arg1]))
    } else if num_args == 2 {
        let (arg1, raw_format) = input.arguments.two()?;
        let arg1 = coerce_arg1(arg1)?;
        let format = coerce_datetime_format(fn_name, raw_format, schema, &session_timezone)?;
        Ok(udf.call(vec![arg1, format]))
    } else {
        Err(PlanError::invalid(format!(
            "{fn_name} requires 1 or 2 arguments"
        )))
    }
}

fn to_time(input: ScalarFunctionInput) -> PlanResult<Expr> {
    time_with_try(input, false)
}

fn try_to_time(input: ScalarFunctionInput) -> PlanResult<Expr> {
    time_with_try(input, true)
}

fn time_with_try(input: ScalarFunctionInput, is_try: bool) -> PlanResult<Expr> {
    let name = if is_try { "try_to_time" } else { "to_time" };
    let session_tz = Arc::clone(&input.function_context.plan_config.session_timezone);
    let ansi_mode = input.function_context.plan_config.ansi_mode;
    let schema = input.function_context.schema;
    let coerce_string_param = |expr: Expr, ordinal: &str| -> PlanResult<Expr> {
        let (_, field) = expr.to_field(schema)?;
        if is_variant_storage_field(field.as_ref()) {
            return Ok(
                ScalarUDF::from(VariantGet::new(false, Arc::clone(&session_tz))).call(vec![
                    expr,
                    lit("$"),
                    lit("string"),
                ]),
            );
        }
        let dt = field.data_type();
        let raw = unwrap_dictionary_and_ree(dt);
        if raw.is_string() || raw.is_null() {
            Ok(expr)
        } else {
            Err(PlanError::invalid(format!(
                "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve `{name}` due to data type mismatch: The {ordinal} parameter requires the \"STRING\" type, however got \"{dt}\"."
            )))
        }
    };
    let udf = ScalarUDF::from(Time::from_parts(
        is_try,
        Some(Arc::clone(&session_tz)),
        ansi_mode,
        6,
        false,
    ));
    if input.arguments.len() == 1 {
        let arg1 = coerce_string_param(input.arguments.one()?, "first")?;
        Ok(udf.call(vec![arg1]))
    } else if input.arguments.len() == 2 {
        let (expr, format) = input.arguments.two()?;
        let arg1 = coerce_string_param(expr, "first")?;
        let fmt = coerce_string_param(format, "second")?;
        Ok(udf.call(vec![arg1, fmt]))
    } else {
        Err(PlanError::invalid(format!(
            "{name} requires 1 or 2 arguments"
        )))
    }
}

fn from_unixtime(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let timezone = Arc::clone(&input.function_context.plan_config.session_timezone);
    let ansi_mode = input.function_context.plan_config.ansi_mode;
    let schema = input.function_context.schema;
    let (sec, format) = if input.arguments.len() == 1 {
        (input.arguments.one()?, lit("yyyy-MM-dd HH:mm:ss"))
    } else if input.arguments.len() == 2 {
        let (sec, raw_format) = input.arguments.two()?;
        let format = coerce_datetime_format("from_unixtime", raw_format, schema, &timezone)?;
        (sec, format)
    } else {
        return Err(PlanError::invalid(
            "from_unixtime requires 1 or 2 arguments",
        ));
    };

    let (_, sec_field) = sec.to_field(schema)?;
    let sec_i64 = if is_variant_storage_field(sec_field.as_ref()) {
        ScalarUDF::from(VariantGet::new(!ansi_mode, Arc::clone(&timezone))).call(vec![
            sec,
            lit("$"),
            lit("bigint"),
        ])
    } else {
        let dt = sec_field.data_type();
        let raw = unwrap_dictionary_and_ree(dt);
        if raw.is_null() {
            sec
        } else if raw.is_string() {
            let unpacked = if dt == raw {
                sec
            } else {
                cast(sec, DataType::Utf8)
            };
            if ansi_mode {
                cast(spark_trim_control_and_whitespace(unpacked), DataType::Int64)
            } else {
                spark_legacy_string_to_int64_expr(unpacked)?
            }
        } else if is_numeric_or_decimal(raw) {
            let unpacked = if dt == raw {
                sec
            } else {
                cast(sec, raw.clone())
            };
            if raw == &DataType::Int64 {
                unpacked
            } else if ansi_mode {
                cast(unpacked, DataType::Int64)
            } else {
                try_cast(unpacked, DataType::Int64)
            }
        } else {
            return Err(PlanError::invalid(format!(
                "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve `from_unixtime` due to data type mismatch: The first parameter requires the \"BIGINT\" type, however got \"{dt}\"."
            )));
        }
    };

    Ok(ScalarUDF::from(FromUnixTime::new(timezone)).call(vec![sec_i64, format]))
}

pub(super) fn list_functions() -> Vec<(&'static str, ScalarFunction)> {
    vec![
        (
            "date_format",
            F::custom(|input| {
                let (value, format) = input.arguments.two()?;
                date_format(value, format, &input.function_context)
            }),
        ),
        ("from_unixtime", F::custom(from_unixtime)),
        ("to_date", F::custom(to_date)),
        ("to_time", F::custom(to_time)),
        (
            "to_timestamp",
            F::custom(|input| {
                let timestamp_ntz = matches!(
                    input.function_context.plan_config.default_timestamp_type,
                    DefaultTimestampType::TimestampNtz
                );
                to_timestamp(input, timestamp_ntz)
            }),
        ),
        (
            "to_timestamp_ltz",
            F::custom(|input| to_timestamp(input, false)),
        ),
        (
            "to_timestamp_ntz",
            F::custom(|input| to_timestamp(input, true)),
        ),
        ("to_unix_timestamp", F::custom(to_unix_timestamp)),
        ("try_to_date", F::custom(try_to_date)),
        ("try_to_time", F::custom(try_to_time)),
        (
            "try_to_timestamp",
            F::custom(|input| {
                let timestamp_ntz = matches!(
                    input.function_context.plan_config.default_timestamp_type,
                    DefaultTimestampType::TimestampNtz
                );
                try_to_timestamp(input, timestamp_ntz)
            }),
        ),
        ("unix_timestamp", F::custom(unix_timestamp)),
    ]
}
