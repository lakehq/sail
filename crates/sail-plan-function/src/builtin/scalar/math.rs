// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, IntervalUnit, TimeUnit, i256};
use datafusion::arrow::error::ArrowError;
use datafusion_common::ScalarValue;
use datafusion_expr::{Operator, ScalarUDF};
use half::f16;
use sail_common_datafusion::utils::items::ItemTaker;
use sail_function::error::generic_exec_err;
use sail_function::scalar::conversion::to_string::{ToLargeUtf8, ToUtf8, ToUtf8View};
use sail_function::scalar::datetime::interval::DayTimeIntervalToCalendarInterval;
use sail_function::scalar::datetime::negate_duration::NegateDuration;
use sail_function::scalar::datetime::timestamp::Timestamp;
use sail_function::scalar::datetime::timestamp_add_interval::TimestampAddInterval;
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

use crate::builtin::common::{ScalarFunction, ScalarFunctionInput};
use crate::builtin::scalar::datetime::{
    is_interval, session_timestamp_interval_arithmetic, session_timestamp_subtraction,
    with_timestamp_ntz_coercion,
};
use crate::error::{PlanFunctionError, PlanFunctionResult};
use crate::kernel::{
    BoundExpr, builtin, call_udf, case_expr, cast, lit, private_cast, try_cast, when,
};

fn try_interval_arithmetic(
    input: ScalarFunctionInput,
    subtract: bool,
) -> PlanFunctionResult<BoundExpr> {
    let (left, right) = input.arguments.two()?;
    let context = input.function_context;
    let left_type = left.data_type()?;
    let right_type = right.data_type()?;
    let (timestamp, label, interval) = match (&left_type, &right_type) {
        (DataType::Timestamp(TimeUnit::Microsecond, label), ty) if is_interval(ty) => {
            (left, label, right)
        }
        (ty, DataType::Timestamp(TimeUnit::Microsecond, label)) if !subtract && is_interval(ty) => {
            (right, label, left)
        }
        _ => {
            let udf = if subtract {
                ScalarUDF::from(TrySubtract::new())
            } else {
                ScalarUDF::from(TryAdd::new())
            };
            return Ok(call_udf(udf, vec![left, right]));
        }
    };
    let zone = if label.is_some() {
        context.plan_config.session_timezone.as_ref()
    } else {
        "UTC"
    };
    Ok(call_udf(
        ScalarUDF::from(TimestampAddInterval::try_variant()),
        vec![timestamp, interval, lit(zone), lit(subtract)],
    ))
}

fn add_day_time_interval_to_string(
    string: BoundExpr,
    interval: BoundExpr,
    string_type: DataType,
    session_timezone: Arc<str>,
    ansi_mode: bool,
) -> PlanFunctionResult<BoundExpr> {
    let timestamp = call_udf(
        ScalarUDF::from(Timestamp::try_new(
            Some(session_timezone),
            ansi_mode,
            false,
        )?),
        vec![string],
    );
    let calendar_interval = call_udf(
        ScalarUDF::from(DayTimeIntervalToCalendarInterval::new()),
        vec![interval],
    );
    let shifted = timestamp + calendar_interval;
    match string_type {
        DataType::Utf8 => Ok(call_udf(ScalarUDF::from(ToUtf8::new()), vec![shifted])),
        DataType::LargeUtf8 => Ok(call_udf(ScalarUDF::from(ToLargeUtf8::new()), vec![shifted])),
        DataType::Utf8View => Ok(call_udf(ScalarUDF::from(ToUtf8View::new()), vec![shifted])),
        data_type => Err(PlanFunctionError::internal(format!(
            "expected string type for interval arithmetic, got {data_type}"
        ))),
    }
}

fn spark_plus(input: ScalarFunctionInput) -> PlanFunctionResult<BoundExpr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;
    if arguments.len() < 2 {
        Ok(arguments.one()?)
    } else {
        let (left, right) = crate::builtin::common::coerce_ansi_integral_float_values(
            arguments,
            &function_context,
        )?
        .two()?;
        let (left_type, right_type) = (left.data_type(), right.data_type());
        if let (Ok(left_type), Ok(right_type)) = (&left_type, &right_type)
            && let Some(expr) = session_timestamp_interval_arithmetic(
                &left,
                left_type,
                Operator::Plus,
                &right,
                right_type,
                &function_context.plan_config.session_timezone_label(),
            )
        {
            return Ok(expr);
        }
        Ok(match (left_type, right_type) {
            (
                Ok(string_type @ (DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View)),
                Ok(DataType::Duration(TimeUnit::Microsecond)),
            ) => add_day_time_interval_to_string(
                left,
                right,
                string_type,
                Arc::clone(&function_context.plan_config.session_timezone),
                function_context.plan_config.ansi_mode,
            )?,
            (
                Ok(DataType::Duration(TimeUnit::Microsecond)),
                Ok(string_type @ (DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View)),
            ) => add_day_time_interval_to_string(
                right,
                left,
                string_type,
                Arc::clone(&function_context.plan_config.session_timezone),
                function_context.plan_config.ansi_mode,
            )?,
            (Ok(DataType::Date32), Ok(DataType::Duration(TimeUnit::Microsecond))) => {
                left + private_cast(right, DataType::Interval(IntervalUnit::MonthDayNano))
            }
            (Ok(DataType::Duration(TimeUnit::Microsecond)), Ok(DataType::Date32)) => {
                private_cast(left, DataType::Interval(IntervalUnit::MonthDayNano)) + right
            }
            (Ok(left_type), Ok(DataType::Date32)) if left_type.is_numeric() => private_cast(
                left + private_cast(right, DataType::Int32),
                DataType::Date32,
            ),
            (Ok(DataType::Date32), Ok(right_type)) if right_type.is_numeric() => private_cast(
                private_cast(left, DataType::Int32) + right,
                DataType::Date32,
            ),
            (Ok(_), Ok(_)) | (Err(_), _) | (_, Err(_)) => left + right,
        })
    }
}

fn spark_minus(input: ScalarFunctionInput) -> PlanFunctionResult<BoundExpr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;
    if arguments.len() < 2 {
        let arg = arguments.one()?;
        Ok(spark_unary_negate(
            arg,
            function_context.plan_config.ansi_mode,
        ))
    } else {
        let (left, right) = crate::builtin::common::coerce_ansi_integral_float_values(
            arguments,
            &function_context,
        )?
        .two()?;
        let (left_type, right_type) = (left.data_type(), right.data_type());
        if let (Ok(left_type), Ok(right_type)) = (&left_type, &right_type)
            && let Some(expr) = session_timestamp_interval_arithmetic(
                &left,
                left_type,
                Operator::Minus,
                &right,
                right_type,
                &function_context.plan_config.session_timezone_label(),
            )
        {
            return Ok(expr);
        }
        if let (Ok(left_type), Ok(right_type)) = (&left_type, &right_type)
            && let Some(expr) = session_timestamp_subtraction(
                &left,
                left_type,
                &right,
                right_type,
                &function_context.plan_config.session_timezone_label(),
            )
        {
            return Ok(expr);
        }
        Ok(match (left_type, right_type) {
            (Ok(DataType::Date32), Ok(DataType::Duration(TimeUnit::Microsecond))) => {
                left - private_cast(right, DataType::Interval(IntervalUnit::MonthDayNano))
            }
            (Ok(DataType::Date32), Ok(right_type)) if right_type.is_numeric() => private_cast(
                private_cast(left, DataType::Int32) - right,
                DataType::Date32,
            ),
            (Ok(_), Ok(_)) | (Err(_), _) | (_, Err(_)) => left - right,
        })
    }
}

fn spark_multiply(input: ScalarFunctionInput) -> PlanFunctionResult<BoundExpr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;

    let (left, right) =
        crate::builtin::common::coerce_ansi_integral_float_values(arguments, &function_context)?
            .two()?;
    let (left_type, right_type) = (left.data_type(), right.data_type());
    Ok(match (left_type, right_type) {
        (Ok(DataType::Duration(TimeUnit::Microsecond)), Ok(_)) => private_cast(
            private_cast(left, DataType::Int64) * right,
            DataType::Duration(TimeUnit::Microsecond),
        ),
        (Ok(_), Ok(DataType::Duration(TimeUnit::Microsecond))) => private_cast(
            left * private_cast(right, DataType::Int64),
            DataType::Duration(TimeUnit::Microsecond),
        ),
        (Ok(_), Ok(_)) | (Err(_), _) | (_, Err(_)) => left * right,
    })
}

fn is_zero_literal(expr: &BoundExpr) -> bool {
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

    if let Some(scalar) = expr.as_literal() {
        return is_scalar_zero(scalar);
    }
    expr.as_cast_literal().is_some_and(is_scalar_zero)
}

fn make_safe_divisor(
    divisor: BoundExpr,
    divisor_type: &DataType,
    ansi_mode: bool,
    error_message: &str,
) -> BoundExpr {
    if matches!(divisor_type, DataType::Interval(_) | DataType::Duration(_)) {
        return divisor;
    }

    if ansi_mode {
        let zero_check = divisor.clone().eq(lit(0));
        let raise = call_udf(ScalarUDF::from(RaiseError::new()), vec![lit(error_message)]);
        case_expr(None, vec![(zero_check, raise)], Some(divisor))
    } else {
        builtin::nullif(divisor, lit(0))
    }
}

fn spark_divide(input: ScalarFunctionInput) -> PlanFunctionResult<BoundExpr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;

    let (dividend, divisor) =
        crate::builtin::common::coerce_ansi_integral_float_values(arguments, &function_context)?
            .two()?;

    if is_zero_literal(&divisor) {
        if function_context.plan_config.ansi_mode {
            return Err(PlanFunctionError::ArrowError(ArrowError::DivideByZero));
        } else {
            return Ok(lit(ScalarValue::Null));
        }
    }

    let ansi_mode = function_context.plan_config.ansi_mode;
    let dividend_type = dividend.data_type();
    let divisor_type = divisor.data_type();

    let effective_divisor_type = divisor_type.as_ref().cloned().unwrap_or(DataType::Int32);
    let divisor = make_safe_divisor(
        divisor,
        &effective_divisor_type,
        ansi_mode,
        "Division by zero",
    );

    let div_expr = match (&dividend_type, &divisor_type) {
        (Ok(DataType::Decimal128(_, _)), Ok(_))
        | (Ok(_), Ok(DataType::Decimal128(_, _)))
        | (Ok(DataType::Decimal256(_, _)), Ok(_))
        | (Ok(_), Ok(DataType::Decimal256(_, _)))
        | (Ok(DataType::Interval(IntervalUnit::YearMonth)), Ok(_))
        | (Ok(DataType::Interval(IntervalUnit::DayTime)), Ok(_)) => dividend / divisor,
        (Ok(DataType::Duration(TimeUnit::Microsecond)), Ok(_)) => private_cast(
            private_cast(dividend, DataType::Int64) / divisor,
            DataType::Duration(TimeUnit::Microsecond),
        ),
        (Ok(_), Ok(_)) => cast(dividend, DataType::Float64) / cast(divisor, DataType::Float64),
        (Err(_), _) | (_, Err(_)) => dividend / divisor,
    };

    Ok(div_expr)
}

fn spark_div(input: ScalarFunctionInput) -> PlanFunctionResult<BoundExpr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;

    let (dividend, divisor) =
        crate::builtin::common::coerce_ansi_integral_float_values(arguments, &function_context)?
            .two()?;

    if is_zero_literal(&divisor) {
        if function_context.plan_config.ansi_mode {
            return Err(PlanFunctionError::ArrowError(ArrowError::DivideByZero));
        } else {
            return Ok(lit(ScalarValue::Null));
        }
    }

    let ansi_mode = function_context.plan_config.ansi_mode;
    let dividend_type = dividend.data_type();
    let divisor_type = divisor.data_type();

    let effective_divisor_type = divisor_type.as_ref().cloned().unwrap_or(DataType::Int32);
    let divisor = make_safe_divisor(
        divisor,
        &effective_divisor_type,
        ansi_mode,
        "Division by zero",
    );

    let div_expr = match (&dividend_type, &divisor_type) {
        (Ok(DataType::Duration(_)), Ok(DataType::Duration(_))) => {
            private_cast(dividend, DataType::Int64) / private_cast(divisor, DataType::Int64)
        }
        _ => call_udf(ScalarUDF::from(Div::new()), vec![dividend, divisor]),
    };

    Ok(cast(div_expr, DataType::Int64))
}

fn power(base: BoundExpr, exponent: BoundExpr) -> BoundExpr {
    cast(builtin::power(base, exponent), DataType::Float64)
}

fn hypot(expr1: BoundExpr, expr2: BoundExpr) -> BoundExpr {
    let sum_squared = expr1.clone() * expr1 + expr2.clone() * expr2;
    cast(builtin::sqrt(sum_squared), DataType::Float64)
}

fn positive(expr: BoundExpr) -> BoundExpr {
    expr
}

fn rint(expr: BoundExpr) -> BoundExpr {
    cast(builtin::round(vec![expr]), DataType::Float64)
}

fn positive_or_null(expr: BoundExpr) -> BoundExpr {
    case_expr(None, vec![(expr.clone().gt(lit(0_f64)), expr)], None)
}

#[inline]
fn eulers_constant() -> BoundExpr {
    lit(std::f64::consts::E)
}

fn ceil_floor(input: ScalarFunctionInput, name: &str) -> PlanFunctionResult<BoundExpr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;
    let ansi_mode = function_context.plan_config.ansi_mode;
    let arguments = if arguments.len() == 2 {
        let (arg, target_scale) = arguments.two()?;
        let target_scale = if let Some(scalar) = target_scale.as_literal() {
            Ok(lit(scalar.clone()))
        } else if let Some(scalar) = target_scale.as_negated_literal() {
            match scalar {
                ScalarValue::Int8(v) => Ok(lit(ScalarValue::Int32(v.map(|v| -v as i32)))),
                ScalarValue::Int16(v) => Ok(lit(ScalarValue::Int32(v.map(|v| -v as i32)))),
                ScalarValue::Int32(v) => Ok(lit(ScalarValue::Int32(v.map(|v| -v)))),
                ScalarValue::Int64(v) => Ok(lit(ScalarValue::Int32(v.map(|v| -(v as i32))))),
                ScalarValue::UInt8(v) => Ok(lit(ScalarValue::Int32(v.map(|v| -(v as i32))))),
                ScalarValue::UInt16(v) => Ok(lit(ScalarValue::Int32(v.map(|v| -(v as i32))))),
                ScalarValue::UInt32(v) => Ok(lit(ScalarValue::Int32(v.map(|v| -(v as i32))))),
                ScalarValue::UInt64(v) => Ok(lit(ScalarValue::Int32(v.map(|v| -(v as i32))))),
                other => Err(generic_exec_err(
                    "ceil",
                    format!("Target scale must be Integer literal, got {other}").as_str(),
                )),
            }
        } else {
            Err(generic_exec_err(
                "ceil",
                format!("Target scale must be Integer literal, got {target_scale:?}").as_str(),
            ))
        }?;
        vec![arg, target_scale]
    } else {
        arguments
    };
    let func = if matches!(name.to_lowercase().trim(), "ceil") {
        ScalarUDF::from(Ceil::new(ansi_mode))
    } else {
        ScalarUDF::from(Floor::new(ansi_mode))
    };
    Ok(call_udf(func, arguments))
}

fn ln(expr: BoundExpr) -> BoundExpr {
    builtin::ln(positive_or_null(expr))
}

fn log(base: BoundExpr, num: BoundExpr) -> BoundExpr {
    builtin::log(base, positive_or_null(num))
}

fn log10(expr: BoundExpr) -> BoundExpr {
    builtin::log10(positive_or_null(expr))
}

fn log1p(expr: BoundExpr) -> BoundExpr {
    builtin::ln(positive_or_null(expr + lit(1.0_f64)))
}

fn log2(expr: BoundExpr) -> BoundExpr {
    builtin::log2(positive_or_null(expr))
}

fn double(func: impl Fn(BoundExpr) -> BoundExpr) -> impl Fn(BoundExpr) -> BoundExpr {
    move |arg: BoundExpr| func(cast(arg, DataType::Float64))
}

fn double2(
    func: impl Fn(BoundExpr, BoundExpr) -> BoundExpr,
) -> impl Fn(BoundExpr, BoundExpr) -> BoundExpr {
    move |arg1: BoundExpr, arg2: BoundExpr| {
        func(cast(arg1, DataType::Float64), cast(arg2, DataType::Float64))
    }
}

fn spark_sqrt(arg: BoundExpr) -> BoundExpr {
    call_udf(
        ScalarUDF::from(Sqrt::new()),
        vec![cast(arg, DataType::Float64)],
    )
}

fn spark_modulo(input: ScalarFunctionInput) -> PlanFunctionResult<BoundExpr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;

    let (dividend, divisor) =
        crate::builtin::common::coerce_ansi_integral_float_values(arguments, &function_context)?
            .two()?;

    if is_zero_literal(&divisor) {
        if function_context.plan_config.ansi_mode {
            return Err(PlanFunctionError::ArrowError(
                ArrowError::ArithmeticOverflow("Remainder by zero".to_string()),
            ));
        } else {
            return Ok(lit(ScalarValue::Null));
        }
    }

    let ansi_mode = function_context.plan_config.ansi_mode;
    let divisor_type = divisor.data_type();

    let effective_divisor_type = divisor_type.unwrap_or(DataType::Int32);
    let divisor = make_safe_divisor(
        divisor,
        &effective_divisor_type,
        ansi_mode,
        "Remainder by zero",
    );

    Ok(dividend % divisor)
}

fn spark_abs(input: ScalarFunctionInput) -> PlanFunctionResult<BoundExpr> {
    let ansi_mode = input.function_context.plan_config.ansi_mode;
    Ok(call_udf(
        ScalarUDF::from(Abs::new(ansi_mode)),
        input.arguments,
    ))
}

fn spark_bin(input: ScalarFunctionInput) -> PlanFunctionResult<BoundExpr> {
    let ansi_mode = input.function_context.plan_config.ansi_mode;
    Ok(call_udf(
        ScalarUDF::from(Bin::new(ansi_mode)),
        input.arguments,
    ))
}

fn spark_pmod(input: ScalarFunctionInput) -> PlanFunctionResult<BoundExpr> {
    let ansi_mode = input.function_context.plan_config.ansi_mode;
    let arguments = crate::builtin::common::coerce_ansi_integral_float_values(
        input.arguments,
        &input.function_context,
    )?;
    Ok(call_udf(ScalarUDF::from(Pmod::new(ansi_mode)), arguments))
}

fn negate_literal(arg: &BoundExpr) -> Option<BoundExpr> {
    let value = arg.as_literal()?;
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

fn string_to_double(arg: BoundExpr, ansi_mode: bool) -> BoundExpr {
    if ansi_mode {
        cast(arg, DataType::Float64)
    } else {
        try_cast(arg, DataType::Float64)
    }
}

fn spark_round(input: ScalarFunctionInput) -> PlanFunctionResult<BoundExpr> {
    let ScalarFunctionInput {
        mut arguments,
        function_context,
    } = input;
    let scale = arguments.get(1).cloned().unwrap_or_else(|| lit(0));
    if let Some(value) = arguments.first_mut()
        && matches!(
            value.data_type(),
            Ok(DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View)
        )
    {
        let guarded =
            when(scale.is_null(), lit(ScalarValue::Utf8(None))).otherwise(value.clone())?;
        *value = try_cast(
            string_to_double(guarded, function_context.plan_config.ansi_mode),
            DataType::Float64,
        );
    }
    Ok(builtin::round(arguments))
}

fn spark_unary_negate(arg: BoundExpr, ansi_mode: bool) -> BoundExpr {
    match arg.data_type() {
        Ok(DataType::Duration(_)) => call_udf(ScalarUDF::from(NegateDuration::new()), vec![arg]),
        Ok(DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View) => call_udf(
            ScalarUDF::from(Negative::new(ansi_mode)),
            vec![string_to_double(arg, ansi_mode)],
        ),
        Ok(DataType::Float16 | DataType::Float32 | DataType::Float64) => -arg,
        _ => match negate_literal(&arg) {
            Some(folded) => folded,
            None => call_udf(ScalarUDF::from(Negative::new(ansi_mode)), vec![arg]),
        },
    }
}

fn spark_negative(input: ScalarFunctionInput) -> PlanFunctionResult<BoundExpr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;
    let arg = arguments.one()?;
    Ok(spark_unary_negate(
        arg,
        function_context.plan_config.ansi_mode,
    ))
}

pub(super) fn list_built_in_math_functions() -> Vec<(&'static str, ScalarFunction)> {
    use crate::builtin::common::ScalarFunctionBuilder as F;

    vec![
        ("%", F::custom(spark_modulo)),
        ("*", F::custom(spark_multiply)),
        ("+", F::custom(spark_plus)),
        ("-", F::custom(spark_minus)),
        ("/", F::custom(spark_divide)),
        ("abs", F::custom(spark_abs)),
        ("acos", F::unary(double(builtin::acos))),
        ("acosh", F::unary(double(builtin::acosh))),
        ("asin", F::unary(double(builtin::asin))),
        ("asinh", F::unary(double(builtin::asinh))),
        ("atan", F::unary(double(builtin::atan))),
        ("atan2", F::binary(double2(builtin::atan2))),
        ("atanh", F::unary(double(builtin::atanh))),
        ("bin", F::custom(spark_bin)),
        ("bround", F::udf(BRound::new())),
        ("cbrt", F::unary(double(builtin::cbrt))),
        ("ceil", F::custom(|arg| ceil_floor(arg, "ceil"))),
        ("ceiling", F::custom(|arg| ceil_floor(arg, "ceil"))),
        ("conv", F::udf(Conv::new())),
        ("cos", F::unary(double(builtin::cos))),
        ("cosh", F::unary(double(builtin::cosh))),
        ("cot", F::unary(double(builtin::cot))),
        ("csc", F::unary(double(|arg| lit(1.0) / builtin::sin(arg)))),
        ("degrees", F::unary(double(builtin::degrees))),
        ("div", F::custom(spark_div)),
        ("e", F::nullary(eulers_constant)),
        ("exp", F::unary(double(builtin::exp))),
        ("expm1", F::unary(builtin::spark_expm1)),
        ("factorial", F::unary(builtin::factorial)),
        ("floor", F::custom(|arg| ceil_floor(arg, "floor"))),
        (
            "greatest",
            F::custom(with_timestamp_ntz_coercion(builtin::greatest)),
        ),
        ("hex", F::unary(builtin::spark_hex)),
        ("hypot", F::binary(hypot)),
        (
            "least",
            F::custom(with_timestamp_ntz_coercion(builtin::least)),
        ),
        ("ln", F::unary(double(ln))),
        ("log", F::binary(double2(log))),
        ("log10", F::unary(double(log10))),
        ("log1p", F::unary(double(log1p))),
        ("log2", F::unary(double(log2))),
        ("mod", F::custom(spark_modulo)),
        ("negative", F::custom(spark_negative)),
        ("pi", F::nullary(builtin::pi)),
        ("pmod", F::custom(spark_pmod)),
        ("positive", F::unary(positive)),
        ("pow", F::binary(power)),
        ("power", F::binary(power)),
        ("radians", F::unary(double(builtin::radians))),
        ("rand", F::udf(Random::new())),
        ("random_poisson", F::udf(RandPoisson::new())),
        ("randn", F::udf(Randn::new())),
        ("random", F::udf(Random::new())),
        ("rint", F::unary(rint)),
        ("round", F::custom(spark_round)),
        ("sec", F::unary(double(|arg| lit(1.0) / builtin::cos(arg)))),
        ("sign", F::udf(Signum::new())),
        ("signum", F::udf(Signum::new())),
        ("sin", F::unary(double(builtin::sin))),
        ("sinh", F::unary(double(builtin::sinh))),
        ("sqrt", F::unary(spark_sqrt)),
        ("tan", F::unary(double(builtin::tan))),
        ("tanh", F::unary(double(builtin::tanh))),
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
        ("width_bucket", F::quaternary(builtin::spark_width_bucket)),
    ]
}
