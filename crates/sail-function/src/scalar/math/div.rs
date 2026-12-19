// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, Int64Builder};
use datafusion::arrow::compute::kernels::numeric::div;
use datafusion::arrow::compute::{CastOptions, cast_with_options};
use datafusion::arrow::datatypes::{
    DataType, DurationMicrosecondType, DurationMillisecondType, DurationNanosecondType,
    DurationSecondType, Field, FieldRef, IntervalDayTimeType, IntervalMonthDayNanoType,
    IntervalUnit, IntervalYearMonthType, TimeUnit,
};
use datafusion_common::{Result, exec_datafusion_err, internal_err};
use datafusion_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion_expr::{
    ColumnarValue, Expr, Operator, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature,
    Volatility, cast,
};
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;
use sail_common_datafusion::session::time_zone::session_ansi_mode;
use sail_common_datafusion::type_coercion::binary_type_coercion::BinaryTypeCoercer;

use crate::error::{generic_exec_err, invalid_arg_count_exec_err, unsupported_data_types_exec_err};
use crate::scalar::utils::make_scalar_function;

#[inline]
fn duration_unit_nanos(unit: TimeUnit) -> i128 {
    match unit {
        TimeUnit::Second => 1_000_000_000,
        TimeUnit::Millisecond => 1_000_000,
        TimeUnit::Microsecond => 1_000,
        TimeUnit::Nanosecond => 1,
    }
}

fn duration_value_at(array: &ArrayRef, idx: usize) -> Result<Option<(i64, TimeUnit)>> {
    if array.is_null(idx) {
        return Ok(None);
    }
    match array.data_type() {
        DataType::Duration(TimeUnit::Second) => Ok(Some((
            array.as_primitive::<DurationSecondType>().value(idx),
            TimeUnit::Second,
        ))),
        DataType::Duration(TimeUnit::Millisecond) => Ok(Some((
            array.as_primitive::<DurationMillisecondType>().value(idx),
            TimeUnit::Millisecond,
        ))),
        DataType::Duration(TimeUnit::Microsecond) => Ok(Some((
            array.as_primitive::<DurationMicrosecondType>().value(idx),
            TimeUnit::Microsecond,
        ))),
        DataType::Duration(TimeUnit::Nanosecond) => Ok(Some((
            array.as_primitive::<DurationNanosecondType>().value(idx),
            TimeUnit::Nanosecond,
        ))),
        _ => Err(generic_exec_err(
            "spark_div",
            "expected Duration array for duration integral division",
        )),
    }
}

/// Spark's integral division for numeric values and matching interval/duration types.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct Div {
    signature: Signature,
}

impl Default for Div {
    fn default() -> Self {
        Self::new()
    }
}

impl Div {
    pub fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for Div {
    fn name(&self) -> &str {
        "spark_div"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    /// Spark: `div` is `IntegralDivide`, which extends `DivModLike`:
    /// `nullable = true`, unconditional (ANSI does not narrow it).
    /// <https://github.com/apache/spark/blob/v4.2.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/arithmetic.scala#L658>
    fn return_field_from_args(&self, _args: ReturnFieldArgs) -> Result<FieldRef> {
        Ok(Arc::new(Field::new(self.name(), DataType::Int64, true)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ansi_mode = session_ansi_mode(&args.config_options);
        make_scalar_function(move |values| {
            let [left, right] = values else {
                return Err(invalid_arg_count_exec_err(
                    self.name(),
                    (2, 2),
                    values.len(),
                ));
            };
            if matches!(
                left.data_type(),
                DataType::Interval(_) | DataType::Duration(_)
            ) {
                return interval_div_inner(values, ansi_mode);
            }
            let quotient = div(left, right)?;
            Ok(cast_with_options(
                &quotient,
                &DataType::Int64,
                &CastOptions {
                    safe: false,
                    ..Default::default()
                },
            )?)
        })(&args.args)
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let [left_in, right_in] = arg_types else {
            return Err(invalid_arg_count_exec_err(
                "spark_div",
                (2, 2),
                arg_types.len(),
            ));
        };
        let l_raw = unwrap_dictionary_and_ree(left_in);
        let r_raw = unwrap_dictionary_and_ree(right_in);

        match (l_raw, r_raw) {
            (DataType::Interval(u1), DataType::Interval(u2)) if u1 == u2 => {
                return Ok(vec![DataType::Interval(*u1), DataType::Interval(*u2)]);
            }
            (DataType::Duration(u1), DataType::Duration(u2)) => {
                return Ok(vec![DataType::Duration(*u1), DataType::Duration(*u2)]);
            }
            (DataType::Interval(u), DataType::Null) | (DataType::Null, DataType::Interval(u)) => {
                return Ok(vec![DataType::Interval(*u), DataType::Interval(*u)]);
            }
            (DataType::Duration(u), DataType::Null) | (DataType::Null, DataType::Duration(u)) => {
                return Ok(vec![DataType::Duration(*u), DataType::Duration(*u)]);
            }
            (DataType::Interval(_) | DataType::Duration(_), _)
            | (_, DataType::Interval(_) | DataType::Duration(_)) => {
                return Err(unsupported_data_types_exec_err(
                    "spark_div",
                    "matching Interval or Duration types",
                    arg_types,
                ));
            }
            _ => {}
        }

        // Resolve the common type first; decimal operands must not be truncated to BIGINT.
        let (left, right) =
            BinaryTypeCoercer::new(left_in, &Operator::Divide, right_in).get_input_types()?;
        Ok([left, right]
            .into_iter()
            .map(|data_type| match data_type {
                DataType::Int8 | DataType::Int16 | DataType::Int32 => DataType::Int64,
                data_type => data_type,
            })
            .collect())
    }

    fn simplify(&self, args: Vec<Expr>, info: &SimplifyContext) -> Result<ExprSimplifyResult> {
        let [left, right] = args.as_slice() else {
            return Err(invalid_arg_count_exec_err(self.name(), (2, 2), args.len()));
        };
        let left_dt = info.get_data_type(left)?;
        if matches!(
            unwrap_dictionary_and_ree(&left_dt),
            DataType::Interval(_) | DataType::Duration(_)
        ) {
            return Ok(ExprSimplifyResult::Original(args));
        }
        // Native coercion has resolved child plans and widened small integers by this point.
        Ok(ExprSimplifyResult::Simplified(cast(
            left.clone() / right.clone(),
            DataType::Int64,
        )))
    }
}

fn interval_div_inner(args: &[ArrayRef], ansi_mode: bool) -> Result<ArrayRef> {
    let [dividend, divisor] = args else {
        return Err(invalid_arg_count_exec_err("spark_div", (2, 2), args.len()));
    };
    let len = dividend.len();
    let mut builder = Int64Builder::with_capacity(len);
    let div_by_zero_err = || exec_datafusion_err!("[DIVIDE_BY_ZERO] Division by zero");

    match (dividend.data_type(), divisor.data_type()) {
        (
            DataType::Interval(IntervalUnit::YearMonth),
            DataType::Interval(IntervalUnit::YearMonth),
        ) => {
            let dividend_arr = dividend.as_primitive::<IntervalYearMonthType>();
            let divisor_arr = divisor.as_primitive::<IntervalYearMonthType>();

            for i in 0..len {
                if dividend_arr.is_null(i) || divisor_arr.is_null(i) {
                    builder.append_null();
                    continue;
                }
                let d_val = dividend_arr.value(i);
                let s_val = divisor_arr.value(i);
                if s_val == 0 {
                    if ansi_mode {
                        return Err(div_by_zero_err());
                    }
                    builder.append_null();
                } else {
                    builder.append_value(i64::from(d_val.wrapping_div(s_val)));
                }
            }
        }
        (DataType::Interval(IntervalUnit::DayTime), DataType::Interval(IntervalUnit::DayTime)) => {
            let dividend_arr = dividend.as_primitive::<IntervalDayTimeType>();
            let divisor_arr = divisor.as_primitive::<IntervalDayTimeType>();

            for i in 0..len {
                if dividend_arr.is_null(i) || divisor_arr.is_null(i) {
                    builder.append_null();
                    continue;
                }
                let d_val = dividend_arr.value(i);
                let s_val = divisor_arr.value(i);
                let d_millis = i128::from(d_val.days) * 86_400_000 + i128::from(d_val.milliseconds);
                let s_millis = i128::from(s_val.days) * 86_400_000 + i128::from(s_val.milliseconds);
                if s_millis == 0 {
                    if ansi_mode {
                        return Err(div_by_zero_err());
                    }
                    builder.append_null();
                } else {
                    let q = d_millis / s_millis;
                    let q_i64 = i64::try_from(q).map_err(|_| {
                        exec_datafusion_err!(
                            "[INTERVAL_ARITHMETIC_OVERFLOW] Overflow in interval integral division"
                        )
                    })?;
                    builder.append_value(q_i64);
                }
            }
        }
        (
            DataType::Interval(IntervalUnit::MonthDayNano),
            DataType::Interval(IntervalUnit::MonthDayNano),
        ) => {
            let dividend_arr = dividend.as_primitive::<IntervalMonthDayNanoType>();
            let divisor_arr = divisor.as_primitive::<IntervalMonthDayNanoType>();

            for i in 0..len {
                if dividend_arr.is_null(i) || divisor_arr.is_null(i) {
                    builder.append_null();
                    continue;
                }
                let d_val = dividend_arr.value(i);
                let s_val = divisor_arr.value(i);
                let d_nanos = i128::from(d_val.months) * 2_592_000_000_000_000
                    + i128::from(d_val.days) * 86_400_000_000_000
                    + i128::from(d_val.nanoseconds);
                let s_nanos = i128::from(s_val.months) * 2_592_000_000_000_000
                    + i128::from(s_val.days) * 86_400_000_000_000
                    + i128::from(s_val.nanoseconds);
                if s_nanos == 0 {
                    if ansi_mode {
                        return Err(div_by_zero_err());
                    }
                    builder.append_null();
                } else {
                    let q = d_nanos / s_nanos;
                    let q_i64 = i64::try_from(q).map_err(|_| {
                        exec_datafusion_err!(
                            "[INTERVAL_ARITHMETIC_OVERFLOW] Overflow in interval integral division"
                        )
                    })?;
                    builder.append_value(q_i64);
                }
            }
        }
        (DataType::Duration(u1), DataType::Duration(u2)) if u1 == u2 => {
            for i in 0..len {
                let (Some((d_val, _)), Some((s_val, _))) = (
                    duration_value_at(dividend, i)?,
                    duration_value_at(divisor, i)?,
                ) else {
                    builder.append_null();
                    continue;
                };
                if s_val == 0 {
                    if ansi_mode {
                        return Err(div_by_zero_err());
                    }
                    builder.append_null();
                } else {
                    builder.append_value(d_val.wrapping_div(s_val));
                }
            }
        }
        (DataType::Duration(_), DataType::Duration(_)) => {
            const I64_MIN_NEGATED_I128: i128 = 9_223_372_036_854_775_808;
            for i in 0..len {
                let (Some((d_val, u1)), Some((s_val, u2))) = (
                    duration_value_at(dividend, i)?,
                    duration_value_at(divisor, i)?,
                ) else {
                    builder.append_null();
                    continue;
                };
                if s_val == 0 {
                    if ansi_mode {
                        return Err(div_by_zero_err());
                    }
                    builder.append_null();
                } else {
                    let d_scaled = i128::from(d_val) * duration_unit_nanos(u1);
                    let s_scaled = i128::from(s_val) * duration_unit_nanos(u2);
                    let q = d_scaled / s_scaled;
                    let q_i64 = if q == I64_MIN_NEGATED_I128 {
                        i64::MIN
                    } else {
                        i64::try_from(q).map_err(|_| {
                            exec_datafusion_err!(
                                "[ARITHMETIC_OVERFLOW] Overflow in duration integral division"
                            )
                        })?
                    };
                    builder.append_value(q_i64);
                }
            }
        }
        _ => {
            return Err(generic_exec_err(
                "spark_div",
                "unsupported interval types for division",
            ));
        }
    }

    Ok(Arc::new(builder.finish()))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{Array, Int64Array, IntervalYearMonthArray};

    use super::*;

    #[test]
    fn test_interval_year_month_division() -> Result<()> {
        // 13 months / -1 month = -13
        let dividend = Arc::new(IntervalYearMonthArray::from(vec![13])) as ArrayRef;
        let divisor = Arc::new(IntervalYearMonthArray::from(vec![-1])) as ArrayRef;

        let result = interval_div_inner(&[dividend, divisor], false)?;
        let Some(int_array) = result.as_any().downcast_ref::<Int64Array>() else {
            return Err(generic_exec_err("test", "Expected Int64Array"));
        };
        assert_eq!(int_array.value(0), -13);
        Ok(())
    }

    #[test]
    fn test_interval_year_month_division_positive() -> Result<()> {
        // 30 months / 3 months = 10
        let dividend = Arc::new(IntervalYearMonthArray::from(vec![30])) as ArrayRef;
        let divisor = Arc::new(IntervalYearMonthArray::from(vec![3])) as ArrayRef;

        let result = interval_div_inner(&[dividend, divisor], false)?;
        let Some(int_array) = result.as_any().downcast_ref::<Int64Array>() else {
            return Err(generic_exec_err("test", "Expected Int64Array"));
        };
        assert_eq!(int_array.value(0), 10);
        Ok(())
    }

    #[test]
    fn test_interval_year_month_division_equal() -> Result<()> {
        // 12 months / 12 months = 1
        let dividend = Arc::new(IntervalYearMonthArray::from(vec![12])) as ArrayRef;
        let divisor = Arc::new(IntervalYearMonthArray::from(vec![12])) as ArrayRef;

        let result = interval_div_inner(&[dividend, divisor], false)?;
        let Some(int_array) = result.as_any().downcast_ref::<Int64Array>() else {
            return Err(generic_exec_err("test", "Expected Int64Array"));
        };
        assert_eq!(int_array.value(0), 1);
        Ok(())
    }

    #[test]
    fn test_interval_year_month_division_truncate() -> Result<()> {
        // 5 months / 2 months = 2 (truncated)
        let dividend = Arc::new(IntervalYearMonthArray::from(vec![5])) as ArrayRef;
        let divisor = Arc::new(IntervalYearMonthArray::from(vec![2])) as ArrayRef;

        let result = interval_div_inner(&[dividend, divisor], false)?;
        let Some(int_array) = result.as_any().downcast_ref::<Int64Array>() else {
            return Err(generic_exec_err("test", "Expected Int64Array"));
        };
        assert_eq!(int_array.value(0), 2);
        Ok(())
    }

    #[test]
    fn test_interval_division_by_zero() -> Result<()> {
        // 10 months / 0 months = NULL
        let dividend = Arc::new(IntervalYearMonthArray::from(vec![10])) as ArrayRef;
        let divisor = Arc::new(IntervalYearMonthArray::from(vec![0])) as ArrayRef;

        let result = interval_div_inner(&[dividend, divisor], false)?;
        let Some(int_array) = result.as_any().downcast_ref::<Int64Array>() else {
            return Err(generic_exec_err("test", "Expected Int64Array"));
        };
        assert!(int_array.is_null(0));
        Ok(())
    }
}
