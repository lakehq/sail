// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, Date32Builder, new_empty_array, new_null_array};
use arrow::datatypes::{DataType, Date32Type, Date64Type, Field, FieldRef};
use datafusion_common::{
    Result, ScalarValue, exec_datafusion_err, exec_err, internal_err, plan_err,
};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;

use crate::error::invalid_arg_count_exec_err;
use crate::scalar::datetime::date_trunc::unpack_if_encoded;
use crate::scalar::datetime::utils::exec::{
    StringColumnAccessor, StringMetadataCache, is_empty_or_any_all_null, scalar_string_value,
};

/// Spark-compatible `next_day` expression using pure `(days + 3).rem_euclid(7)` weekday math
/// across the full `±5.88M`-year `Date32` / `Date64` range.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct NextDay {
    signature: Signature,
    ansi_mode: bool,
}

impl Default for NextDay {
    fn default() -> Self {
        Self::new(false)
    }
}

impl NextDay {
    pub fn new(ansi_mode: bool) -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
            ansi_mode,
        }
    }

    pub fn ansi_mode(&self) -> bool {
        self.ansi_mode
    }
}

impl ScalarUDFImpl for NextDay {
    fn name(&self) -> &str {
        "spark_next_day"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    /// Spark: `NextDay.nullable = true`, unconditional (not narrowed by `failOnError`).
    fn return_field_from_args(&self, _args: ReturnFieldArgs) -> Result<FieldRef> {
        Ok(Arc::new(Field::new(self.name(), DataType::Date32, true)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs {
            args, number_rows, ..
        } = args;
        let [date_arg, dow_arg] = args.as_slice() else {
            return Err(invalid_arg_count_exec_err("next_day", (2, 2), args.len()));
        };

        let both_scalar = matches!(
            (date_arg, dow_arg),
            (ColumnarValue::Scalar(_), ColumnarValue::Scalar(_))
        );
        if is_empty_or_any_all_null(number_rows, &[date_arg, dow_arg]) {
            return if both_scalar {
                Ok(ColumnarValue::Scalar(ScalarValue::Date32(None)))
            } else if number_rows == 0 {
                Ok(ColumnarValue::Array(new_empty_array(&DataType::Date32)))
            } else {
                Ok(ColumnarValue::Array(new_null_array(
                    &DataType::Date32,
                    number_rows,
                )))
            };
        }

        let is_scalar_date = matches!(date_arg, ColumnarValue::Scalar(_));
        let date_rows = if is_scalar_date { 1 } else { number_rows };
        let date_arr = unpack_if_encoded(&date_arg.to_array(date_rows)?)?;
        let rows = if both_scalar { 1 } else { number_rows };

        let date_at = |idx: usize| -> Result<Option<i64>> {
            let r = if is_scalar_date { 0 } else { idx };
            match date_arr.data_type() {
                DataType::Null => Ok(None),
                DataType::Date32 => {
                    let a = date_arr
                        .as_primitive_opt::<Date32Type>()
                        .ok_or_else(|| exec_datafusion_err!("expected Date32"))?;
                    Ok((!a.is_null(r)).then(|| i64::from(a.value(r))))
                }
                DataType::Date64 => {
                    let a = date_arr
                        .as_primitive_opt::<Date64Type>()
                        .ok_or_else(|| exec_datafusion_err!("expected Date64"))?;
                    Ok((!a.is_null(r)).then(|| a.value(r).div_euclid(86_400_000)))
                }
                other => {
                    exec_err!("Spark `next_day` function: first arg must be date, got {other:?}")
                }
            }
        };

        if let ColumnarValue::Scalar(dow_sv) = dow_arg {
            let Some(dow_str) = scalar_string_value(dow_sv)? else {
                return if both_scalar {
                    Ok(ColumnarValue::Scalar(ScalarValue::Date32(None)))
                } else {
                    Ok(ColumnarValue::Array(new_null_array(
                        &DataType::Date32,
                        rows,
                    )))
                };
            };
            let Some(target_mon0) = parse_day_of_week_mon0(dow_str) else {
                return if self.ansi_mode {
                    illegal_day_of_week_err(dow_str)
                } else if both_scalar {
                    Ok(ColumnarValue::Scalar(ScalarValue::Date32(None)))
                } else {
                    Ok(ColumnarValue::Array(new_null_array(
                        &DataType::Date32,
                        rows,
                    )))
                };
            };
            let mut b = Date32Builder::with_capacity(rows);
            for i in 0..rows {
                match date_at(i)? {
                    None => b.append_null(),
                    Some(days) => b.append_value(spark_next_day_checked(days, target_mon0)?),
                }
            }
            let built: ArrayRef = Arc::new(b.finish());
            return if both_scalar {
                Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                    built.as_ref(),
                    0,
                )?))
            } else {
                Ok(ColumnarValue::Array(built))
            };
        }

        let dow_acc = StringColumnAccessor::try_from_columnar(dow_arg, rows)?;
        let mut dow_cache = StringMetadataCache::for_column(&dow_acc);
        let ansi_mode = self.ansi_mode;
        let mut b = Date32Builder::with_capacity(rows);
        for i in 0..rows {
            let Some(days) = date_at(i)? else {
                b.append_null();
                continue;
            };
            let Some(target_opt) = dow_cache.get_or_try_parse(&dow_acc, i, |raw| {
                match parse_day_of_week_mon0(raw) {
                    Some(w) => Ok(Some(w)),
                    None if ansi_mode => illegal_day_of_week_err(raw),
                    None => Ok(None),
                }
            })?
            else {
                b.append_null();
                continue;
            };
            match target_opt {
                Some(target_mon0) => b.append_value(spark_next_day_checked(days, *target_mon0)?),
                None => b.append_null(),
            }
        }
        Ok(ColumnarValue::Array(Arc::new(b.finish())))
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let [date_dt, dow_dt] = arg_types else {
            return Err(invalid_arg_count_exec_err(
                "next_day",
                (2, 2),
                arg_types.len(),
            ));
        };
        let date_coerced = match unwrap_dictionary_and_ree(date_dt) {
            DataType::Date32 | DataType::Date64 => date_dt.clone(),
            DataType::Null | DataType::Timestamp(_, _) => DataType::Date32,
            t if t.is_string() => DataType::Date32,
            _ => {
                return plan_err!(
                    "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] The first argument of the Spark `next_day` function can only be a date, string or timestamp, but got {date_dt}"
                );
            }
        };
        let dow_coerced = match unwrap_dictionary_and_ree(dow_dt) {
            DataType::Null => DataType::Utf8,
            t if t.is_string() => dow_dt.clone(),
            _ => {
                return plan_err!(
                    "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] The second argument of the Spark `next_day` function must be a string, but got {dow_dt}"
                );
            }
        };
        Ok(vec![date_coerced, dow_coerced])
    }
}

/// Parses a day-of-week string into `0 = Mon .. 6 = Sun` without trimming whitespace,
/// matching JVM Spark's `toUpperCase(Locale.ROOT)` Unicode case folding (e.g. `'frıday'`, `'ſunday'`).
#[inline]
fn parse_day_of_week_mon0(day_of_week: &str) -> Option<u8> {
    fn match_ascii(s: &str) -> Option<u8> {
        if s.eq_ignore_ascii_case("MO")
            || s.eq_ignore_ascii_case("MON")
            || s.eq_ignore_ascii_case("MONDAY")
        {
            Some(0)
        } else if s.eq_ignore_ascii_case("TU")
            || s.eq_ignore_ascii_case("TUE")
            || s.eq_ignore_ascii_case("TUESDAY")
        {
            Some(1)
        } else if s.eq_ignore_ascii_case("WE")
            || s.eq_ignore_ascii_case("WED")
            || s.eq_ignore_ascii_case("WEDNESDAY")
        {
            Some(2)
        } else if s.eq_ignore_ascii_case("TH")
            || s.eq_ignore_ascii_case("THU")
            || s.eq_ignore_ascii_case("THURSDAY")
        {
            Some(3)
        } else if s.eq_ignore_ascii_case("FR")
            || s.eq_ignore_ascii_case("FRI")
            || s.eq_ignore_ascii_case("FRIDAY")
        {
            Some(4)
        } else if s.eq_ignore_ascii_case("SA")
            || s.eq_ignore_ascii_case("SAT")
            || s.eq_ignore_ascii_case("SATURDAY")
        {
            Some(5)
        } else if s.eq_ignore_ascii_case("SU")
            || s.eq_ignore_ascii_case("SUN")
            || s.eq_ignore_ascii_case("SUNDAY")
        {
            Some(6)
        } else {
            None
        }
    }
    if day_of_week.is_ascii() {
        match_ascii(day_of_week)
    } else {
        match_ascii(&day_of_week.to_uppercase())
    }
}

fn illegal_day_of_week_err<T>(day_of_week: &str) -> Result<T> {
    exec_err!("[INVALID_PARAMETER_VALUE] Illegal input for day of week: {day_of_week}")
}

#[inline]
fn spark_next_day_checked(days: i64, target_mon0: u8) -> Result<i32> {
    // 1970-01-01 (`days = 0`) was Thursday (`3` in `0 = Mon .. 6 = Sun`).
    let cur_mon0 = (days + 3).rem_euclid(7);
    let delta = (i64::from(target_mon0) - cur_mon0 - 1).rem_euclid(7) + 1;
    days.checked_add(delta)
        .and_then(|d| i32::try_from(d).ok())
        .ok_or_else(|| {
            exec_datafusion_err!(
                "[DATETIME_OVERFLOW] Date {days} + {delta} days overflows Date32 in next_day"
            )
        })
}
