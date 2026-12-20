// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, Date32Array, Date32Builder, Date64Array, new_null_array,
};
use arrow::datatypes::{DataType, Date32Type, Date64Type, Field, FieldRef};
use datafusion_common::{
    Result, ScalarValue, exec_datafusion_err, exec_err, internal_err, plan_err,
};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use sail_common::datetime::calendar::{MILLIS_PER_DAY, iso_weekday_zero_monday};
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;

use crate::error::invalid_arg_count_exec_err;
use crate::scalar::datetime::utils::common::{
    StrMemo, StringArgAccessor, scalar_str_ref, short_circuit_empty_or_null, strip_dict_and_ree,
    unpack_array_if_encoded,
};

/// Spark-compatible `next_day` expression across the full `±5.88M`-year `Date32` / `Date64` range.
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

enum DateInput<'a> {
    Null,
    Date32(&'a Date32Array),
    Date64(&'a Date64Array),
}

impl<'a> DateInput<'a> {
    fn try_new(arr: &'a ArrayRef) -> Result<Self> {
        match arr.data_type() {
            DataType::Null => Ok(Self::Null),
            DataType::Date32 => arr
                .as_primitive_opt::<Date32Type>()
                .map(Self::Date32)
                .ok_or_else(|| exec_datafusion_err!("expected Date32 array")),
            DataType::Date64 => arr
                .as_primitive_opt::<Date64Type>()
                .map(Self::Date64)
                .ok_or_else(|| exec_datafusion_err!("expected Date64 array")),
            other => exec_err!("Spark `next_day` function: first arg must be date, got {other:?}"),
        }
    }

    #[inline]
    fn days_at(&self, row: usize) -> Option<i64> {
        match self {
            Self::Null => None,
            Self::Date32(a) => (row < a.len() && a.is_valid(row)).then(|| i64::from(a.value(row))),
            Self::Date64(a) => {
                (row < a.len() && a.is_valid(row)).then(|| a.value(row).div_euclid(MILLIS_PER_DAY))
            }
        }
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

        if let Some(short) = short_circuit_empty_or_null(&args, number_rows, &DataType::Date32)? {
            return Ok(short);
        }

        let both_scalar = matches!(
            (date_arg, dow_arg),
            (ColumnarValue::Scalar(_), ColumnarValue::Scalar(_))
        );
        let is_scalar_date = matches!(date_arg, ColumnarValue::Scalar(_));
        let date_rows = if is_scalar_date { 1 } else { number_rows };
        let date_arr = unpack_array_if_encoded(&date_arg.to_array(date_rows)?)?;
        let dates = DateInput::try_new(&date_arr)?;
        let rows = if both_scalar { 1 } else { number_rows };

        if let ColumnarValue::Scalar(dow_sv) = dow_arg {
            let Some(dow_str) = scalar_str_ref(dow_sv)? else {
                return Ok(if both_scalar {
                    ColumnarValue::Scalar(ScalarValue::Date32(None))
                } else {
                    ColumnarValue::Array(new_null_array(&DataType::Date32, rows))
                });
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
            let built: ArrayRef = match dates {
                DateInput::Null => new_null_array(&DataType::Date32, rows),
                DateInput::Date32(a) => {
                    let out: Date32Array =
                        a.try_unary(|d| spark_next_day_checked(i64::from(d), target_mon0))?;
                    Arc::new(out)
                }
                DateInput::Date64(a) => {
                    let out: Date32Array = a.try_unary(|ms| {
                        spark_next_day_checked(ms.div_euclid(MILLIS_PER_DAY), target_mon0)
                    })?;
                    Arc::new(out)
                }
            };
            return if both_scalar {
                Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                    built.as_ref(),
                    0,
                )?))
            } else {
                Ok(ColumnarValue::Array(built))
            };
        }

        let dow_acc = StringArgAccessor::try_from_columnar(dow_arg, rows)?;
        let mut dow_memo = StrMemo::<Option<u8>>::new();
        let ansi_mode = self.ansi_mode;
        let mut b = Date32Builder::with_capacity(rows);
        for i in 0..rows {
            let Some(days) = dates.days_at(if is_scalar_date { 0 } else { i }) else {
                b.append_null();
                continue;
            };
            let Some(raw) = dow_acc.value_at(i) else {
                b.append_null();
                continue;
            };
            let target_opt =
                *dow_memo.get_or_try_insert(raw, |s| match parse_day_of_week_mon0(s) {
                    Some(w) => Ok(Some(w)),
                    None if ansi_mode => illegal_day_of_week_err(s),
                    None => Ok(None),
                })?;
            match target_opt {
                Some(target_mon0) => b.append_value(spark_next_day_checked(days, target_mon0)?),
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
            DataType::Date32 | DataType::Date64 => strip_dict_and_ree(date_dt),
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
            t if t.is_string() => strip_dict_and_ree(dow_dt),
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
    exec_err!("[ILLEGAL_DAY_OF_WEEK] Illegal input for day of week: {day_of_week}.")
}

#[inline]
fn spark_next_day_checked(days: i64, target_mon0: u8) -> Result<i32> {
    let cur_mon0 = i64::from(iso_weekday_zero_monday(days));
    let delta = (i64::from(target_mon0) - cur_mon0 - 1).rem_euclid(7) + 1;
    days.checked_add(delta)
        .and_then(|d| i32::try_from(d).ok())
        .ok_or_else(|| {
            exec_datafusion_err!(
                "[DATETIME_OVERFLOW] Date {days} + {delta} days overflows Date32 in next_day"
            )
        })
}
