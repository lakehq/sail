// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::{Array, Decimal128Array, Int32Array, PrimitiveBuilder};
use arrow::datatypes::{
    DataType, Field, FieldRef, IntervalMonthDayNano, IntervalMonthDayNanoType, IntervalUnit,
};
use datafusion_common::{Result, ScalarValue, exec_err, internal_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};
use sail_common::utils::datetime::{MICROS_PER_HOUR, MICROS_PER_MINUTE};

use crate::error::invalid_arg_count_exec_err;
use crate::scalar::datetime::make_date::{
    decimal_sec_arg_forces_nullable, extract_decimal_sec_arg, extract_int32_arg, finish_columnar,
    int32_arg_forces_nullable,
};

// Spark's `MakeInterval` uses `DecimalType(Decimal.MAX_LONG_DIGITS, 6)` = `Decimal(18, 6)`.
const SECS_PRECISION: u8 = 18;
const MONTHS_PER_YEAR: i32 = 12;
const DAYS_PER_WEEK: i32 = 7;

/// Sail-owned `make_interval` / `try_make_interval` (`tag 133`, `0..=7` arguments).
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkMakeInterval {
    ansi_mode: bool,
    is_try: bool,
    signature: Signature,
}

impl Default for SparkMakeInterval {
    fn default() -> Self {
        Self::new()
    }
}

impl SparkMakeInterval {
    pub fn new() -> Self {
        Self::from_parts(true, false)
    }

    pub fn from_parts(ansi_mode: bool, is_try: bool) -> Self {
        Self {
            ansi_mode,
            is_try,
            signature: Signature::one_of(
                vec![TypeSignature::Nullary, TypeSignature::VariadicAny],
                Volatility::Immutable,
            ),
        }
    }

    pub fn with_ansi_mode(mut self, ansi_mode: bool) -> Self {
        self.ansi_mode = ansi_mode;
        self
    }

    pub fn with_is_try(mut self, is_try: bool) -> Self {
        self.is_try = is_try;
        self
    }

    pub fn ansi_mode(&self) -> bool {
        self.ansi_mode
    }

    pub fn is_try(&self) -> bool {
        self.is_try
    }
}

impl ScalarUDFImpl for SparkMakeInterval {
    fn name(&self) -> &str {
        if self.is_try {
            "try_make_interval"
        } else {
            "make_interval"
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        if args.arg_fields.len() > 7 {
            return Err(invalid_arg_count_exec_err(
                self.name(),
                (0, 7),
                args.arg_fields.len(),
            ));
        }
        let fail_on_error = self.ansi_mode && !self.is_try;
        let nullable = if fail_on_error {
            args.arg_fields
                .iter()
                .take(6)
                .any(|f| int32_arg_forces_nullable(f.as_ref()))
                || args
                    .arg_fields
                    .get(6)
                    .is_some_and(|f| decimal_sec_arg_forces_nullable(f.as_ref(), SECS_PRECISION))
        } else {
            true
        };
        Ok(Arc::new(Field::new(
            self.name(),
            DataType::Interval(IntervalUnit::MonthDayNano),
            nullable,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs {
            args, number_rows, ..
        } = args;
        if args.len() > 7 {
            return Err(invalid_arg_count_exec_err(self.name(), (0, 7), args.len()));
        }

        if number_rows == 0 {
            let empty = PrimitiveBuilder::<IntervalMonthDayNanoType>::with_capacity(0).finish();
            return Ok(ColumnarValue::Array(Arc::new(empty)));
        }

        if args.is_empty() {
            return Ok(ColumnarValue::Scalar(ScalarValue::IntervalMonthDayNano(
                Some(IntervalMonthDayNano::new(0, 0, 0)),
            )));
        }

        let all_scalars = args.iter().all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let eval_rows = if all_scalars { 1 } else { number_rows };
        let fail_on_error = self.ansi_mode && !self.is_try;

        let years = optional_int32_arg(args.first(), self.ansi_mode, eval_rows)?;
        let months = optional_int32_arg(args.get(1), self.ansi_mode, eval_rows)?;
        let weeks = optional_int32_arg(args.get(2), self.ansi_mode, eval_rows)?;
        let days = optional_int32_arg(args.get(3), self.ansi_mode, eval_rows)?;
        let hours = optional_int32_arg(args.get(4), self.ansi_mode, eval_rows)?;
        let mins = optional_int32_arg(args.get(5), self.ansi_mode, eval_rows)?;
        let secs = optional_decimal_sec_arg(args.get(6), self.ansi_mode, eval_rows)?;

        let mut builder = PrimitiveBuilder::<IntervalMonthDayNanoType>::with_capacity(eval_rows);
        for i in 0..eval_rows {
            if years.as_ref().is_some_and(|a| a.is_null(i))
                || months.as_ref().is_some_and(|a| a.is_null(i))
                || weeks.as_ref().is_some_and(|a| a.is_null(i))
                || days.as_ref().is_some_and(|a| a.is_null(i))
                || hours.as_ref().is_some_and(|a| a.is_null(i))
                || mins.as_ref().is_some_and(|a| a.is_null(i))
                || secs.as_ref().is_some_and(|a| a.is_null(i))
            {
                builder.append_null();
                continue;
            }

            let y = years.as_ref().map_or(0, |a| a.value(i));
            let mo = months.as_ref().map_or(0, |a| a.value(i));
            let w = weeks.as_ref().map_or(0, |a| a.value(i));
            let d = days.as_ref().map_or(0, |a| a.value(i));
            let h = hours.as_ref().map_or(0, |a| a.value(i));
            let mi = mins.as_ref().map_or(0, |a| a.value(i));
            let sec_unscaled = secs.as_ref().map_or(0_i128, |a| a.value(i));

            match compute_calendar_interval(y, mo, w, d, h, mi, sec_unscaled) {
                Some(iv) => builder.append_value(iv),
                None => {
                    if fail_on_error {
                        return exec_err!(
                            "[INTERVAL_ARITHMETIC_OVERFLOW.WITHOUT_SUGGESTION] Integer overflow while operating with intervals."
                        );
                    }
                    builder.append_null();
                }
            }
        }

        finish_columnar(Arc::new(builder.finish()), all_scalars)
    }
}

fn optional_int32_arg(
    arg: Option<&ColumnarValue>,
    ansi_mode: bool,
    eval_rows: usize,
) -> Result<Option<Int32Array>> {
    arg.map(|c| extract_int32_arg(c, ansi_mode, eval_rows))
        .transpose()
}

fn optional_decimal_sec_arg(
    arg: Option<&ColumnarValue>,
    ansi_mode: bool,
    eval_rows: usize,
) -> Result<Option<Decimal128Array>> {
    arg.map(|c| extract_decimal_sec_arg(c, SECS_PRECISION, ansi_mode, eval_rows))
        .transpose()
}

fn compute_calendar_interval(
    years: i32,
    months: i32,
    weeks: i32,
    days: i32,
    hours: i32,
    mins: i32,
    sec_unscaled: i128,
) -> Option<IntervalMonthDayNano> {
    let total_months = years
        .checked_mul(MONTHS_PER_YEAR)
        .and_then(|v| v.checked_add(months))?;
    let total_days = weeks
        .checked_mul(DAYS_PER_WEEK)
        .and_then(|v| v.checked_add(days))?;
    let total_micros_i128 = i128::from(hours) * i128::from(MICROS_PER_HOUR)
        + i128::from(mins) * i128::from(MICROS_PER_MINUTE)
        + sec_unscaled;
    let total_micros = i64::try_from(total_micros_i128).ok()?;
    let nanoseconds = total_micros.checked_mul(1_000)?;
    Some(IntervalMonthDayNano::new(
        total_months,
        total_days,
        nanoseconds,
    ))
}
