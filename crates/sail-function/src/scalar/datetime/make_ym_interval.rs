// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, AsArray, IntervalYearMonthArray};
use datafusion::arrow::compute::try_binary;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Int32Type, IntervalUnit};
use datafusion::arrow::error::ArrowError;
use datafusion_common::types::NativeType;
use datafusion_common::{Result, ScalarValue, internal_err, plan_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};

use crate::error::invalid_arg_count_exec_err;

const MONTHS_PER_YEAR: i32 = 12;

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct MakeYmInterval {
    ansi_mode: bool,
    signature: Signature,
}

impl Default for MakeYmInterval {
    fn default() -> Self {
        Self::new()
    }
}

impl MakeYmInterval {
    pub fn new() -> Self {
        Self {
            ansi_mode: true,
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }

    pub fn with_ansi_mode(mut self, ansi_mode: bool) -> Self {
        self.ansi_mode = ansi_mode;
        self
    }

    pub fn ansi_mode(&self) -> bool {
        self.ansi_mode
    }
}

impl ScalarUDFImpl for MakeYmInterval {
    fn name(&self) -> &str {
        "spark_make_ym_interval"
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
        if args.arg_fields.len() > 2 {
            return Err(invalid_arg_count_exec_err(
                "make_ym_interval",
                (0, 2),
                args.arg_fields.len(),
            ));
        }
        let nullable = args
            .arg_fields
            .iter()
            .any(|f| f.is_nullable() || f.data_type().is_null());
        Ok(Arc::new(Field::new(
            self.name(),
            DataType::Interval(IntervalUnit::YearMonth),
            nullable,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs {
            args, number_rows, ..
        } = args;
        if args.len() > 2 {
            return Err(invalid_arg_count_exec_err(
                "make_ym_interval",
                (0, 2),
                args.len(),
            ));
        }

        // Omitted arguments default to zero (Spark fills `Literal(0)` for absent years/months).
        let zero = ColumnarValue::Scalar(ScalarValue::Int32(Some(0)));
        let mut args = args.into_iter();
        let year = args.next().unwrap_or_else(|| zero.clone());
        let month = args.next().unwrap_or(zero);

        // Spark's `MakeYMInterval` is null-intolerant: a NULL in a supplied argument yields NULL.
        let scalar_null = |value: &ColumnarValue| matches!(value, ColumnarValue::Scalar(scalar) if scalar.is_null());
        if scalar_null(&year) || scalar_null(&month) {
            return Ok(ColumnarValue::Scalar(ScalarValue::IntervalYearMonth(None)));
        }

        let years = year.to_array(number_rows)?;
        let months = month.to_array(number_rows)?;
        let years = years.as_primitive::<Int32Type>();
        let months = months.as_primitive::<Int32Type>();

        // `try_binary` propagates array nulls and lets us surface Spark's overflow error, which is
        // raised regardless of `spark.sql.ansi.enabled` (year-month interval math uses exact ops).
        let result: IntervalYearMonthArray = try_binary(years, months, checked_ym_interval)?
            .with_data_type(DataType::Interval(IntervalUnit::YearMonth));
        Ok(ColumnarValue::Array(Arc::new(result) as ArrayRef))
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        if arg_types.len() > 2 {
            return Err(invalid_arg_count_exec_err(
                "make_ym_interval",
                (0, 2),
                arg_types.len(),
            ));
        }
        for arg_type in arg_types {
            let native: NativeType = arg_type.into();
            if !(native.is_integer() || matches!(native, NativeType::String | NativeType::Null)) {
                return plan_err!(
                    "The arguments of Spark `make_ym_interval` must be integer or string or null"
                );
            }
        }
        Ok(vec![DataType::Int32; arg_types.len()])
    }
}

/// Computes `years * 12 + months`, raising Spark's interval overflow error on wrap.
///
/// Matches Spark `MakeYMInterval`, which uses `Math.multiplyExact`/`Math.addExact` and therefore
/// errors on Int32 overflow independently of `spark.sql.ansi.enabled`.
fn checked_ym_interval(years: i32, months: i32) -> std::result::Result<i32, ArrowError> {
    years
        .checked_mul(MONTHS_PER_YEAR)
        .and_then(|total| total.checked_add(months))
        .ok_or_else(|| {
            ArrowError::ComputeError(
                "[INTERVAL_ARITHMETIC_OVERFLOW.WITHOUT_SUGGESTION] Integer overflow while operating with intervals.".to_string(),
            )
        })
}
