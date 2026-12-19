// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::{ArrayRef, AsArray, Int32Array};
use arrow::datatypes::{DataType, Date32Type, Date64Type, Field, FieldRef};
use datafusion_common::{Result, ScalarValue, exec_datafusion_err, internal_err, plan_err};
use datafusion_expr::preimage::PreimageResult;
use datafusion_expr::simplify::SimplifyContext;
use datafusion_expr::{
    ColumnarValue, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use datafusion_expr_common::interval_arithmetic::Interval;
use sail_common::datetime::calendar::{civil_from_days_wide, date32_from_civil, days_from_civil};
use sail_common_datafusion::data_type::{unpacked_values_nullable, unwrap_dictionary_and_ree};

use crate::error::{invalid_arg_count_exec_err, unsupported_data_type_exec_err};
use crate::scalar::datetime::date_trunc::unpack_if_encoded;

/// Spark-compatible `year` expression backed by wide proleptic Gregorian `calendar.rs` (`±5.88M` years).
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct Year {
    signature: Signature,
}

impl Default for Year {
    fn default() -> Self {
        Self::new()
    }
}

impl Year {
    pub fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for Year {
    fn name(&self) -> &str {
        "spark_year"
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
        let [arg] = args.arg_fields else {
            return Err(invalid_arg_count_exec_err(
                "year",
                (1, 1),
                args.arg_fields.len(),
            ));
        };
        let nullable = arg.is_nullable()
            || arg.data_type().is_null()
            || unpacked_values_nullable(arg.data_type());
        Ok(Arc::new(Field::new(self.name(), DataType::Int32, nullable)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs {
            args, number_rows, ..
        } = args;
        let [arg] = args.as_slice() else {
            return Err(invalid_arg_count_exec_err("year", (1, 1), args.len()));
        };
        let is_scalar = matches!(arg, ColumnarValue::Scalar(_));
        if let ColumnarValue::Scalar(sv) = arg {
            if sv.is_null() {
                return Ok(ColumnarValue::Scalar(ScalarValue::Int32(None)));
            }
            if let ScalarValue::Date32(Some(days)) = sv {
                return Ok(ColumnarValue::Scalar(ScalarValue::Int32(Some(
                    days_to_year(i64::from(*days))?,
                ))));
            }
            if let ScalarValue::Date64(Some(ms)) = sv {
                return Ok(ColumnarValue::Scalar(ScalarValue::Int32(Some(
                    days_to_year(ms.div_euclid(86_400_000))?,
                ))));
            }
        }
        let rows = if is_scalar { 1 } else { number_rows };
        let array = unpack_if_encoded(&arg.to_array(rows)?)?;
        let result: ArrayRef = match array.data_type() {
            DataType::Null => Arc::new(Int32Array::new_null(array.len())),
            DataType::Date32 => {
                let result: Int32Array = array
                    .as_primitive::<Date32Type>()
                    .try_unary(|d| days_to_year(i64::from(d)))?;
                Arc::new(result)
            }
            DataType::Date64 => {
                let result: Int32Array = array
                    .as_primitive::<Date64Type>()
                    .try_unary(|ms| days_to_year(ms.div_euclid(86_400_000)))?;
                Arc::new(result)
            }
            other => return Err(unsupported_data_type_exec_err("year", "DATE", other)),
        };
        if is_scalar {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                result.as_ref(),
                0,
            )?))
        } else {
            Ok(ColumnarValue::Array(result))
        }
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let [dt] = arg_types else {
            return Err(invalid_arg_count_exec_err("year", (1, 1), arg_types.len()));
        };
        match unwrap_dictionary_and_ree(dt) {
            DataType::Date32 | DataType::Date64 => Ok(vec![dt.clone()]),
            DataType::Null | DataType::Timestamp(_, _) => Ok(vec![DataType::Date32]),
            t if t.is_string() => Ok(vec![DataType::Date32]),
            _ => plan_err!(
                "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] The argument of the Spark `year` function can only be a date, string or timestamp, but got {dt}"
            ),
        }
    }

    fn preimage(
        &self,
        args: &[Expr],
        lit_expr: &Expr,
        info: &SimplifyContext,
    ) -> Result<PreimageResult> {
        let [value_expr] = args else {
            return Ok(PreimageResult::None);
        };
        let Expr::Literal(lit, _) = lit_expr else {
            return Ok(PreimageResult::None);
        };
        let Some(year) = lit_as_year(lit) else {
            return Ok(PreimageResult::None);
        };
        let Some(next_year) = i64::from(year).checked_add(1) else {
            return Ok(PreimageResult::None);
        };
        match info.get_data_type(value_expr)? {
            DataType::Date32 => {
                let (Some(lo_d), Some(hi_d)) = (
                    date32_from_civil(i64::from(year), 1, 1),
                    date32_from_civil(next_year, 1, 1),
                ) else {
                    return Ok(PreimageResult::None);
                };
                if lo_d >= hi_d {
                    return Ok(PreimageResult::None);
                }
                Ok(PreimageResult::Range {
                    expr: value_expr.clone(),
                    interval: Box::new(Interval::try_new(
                        ScalarValue::Date32(Some(lo_d)),
                        ScalarValue::Date32(Some(hi_d)),
                    )?),
                })
            }
            DataType::Date64 => {
                let (Some(lo_days), Some(hi_days)) = (
                    days_from_civil(i64::from(year), 1, 1),
                    days_from_civil(next_year, 1, 1),
                ) else {
                    return Ok(PreimageResult::None);
                };
                let (Some(lo_ms), Some(hi_ms)) = (
                    lo_days.checked_mul(86_400_000),
                    hi_days.checked_mul(86_400_000),
                ) else {
                    return Ok(PreimageResult::None);
                };
                if lo_ms >= hi_ms {
                    return Ok(PreimageResult::None);
                }
                Ok(PreimageResult::Range {
                    expr: value_expr.clone(),
                    interval: Box::new(Interval::try_new(
                        ScalarValue::Date64(Some(lo_ms)),
                        ScalarValue::Date64(Some(hi_ms)),
                    )?),
                })
            }
            _ => Ok(PreimageResult::None),
        }
    }
}

fn lit_as_year(v: &ScalarValue) -> Option<i32> {
    match v {
        ScalarValue::Int32(Some(y)) => Some(*y),
        ScalarValue::Int64(Some(y)) => i32::try_from(*y).ok(),
        _ => None,
    }
}

fn days_to_year(days: i64) -> Result<i32> {
    let (year, _, _) = civil_from_days_wide(days).ok_or_else(|| {
        exec_datafusion_err!("[DATETIME_OVERFLOW] Spark `year`: days {days} out of range")
    })?;
    i32::try_from(year).map_err(|_| {
        exec_datafusion_err!("[DATETIME_OVERFLOW] Spark `year`: year {year} overflows Int32")
    })
}
