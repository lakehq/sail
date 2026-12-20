// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::{ArrayRef, AsArray, Date32Array};
use arrow::datatypes::{DataType, Date32Type, Date64Type, Field, FieldRef};
use datafusion_common::{Result, ScalarValue, exec_datafusion_err, internal_err, plan_err};
use datafusion_expr::preimage::PreimageResult;
use datafusion_expr::simplify::SimplifyContext;
use datafusion_expr::{
    ColumnarValue, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use datafusion_expr_common::interval_arithmetic::Interval;
use sail_common::datetime::calendar::{
    MILLIS_PER_DAY, civil_from_days, date32_from_civil, days_in_month,
};
use sail_common_datafusion::data_type::{unpacked_values_nullable, unwrap_dictionary_and_ree};

use crate::error::{invalid_arg_count_exec_err, unsupported_data_type_exec_err};
use crate::scalar::datetime::utils::common::{strip_dict_and_ree, unpack_array_if_encoded};

/// Spark-compatible `last_day` expression backed by wide proleptic Gregorian `calendar.rs` (`±5.88M` years).
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct LastDay {
    signature: Signature,
}

impl Default for LastDay {
    fn default() -> Self {
        Self::new()
    }
}

impl LastDay {
    pub fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for LastDay {
    fn name(&self) -> &str {
        "spark_last_day"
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
                "last_day",
                (1, 1),
                args.arg_fields.len(),
            ));
        };
        let nullable = arg.is_nullable()
            || arg.data_type().is_null()
            || unpacked_values_nullable(arg.data_type());
        Ok(Arc::new(Field::new(
            self.name(),
            DataType::Date32,
            nullable,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs {
            args, number_rows, ..
        } = args;
        let [arg] = args.as_slice() else {
            return Err(invalid_arg_count_exec_err("last_day", (1, 1), args.len()));
        };
        let is_scalar = matches!(arg, ColumnarValue::Scalar(_));
        if let ColumnarValue::Scalar(sv) = arg {
            match sv {
                s if s.is_null() => return Ok(ColumnarValue::Scalar(ScalarValue::Date32(None))),
                ScalarValue::Date32(Some(days)) => {
                    return Ok(ColumnarValue::Scalar(ScalarValue::Date32(Some(
                        spark_last_day_from_days(i64::from(*days))?,
                    ))));
                }
                ScalarValue::Date64(Some(ms)) => {
                    return Ok(ColumnarValue::Scalar(ScalarValue::Date32(Some(
                        spark_last_day_from_days(ms.div_euclid(MILLIS_PER_DAY))?,
                    ))));
                }
                _ => {}
            }
        }
        let rows = if is_scalar { 1 } else { number_rows };
        let array = unpack_array_if_encoded(&arg.to_array(rows)?)?;
        let result: ArrayRef = match array.data_type() {
            DataType::Null => Arc::new(Date32Array::new_null(array.len())),
            DataType::Date32 => {
                let arr = array
                    .as_primitive_opt::<Date32Type>()
                    .ok_or_else(|| exec_datafusion_err!("expected Date32 array"))?;
                let out: Date32Array = arr.try_unary(|d| spark_last_day_from_days(i64::from(d)))?;
                Arc::new(out)
            }
            DataType::Date64 => {
                let arr = array
                    .as_primitive_opt::<Date64Type>()
                    .ok_or_else(|| exec_datafusion_err!("expected Date64 array"))?;
                let out: Date32Array =
                    arr.try_unary(|ms| spark_last_day_from_days(ms.div_euclid(MILLIS_PER_DAY)))?;
                Arc::new(out)
            }
            other => return Err(unsupported_data_type_exec_err("last_day", "DATE", other)),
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
            return Err(invalid_arg_count_exec_err(
                "last_day",
                (1, 1),
                arg_types.len(),
            ));
        };
        match unwrap_dictionary_and_ree(dt) {
            DataType::Date32 | DataType::Date64 => Ok(vec![strip_dict_and_ree(dt)]),
            DataType::Null | DataType::Timestamp(_, _) => Ok(vec![DataType::Date32]),
            t if t.is_string() => Ok(vec![DataType::Date32]),
            _ => plan_err!(
                "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] The first argument of the Spark `last_day` function can only be a date, string or timestamp, but got {dt}"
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
        if !matches!(info.get_data_type(value_expr)?, DataType::Date32) {
            return Ok(PreimageResult::None);
        }
        let Expr::Literal(ScalarValue::Date32(Some(d)), _) = lit_expr else {
            return Ok(PreimageResult::None);
        };
        let (year, month, dom) = civil_from_days(i64::from(*d));
        let Some(max_dom) = days_in_month(year, month) else {
            return Ok(PreimageResult::None);
        };
        if dom != max_dom {
            return Ok(PreimageResult::None);
        }
        let (Some(lo_d), Some(hi_d)) = (date32_from_civil(year, month, 1), d.checked_add(1)) else {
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
}

fn spark_last_day_from_days(days: i64) -> Result<i32> {
    let (year, month, _) = civil_from_days(days);
    let max_day = days_in_month(year, month).ok_or_else(|| {
        exec_datafusion_err!("Spark `last_day`: invalid month {month} for days {days}")
    })?;
    date32_from_civil(year, month, max_day).ok_or_else(|| {
        exec_datafusion_err!(
            "[DATETIME_OVERFLOW] Spark `last_day`: end of {year}-{month:02} overflows Date32"
        )
    })
}
