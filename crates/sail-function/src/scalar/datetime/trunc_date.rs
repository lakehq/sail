// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, Date32Builder, Date64Builder, new_empty_array, new_null_array,
};
use arrow::datatypes::{DataType, Date32Type, Date64Type, Field, FieldRef};
use datafusion_common::{
    Result, ScalarValue, exec_datafusion_err, exec_err, internal_err, plan_err,
};
use datafusion_expr::interval_arithmetic::Interval;
use datafusion_expr::preimage::PreimageResult;
use datafusion_expr::simplify::SimplifyContext;
use datafusion_expr::sort_properties::{ExprProperties, SortProperties};
use datafusion_expr::{
    ColumnarValue, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;

use crate::scalar::datetime::date_trunc::{
    TruncLevel, next_date_boundary_days, trunc_date_days, unpack_if_encoded,
};
use crate::scalar::datetime::utils::exec::{
    StringColumnAccessor, StringMetadataCache, is_empty_or_any_all_null, scalar_string_value,
};

/// Spark-compatible `trunc(date, fmt)` (`tag 130`, `nullable = true` unconditionally).
/// Supports wide `Date32` (`±5.88M` years) and `Date64`, dynamic string column `fmt`,
/// and returns `NULL` on sub-minimum (`< WEEK`, e.g. `'DAY'`, `'HOUR'`) or unknown units (`D4`).
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct TruncDate {
    signature: Signature,
}

impl Default for TruncDate {
    fn default() -> Self {
        Self::new()
    }
}

impl TruncDate {
    pub fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

#[inline]
fn parse_date_trunc_level(raw: &str) -> Option<TruncLevel> {
    TruncLevel::parse(raw).filter(|l| l.is_valid_for_date())
}

#[inline]
fn output_date_type(dt: &DataType) -> DataType {
    match unwrap_dictionary_and_ree(dt) {
        DataType::Date64 => DataType::Date64,
        _ => DataType::Date32,
    }
}

impl ScalarUDFImpl for TruncDate {
    fn name(&self) -> &str {
        "trunc"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let [date_dt, fmt_dt] = arg_types else {
            return plan_err!("`trunc` requires 2 arguments, got {}", arg_types.len());
        };
        let date_coerced = match unwrap_dictionary_and_ree(date_dt) {
            DataType::Date32 | DataType::Date64 => date_dt.clone(),
            DataType::Null | DataType::Timestamp(_, _) => DataType::Date32,
            dt if dt.is_string() => DataType::Date32,
            _ => {
                return plan_err!(
                    "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] `trunc` requires DATE type for parameter 1, got {date_dt}"
                );
            }
        };
        let fmt_coerced = match unwrap_dictionary_and_ree(fmt_dt) {
            DataType::Null => DataType::Utf8,
            dt if dt.is_string() => fmt_dt.clone(),
            _ => {
                return plan_err!(
                    "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] `trunc` requires STRING type for parameter 2, got {fmt_dt}"
                );
            }
        };
        Ok(vec![date_coerced, fmt_coerced])
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let out_dt = args
            .arg_fields
            .first()
            .map(|f| output_date_type(f.data_type()))
            .unwrap_or(DataType::Date32);
        Ok(Arc::new(Field::new(self.name(), out_dt, true)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [date_arg, fmt_arg] = args.args.as_slice() else {
            return exec_err!("`trunc` requires 2 arguments, got {}", args.args.len());
        };
        let out_dt = output_date_type(&date_arg.data_type());
        let both_scalar = matches!(
            (date_arg, fmt_arg),
            (ColumnarValue::Scalar(_), ColumnarValue::Scalar(_))
        );
        if is_empty_or_any_all_null(args.number_rows, &[date_arg, fmt_arg]) {
            return if both_scalar {
                Ok(ColumnarValue::Scalar(ScalarValue::try_from(&out_dt)?))
            } else if args.number_rows == 0 {
                Ok(ColumnarValue::Array(new_empty_array(&out_dt)))
            } else {
                Ok(ColumnarValue::Array(new_null_array(
                    &out_dt,
                    args.number_rows,
                )))
            };
        }

        if let ColumnarValue::Scalar(fmt_sv) = fmt_arg {
            let Some(level) = scalar_string_value(fmt_sv)?.and_then(parse_date_trunc_level) else {
                return if both_scalar {
                    Ok(ColumnarValue::Scalar(ScalarValue::try_from(&out_dt)?))
                } else {
                    Ok(ColumnarValue::Array(new_null_array(
                        &out_dt,
                        args.number_rows,
                    )))
                };
            };
            let is_scalar_date = matches!(date_arg, ColumnarValue::Scalar(_));
            let rows = if is_scalar_date { 1 } else { args.number_rows };
            let arr = unpack_if_encoded(&date_arg.to_array(rows)?)?;
            let out_arr: ArrayRef = match arr.data_type() {
                DataType::Null => new_null_array(&out_dt, arr.len()),
                DataType::Date32 => {
                    let a = arr
                        .as_primitive_opt::<Date32Type>()
                        .ok_or_else(|| exec_datafusion_err!("expected Date32"))?;
                    let mut b = Date32Builder::with_capacity(a.len());
                    for i in 0..a.len() {
                        if a.is_null(i) {
                            b.append_null();
                        } else {
                            let v = a.value(i);
                            let td = trunc_date_days(i64::from(v), level)
                                .and_then(|d| i32::try_from(d).ok())
                                .ok_or_else(|| {
                                    exec_datafusion_err!(
                                        "[DATETIME_OVERFLOW] Date32 {v} out of range in trunc"
                                    )
                                })?;
                            b.append_value(td);
                        }
                    }
                    Arc::new(b.finish())
                }
                DataType::Date64 => {
                    let a = arr
                        .as_primitive_opt::<Date64Type>()
                        .ok_or_else(|| exec_datafusion_err!("expected Date64"))?;
                    let mut b = Date64Builder::with_capacity(a.len());
                    for i in 0..a.len() {
                        if a.is_null(i) {
                            b.append_null();
                        } else {
                            let v = a.value(i);
                            let days = v.div_euclid(86_400_000);
                            let td = trunc_date_days(days, level)
                                .and_then(|d| d.checked_mul(86_400_000))
                                .ok_or_else(|| {
                                    exec_datafusion_err!(
                                        "[DATETIME_OVERFLOW] Date64 {v} out of range in trunc"
                                    )
                                })?;
                            b.append_value(td);
                        }
                    }
                    Arc::new(b.finish())
                }
                other => return exec_err!("`trunc` unsupported input type: {other}"),
            };
            return if both_scalar {
                Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                    out_arr.as_ref(),
                    0,
                )?))
            } else {
                Ok(ColumnarValue::Array(out_arr))
            };
        }

        let rows = args.number_rows;
        let fmt_acc = StringColumnAccessor::try_from_columnar(fmt_arg, rows)?;
        let mut fmt_cache = StringMetadataCache::for_column(&fmt_acc);
        let is_scalar_date = matches!(date_arg, ColumnarValue::Scalar(_));
        let date_rows = if is_scalar_date { 1 } else { rows };
        let arr = unpack_if_encoded(&date_arg.to_array(date_rows)?)?;

        let out_arr: ArrayRef = match arr.data_type() {
            DataType::Null => new_null_array(&out_dt, rows),
            DataType::Date32 => {
                let a = arr
                    .as_primitive_opt::<Date32Type>()
                    .ok_or_else(|| exec_datafusion_err!("expected Date32"))?;
                let mut b = Date32Builder::with_capacity(rows);
                for i in 0..rows {
                    let d_idx = if is_scalar_date { 0 } else { i };
                    if a.is_null(d_idx) {
                        b.append_null();
                        continue;
                    }
                    let Some(Some(level)) = fmt_cache
                        .get_or_try_parse(&fmt_acc, i, |raw| Ok(parse_date_trunc_level(raw)))?
                    else {
                        b.append_null();
                        continue;
                    };
                    let v = a.value(d_idx);
                    let td = trunc_date_days(i64::from(v), *level)
                        .and_then(|d| i32::try_from(d).ok())
                        .ok_or_else(|| {
                            exec_datafusion_err!(
                                "[DATETIME_OVERFLOW] Date32 {v} out of range in trunc"
                            )
                        })?;
                    b.append_value(td);
                }
                Arc::new(b.finish())
            }
            DataType::Date64 => {
                let a = arr
                    .as_primitive_opt::<Date64Type>()
                    .ok_or_else(|| exec_datafusion_err!("expected Date64"))?;
                let mut b = Date64Builder::with_capacity(rows);
                for i in 0..rows {
                    let d_idx = if is_scalar_date { 0 } else { i };
                    if a.is_null(d_idx) {
                        b.append_null();
                        continue;
                    }
                    let Some(Some(level)) = fmt_cache
                        .get_or_try_parse(&fmt_acc, i, |raw| Ok(parse_date_trunc_level(raw)))?
                    else {
                        b.append_null();
                        continue;
                    };
                    let v = a.value(d_idx);
                    let days = v.div_euclid(86_400_000);
                    let td = trunc_date_days(days, *level)
                        .and_then(|d| d.checked_mul(86_400_000))
                        .ok_or_else(|| {
                            exec_datafusion_err!(
                                "[DATETIME_OVERFLOW] Date64 {v} out of range in trunc"
                            )
                        })?;
                    b.append_value(td);
                }
                Arc::new(b.finish())
            }
            other => return exec_err!("`trunc` unsupported input type: {other}"),
        };
        Ok(ColumnarValue::Array(out_arr))
    }

    fn output_ordering(&self, input: &[ExprProperties]) -> Result<SortProperties> {
        let [value, granularity] = input else {
            return Ok(SortProperties::Unordered);
        };
        if matches!(granularity.sort_properties, SortProperties::Singleton) {
            Ok(value.sort_properties)
        } else {
            Ok(SortProperties::Unordered)
        }
    }

    fn preimage(
        &self,
        args: &[Expr],
        lit_expr: &Expr,
        info: &SimplifyContext,
    ) -> Result<PreimageResult> {
        let [value_expr, Expr::Literal(part_sv, _)] = args else {
            return Ok(PreimageResult::None);
        };
        let Ok(Some(part_str)) = scalar_string_value(part_sv) else {
            return Ok(PreimageResult::None);
        };
        let Some(level) = parse_date_trunc_level(part_str) else {
            return Ok(PreimageResult::None);
        };
        let Expr::Literal(lit_val, _) = lit_expr else {
            return Ok(PreimageResult::None);
        };
        if lit_val.is_null() {
            return Ok(PreimageResult::None);
        }
        match info.get_data_type(value_expr)? {
            DataType::Date32 => {
                let ScalarValue::Date32(Some(target_d)) = lit_val else {
                    return Ok(PreimageResult::None);
                };
                let target_days = i64::from(*target_d);
                if trunc_date_days(target_days, level) != Some(target_days) {
                    return Ok(PreimageResult::None);
                }
                let Some(next_days) = next_date_boundary_days(target_days, level) else {
                    return Ok(PreimageResult::None);
                };
                let Ok(hi) = i32::try_from(next_days) else {
                    return Ok(PreimageResult::None);
                };
                if *target_d >= hi {
                    return Ok(PreimageResult::None);
                }
                Ok(PreimageResult::Range {
                    expr: value_expr.clone(),
                    interval: Box::new(Interval::try_new(
                        ScalarValue::Date32(Some(*target_d)),
                        ScalarValue::Date32(Some(hi)),
                    )?),
                })
            }
            DataType::Date64 => {
                let ScalarValue::Date64(Some(target_ms)) = lit_val else {
                    return Ok(PreimageResult::None);
                };
                if target_ms.rem_euclid(86_400_000) != 0 {
                    return Ok(PreimageResult::None);
                }
                let target_days = target_ms.div_euclid(86_400_000);
                if trunc_date_days(target_days, level) != Some(target_days) {
                    return Ok(PreimageResult::None);
                }
                let Some(next_days) = next_date_boundary_days(target_days, level) else {
                    return Ok(PreimageResult::None);
                };
                let Some(hi_ms) = next_days.checked_mul(86_400_000) else {
                    return Ok(PreimageResult::None);
                };
                if *target_ms >= hi_ms {
                    return Ok(PreimageResult::None);
                }
                Ok(PreimageResult::Range {
                    expr: value_expr.clone(),
                    interval: Box::new(Interval::try_new(
                        ScalarValue::Date64(Some(*target_ms)),
                        ScalarValue::Date64(Some(hi_ms)),
                    )?),
                })
            }
            _ => Ok(PreimageResult::None),
        }
    }
}
