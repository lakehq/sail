// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, Decimal128Array, Int32Array, PrimitiveBuilder};
use arrow::datatypes::{DataType, Date32Type, Decimal128Type, Field, FieldRef, Int32Type};
use datafusion_common::{Result, ScalarValue, exec_datafusion_err, exec_err, internal_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use sail_common::datetime::calendar::days_from_civil;
use sail_common_datafusion::data_type::{unpacked_values_nullable, unwrap_dictionary_and_ree};

use crate::error::invalid_arg_count_exec_err;
use crate::scalar::datetime::utils::common::unpack_array_if_encoded;

const MIN_SPARK_YEAR: i32 = -999_999_999;
const MAX_SPARK_YEAR: i32 = 999_999_999;

/// Spark-compatible `make_date(year, month, day)`.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct MakeDate {
    ansi_mode: bool,
    signature: Signature,
}

impl MakeDate {
    pub fn new(ansi_mode: bool) -> Self {
        Self {
            ansi_mode,
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }

    pub fn ansi_mode(&self) -> bool {
        self.ansi_mode
    }
}

impl ScalarUDFImpl for MakeDate {
    fn name(&self) -> &str {
        "make_date"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        if arg_types.len() != 3 {
            return Err(invalid_arg_count_exec_err(
                self.name(),
                (3, 3),
                arg_types.len(),
            ));
        }
        Ok(vec![DataType::Int32; 3])
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        if args.arg_fields.len() != 3 {
            return Err(invalid_arg_count_exec_err(
                self.name(),
                (3, 3),
                args.arg_fields.len(),
            ));
        }
        let nullable = !self.ansi_mode
            || args
                .arg_fields
                .iter()
                .any(|f| int32_arg_forces_nullable(f.as_ref()));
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
        let [year_arg, month_arg, day_arg] = args.as_slice() else {
            return Err(invalid_arg_count_exec_err(self.name(), (3, 3), args.len()));
        };
        if number_rows == 0 {
            return Ok(ColumnarValue::Array(Arc::new(
                PrimitiveBuilder::<Date32Type>::with_capacity(0).finish(),
            )));
        }

        let all_scalars = args.iter().all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let eval_rows = if all_scalars { 1 } else { number_rows };
        let years = to_int32_col(year_arg, eval_rows, self.name())?;
        let months = to_int32_col(month_arg, eval_rows, self.name())?;
        let days = to_int32_col(day_arg, eval_rows, self.name())?;

        let mut builder = PrimitiveBuilder::<Date32Type>::with_capacity(eval_rows);
        for i in 0..eval_rows {
            if years.is_null(i) || months.is_null(i) || days.is_null(i) {
                builder.append_null();
                continue;
            }
            let (year, month, day) = (years.value(i), months.value(i), days.value(i));
            let epoch_days = match make_date_days(year, month, day, self.ansi_mode)? {
                Some(d) => d,
                None => {
                    builder.append_null();
                    continue;
                }
            };
            let Ok(days_i32) = i32::try_from(epoch_days) else {
                return exec_err!(
                    "[DATETIME_OVERFLOW] Datetime operation overflow: make_date({year}, {month}, {day}): int overflow."
                );
            };
            builder.append_value(days_i32);
        }
        finish_columnar(Arc::new(builder.finish()), all_scalars)
    }
}

fn make_date_days(year: i32, month: i32, day: i32, ansi_mode: bool) -> Result<Option<i64>> {
    if !(MIN_SPARK_YEAR..=MAX_SPARK_YEAR).contains(&year) {
        return if ansi_mode {
            exec_err!(
                "[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION] Invalid value for Year (valid values {MIN_SPARK_YEAR} - {MAX_SPARK_YEAR}): {year}"
            )
        } else {
            Ok(None)
        };
    }
    let Some(month_u8) = u8::try_from(month).ok().filter(|m| (1..=12).contains(m)) else {
        return if ansi_mode {
            exec_err!(
                "[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION] Invalid value for MonthOfYear (valid values 1 - 12): {month}"
            )
        } else {
            Ok(None)
        };
    };
    let Ok(day_u8) = u8::try_from(day) else {
        return if ansi_mode {
            exec_err!(
                "[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION] Invalid value for DayOfMonth (valid values 1 - 28/31): {day}"
            )
        } else {
            Ok(None)
        };
    };
    match days_from_civil(i64::from(year), month_u8, day_u8) {
        Some(d) => Ok(Some(d)),
        None if ansi_mode => exec_err!(
            "[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION] Invalid date: {year}-{month:02}-{day:02}"
        ),
        None => Ok(None),
    }
}

pub(crate) fn finish_columnar(array: ArrayRef, all_scalars: bool) -> Result<ColumnarValue> {
    if all_scalars {
        Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
            &array, 0,
        )?))
    } else {
        Ok(ColumnarValue::Array(array))
    }
}

pub(crate) fn to_int32_col(
    col: &ColumnarValue,
    number_rows: usize,
    fn_name: &str,
) -> Result<Int32Array> {
    match col {
        ColumnarValue::Scalar(ScalarValue::Int32(Some(v))) => {
            Ok(Int32Array::from_value(*v, number_rows))
        }
        ColumnarValue::Scalar(s) if s.is_null() => Ok(Int32Array::new_null(number_rows)),
        _ => {
            let array = unpack_array_if_encoded(&col.to_array(number_rows)?)?;
            match array.data_type() {
                DataType::Null => Ok(Int32Array::new_null(number_rows)),
                DataType::Int32 => array
                    .as_primitive_opt::<Int32Type>()
                    .cloned()
                    .ok_or_else(|| exec_datafusion_err!("expected Int32 array for `{fn_name}`")),
                other => exec_err!("expected Int32 argument for `{fn_name}`, got {other}"),
            }
        }
    }
}

pub(crate) fn to_decimal128_sec_col(
    col: &ColumnarValue,
    precision: u8,
    number_rows: usize,
    fn_name: &str,
) -> Result<Decimal128Array> {
    match col {
        ColumnarValue::Scalar(ScalarValue::Decimal128(Some(v), p, 6)) if *p <= precision => {
            Ok(Decimal128Array::from_value(*v, number_rows)
                .with_precision_and_scale(precision, 6)?)
        }
        ColumnarValue::Scalar(s) if s.is_null() => {
            Ok(Decimal128Array::new_null(number_rows).with_precision_and_scale(precision, 6)?)
        }
        _ => {
            let array = unpack_array_if_encoded(&col.to_array(number_rows)?)?;
            match array.data_type() {
                DataType::Null => Ok(Decimal128Array::new_null(number_rows)
                    .with_precision_and_scale(precision, 6)?),
                DataType::Decimal128(p, 6) if *p <= precision => Ok(array
                    .as_primitive_opt::<Decimal128Type>()
                    .cloned()
                    .ok_or_else(|| {
                        exec_datafusion_err!("expected Decimal128 array for `{fn_name}`")
                    })?
                    .with_precision_and_scale(precision, 6)?),
                other => {
                    exec_err!(
                        "expected Decimal128({precision}, 6) argument for `{fn_name}`, got {other}"
                    )
                }
            }
        }
    }
}

pub(crate) fn int32_arg_forces_nullable(field: &Field) -> bool {
    let dt = field.data_type();
    if field.is_nullable() || dt.is_null() || unpacked_values_nullable(dt) {
        return true;
    }
    let leaf = unwrap_dictionary_and_ree(dt);
    leaf.is_string()
        || matches!(
            leaf,
            DataType::Float16 | DataType::Float32 | DataType::Float64
        )
}

pub(crate) fn decimal_sec_arg_forces_nullable(field: &Field, target_precision: u8) -> bool {
    let dt = field.data_type();
    if field.is_nullable() || dt.is_null() || unpacked_values_nullable(dt) {
        return true;
    }
    match unwrap_dictionary_and_ree(dt) {
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32 => false,
        DataType::Decimal32(p, s)
        | DataType::Decimal64(p, s)
        | DataType::Decimal128(p, s)
        | DataType::Decimal256(p, s) => {
            !(*p <= target_precision && *s == 6)
                && (i16::from(target_precision) - 6) <= (i16::from(*p) - i16::from(*s))
        }
        _ => true,
    }
}
