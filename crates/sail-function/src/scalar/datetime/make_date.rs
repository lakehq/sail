// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, ArrowNativeTypeOp, AsArray, Decimal128Array, Int32Array, PrimitiveArray,
    PrimitiveBuilder,
};
use arrow::compute::CastOptions;
use arrow::compute::kernels::cast::cast_with_options;
use arrow::datatypes::{
    DataType, Date32Type, Decimal32Type, Decimal64Type, Decimal128Type, Decimal256Type,
    DecimalType, Field, FieldRef, Float16Type, Float32Type, Float64Type, Int8Type, Int16Type,
    Int32Type, Int64Type, UInt8Type, UInt16Type, UInt32Type, UInt64Type, i256,
};
use datafusion_common::{Result, ScalarValue, exec_err, internal_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use sail_common::datetime::calendar::days_from_civil;
use sail_common_datafusion::data_type::{unpacked_values_nullable, unwrap_dictionary_and_ree};

use crate::error::invalid_arg_count_exec_err;
use crate::scalar::conversion::cast_string_to_int32::parse_spark_legacy_string_to_i64;
use crate::scalar::conversion::float_to_decimal::FloatToDecimal;
use crate::scalar::datetime::utils::common::{to_decimal128_array, to_int32_array};
use crate::scalar::datetime::utils::exec::StringColumnAccessor;

const MIN_SPARK_YEAR: i32 = -999_999_999;
const MAX_SPARK_YEAR: i32 = 999_999_999;

/// Spark-compatible `make_date(year, month, day)` (`tag 131`).
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct MakeDate {
    ansi_mode: bool,
    signature: Signature,
}

impl MakeDate {
    pub fn new(ansi_mode: bool) -> Self {
        Self {
            ansi_mode,
            signature: Signature::any(3, Volatility::Immutable),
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
            let empty = PrimitiveBuilder::<Date32Type>::with_capacity(0).finish();
            return Ok(ColumnarValue::Array(Arc::new(empty)));
        }

        let all_scalars = args.iter().all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let eval_rows = if all_scalars { 1 } else { number_rows };

        let years = extract_int32_arg(year_arg, self.ansi_mode, eval_rows)?;
        let months = extract_int32_arg(month_arg, self.ansi_mode, eval_rows)?;
        let days = extract_int32_arg(day_arg, self.ansi_mode, eval_rows)?;

        let mut builder = PrimitiveBuilder::<Date32Type>::with_capacity(eval_rows);
        for i in 0..eval_rows {
            if years.is_null(i) || months.is_null(i) || days.is_null(i) {
                builder.append_null();
                continue;
            }
            let year = years.value(i);
            let month = months.value(i);
            let day = days.value(i);

            if !(MIN_SPARK_YEAR..=MAX_SPARK_YEAR).contains(&year) {
                if self.ansi_mode {
                    return exec_err!(
                        "[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION] Invalid value for Year (valid values {MIN_SPARK_YEAR} - {MAX_SPARK_YEAR}): {year}"
                    );
                }
                builder.append_null();
                continue;
            }
            let Ok(month_u8) = u8::try_from(month) else {
                if self.ansi_mode {
                    return exec_err!(
                        "[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION] Invalid value for MonthOfYear (valid values 1 - 12): {month}"
                    );
                }
                builder.append_null();
                continue;
            };
            if !(1..=12).contains(&month_u8) {
                if self.ansi_mode {
                    return exec_err!(
                        "[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION] Invalid value for MonthOfYear (valid values 1 - 12): {month}"
                    );
                }
                builder.append_null();
                continue;
            }
            let Ok(day_u8) = u8::try_from(day) else {
                if self.ansi_mode {
                    return exec_err!(
                        "[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION] Invalid value for DayOfMonth (valid values 1 - 28/31): {day}"
                    );
                }
                builder.append_null();
                continue;
            };
            let Some(epoch_days) = days_from_civil(i64::from(year), month_u8, day_u8) else {
                if self.ansi_mode {
                    return exec_err!(
                        "[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION] Invalid date: {year}-{month:02}-{day:02}"
                    );
                }
                builder.append_null();
                continue;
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

pub(crate) fn finish_columnar(array: ArrayRef, all_scalars: bool) -> Result<ColumnarValue> {
    if all_scalars {
        Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
            &array, 0,
        )?))
    } else {
        Ok(ColumnarValue::Array(array))
    }
}

/// Returns `true` if a parameter coerced to Spark `IntegerType` (`Int32`) via `ImplicitCastInputTypes`
/// forces output nullability under `Cast.forceNullable` (`String` or `Float*`, or already nullable).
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

/// Returns `true` if a `sec`/`secs` parameter coerced to `Decimal(target_precision, 6)` via
/// `ImplicitCastInputTypes` forces output nullability under `Cast.canNullSafeCastToDecimal`.
pub(crate) fn decimal_sec_arg_forces_nullable(field: &Field, target_precision: u8) -> bool {
    let dt = field.data_type();
    if field.is_nullable() || dt.is_null() || unpacked_values_nullable(dt) {
        return true;
    }
    let leaf = unwrap_dictionary_and_ree(dt);
    match leaf {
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
            if *p <= target_precision && *s == 6 {
                false
            } else {
                (i16::from(target_precision) - 6) <= (i16::from(*p) - i16::from(*s))
            }
        }
        _ => true,
    }
}

pub(crate) fn unwrap_encoded_array(array: ArrayRef) -> Result<ArrayRef> {
    if matches!(
        array.data_type(),
        DataType::Dictionary(_, _) | DataType::RunEndEncoded(_, _)
    ) {
        let leaf = unwrap_dictionary_and_ree(array.data_type()).clone();
        Ok(arrow::compute::cast(&array, &leaf)?)
    } else {
        Ok(array)
    }
}

/// Coerces an argument column to `Int32Array` following Spark's `Cast(_, IntegerType, ansi_mode)`.
pub(crate) fn extract_int32_arg(
    col: &ColumnarValue,
    ansi_mode: bool,
    number_rows: usize,
) -> Result<Int32Array> {
    if matches!(col, ColumnarValue::Array(a) if a.data_type() == &DataType::Int32)
        || matches!(col, ColumnarValue::Scalar(ScalarValue::Int32(Some(_))))
    {
        return to_int32_array(col, "int", "constructor", number_rows);
    }
    let leaf = unwrap_dictionary_and_ree(&col.data_type()).clone();
    if leaf.is_string() {
        let acc = StringColumnAccessor::try_from_columnar(col, number_rows)?;
        let mut builder = PrimitiveBuilder::<Int32Type>::with_capacity(number_rows);
        for i in 0..number_rows {
            let Some(s) = acc.value_at(i) else {
                builder.append_null();
                continue;
            };
            if ansi_mode {
                let trimmed = s.trim_matches(|c: char| c <= ' ' || c == '\x7f');
                if trimmed.is_empty() {
                    return exec_err!(
                        "[CAST_INVALID_INPUT] The value '{s}' of the type \"STRING\" cannot be cast to \"INT\" because it is malformed."
                    );
                }
                match trimmed.parse::<i32>() {
                    Ok(v) => builder.append_value(v),
                    Err(_) => {
                        return exec_err!(
                            "[CAST_INVALID_INPUT] The value '{s}' of the type \"STRING\" cannot be cast to \"INT\" because it is malformed."
                        );
                    }
                }
            } else {
                match parse_spark_legacy_string_to_i64(s).and_then(|v| i32::try_from(v).ok()) {
                    Some(v) => builder.append_value(v),
                    None => builder.append_null(),
                }
            }
        }
        return Ok(builder.finish());
    }

    let array = unwrap_encoded_array(col.to_array(number_rows)?)?;
    match array.data_type() {
        DataType::Null => Ok(Int32Array::new_null(number_rows)),
        DataType::Int32 => Ok(array.as_primitive::<Int32Type>().clone()),
        DataType::Int8 => Ok(array.as_primitive::<Int8Type>().unary(i32::from)),
        DataType::Int16 => Ok(array.as_primitive::<Int16Type>().unary(i32::from)),
        DataType::UInt8 => Ok(array.as_primitive::<UInt8Type>().unary(i32::from)),
        DataType::UInt16 => Ok(array.as_primitive::<UInt16Type>().unary(i32::from)),
        DataType::Int64 => {
            convert_integral_to_i32(array.as_primitive::<Int64Type>(), "BIGINT", ansi_mode)
        }
        DataType::UInt32 => {
            convert_integral_to_i32(array.as_primitive::<UInt32Type>(), "UINT32", ansi_mode)
        }
        DataType::UInt64 => {
            convert_integral_to_i32(array.as_primitive::<UInt64Type>(), "UINT64", ansi_mode)
        }
        DataType::Float16 => convert_float_iter_to_i32(
            array
                .as_primitive::<Float16Type>()
                .iter()
                .map(|v| v.map(f64::from)),
            number_rows,
            ansi_mode,
        ),
        DataType::Float32 => convert_float_iter_to_i32(
            array
                .as_primitive::<Float32Type>()
                .iter()
                .map(|v| v.map(f64::from)),
            number_rows,
            ansi_mode,
        ),
        DataType::Float64 => convert_float_iter_to_i32(
            array.as_primitive::<Float64Type>().iter(),
            number_rows,
            ansi_mode,
        ),
        DataType::Decimal32(_, scale) => convert_decimal128_iter_to_i32(
            array
                .as_primitive::<Decimal32Type>()
                .iter()
                .map(|v| v.map(i128::from)),
            *scale,
            number_rows,
            ansi_mode,
        ),
        DataType::Decimal64(_, scale) => convert_decimal128_iter_to_i32(
            array
                .as_primitive::<Decimal64Type>()
                .iter()
                .map(|v| v.map(i128::from)),
            *scale,
            number_rows,
            ansi_mode,
        ),
        DataType::Decimal128(_, scale) => convert_decimal128_iter_to_i32(
            array.as_primitive::<Decimal128Type>().iter(),
            *scale,
            number_rows,
            ansi_mode,
        ),
        DataType::Decimal256(_, scale) => convert_decimal256_to_i32(
            array.as_primitive::<Decimal256Type>(),
            *scale,
            number_rows,
            ansi_mode,
        ),
        other => exec_err!("Unsupported integer parameter type: {other}"),
    }
}

fn convert_integral_to_i32<T>(
    arr: &PrimitiveArray<T>,
    type_name: &str,
    ansi_mode: bool,
) -> Result<Int32Array>
where
    T: arrow::datatypes::ArrowPrimitiveType,
    T::Native: Copy + std::fmt::Display,
    i32: TryFrom<T::Native>,
{
    let mut builder = PrimitiveBuilder::<Int32Type>::with_capacity(arr.len());
    for item in arr.iter() {
        let Some(v) = item else {
            builder.append_null();
            continue;
        };
        match i32::try_from(v) {
            Ok(val) => builder.append_value(val),
            Err(_) => {
                if ansi_mode {
                    return exec_err!(
                        "[CAST_OVERFLOW] The value {v} of the type \"{type_name}\" cannot be cast to \"INT\" due to an overflow."
                    );
                }
                builder.append_null();
            }
        }
    }
    Ok(builder.finish())
}

fn convert_float_iter_to_i32(
    iter: impl Iterator<Item = Option<f64>>,
    capacity: usize,
    ansi_mode: bool,
) -> Result<Int32Array> {
    let mut builder = PrimitiveBuilder::<Int32Type>::with_capacity(capacity);
    for item in iter {
        let Some(v) = item else {
            builder.append_null();
            continue;
        };
        let t = v.trunc();
        if t.is_finite() && (f64::from(i32::MIN)..=f64::from(i32::MAX)).contains(&t) {
            builder.append_value(t as i32);
        } else if ansi_mode {
            return exec_err!(
                "[CAST_OVERFLOW] The value {v} cannot be cast to \"INT\" due to an overflow."
            );
        } else {
            builder.append_null();
        }
    }
    Ok(builder.finish())
}

fn convert_decimal128_iter_to_i32(
    iter: impl Iterator<Item = Option<i128>>,
    scale: i8,
    capacity: usize,
    ansi_mode: bool,
) -> Result<Int32Array> {
    let mut builder = PrimitiveBuilder::<Int32Type>::with_capacity(capacity);
    for item in iter {
        let Some(unscaled) = item else {
            builder.append_null();
            continue;
        };
        let converted = if scale >= 0 {
            let exp = u32::from(scale.unsigned_abs());
            if exp > 38 {
                Some(0_i32)
            } else {
                10_i128
                    .checked_pow(exp)
                    .and_then(|div| unscaled.checked_div(div))
                    .and_then(|q| i32::try_from(q).ok())
            }
        } else {
            let exp = u32::from(scale.unsigned_abs());
            10_i128
                .checked_pow(exp)
                .and_then(|mul| unscaled.checked_mul(mul))
                .and_then(|p| i32::try_from(p).ok())
        };
        match converted {
            Some(v) => builder.append_value(v),
            None => {
                if ansi_mode {
                    return exec_err!(
                        "[CAST_OVERFLOW] Decimal value cannot be cast to \"INT\" due to an overflow."
                    );
                }
                builder.append_null();
            }
        }
    }
    Ok(builder.finish())
}

fn convert_decimal256_to_i32(
    arr: &PrimitiveArray<Decimal256Type>,
    scale: i8,
    capacity: usize,
    ansi_mode: bool,
) -> Result<Int32Array> {
    let mut builder = PrimitiveBuilder::<Int32Type>::with_capacity(capacity);
    let ten = i256::from_i128(10);
    for item in arr.iter() {
        let Some(unscaled) = item else {
            builder.append_null();
            continue;
        };
        let converted = if scale >= 0 {
            let exp = u32::from(scale.unsigned_abs());
            if exp > 76 {
                Some(0_i32)
            } else {
                ten.pow_checked(exp)
                    .ok()
                    .and_then(|div| unscaled.checked_div(div))
                    .and_then(|q| q.to_i128())
                    .and_then(|q| i32::try_from(q).ok())
            }
        } else {
            let exp = u32::from(scale.unsigned_abs());
            ten.pow_checked(exp)
                .ok()
                .and_then(|mul| unscaled.checked_mul(mul))
                .and_then(|p| p.to_i128())
                .and_then(|p| i32::try_from(p).ok())
        };
        match converted {
            Some(v) => builder.append_value(v),
            None => {
                if ansi_mode {
                    return exec_err!(
                        "[CAST_OVERFLOW] Decimal value cannot be cast to \"INT\" due to an overflow."
                    );
                }
                builder.append_null();
            }
        }
    }
    Ok(builder.finish())
}

#[derive(Debug, Clone, Copy)]
enum DecimalStringError {
    Malformed,
    Overflow,
}

fn parse_spark_string_to_decimal_scale6(
    raw: &str,
    max_unscaled: i128,
) -> std::result::Result<i128, DecimalStringError> {
    let trimmed = raw.trim_matches(|c: char| c <= ' ' || c == '\x7f');
    if trimmed.is_empty() {
        return Err(DecimalStringError::Malformed);
    }
    let (negative, rest) = if let Some(s) = trimmed.strip_prefix('-') {
        (true, s)
    } else if let Some(s) = trimmed.strip_prefix('+') {
        (false, s)
    } else {
        (false, trimmed)
    };
    if rest.is_empty() {
        return Err(DecimalStringError::Malformed);
    }
    let (mantissa, exp_opt) = match rest.find(['e', 'E']) {
        Some(idx) => {
            let (m, e_part) = rest.split_at(idx);
            let e_str = e_part.get(1..).unwrap_or("");
            (m, Some(e_str))
        }
        None => (rest, None),
    };
    let (int_part, frac_part) = match mantissa.split_once('.') {
        Some((i, f)) => {
            if f.contains('.') {
                return Err(DecimalStringError::Malformed);
            }
            (i, f)
        }
        None => (mantissa, ""),
    };
    if int_part.is_empty() && frac_part.is_empty() {
        return Err(DecimalStringError::Malformed);
    }
    if !int_part
        .bytes()
        .chain(frac_part.bytes())
        .all(|b| b.is_ascii_digit())
    {
        return Err(DecimalStringError::Malformed);
    }

    let mut digits: Vec<u8> = int_part
        .bytes()
        .chain(frac_part.bytes())
        .skip_while(|&b| b == b'0')
        .collect();

    let exponent: i32 = if let Some(e_str) = exp_opt {
        let e_digits = e_str.strip_prefix(['+', '-']).unwrap_or(e_str);
        if e_digits.is_empty() || !e_digits.bytes().all(|b| b.is_ascii_digit()) {
            return Err(DecimalStringError::Malformed);
        }
        match e_str.parse::<i32>() {
            Ok(exp) => exp,
            Err(_) if digits.is_empty() || e_str.starts_with('-') => return Ok(0),
            Err(_) => return Err(DecimalStringError::Overflow),
        }
    } else {
        0
    };

    if digits.is_empty() {
        return Ok(0);
    }

    let frac_len = i32::try_from(frac_part.len()).map_err(|_| DecimalStringError::Overflow)?;
    // Value = (int_part || frac_part) * 10^(exponent - frac_len).
    // Target unscaled at scale 6 = Value * 10^6 = digits * 10^(exponent - frac_len + 6).
    let shift = match exponent
        .checked_sub(frac_len)
        .and_then(|v| v.checked_add(6))
    {
        Some(s) => s,
        None if exponent < 0 => return Ok(0),
        None => return Err(DecimalStringError::Overflow),
    };

    let unscaled_mag: i128 = if shift >= 0 {
        let shift_usize = usize::try_from(shift).map_err(|_| DecimalStringError::Overflow)?;
        if digits.len().saturating_add(shift_usize) > 25 {
            return Err(DecimalStringError::Overflow);
        }
        let mut acc: i128 = 0;
        for &b in &digits {
            acc = acc
                .checked_mul(10)
                .and_then(|v| v.checked_add(i128::from(b - b'0')))
                .ok_or(DecimalStringError::Overflow)?;
        }
        for _ in 0..shift_usize {
            acc = acc.checked_mul(10).ok_or(DecimalStringError::Overflow)?;
            if acc > max_unscaled {
                return Err(DecimalStringError::Overflow);
            }
        }
        acc
    } else {
        let drop =
            usize::try_from(shift.unsigned_abs()).map_err(|_| DecimalStringError::Overflow)?;
        if drop > digits.len() {
            // Even the first non-zero digit is below 0.5 * 10^-6 -> rounds to 0.
            return Ok(0);
        }
        let keep = digits.len() - drop;
        if keep > 25 {
            return Err(DecimalStringError::Overflow);
        }
        let round_up = digits.get(keep).is_some_and(|&d| d >= b'5');
        digits.truncate(keep);
        let mut acc: i128 = 0;
        for &b in &digits {
            acc = acc
                .checked_mul(10)
                .and_then(|v| v.checked_add(i128::from(b - b'0')))
                .ok_or(DecimalStringError::Overflow)?;
        }
        if round_up {
            acc = acc.checked_add(1).ok_or(DecimalStringError::Overflow)?;
        }
        acc
    };

    if unscaled_mag > max_unscaled {
        return Err(DecimalStringError::Overflow);
    }
    Ok(if negative {
        -unscaled_mag
    } else {
        unscaled_mag
    })
}

/// Coerces a `sec` / `secs` column to `Decimal128(target_precision, 6)` with `ROUND_HALF_UP`.
pub(crate) fn extract_decimal_sec_arg(
    col: &ColumnarValue,
    target_precision: u8,
    ansi_mode: bool,
    number_rows: usize,
) -> Result<Decimal128Array> {
    let Some(&max_unscaled) =
        Decimal128Type::MAX_FOR_EACH_PRECISION.get(usize::from(target_precision))
    else {
        return internal_err!("invalid decimal precision: {target_precision}");
    };
    if matches!(
        col,
        ColumnarValue::Array(a)
            if matches!(a.data_type(), DataType::Decimal128(p, 6) if *p <= target_precision)
    ) || matches!(
        col,
        ColumnarValue::Scalar(ScalarValue::Decimal128(Some(_), p, 6)) if *p <= target_precision
    ) {
        return Ok(to_decimal128_array(col, "sec", "constructor", number_rows)?
            .with_precision_and_scale(target_precision, 6)?);
    }
    let leaf = unwrap_dictionary_and_ree(&col.data_type()).clone();
    if leaf.is_string() {
        let acc = StringColumnAccessor::try_from_columnar(col, number_rows)?;
        let mut builder = PrimitiveBuilder::<Decimal128Type>::with_capacity(number_rows);
        for i in 0..number_rows {
            let Some(s) = acc.value_at(i) else {
                builder.append_null();
                continue;
            };
            match parse_spark_string_to_decimal_scale6(s, max_unscaled) {
                Ok(v) => builder.append_value(v),
                Err(DecimalStringError::Malformed) => {
                    if ansi_mode {
                        return exec_err!(
                            "[CAST_INVALID_INPUT] The value '{s}' of the type \"STRING\" cannot be cast to \"DECIMAL({target_precision}, 6)\" because it is malformed."
                        );
                    }
                    builder.append_null();
                }
                Err(DecimalStringError::Overflow) => {
                    if ansi_mode {
                        return exec_err!(
                            "[NUMERIC_VALUE_OUT_OF_RANGE.WITH_SUGGESTION] {s} cannot be represented as Decimal({target_precision}, 6)."
                        );
                    }
                    builder.append_null();
                }
            }
        }
        return Ok(builder
            .finish()
            .with_precision_and_scale(target_precision, 6)?);
    }

    let array = unwrap_encoded_array(col.to_array(number_rows)?)?;
    match array.data_type() {
        DataType::Null => {
            Ok(Decimal128Array::new_null(number_rows)
                .with_precision_and_scale(target_precision, 6)?)
        }
        DataType::Decimal128(p, 6) if *p <= target_precision => Ok(array
            .as_primitive::<Decimal128Type>()
            .clone()
            .with_precision_and_scale(target_precision, 6)?),
        DataType::Float16 | DataType::Float32 | DataType::Float64 => {
            let float_arr = if matches!(array.data_type(), DataType::Float16) {
                arrow::compute::cast(&array, &DataType::Float32)?
            } else {
                array
            };
            let udf = FloatToDecimal::new(target_precision, 6, !ansi_mode);
            let out = udf.invoke_with_args(ScalarFunctionArgs {
                args: vec![ColumnarValue::Array(float_arr)],
                arg_fields: vec![Arc::new(Field::new("sec", DataType::Float64, true))],
                number_rows,
                return_field: Arc::new(Field::new(
                    "sec",
                    DataType::Decimal128(target_precision, 6),
                    true,
                )),
                config_options: Arc::default(),
            })?;
            let out_arr = out.to_array(number_rows)?;
            Ok(out_arr.as_primitive::<Decimal128Type>().clone())
        }
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64
        | DataType::Decimal32(_, _)
        | DataType::Decimal64(_, _)
        | DataType::Decimal128(_, _)
        | DataType::Decimal256(_, _) => {
            let target = DataType::Decimal128(target_precision, 6);
            let opts = CastOptions {
                safe: !ansi_mode,
                format_options: Default::default(),
            };
            let casted = cast_with_options(&array, &target, &opts).map_err(|e| {
                datafusion_common::exec_datafusion_err!(
                    "[NUMERIC_VALUE_OUT_OF_RANGE.WITH_SUGGESTION] Value cannot be represented as Decimal({target_precision}, 6): {e}"
                )
            })?;
            Ok(casted.as_primitive::<Decimal128Type>().clone())
        }
        other => exec_err!("Unsupported decimal seconds parameter type: {other}"),
    }
}
