// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use arrow::array::{
    Array, ArrayRef, ArrowPrimitiveType, AsArray, Decimal32Builder, Decimal64Builder,
    Decimal128Builder, Decimal256Builder, PrimitiveArray, PrimitiveBuilder,
    TimestampMicrosecondBuilder, TimestampMillisecondBuilder, TimestampNanosecondBuilder,
    TimestampSecondBuilder, new_null_array,
};
use arrow::datatypes::{
    DataType, Field, FieldRef, Float16Type, Float32Type, Float64Type, Int8Type, Int16Type,
    Int32Type, Int64Type, Time32MillisecondType, Time32SecondType, Time64MicrosecondType,
    Time64NanosecondType, TimeUnit, TimestampMicrosecondType, TimestampMillisecondType,
    TimestampNanosecondType, TimestampSecondType, UInt8Type, UInt16Type, UInt32Type, UInt64Type,
    i256,
};
use datafusion_common::config::ConfigOptions;
use datafusion_common::{Result, ScalarValue, exec_datafusion_err, exec_err, internal_err};
use datafusion_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion_expr::{
    ColumnarValue, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    Volatility,
};
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common_datafusion::data_type::{unpacked_values_nullable, unwrap_dictionary_and_ree};
use sail_common_datafusion::session::time_zone::session_spark_time_zone;

use crate::error::{invalid_arg_count_exec_err, unsupported_data_type_exec_err};
use crate::scalar::datetime::utils::exec::local_date_for_utc_micros;

fn unit_scale(unit: TimeUnit) -> (i64, f64, i32) {
    match unit {
        TimeUnit::Second => (1, 1.0, 0),
        TimeUnit::Millisecond => (1_000, 1_000.0, 3),
        TimeUnit::Microsecond => (1_000_000, 1_000_000.0, 6),
        TimeUnit::Nanosecond => (1_000_000_000, 1_000_000_000.0, 9),
    }
}

fn system_now_utc_micros() -> i64 {
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(d) => i64::try_from(d.as_micros()).unwrap_or(i64::MAX),
        Err(e) => {
            let neg = i128::try_from(e.duration().as_micros()).unwrap_or(0);
            i64::try_from(-neg).unwrap_or(i64::MIN)
        }
    }
}

fn pow10_i256(exp: u32) -> Option<i256> {
    let ten = i256::from_i128(10);
    let mut acc = i256::ONE;
    for _ in 0..exp {
        acc = acc.checked_mul(ten)?;
    }
    Some(acc)
}

/// Rescales `ticks * 10^(-src_scale)` to a signed integer at `target_scale` with
/// `ROUND_HALF_UP` (half away from zero) and verifies `|result| < 10^precision`.
fn rescale_ticks_to_decimal_i128(
    ticks: i64,
    src_scale: i32,
    precision: u8,
    target_scale: i8,
) -> Option<i128> {
    if precision == 0 || precision > 38 {
        return None;
    }
    let wide = i128::from(ticks);
    if wide == 0 {
        return Some(0);
    }
    let neg = wide < 0;
    let abs_val = wide.abs();
    let shift = i32::from(target_scale) - src_scale;
    let scaled_abs = if shift == 0 {
        abs_val
    } else if shift > 0 {
        let exp = u32::try_from(shift).ok()?;
        let mul = 10_i128.checked_pow(exp)?;
        abs_val.checked_mul(mul)?
    } else {
        let down_exp = u32::try_from(-shift).ok()?;
        if down_exp >= 38 {
            0
        } else {
            let div = 10_i128.checked_pow(down_exp)?;
            let q = abs_val / div;
            let r = abs_val % div;
            if r.saturating_mul(2) >= div {
                q.checked_add(1)?
            } else {
                q
            }
        }
    };
    let max_excl = 10_i128.checked_pow(u32::from(precision))?;
    if scaled_abs >= max_excl {
        return None;
    }
    if neg {
        scaled_abs.checked_neg()
    } else {
        Some(scaled_abs)
    }
}

/// Rescales `ticks * 10^(-src_scale)` directly in `i256` to `Decimal256(precision, target_scale)`
/// with `ROUND_HALF_UP` so high-scale `Decimal256(76, s >= 45)` values never falsely overflow `i128`.
fn rescale_ticks_to_decimal_i256(
    ticks: i64,
    src_scale: i32,
    precision: u8,
    target_scale: i8,
) -> Option<i256> {
    if precision == 0 || precision > 76 {
        return None;
    }
    let wide = i128::from(ticks);
    if wide == 0 {
        return Some(i256::ZERO);
    }
    let neg = wide < 0;
    let abs_val = wide.abs();
    let shift = i32::from(target_scale) - src_scale;
    let scaled_abs = if shift == 0 {
        i256::from_i128(abs_val)
    } else if shift > 0 {
        let exp = u32::try_from(shift).ok()?;
        let mul = pow10_i256(exp)?;
        i256::from_i128(abs_val).checked_mul(mul)?
    } else {
        let down_exp = u32::try_from(-shift).ok()?;
        if down_exp >= 38 {
            i256::ZERO
        } else {
            let div = 10_i128.checked_pow(down_exp)?;
            let q = abs_val / div;
            let r = abs_val % div;
            let rounded = if r.saturating_mul(2) >= div {
                q.checked_add(1)?
            } else {
                q
            };
            i256::from_i128(rounded)
        }
    };
    let max_excl = pow10_i256(u32::from(precision))?;
    if scaled_abs >= max_excl {
        return None;
    }
    if neg {
        scaled_abs.checked_neg()
    } else {
        Some(scaled_abs)
    }
}

fn ticks_to_integer_array<Out>(
    ticks: &[Option<i64>],
    factor: i64,
    source_type_label: &str,
    target_type: &DataType,
    null_on_error: bool,
) -> Result<ArrayRef>
where
    Out: ArrowPrimitiveType,
    Out::Native: TryFrom<i64>,
{
    let mut builder = PrimitiveBuilder::<Out>::with_capacity(ticks.len());
    for opt in ticks {
        let Some(t) = *opt else {
            builder.append_null();
            continue;
        };
        let secs = t.div_euclid(factor);
        match Out::Native::try_from(secs) {
            Ok(v) => builder.append_value(v),
            Err(_) if null_on_error => builder.append_null(),
            Err(_) => {
                return exec_err!(
                    "[CAST_OVERFLOW] The value {t} of the type \"{source_type_label}\" cannot be cast to \"{target_type}\" due to an overflow."
                );
            }
        }
    }
    Ok(Arc::new(builder.finish()))
}

fn ticks_to_decimal_array(
    ticks: &[Option<i64>],
    src_scale: i32,
    target_type: &DataType,
    null_on_error: bool,
) -> Result<ArrayRef> {
    match *target_type {
        DataType::Decimal32(p, s) => {
            let mut builder = Decimal32Builder::with_capacity(ticks.len());
            for opt in ticks {
                let Some(t) = *opt else {
                    builder.append_null();
                    continue;
                };
                match rescale_ticks_to_decimal_i128(t, src_scale, p, s)
                    .and_then(|v| i32::try_from(v).ok())
                {
                    Some(v) => builder.append_value(v),
                    None if null_on_error => builder.append_null(),
                    None => {
                        return exec_err!(
                            "[NUMERIC_VALUE_OUT_OF_RANGE] {t} cannot be represented as Decimal({p}, {s})."
                        );
                    }
                }
            }
            Ok(Arc::new(builder.finish().with_precision_and_scale(p, s)?))
        }
        DataType::Decimal64(p, s) => {
            let mut builder = Decimal64Builder::with_capacity(ticks.len());
            for opt in ticks {
                let Some(t) = *opt else {
                    builder.append_null();
                    continue;
                };
                match rescale_ticks_to_decimal_i128(t, src_scale, p, s)
                    .and_then(|v| i64::try_from(v).ok())
                {
                    Some(v) => builder.append_value(v),
                    None if null_on_error => builder.append_null(),
                    None => {
                        return exec_err!(
                            "[NUMERIC_VALUE_OUT_OF_RANGE] {t} cannot be represented as Decimal({p}, {s})."
                        );
                    }
                }
            }
            Ok(Arc::new(builder.finish().with_precision_and_scale(p, s)?))
        }
        DataType::Decimal128(p, s) => {
            let mut builder = Decimal128Builder::with_capacity(ticks.len());
            for opt in ticks {
                let Some(t) = *opt else {
                    builder.append_null();
                    continue;
                };
                match rescale_ticks_to_decimal_i128(t, src_scale, p, s) {
                    Some(v) => builder.append_value(v),
                    None if null_on_error => builder.append_null(),
                    None => {
                        return exec_err!(
                            "[NUMERIC_VALUE_OUT_OF_RANGE] {t} cannot be represented as Decimal({p}, {s})."
                        );
                    }
                }
            }
            Ok(Arc::new(builder.finish().with_precision_and_scale(p, s)?))
        }
        DataType::Decimal256(p, s) => {
            let mut builder = Decimal256Builder::with_capacity(ticks.len());
            for opt in ticks {
                let Some(t) = *opt else {
                    builder.append_null();
                    continue;
                };
                match rescale_ticks_to_decimal_i256(t, src_scale, p, s) {
                    Some(v) => builder.append_value(v),
                    None if null_on_error => builder.append_null(),
                    None => {
                        return exec_err!(
                            "[NUMERIC_VALUE_OUT_OF_RANGE] {t} cannot be represented as Decimal({p}, {s})."
                        );
                    }
                }
            }
            Ok(Arc::new(builder.finish().with_precision_and_scale(p, s)?))
        }
        ref other => internal_err!("unexpected non-decimal target type: {other}"),
    }
}

fn collect_i64_ticks<T>(arr: &PrimitiveArray<T>) -> Vec<Option<i64>>
where
    T: ArrowPrimitiveType,
    T::Native: Into<i64>,
{
    let mut out = Vec::with_capacity(arr.len());
    for i in 0..arr.len() {
        if arr.is_null(i) {
            out.push(None);
        } else {
            out.push(Some(arr.value(i).into()));
        }
    }
    out
}

/// Spark-compatible `CAST` / `TRY_CAST` from `TIMESTAMP_LTZ` to numeric/decimal types (`tag 110`).
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct TimestampToNumeric {
    target_type: DataType,
    ansi_mode: bool,
    is_try: bool,
    signature: Signature,
}

impl TimestampToNumeric {
    pub fn new(target_type: DataType, ansi_mode: bool, is_try: bool) -> Self {
        Self {
            target_type,
            ansi_mode,
            is_try,
            signature: Signature::any(1, Volatility::Immutable),
        }
    }

    pub fn target_type(&self) -> &DataType {
        &self.target_type
    }

    pub fn ansi_mode(&self) -> bool {
        self.ansi_mode
    }

    pub fn is_try(&self) -> bool {
        self.is_try
    }

    pub fn null_on_error(&self) -> bool {
        self.is_try || !self.ansi_mode
    }
}

impl ScalarUDFImpl for TimestampToNumeric {
    fn name(&self) -> &str {
        "spark_timestamp_to_numeric"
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
        let nullable = args
            .arg_fields
            .first()
            .is_none_or(|f| f.is_nullable() || unpacked_values_nullable(f.data_type()))
            || self.is_try
            || !matches!(
                self.target_type,
                DataType::Int64 | DataType::Float16 | DataType::Float32 | DataType::Float64
            );
        Ok(Arc::new(Field::new(
            self.name(),
            self.target_type.clone(),
            nullable,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [arg] = args.args.as_slice() else {
            return Err(invalid_arg_count_exec_err(
                self.name(),
                (1, 1),
                args.args.len(),
            ));
        };
        let is_scalar = matches!(arg, ColumnarValue::Scalar(_));
        let rows = if is_scalar { 1 } else { args.number_rows };
        let leaf_dt = unwrap_dictionary_and_ree(&arg.data_type()).clone();
        let arr = arg.to_array(rows)?;
        let unpacked = if &leaf_dt != arr.data_type() {
            arrow::compute::cast(arr.as_ref(), &leaf_dt)?
        } else {
            arr
        };

        let out_arr: ArrayRef = match &leaf_dt {
            DataType::Null => new_null_array(&self.target_type, unpacked.len()),
            DataType::Timestamp(_, None) => {
                return exec_err!(
                    "[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION] Cannot cast TIMESTAMP_NTZ to {}",
                    self.target_type
                );
            }
            DataType::Timestamp(unit, Some(_)) => {
                let (factor, factor_f64, src_scale) = unit_scale(*unit);
                let ticks = match unit {
                    TimeUnit::Second => {
                        let a = unpacked
                            .as_primitive_opt::<TimestampSecondType>()
                            .ok_or_else(|| exec_datafusion_err!("expected Timestamp(Second)"))?;
                        collect_i64_ticks(a)
                    }
                    TimeUnit::Millisecond => {
                        let a = unpacked
                            .as_primitive_opt::<TimestampMillisecondType>()
                            .ok_or_else(|| {
                                exec_datafusion_err!("expected Timestamp(Millisecond)")
                            })?;
                        collect_i64_ticks(a)
                    }
                    TimeUnit::Microsecond => {
                        let a = unpacked
                            .as_primitive_opt::<TimestampMicrosecondType>()
                            .ok_or_else(|| {
                                exec_datafusion_err!("expected Timestamp(Microsecond)")
                            })?;
                        collect_i64_ticks(a)
                    }
                    TimeUnit::Nanosecond => {
                        let a = unpacked
                            .as_primitive_opt::<TimestampNanosecondType>()
                            .ok_or_else(|| {
                                exec_datafusion_err!("expected Timestamp(Nanosecond)")
                            })?;
                        collect_i64_ticks(a)
                    }
                };
                let null_on_error = self.null_on_error();
                match &self.target_type {
                    DataType::Int8 => ticks_to_integer_array::<Int8Type>(
                        &ticks,
                        factor,
                        "TIMESTAMP",
                        &self.target_type,
                        null_on_error,
                    )?,
                    DataType::Int16 => ticks_to_integer_array::<Int16Type>(
                        &ticks,
                        factor,
                        "TIMESTAMP",
                        &self.target_type,
                        null_on_error,
                    )?,
                    DataType::Int32 => ticks_to_integer_array::<Int32Type>(
                        &ticks,
                        factor,
                        "TIMESTAMP",
                        &self.target_type,
                        null_on_error,
                    )?,
                    DataType::Int64 => ticks_to_integer_array::<Int64Type>(
                        &ticks,
                        factor,
                        "TIMESTAMP",
                        &self.target_type,
                        null_on_error,
                    )?,
                    DataType::UInt8 => ticks_to_integer_array::<UInt8Type>(
                        &ticks,
                        factor,
                        "TIMESTAMP",
                        &self.target_type,
                        null_on_error,
                    )?,
                    DataType::UInt16 => ticks_to_integer_array::<UInt16Type>(
                        &ticks,
                        factor,
                        "TIMESTAMP",
                        &self.target_type,
                        null_on_error,
                    )?,
                    DataType::UInt32 => ticks_to_integer_array::<UInt32Type>(
                        &ticks,
                        factor,
                        "TIMESTAMP",
                        &self.target_type,
                        null_on_error,
                    )?,
                    DataType::UInt64 => ticks_to_integer_array::<UInt64Type>(
                        &ticks,
                        factor,
                        "TIMESTAMP",
                        &self.target_type,
                        null_on_error,
                    )?,
                    DataType::Float16 => {
                        let mut b = PrimitiveBuilder::<Float16Type>::with_capacity(ticks.len());
                        for opt in &ticks {
                            match *opt {
                                Some(t) => b.append_value(
                                    <Float16Type as ArrowPrimitiveType>::Native::from_f64(
                                        (t as f64) / factor_f64,
                                    ),
                                ),
                                None => b.append_null(),
                            }
                        }
                        Arc::new(b.finish())
                    }
                    DataType::Float32 => {
                        let mut b = PrimitiveBuilder::<Float32Type>::with_capacity(ticks.len());
                        for opt in &ticks {
                            match *opt {
                                Some(t) => b.append_value(((t as f64) / factor_f64) as f32),
                                None => b.append_null(),
                            }
                        }
                        Arc::new(b.finish())
                    }
                    DataType::Float64 => {
                        let mut b = PrimitiveBuilder::<Float64Type>::with_capacity(ticks.len());
                        for opt in &ticks {
                            match *opt {
                                Some(t) => b.append_value((t as f64) / factor_f64),
                                None => b.append_null(),
                            }
                        }
                        Arc::new(b.finish())
                    }
                    DataType::Decimal32(..)
                    | DataType::Decimal64(..)
                    | DataType::Decimal128(..)
                    | DataType::Decimal256(..) => {
                        ticks_to_decimal_array(&ticks, src_scale, &self.target_type, null_on_error)?
                    }
                    other => {
                        return Err(unsupported_data_type_exec_err(
                            self.name(),
                            "numeric or decimal target",
                            other,
                        ));
                    }
                }
            }
            other => {
                return Err(unsupported_data_type_exec_err(
                    self.name(),
                    "TIMESTAMP_LTZ",
                    other,
                ));
            }
        };

        if is_scalar {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                out_arr.as_ref(),
                0,
            )?))
        } else {
            Ok(ColumnarValue::Array(out_arr))
        }
    }
}

/// Spark-compatible `CAST` / `TRY_CAST` from `TIME` to integral/decimal types (`tag 111`).
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct TimeToNumeric {
    target_type: DataType,
    ansi_mode: bool,
    is_try: bool,
    signature: Signature,
}

impl TimeToNumeric {
    pub fn new(target_type: DataType, ansi_mode: bool, is_try: bool) -> Self {
        Self {
            target_type,
            ansi_mode,
            is_try,
            signature: Signature::any(1, Volatility::Immutable),
        }
    }

    pub fn target_type(&self) -> &DataType {
        &self.target_type
    }

    pub fn ansi_mode(&self) -> bool {
        self.ansi_mode
    }

    pub fn is_try(&self) -> bool {
        self.is_try
    }

    pub fn null_on_error(&self) -> bool {
        self.is_try || !self.ansi_mode
    }
}

impl ScalarUDFImpl for TimeToNumeric {
    fn name(&self) -> &str {
        "spark_time_to_numeric"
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
        let nullable = args
            .arg_fields
            .first()
            .is_none_or(|f| f.is_nullable() || unpacked_values_nullable(f.data_type()))
            || self.is_try
            || (!self.ansi_mode && matches!(self.target_type, DataType::UInt32 | DataType::UInt64))
            || matches!(
                self.target_type,
                DataType::Int8 | DataType::Int16 | DataType::UInt8 | DataType::UInt16
            )
            || matches!(
                self.target_type,
                DataType::Decimal32(..)
                    | DataType::Decimal64(..)
                    | DataType::Decimal128(..)
                    | DataType::Decimal256(..)
            );
        Ok(Arc::new(Field::new(
            self.name(),
            self.target_type.clone(),
            nullable,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [arg] = args.args.as_slice() else {
            return Err(invalid_arg_count_exec_err(
                self.name(),
                (1, 1),
                args.args.len(),
            ));
        };
        let is_scalar = matches!(arg, ColumnarValue::Scalar(_));
        let rows = if is_scalar { 1 } else { args.number_rows };
        let leaf_dt = unwrap_dictionary_and_ree(&arg.data_type()).clone();
        let arr = arg.to_array(rows)?;
        let unpacked = if &leaf_dt != arr.data_type() {
            arrow::compute::cast(arr.as_ref(), &leaf_dt)?
        } else {
            arr
        };

        let out_arr: ArrayRef = match &leaf_dt {
            DataType::Null => new_null_array(&self.target_type, unpacked.len()),
            DataType::Time32(unit) | DataType::Time64(unit) => {
                let (factor, _, src_scale) = unit_scale(*unit);
                let ticks = match (&leaf_dt, unit) {
                    (DataType::Time32(TimeUnit::Second), _) => {
                        let a = unpacked
                            .as_primitive_opt::<Time32SecondType>()
                            .ok_or_else(|| exec_datafusion_err!("expected Time32(Second)"))?;
                        collect_i64_ticks(a)
                    }
                    (DataType::Time32(TimeUnit::Millisecond), _) => {
                        let a = unpacked
                            .as_primitive_opt::<Time32MillisecondType>()
                            .ok_or_else(|| exec_datafusion_err!("expected Time32(Millisecond)"))?;
                        collect_i64_ticks(a)
                    }
                    (DataType::Time64(TimeUnit::Microsecond), _) => {
                        let a = unpacked
                            .as_primitive_opt::<Time64MicrosecondType>()
                            .ok_or_else(|| exec_datafusion_err!("expected Time64(Microsecond)"))?;
                        collect_i64_ticks(a)
                    }
                    (DataType::Time64(TimeUnit::Nanosecond), _) => {
                        let a = unpacked
                            .as_primitive_opt::<Time64NanosecondType>()
                            .ok_or_else(|| exec_datafusion_err!("expected Time64(Nanosecond)"))?;
                        collect_i64_ticks(a)
                    }
                    (other, _) => {
                        return Err(unsupported_data_type_exec_err(self.name(), "TIME", other));
                    }
                };
                let null_on_error = self.null_on_error();
                match &self.target_type {
                    DataType::Int8 => ticks_to_integer_array::<Int8Type>(
                        &ticks,
                        factor,
                        "TIME",
                        &self.target_type,
                        null_on_error,
                    )?,
                    DataType::Int16 => ticks_to_integer_array::<Int16Type>(
                        &ticks,
                        factor,
                        "TIME",
                        &self.target_type,
                        null_on_error,
                    )?,
                    DataType::Int32 => ticks_to_integer_array::<Int32Type>(
                        &ticks,
                        factor,
                        "TIME",
                        &self.target_type,
                        null_on_error,
                    )?,
                    DataType::Int64 => ticks_to_integer_array::<Int64Type>(
                        &ticks,
                        factor,
                        "TIME",
                        &self.target_type,
                        null_on_error,
                    )?,
                    DataType::UInt8 => ticks_to_integer_array::<UInt8Type>(
                        &ticks,
                        factor,
                        "TIME",
                        &self.target_type,
                        null_on_error,
                    )?,
                    DataType::UInt16 => ticks_to_integer_array::<UInt16Type>(
                        &ticks,
                        factor,
                        "TIME",
                        &self.target_type,
                        null_on_error,
                    )?,
                    DataType::UInt32 => ticks_to_integer_array::<UInt32Type>(
                        &ticks,
                        factor,
                        "TIME",
                        &self.target_type,
                        null_on_error,
                    )?,
                    DataType::UInt64 => ticks_to_integer_array::<UInt64Type>(
                        &ticks,
                        factor,
                        "TIME",
                        &self.target_type,
                        null_on_error,
                    )?,
                    DataType::Decimal32(..)
                    | DataType::Decimal64(..)
                    | DataType::Decimal128(..)
                    | DataType::Decimal256(..) => {
                        ticks_to_decimal_array(&ticks, src_scale, &self.target_type, null_on_error)?
                    }
                    DataType::Float16 | DataType::Float32 | DataType::Float64 => {
                        return exec_err!(
                            "[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION] Cannot cast TIME to {}",
                            self.target_type
                        );
                    }
                    other => {
                        return Err(unsupported_data_type_exec_err(
                            self.name(),
                            "integral or decimal target",
                            other,
                        ));
                    }
                }
            }
            other => {
                return Err(unsupported_data_type_exec_err(self.name(), "TIME", other));
            }
        };

        if is_scalar {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                out_arr.as_ref(),
                0,
            )?))
        } else {
            Ok(ColumnarValue::Array(out_arr))
        }
    }
}

/// Spark-compatible `CAST` / `TRY_CAST` from `TIME` to `TIMESTAMP_LTZ` / `TIMESTAMP_NTZ` (`tag 112`).
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct TimeToTimestamp {
    timezone: Option<Arc<str>>,
    is_ltz: bool,
    precision: u8,
    current_date_days: Option<i32>,
    signature: Signature,
}

impl TimeToTimestamp {
    pub fn new(timezone: Option<Arc<str>>, is_ltz: bool, precision: u8) -> Self {
        Self {
            timezone,
            is_ltz,
            precision,
            current_date_days: None,
            signature: Signature::any(1, Volatility::Stable),
        }
    }

    pub fn with_current_date_days(mut self, current_date_days: Option<i32>) -> Self {
        self.current_date_days = current_date_days;
        self
    }

    pub fn timezone(&self) -> Option<&str> {
        self.timezone.as_deref()
    }

    pub fn timezone_arc(&self) -> Option<&Arc<str>> {
        self.timezone.as_ref()
    }

    pub fn is_ltz(&self) -> bool {
        self.is_ltz
    }

    pub fn precision(&self) -> u8 {
        self.precision
    }

    pub fn current_date_days(&self) -> Option<i32> {
        self.current_date_days
    }

    fn output_unit(&self) -> TimeUnit {
        match self.precision {
            0 => TimeUnit::Second,
            1..=3 => TimeUnit::Millisecond,
            4..=6 => TimeUnit::Microsecond,
            _ => TimeUnit::Nanosecond,
        }
    }

    fn output_data_type(&self) -> DataType {
        DataType::Timestamp(self.output_unit(), self.is_ltz.then(|| Arc::from("UTC")))
    }

    fn resolve_spark_tz(&self, config: &ConfigOptions) -> Result<SparkTimeZone> {
        match &self.timezone {
            Some(tz) => SparkTimeZone::parse(tz).map_err(|e| exec_datafusion_err!("{e}")),
            None => Ok(session_spark_time_zone(config)),
        }
    }
}

impl ScalarUDFImpl for TimeToTimestamp {
    fn name(&self) -> &str {
        "spark_time_to_timestamp"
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
        let nullable = args
            .arg_fields
            .first()
            .is_none_or(|f| f.is_nullable() || unpacked_values_nullable(f.data_type()));
        Ok(Arc::new(Field::new(
            self.name(),
            self.output_data_type(),
            nullable,
        )))
    }

    fn simplify(&self, args: Vec<Expr>, info: &SimplifyContext) -> Result<ExprSimplifyResult> {
        if self.current_date_days.is_none() {
            let [arg] = args.as_slice() else {
                return Ok(ExprSimplifyResult::Original(args));
            };
            let spark_tz = self.resolve_spark_tz(info.config_options())?;
            let now_utc_micros = info
                .query_execution_start_time()
                .unwrap_or_else(chrono::Utc::now)
                .timestamp_micros();
            let days = local_date_for_utc_micros(now_utc_micros, &spark_tz);
            let seeded = TimeToTimestamp::new(self.timezone.clone(), self.is_ltz, self.precision)
                .with_current_date_days(Some(days));
            return Ok(ExprSimplifyResult::Simplified(
                ScalarUDF::from(seeded).call(vec![arg.clone()]),
            ));
        }
        Ok(ExprSimplifyResult::Original(args))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [arg] = args.args.as_slice() else {
            return Err(invalid_arg_count_exec_err(
                self.name(),
                (1, 1),
                args.args.len(),
            ));
        };
        let is_scalar = matches!(arg, ColumnarValue::Scalar(_));
        let rows = if is_scalar { 1 } else { args.number_rows };
        let leaf_dt = unwrap_dictionary_and_ree(&arg.data_type()).clone();
        let arr = arg.to_array(rows)?;
        let unpacked = if &leaf_dt != arr.data_type() {
            arrow::compute::cast(arr.as_ref(), &leaf_dt)?
        } else {
            arr
        };

        let len = unpacked.len();
        if leaf_dt == DataType::Null {
            let nulls = new_null_array(&self.output_data_type(), len);
            return if is_scalar {
                Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                    nulls.as_ref(),
                    0,
                )?))
            } else {
                Ok(ColumnarValue::Array(nulls))
            };
        }

        let spark_tz = self.resolve_spark_tz(&args.config_options)?;
        let days = self
            .current_date_days
            .unwrap_or_else(|| local_date_for_utc_micros(system_now_utc_micros(), &spark_tz));

        let mut nanos_of_day = Vec::with_capacity(len);
        match &leaf_dt {
            DataType::Time32(TimeUnit::Second) => {
                let a = unpacked
                    .as_primitive_opt::<Time32SecondType>()
                    .ok_or_else(|| exec_datafusion_err!("expected Time32(Second)"))?;
                for i in 0..len {
                    nanos_of_day
                        .push((!a.is_null(i)).then(|| i128::from(a.value(i)) * 1_000_000_000));
                }
            }
            DataType::Time32(TimeUnit::Millisecond) => {
                let a = unpacked
                    .as_primitive_opt::<Time32MillisecondType>()
                    .ok_or_else(|| exec_datafusion_err!("expected Time32(Millisecond)"))?;
                for i in 0..len {
                    nanos_of_day.push((!a.is_null(i)).then(|| i128::from(a.value(i)) * 1_000_000));
                }
            }
            DataType::Time64(TimeUnit::Microsecond) => {
                let a = unpacked
                    .as_primitive_opt::<Time64MicrosecondType>()
                    .ok_or_else(|| exec_datafusion_err!("expected Time64(Microsecond)"))?;
                for i in 0..len {
                    nanos_of_day.push((!a.is_null(i)).then(|| i128::from(a.value(i)) * 1_000));
                }
            }
            DataType::Time64(TimeUnit::Nanosecond) => {
                let a = unpacked
                    .as_primitive_opt::<Time64NanosecondType>()
                    .ok_or_else(|| exec_datafusion_err!("expected Time64(Nanosecond)"))?;
                for i in 0..len {
                    nanos_of_day.push((!a.is_null(i)).then(|| i128::from(a.value(i))));
                }
            }
            other => {
                return Err(unsupported_data_type_exec_err(self.name(), "TIME", other));
            }
        }

        let target_unit = self.output_unit();
        let clamped_p = self.precision.min(9);
        let trunc_ns = 10_i128.pow(u32::from(9 - clamped_p));
        let mut ticks_out = Vec::with_capacity(len);
        for ns_opt in nanos_of_day {
            let Some(raw_ns) = ns_opt else {
                ticks_out.push(None);
                continue;
            };
            let ns = if trunc_ns > 1 {
                raw_ns.div_euclid(trunc_ns) * trunc_ns
            } else {
                raw_ns
            };
            let local_micros_i128 = i128::from(days) * 86_400_000_000 + ns.div_euclid(1_000);
            let sub_nanos = ns.rem_euclid(1_000);
            let tick_opt = if self.is_ltz {
                i64::try_from(local_micros_i128)
                    .ok()
                    .and_then(|lm| spark_tz.local_to_utc_micros(lm))
                    .and_then(|utc_us| match target_unit {
                        TimeUnit::Second => Some(utc_us.div_euclid(1_000_000)),
                        TimeUnit::Millisecond => Some(utc_us.div_euclid(1_000)),
                        TimeUnit::Microsecond => Some(utc_us),
                        TimeUnit::Nanosecond => {
                            let sub = i64::try_from(sub_nanos).ok()?;
                            utc_us.checked_mul(1_000).and_then(|v| v.checked_add(sub))
                        }
                    })
            } else {
                match target_unit {
                    TimeUnit::Second => i64::try_from(local_micros_i128.div_euclid(1_000_000)).ok(),
                    TimeUnit::Millisecond => {
                        i64::try_from(local_micros_i128.div_euclid(1_000)).ok()
                    }
                    TimeUnit::Microsecond => i64::try_from(local_micros_i128).ok(),
                    TimeUnit::Nanosecond => local_micros_i128
                        .checked_mul(1_000)
                        .and_then(|v| v.checked_add(sub_nanos))
                        .and_then(|v| i64::try_from(v).ok()),
                }
            };
            let Some(v) = tick_opt else {
                return exec_err!(
                    "[DATETIME_OVERFLOW] Overflow converting TIME to TIMESTAMP({target_unit:?})"
                );
            };
            ticks_out.push(Some(v));
        }

        let tz: Option<Arc<str>> = self.is_ltz.then(|| Arc::from("UTC"));
        let out_arr: ArrayRef = match target_unit {
            TimeUnit::Second => {
                let mut b = TimestampSecondBuilder::with_capacity(len);
                for v in ticks_out {
                    b.append_option(v);
                }
                Arc::new(b.finish().with_timezone_opt(tz))
            }
            TimeUnit::Millisecond => {
                let mut b = TimestampMillisecondBuilder::with_capacity(len);
                for v in ticks_out {
                    b.append_option(v);
                }
                Arc::new(b.finish().with_timezone_opt(tz))
            }
            TimeUnit::Microsecond => {
                let mut b = TimestampMicrosecondBuilder::with_capacity(len);
                for v in ticks_out {
                    b.append_option(v);
                }
                Arc::new(b.finish().with_timezone_opt(tz))
            }
            TimeUnit::Nanosecond => {
                let mut b = TimestampNanosecondBuilder::with_capacity(len);
                for v in ticks_out {
                    b.append_option(v);
                }
                Arc::new(b.finish().with_timezone_opt(tz))
            }
        };

        if is_scalar {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                out_arr.as_ref(),
                0,
            )?))
        } else {
            Ok(ColumnarValue::Array(out_arr))
        }
    }
}
