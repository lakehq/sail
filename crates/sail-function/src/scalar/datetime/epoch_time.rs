// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use arrow::array::{
    Array, ArrayRef, ArrowPrimitiveType, AsArray, Decimal128Array, Int64Array, PrimitiveArray,
    StringBuilder, Time64MicrosecondArray, TimestampMicrosecondArray, downcast_integer_array,
    new_empty_array, new_null_array,
};
use arrow::datatypes::{
    DataType, Decimal32Type, Decimal64Type, Decimal128Type, Decimal256Type, DecimalType, Field,
    FieldRef, Float16Type, Float32Type, Float64Type, Int64Type, Time32MillisecondType,
    Time32SecondType, Time64MicrosecondType, Time64NanosecondType, TimeUnit,
    TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType,
    TimestampSecondType, i256,
};
use datafusion_common::{Result, ScalarValue, exec_datafusion_err, exec_err, internal_err};
use datafusion_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion_expr::{
    ColumnarValue, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common_datafusion::data_type::{unpacked_values_nullable, unwrap_dictionary_and_ree};

use crate::error::{invalid_arg_count_exec_err, unsupported_data_type_exec_err};
use crate::scalar::datetime::time::time_data_type_for_precision;
use crate::scalar::datetime::utils::exec::{
    StringColumnAccessor, StringMetadataCache, is_empty_or_any_all_null, local_date_for_utc_micros,
};
use crate::scalar::datetime::utils::format::{DateTimeFormat, WideDateTimeFormatInput};

const NANOS_PER_DAY_I64: i64 = 86_400_000_000_000;
const NANOS_PER_DAY_I128: i128 = 86_400_000_000_000;
const DEFAULT_UNIXTIME_FORMAT: &str = "yyyy-MM-dd HH:mm:ss";

fn system_now_utc_micros_and_sub_nanos() -> (i64, u32) {
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(d) => (
            i64::try_from(d.as_micros()).unwrap_or(i64::MAX),
            d.subsec_nanos() % 1_000,
        ),
        Err(e) => {
            let d = e.duration();
            let total_nanos =
                i128::from(d.as_secs()) * 1_000_000_000 + i128::from(d.subsec_nanos());
            let signed_nanos = -total_nanos;
            let micros = i64::try_from(signed_nanos.div_euclid(1_000)).unwrap_or(i64::MIN);
            let rem = signed_nanos.rem_euclid(1_000) as u32;
            (micros, rem)
        }
    }
}

fn truncate_nanos_to_precision(nanos: i64, precision: u8) -> i64 {
    let p = precision.min(9);
    if p == 9 {
        nanos
    } else {
        let factor = 10_i64.pow(9 - u32::from(p));
        nanos.div_euclid(factor) * factor
    }
}

fn unpack_if_encoded(array: &ArrayRef) -> Result<ArrayRef> {
    let leaf = unwrap_dictionary_and_ree(array.data_type()).clone();
    if &leaf != array.data_type() {
        Ok(arrow::compute::cast(array.as_ref(), &leaf)?)
    } else {
        Ok(Arc::clone(array))
    }
}

fn checked_pow10_i256(exp: u32) -> Option<i256> {
    let ten = i256::from_i128(10);
    let mut acc = i256::from_i128(1);
    for _ in 0..exp {
        acc = acc.checked_mul(ten)?;
    }
    Some(acc)
}

fn null_or_empty_result(
    out_dt: &DataType,
    is_scalar: bool,
    number_rows: usize,
) -> Result<ColumnarValue> {
    if is_scalar {
        Ok(ColumnarValue::Scalar(ScalarValue::try_from(out_dt)?))
    } else if number_rows == 0 {
        Ok(ColumnarValue::Array(new_empty_array(out_dt)))
    } else {
        Ok(ColumnarValue::Array(new_null_array(out_dt, number_rows)))
    }
}

fn wrap_unary_output(out: ArrayRef, is_scalar: bool) -> Result<ColumnarValue> {
    if is_scalar {
        Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
            out.as_ref(),
            0,
        )?))
    } else {
        Ok(ColumnarValue::Array(out))
    }
}

/// Spark-compatible `current_date` / `curdate` (`tag 120`), returning `Date32` (`nullable = false`)
/// in `session_timezone` pinned at `query_execution_start_time`.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct CurrentDate {
    session_timezone: Arc<str>,
    signature: Signature,
}

impl CurrentDate {
    pub fn new(session_timezone: Arc<str>) -> Self {
        Self {
            session_timezone,
            signature: Signature::nullary(Volatility::Stable),
        }
    }

    pub fn session_timezone(&self) -> &str {
        &self.session_timezone
    }

    fn eval_days(&self, now_utc_micros: i64) -> Result<i32> {
        let tz = SparkTimeZone::parse(&self.session_timezone)
            .map_err(|e| exec_datafusion_err!("{e}"))?;
        Ok(local_date_for_utc_micros(now_utc_micros, &tz))
    }
}

impl ScalarUDFImpl for CurrentDate {
    fn name(&self) -> &str {
        "current_date"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    fn return_field_from_args(&self, _args: ReturnFieldArgs) -> Result<FieldRef> {
        Ok(Arc::new(Field::new(self.name(), DataType::Date32, false)))
    }

    fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let (now_utc_micros, _) = system_now_utc_micros_and_sub_nanos();
        let days = self.eval_days(now_utc_micros)?;
        Ok(ColumnarValue::Scalar(ScalarValue::Date32(Some(days))))
    }

    fn should_evaluate_const(&self, _args: &[&ScalarValue]) -> bool {
        false
    }

    fn simplify(&self, _args: Vec<Expr>, info: &SimplifyContext) -> Result<ExprSimplifyResult> {
        let now_utc_micros = info
            .query_execution_start_time()
            .unwrap_or_else(chrono::Utc::now)
            .timestamp_micros();
        let days = self.eval_days(now_utc_micros)?;
        Ok(ExprSimplifyResult::Simplified(Expr::Literal(
            ScalarValue::Date32(Some(days)),
            None,
        )))
    }
}

/// Spark-compatible `current_time` / `localtime` (`tag 121`), returning `Time32`/`Time64`
/// (`nullable = false`) in `session_timezone` pinned at `query_execution_start_time`.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct CurrentTime {
    session_timezone: Arc<str>,
    precision: u8,
    signature: Signature,
}

impl CurrentTime {
    pub fn new(session_timezone: Arc<str>, precision: u8) -> Self {
        Self {
            session_timezone,
            precision: precision.min(9),
            signature: Signature::nullary(Volatility::Stable),
        }
    }

    pub fn session_timezone(&self) -> &str {
        &self.session_timezone
    }

    pub fn precision(&self) -> u8 {
        self.precision
    }

    fn eval_scalar(&self, now_utc_micros: i64, sub_micro_nanos: u32) -> Result<ScalarValue> {
        let tz = SparkTimeZone::parse(&self.session_timezone)
            .map_err(|e| exec_datafusion_err!("{e}"))?;
        let off_secs = tz.offset_secs_at_utc_ticks(now_utc_micros, TimeUnit::Microsecond);
        let local_us = i128::from(now_utc_micros) + i128::from(off_secs) * 1_000_000;
        let tod_ns = ((local_us.rem_euclid(86_400_000_000)) * 1_000) as i64
            + i64::from(sub_micro_nanos % 1_000);
        let trunc_ns = truncate_nanos_to_precision(tod_ns, self.precision);
        Ok(match self.precision {
            0 => ScalarValue::Time32Second(Some((trunc_ns.div_euclid(1_000_000_000)) as i32)),
            1..=3 => ScalarValue::Time32Millisecond(Some((trunc_ns.div_euclid(1_000_000)) as i32)),
            4..=6 => ScalarValue::Time64Microsecond(Some(trunc_ns.div_euclid(1_000))),
            _ => ScalarValue::Time64Nanosecond(Some(trunc_ns)),
        })
    }
}

impl ScalarUDFImpl for CurrentTime {
    fn name(&self) -> &str {
        "current_time"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    fn return_field_from_args(&self, _args: ReturnFieldArgs) -> Result<FieldRef> {
        Ok(Arc::new(Field::new(
            self.name(),
            time_data_type_for_precision(self.precision),
            false,
        )))
    }

    fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let (now_us, sub_ns) = system_now_utc_micros_and_sub_nanos();
        Ok(ColumnarValue::Scalar(self.eval_scalar(now_us, sub_ns)?))
    }

    fn should_evaluate_const(&self, _args: &[&ScalarValue]) -> bool {
        false
    }

    fn simplify(&self, _args: Vec<Expr>, info: &SimplifyContext) -> Result<ExprSimplifyResult> {
        let now = info
            .query_execution_start_time()
            .unwrap_or_else(chrono::Utc::now);
        let sub_ns = chrono::Timelike::nanosecond(&now) % 1_000;
        Ok(ExprSimplifyResult::Simplified(Expr::Literal(
            self.eval_scalar(now.timestamp_micros(), sub_ns)?,
            None,
        )))
    }
}

/// Spark-compatible `localtimestamp` (`tag 122`), returning `TIMESTAMP_NTZ` (`nullable = false`)
/// in `session_timezone` pinned at `query_execution_start_time`.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct LocalTimestamp {
    session_timezone: Arc<str>,
    precision: u8,
    signature: Signature,
}

impl LocalTimestamp {
    pub fn new(session_timezone: Arc<str>, precision: u8) -> Self {
        Self {
            session_timezone,
            precision: precision.min(9),
            signature: Signature::nullary(Volatility::Stable),
        }
    }

    pub fn session_timezone(&self) -> &str {
        &self.session_timezone
    }

    pub fn precision(&self) -> u8 {
        self.precision
    }

    fn unit(&self) -> TimeUnit {
        match self.precision {
            0 => TimeUnit::Second,
            1..=3 => TimeUnit::Millisecond,
            4..=6 => TimeUnit::Microsecond,
            _ => TimeUnit::Nanosecond,
        }
    }

    fn eval_scalar(&self, now_utc_micros: i64, sub_micro_nanos: u32) -> Result<ScalarValue> {
        let tz = SparkTimeZone::parse(&self.session_timezone)
            .map_err(|e| exec_datafusion_err!("{e}"))?;
        let local_us = tz
            .utc_to_local_ticks(now_utc_micros, TimeUnit::Microsecond)
            .ok_or_else(|| exec_datafusion_err!("[DATETIME_OVERFLOW] localtimestamp overflow"))?;
        match self.unit() {
            TimeUnit::Second => Ok(ScalarValue::TimestampSecond(
                Some(local_us.div_euclid(1_000_000)),
                None,
            )),
            TimeUnit::Millisecond => {
                let factor_us: i64 = match self.precision {
                    1 => 100_000,
                    2 => 10_000,
                    _ => 1_000,
                };
                let trunc_us = local_us.div_euclid(factor_us) * factor_us;
                Ok(ScalarValue::TimestampMillisecond(
                    Some(trunc_us.div_euclid(1_000)),
                    None,
                ))
            }
            TimeUnit::Microsecond => {
                let factor_us: i64 = match self.precision {
                    4 => 100,
                    5 => 10,
                    _ => 1,
                };
                let trunc_us = local_us.div_euclid(factor_us) * factor_us;
                Ok(ScalarValue::TimestampMicrosecond(Some(trunc_us), None))
            }
            TimeUnit::Nanosecond => {
                let ns = local_us
                    .checked_mul(1_000)
                    .and_then(|v| v.checked_add(i64::from(sub_micro_nanos % 1_000)))
                    .ok_or_else(|| {
                        exec_datafusion_err!(
                            "[DATETIME_OVERFLOW] localtimestamp nanosecond overflow"
                        )
                    })?;
                let factor_ns: i64 = match self.precision {
                    7 => 100,
                    8 => 10,
                    _ => 1,
                };
                let trunc_ns = ns.div_euclid(factor_ns) * factor_ns;
                Ok(ScalarValue::TimestampNanosecond(Some(trunc_ns), None))
            }
        }
    }
}

impl ScalarUDFImpl for LocalTimestamp {
    fn name(&self) -> &str {
        "localtimestamp"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    fn return_field_from_args(&self, _args: ReturnFieldArgs) -> Result<FieldRef> {
        Ok(Arc::new(Field::new(
            self.name(),
            DataType::Timestamp(self.unit(), None),
            false,
        )))
    }

    fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let (now_us, sub_ns) = system_now_utc_micros_and_sub_nanos();
        Ok(ColumnarValue::Scalar(self.eval_scalar(now_us, sub_ns)?))
    }

    fn should_evaluate_const(&self, _args: &[&ScalarValue]) -> bool {
        false
    }

    fn simplify(&self, _args: Vec<Expr>, info: &SimplifyContext) -> Result<ExprSimplifyResult> {
        let now = info
            .query_execution_start_time()
            .unwrap_or_else(chrono::Utc::now);
        let sub_ns = chrono::Timelike::nanosecond(&now) % 1_000;
        Ok(ExprSimplifyResult::Simplified(Expr::Literal(
            self.eval_scalar(now.timestamp_micros(), sub_ns)?,
            None,
        )))
    }
}

/// Spark-compatible `from_unixtime(sec[, format])` (`tag 123`, `nullable = true` unconditionally),
/// formatting `sec.wrapping_mul(1_000_000)` in `session_timezone` with lazy D2 pattern compilation.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct FromUnixTime {
    session_timezone: Arc<str>,
    signature: Signature,
}

impl FromUnixTime {
    pub fn new(session_timezone: Arc<str>) -> Self {
        Self {
            session_timezone,
            signature: Signature::variadic_any(Volatility::Immutable),
        }
    }

    pub fn session_timezone(&self) -> &str {
        &self.session_timezone
    }
}

impl ScalarUDFImpl for FromUnixTime {
    fn name(&self) -> &str {
        "from_unixtime"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    fn return_field_from_args(&self, _args: ReturnFieldArgs) -> Result<FieldRef> {
        Ok(Arc::new(Field::new(self.name(), DataType::Utf8, true)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs {
            args, number_rows, ..
        } = args;
        let Some(sec_arg) = args.first() else {
            return Err(invalid_arg_count_exec_err(self.name(), (1, 2), 0));
        };
        if args.len() > 2 {
            return Err(invalid_arg_count_exec_err(self.name(), (1, 2), args.len()));
        }

        let all_scalars = args.iter().all(|a| matches!(a, ColumnarValue::Scalar(_)));
        if is_empty_or_any_all_null(number_rows, &args) {
            return null_or_empty_result(&DataType::Utf8, all_scalars, number_rows);
        }

        let sec_leaf = unwrap_dictionary_and_ree(&sec_arg.data_type()).clone();
        if matches!(sec_leaf, DataType::Null) {
            return null_or_empty_result(&DataType::Utf8, all_scalars, number_rows);
        }
        if sec_leaf != DataType::Int64 {
            return Err(unsupported_data_type_exec_err(
                self.name(),
                "BIGINT",
                &sec_leaf,
            ));
        }

        let default_fmt =
            ColumnarValue::Scalar(ScalarValue::Utf8(Some(DEFAULT_UNIXTIME_FORMAT.to_string())));
        let fmt_arg = args.get(1).unwrap_or(&default_fmt);
        let fmt_leaf = unwrap_dictionary_and_ree(&fmt_arg.data_type()).clone();
        if matches!(fmt_leaf, DataType::Null) {
            return null_or_empty_result(&DataType::Utf8, all_scalars, number_rows);
        }
        if !fmt_leaf.is_string() {
            return Err(unsupported_data_type_exec_err(
                self.name(),
                "STRING",
                &fmt_leaf,
            ));
        }

        let rows = if all_scalars { 1 } else { number_rows };
        let sec_arr = unpack_if_encoded(&sec_arg.to_array(rows)?)?;
        let sec_prim = sec_arr
            .as_primitive_opt::<Int64Type>()
            .ok_or_else(|| exec_datafusion_err!("from_unixtime: expected Int64Array"))?;
        let fmt_acc = StringColumnAccessor::try_from_columnar(fmt_arg, sec_prim.len())?;
        if sec_prim.len() != fmt_acc.len() {
            return exec_err!(
                "from_unixtime: seconds length ({}) does not match format length ({})",
                sec_prim.len(),
                fmt_acc.len()
            );
        }

        let spark_tz = SparkTimeZone::parse(&self.session_timezone)
            .map_err(|e| exec_datafusion_err!("{e}"))?;
        let raw_tz_id = self.session_timezone.as_ref();
        let mut cache = StringMetadataCache::<DateTimeFormat>::for_column(&fmt_acc);
        let mut builder =
            StringBuilder::with_capacity(sec_prim.len(), sec_prim.len().saturating_mul(24));

        for i in 0..sec_prim.len() {
            if sec_prim.is_null(i) || fmt_acc.is_null_at(i) {
                builder.append_null();
            } else {
                let fmt = cache.get_or_try_insert(&fmt_acc, i, DateTimeFormat::for_formatting)?;
                let micros = sec_prim.value(i).wrapping_mul(1_000_000);
                let input = WideDateTimeFormatInput::from_utc_ticks(
                    micros,
                    TimeUnit::Microsecond,
                    spark_tz,
                    raw_tz_id,
                )?;
                fmt.write_into(input, &mut builder)?;
                builder.append_value("");
            }
        }

        let out: ArrayRef = Arc::new(builder.finish());
        wrap_unary_output(out, all_scalars)
    }
}

/// Spark-compatible `timestamp_seconds(numeric)` (`SparkEpochTimeUdf` `op = 0`).
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct TimestampSeconds {
    signature: Signature,
    ansi_mode: bool,
}

impl TimestampSeconds {
    pub fn new(ansi_mode: bool) -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
            ansi_mode,
        }
    }

    pub fn ansi_mode(&self) -> bool {
        self.ansi_mode
    }
}

fn decimal_seconds_to_epoch_micros_i128<D: DecimalType>(
    values: &PrimitiveArray<D>,
    to_i128: impl Fn(D::Native) -> i128,
) -> Result<TimestampMicrosecondArray> {
    let scale = i32::from(values.scale());
    let shift = 6 - scale;
    if shift >= 0 {
        let exp = shift as u32;
        values.try_unary(|raw| {
            let v = to_i128(raw);
            if v == 0 {
                return Ok(0_i64);
            }
            let Some(factor) = 10_i128.checked_pow(exp) else {
                return exec_err!(
                    "[DATETIME_OVERFLOW] Datetime operation overflow: create a TIMESTAMP from decimal seconds since the epoch."
                );
            };
            let Some(micros) = v.checked_mul(factor).and_then(|m| i64::try_from(m).ok()) else {
                return exec_err!(
                    "[DATETIME_OVERFLOW] Datetime operation overflow: create a TIMESTAMP from decimal seconds since the epoch."
                );
            };
            Ok(micros)
        })
    } else {
        let excess = shift.unsigned_abs();
        let divisor_opt = 10_i128.checked_pow(excess);
        values.try_unary(|raw| {
            let v = to_i128(raw);
            if v == 0 {
                return Ok(0_i64);
            }
            let Some(divisor) = divisor_opt else {
                return exec_err!("ArithmeticException: Rounding necessary");
            };
            let q = v / divisor;
            let r = v % divisor;
            if q > i128::from(i64::MAX)
                || q < i128::from(i64::MIN)
                || (q == i128::from(i64::MAX) && r > 0)
                || (q == i128::from(i64::MIN) && r < 0)
            {
                return exec_err!(
                    "[DATETIME_OVERFLOW] Datetime operation overflow: create a TIMESTAMP from decimal seconds since the epoch."
                );
            }
            if r != 0 {
                return exec_err!("ArithmeticException: Rounding necessary");
            }
            Ok(q as i64)
        })
    }
}

fn decimal_seconds_to_epoch_micros_i256(
    values: &PrimitiveArray<Decimal256Type>,
) -> Result<TimestampMicrosecondArray> {
    let scale = i32::from(values.scale());
    let shift = 6 - scale;
    let max_i256 = i256::from_i128(i128::from(i64::MAX));
    let min_i256 = i256::from_i128(i128::from(i64::MIN));
    if shift >= 0 {
        let exp = shift as u32;
        let factor_opt = checked_pow10_i256(exp);
        values.try_unary(|v| {
            if v == i256::ZERO {
                return Ok(0_i64);
            }
            let Some(factor) = factor_opt else {
                return exec_err!(
                    "[DATETIME_OVERFLOW] Datetime operation overflow: create a TIMESTAMP from decimal seconds since the epoch."
                );
            };
            let Some(micros) = v
                .checked_mul(factor)
                .and_then(|m| m.to_i128())
                .and_then(|m| i64::try_from(m).ok())
            else {
                return exec_err!(
                    "[DATETIME_OVERFLOW] Datetime operation overflow: create a TIMESTAMP from decimal seconds since the epoch."
                );
            };
            Ok(micros)
        })
    } else {
        let excess = shift.unsigned_abs();
        let divisor_opt = checked_pow10_i256(excess);
        values.try_unary(|v| {
            if v == i256::ZERO {
                return Ok(0_i64);
            }
            let Some(divisor) = divisor_opt else {
                return exec_err!("ArithmeticException: Rounding necessary");
            };
            let Some(q) = v.checked_div(divisor) else {
                return exec_err!(
                    "[DATETIME_OVERFLOW] Datetime operation overflow: create a TIMESTAMP from decimal seconds since the epoch."
                );
            };
            let Some(r) = v.checked_rem(divisor) else {
                return exec_err!("ArithmeticException: Rounding necessary");
            };
            if q > max_i256
                || q < min_i256
                || (q == max_i256 && r > i256::ZERO)
                || (q == min_i256 && r < i256::ZERO)
            {
                return exec_err!(
                    "[DATETIME_OVERFLOW] Datetime operation overflow: create a TIMESTAMP from decimal seconds since the epoch."
                );
            }
            if r != i256::ZERO {
                return exec_err!("ArithmeticException: Rounding necessary");
            }
            let Some(micros) = q.to_i128().and_then(|m| i64::try_from(m).ok()) else {
                return exec_err!(
                    "[DATETIME_OVERFLOW] Datetime operation overflow: create a TIMESTAMP from decimal seconds since the epoch."
                );
            };
            Ok(micros)
        })
    }
}

impl ScalarUDFImpl for TimestampSeconds {
    fn name(&self) -> &str {
        "spark_timestamp_seconds"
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
        let nullable = args.arg_fields.first().is_none_or(|f| {
            let leaf = unwrap_dictionary_and_ree(f.data_type());
            f.is_nullable()
                || unpacked_values_nullable(f.data_type())
                || matches!(
                    leaf,
                    DataType::Float16 | DataType::Float32 | DataType::Float64 | DataType::Null
                )
        });
        Ok(Arc::new(Field::new(
            self.name(),
            DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
            nullable,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs {
            args, number_rows, ..
        } = args;
        let Some(arg) = args.first() else {
            return Err(invalid_arg_count_exec_err(self.name(), (1, 1), 0));
        };
        if args.len() != 1 {
            return Err(invalid_arg_count_exec_err(self.name(), (1, 1), args.len()));
        }
        let out_dt = DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC")));
        let is_scalar = matches!(arg, ColumnarValue::Scalar(_));
        let leaf = unwrap_dictionary_and_ree(&arg.data_type()).clone();
        if matches!(leaf, DataType::Null) || is_empty_or_any_all_null(number_rows, &args) {
            return null_or_empty_result(&out_dt, is_scalar, number_rows);
        }

        let rows = if is_scalar { 1 } else { number_rows };
        let unpacked = unpack_if_encoded(&arg.to_array(rows)?)?;

        fn eval_float<T>(arr: &PrimitiveArray<T>) -> TimestampMicrosecondArray
        where
            T: ArrowPrimitiveType,
            T::Native: Into<f64>,
        {
            arr.unary_opt(|v| {
                let d: f64 = v.into();
                d.is_finite().then_some((d * 1_000_000.0) as i64)
            })
        }

        let ts_arr: TimestampMicrosecondArray = match unpacked.data_type() {
            DataType::Float16 => eval_float(
                unpacked
                    .as_primitive_opt::<Float16Type>()
                    .ok_or_else(|| exec_datafusion_err!("expected Float16Array"))?,
            ),
            DataType::Float32 => eval_float(
                unpacked
                    .as_primitive_opt::<Float32Type>()
                    .ok_or_else(|| exec_datafusion_err!("expected Float32Array"))?,
            ),
            DataType::Float64 => eval_float(
                unpacked
                    .as_primitive_opt::<Float64Type>()
                    .ok_or_else(|| exec_datafusion_err!("expected Float64Array"))?,
            ),
            DataType::Decimal32(..) => decimal_seconds_to_epoch_micros_i128(
                unpacked
                    .as_primitive_opt::<Decimal32Type>()
                    .ok_or_else(|| exec_datafusion_err!("expected Decimal32Array"))?,
                i128::from,
            )?,
            DataType::Decimal64(..) => decimal_seconds_to_epoch_micros_i128(
                unpacked
                    .as_primitive_opt::<Decimal64Type>()
                    .ok_or_else(|| exec_datafusion_err!("expected Decimal64Array"))?,
                i128::from,
            )?,
            DataType::Decimal128(..) => decimal_seconds_to_epoch_micros_i128(
                unpacked
                    .as_primitive_opt::<Decimal128Type>()
                    .ok_or_else(|| exec_datafusion_err!("expected Decimal128Array"))?,
                |x| x,
            )?,
            DataType::Decimal256(..) => decimal_seconds_to_epoch_micros_i256(
                unpacked
                    .as_primitive_opt::<Decimal256Type>()
                    .ok_or_else(|| exec_datafusion_err!("expected Decimal256Array"))?,
            )?,
            _ => {
                let unpacked_ref = unpacked.as_ref();
                downcast_integer_array!(unpacked_ref => {
                    unpacked_ref.try_unary(|v| {
                        let wide = i128::from(v);
                        wide.checked_mul(1_000_000)
                            .and_then(|m| i64::try_from(m).ok())
                            .ok_or_else(|| {
                                exec_datafusion_err!(
                                    "[DATETIME_OVERFLOW] Datetime operation overflow: create a TIMESTAMP from {wide} seconds since the epoch."
                                )
                            })
                    })?
                }
                other => {
                    return Err(unsupported_data_type_exec_err(
                        self.name(),
                        "NUMERIC",
                        other,
                    ));
                })
            }
        };

        let out: ArrayRef = Arc::new(ts_arr.with_timezone("UTC"));
        wrap_unary_output(out, is_scalar)
    }
}

fn eval_integral_to_timestamp(
    fn_name: &str,
    unit_label: &str,
    scale_factor: i128,
    args: ScalarFunctionArgs,
) -> Result<ColumnarValue> {
    let ScalarFunctionArgs {
        args, number_rows, ..
    } = args;
    let Some(arg) = args.first() else {
        return Err(invalid_arg_count_exec_err(fn_name, (1, 1), 0));
    };
    if args.len() != 1 {
        return Err(invalid_arg_count_exec_err(fn_name, (1, 1), args.len()));
    }
    let out_dt = DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC")));
    let is_scalar = matches!(arg, ColumnarValue::Scalar(_));
    let leaf = unwrap_dictionary_and_ree(&arg.data_type()).clone();
    if matches!(leaf, DataType::Null) || is_empty_or_any_all_null(number_rows, &args) {
        return null_or_empty_result(&out_dt, is_scalar, number_rows);
    }

    let rows = if is_scalar { 1 } else { number_rows };
    let unpacked = unpack_if_encoded(&arg.to_array(rows)?)?;
    let unpacked_ref = unpacked.as_ref();
    let ts_arr: TimestampMicrosecondArray = downcast_integer_array!(unpacked_ref => {
        unpacked_ref.try_unary(|v| {
            let wide = i128::from(v);
            wide.checked_mul(scale_factor)
                .and_then(|m| i64::try_from(m).ok())
                .ok_or_else(|| {
                    exec_datafusion_err!(
                        "[DATETIME_OVERFLOW] Datetime operation overflow: create a TIMESTAMP from {wide} {unit_label} since the epoch."
                    )
                })
        })?
    }
    other => {
        return Err(unsupported_data_type_exec_err(fn_name, "INTEGRAL", other));
    });
    let out: ArrayRef = Arc::new(ts_arr.with_timezone("UTC"));
    wrap_unary_output(out, is_scalar)
}

/// Spark-compatible `timestamp_millis(integral)` (`SparkEpochTimeUdf` `op = 1`).
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct TimestampMillis {
    signature: Signature,
    ansi_mode: bool,
}

impl TimestampMillis {
    pub fn new(ansi_mode: bool) -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
            ansi_mode,
        }
    }

    pub fn ansi_mode(&self) -> bool {
        self.ansi_mode
    }
}

impl ScalarUDFImpl for TimestampMillis {
    fn name(&self) -> &str {
        "spark_timestamp_millis"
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
        let nullable = args.arg_fields.first().is_none_or(|f| {
            f.is_nullable()
                || unpacked_values_nullable(f.data_type())
                || unwrap_dictionary_and_ree(f.data_type()).is_null()
        });
        Ok(Arc::new(Field::new(
            self.name(),
            DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
            nullable,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        eval_integral_to_timestamp(self.name(), "milliseconds", 1_000, args)
    }
}

/// Spark-compatible `timestamp_micros(integral)` (`Standard`).
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct TimestampMicros {
    signature: Signature,
}

impl Default for TimestampMicros {
    fn default() -> Self {
        Self::new()
    }
}

impl TimestampMicros {
    pub fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for TimestampMicros {
    fn name(&self) -> &str {
        "spark_timestamp_micros"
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
        let nullable = args.arg_fields.first().is_none_or(|f| {
            f.is_nullable()
                || unpacked_values_nullable(f.data_type())
                || unwrap_dictionary_and_ree(f.data_type()).is_null()
        });
        Ok(Arc::new(Field::new(
            self.name(),
            DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
            nullable,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        eval_integral_to_timestamp(self.name(), "microseconds", 1, args)
    }
}

fn eval_timestamp_to_unix_unit(
    fn_name: &str,
    target_unit: TimeUnit,
    args: ScalarFunctionArgs,
) -> Result<ColumnarValue> {
    let ScalarFunctionArgs {
        args, number_rows, ..
    } = args;
    let Some(arg) = args.first() else {
        return Err(invalid_arg_count_exec_err(fn_name, (1, 1), 0));
    };
    if args.len() != 1 {
        return Err(invalid_arg_count_exec_err(fn_name, (1, 1), args.len()));
    }
    let is_scalar = matches!(arg, ColumnarValue::Scalar(_));
    let leaf = unwrap_dictionary_and_ree(&arg.data_type()).clone();
    if matches!(leaf, DataType::Null) || is_empty_or_any_all_null(number_rows, &args) {
        return null_or_empty_result(&DataType::Int64, is_scalar, number_rows);
    }

    let DataType::Timestamp(src_unit, _) = leaf else {
        return exec_err!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve `{fn_name}` due to data type mismatch: The first parameter requires the \"TIMESTAMP\" or \"TIMESTAMP_NTZ\" type, however got \"{leaf}\"."
        );
    };

    let rows = if is_scalar { 1 } else { number_rows };
    let unpacked = unpack_if_encoded(&arg.to_array(rows)?)?;

    fn scale_ticks<T: ArrowPrimitiveType<Native = i64>>(
        arr: &ArrayRef,
        src_unit: TimeUnit,
        target_unit: TimeUnit,
    ) -> Result<Int64Array> {
        let prim: &PrimitiveArray<T> = arr
            .as_primitive_opt()
            .ok_or_else(|| exec_datafusion_err!("expected Timestamp array"))?;
        let src_per_sec: i64 = match src_unit {
            TimeUnit::Second => 1,
            TimeUnit::Millisecond => 1_000,
            TimeUnit::Microsecond => 1_000_000,
            TimeUnit::Nanosecond => 1_000_000_000,
        };
        let dst_per_sec: i64 = match target_unit {
            TimeUnit::Second => 1,
            TimeUnit::Millisecond => 1_000,
            TimeUnit::Microsecond => 1_000_000,
            TimeUnit::Nanosecond => 1_000_000_000,
        };
        if src_per_sec == dst_per_sec {
            Ok(prim.unary(|v| v))
        } else if src_per_sec > dst_per_sec {
            let divisor = src_per_sec / dst_per_sec;
            Ok(prim.unary(|v| v.div_euclid(divisor)))
        } else {
            let factor = dst_per_sec / src_per_sec;
            prim.try_unary(|v| {
                v.checked_mul(factor).ok_or_else(|| {
                    exec_datafusion_err!(
                        "[DATETIME_OVERFLOW] Datetime operation overflow converting {v} to epoch integer."
                    )
                })
            })
        }
    }

    let out_arr = match src_unit {
        TimeUnit::Second => scale_ticks::<TimestampSecondType>(&unpacked, src_unit, target_unit)?,
        TimeUnit::Millisecond => {
            scale_ticks::<TimestampMillisecondType>(&unpacked, src_unit, target_unit)?
        }
        TimeUnit::Microsecond => {
            scale_ticks::<TimestampMicrosecondType>(&unpacked, src_unit, target_unit)?
        }
        TimeUnit::Nanosecond => {
            scale_ticks::<TimestampNanosecondType>(&unpacked, src_unit, target_unit)?
        }
    };
    wrap_unary_output(Arc::new(out_arr), is_scalar)
}

macro_rules! define_unix_unit_udf {
    ($struct_name:ident, $udf_name:expr_2021, $unit:expr_2021) => {
        #[derive(Debug, PartialEq, Eq, Hash)]
        pub struct $struct_name {
            signature: Signature,
        }

        impl Default for $struct_name {
            fn default() -> Self {
                Self::new()
            }
        }

        impl $struct_name {
            pub fn new() -> Self {
                Self {
                    signature: Signature::any(1, Volatility::Immutable),
                }
            }
        }

        impl ScalarUDFImpl for $struct_name {
            fn name(&self) -> &str {
                $udf_name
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
                let nullable = args.arg_fields.first().is_none_or(|f| {
                    f.is_nullable()
                        || unpacked_values_nullable(f.data_type())
                        || unwrap_dictionary_and_ree(f.data_type()).is_null()
                });
                Ok(Arc::new(Field::new(self.name(), DataType::Int64, nullable)))
            }

            fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
                eval_timestamp_to_unix_unit(self.name(), $unit, args)
            }
        }
    };
}

define_unix_unit_udf!(UnixSeconds, "spark_unix_seconds", TimeUnit::Second);
define_unix_unit_udf!(UnixMillis, "spark_unix_millis", TimeUnit::Millisecond);
define_unix_unit_udf!(UnixMicros, "spark_unix_micros", TimeUnit::Microsecond);

/// Spark-compatible `time_to_seconds(time)` -> `Decimal128(14, 6)` (`nullable = true` via `StaticInvoke`),
/// rounding `Time64(Nanosecond)` via `ROUND_HALF_UP`.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct TimeToSeconds {
    signature: Signature,
}

impl Default for TimeToSeconds {
    fn default() -> Self {
        Self::new()
    }
}

impl TimeToSeconds {
    pub fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

#[inline]
fn round_half_up_nanos_to_micros(ns: i64) -> i128 {
    let n = i128::from(ns);
    let q = n / 1_000;
    let r = (n % 1_000).abs();
    if r >= 500 {
        if n >= 0 { q + 1 } else { q - 1 }
    } else {
        q
    }
}

impl ScalarUDFImpl for TimeToSeconds {
    fn name(&self) -> &str {
        "spark_time_to_seconds"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    fn return_field_from_args(&self, _args: ReturnFieldArgs) -> Result<FieldRef> {
        Ok(Arc::new(Field::new(
            self.name(),
            DataType::Decimal128(14, 6),
            true,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs {
            args, number_rows, ..
        } = args;
        let Some(arg) = args.first() else {
            return Err(invalid_arg_count_exec_err(self.name(), (1, 1), 0));
        };
        if args.len() != 1 {
            return Err(invalid_arg_count_exec_err(self.name(), (1, 1), args.len()));
        }
        let out_dt = DataType::Decimal128(14, 6);
        let is_scalar = matches!(arg, ColumnarValue::Scalar(_));
        let leaf = unwrap_dictionary_and_ree(&arg.data_type()).clone();
        if matches!(leaf, DataType::Null) || is_empty_or_any_all_null(number_rows, &args) {
            return null_or_empty_result(&out_dt, is_scalar, number_rows);
        }

        let rows = if is_scalar { 1 } else { number_rows };
        let unpacked = unpack_if_encoded(&arg.to_array(rows)?)?;
        let dec_arr: Decimal128Array = match unpacked.data_type() {
            DataType::Time32(TimeUnit::Second) => unpacked
                .as_primitive_opt::<Time32SecondType>()
                .ok_or_else(|| exec_datafusion_err!("expected Time32(Second)"))?
                .unary(|s| i128::from(s) * 1_000_000),
            DataType::Time32(TimeUnit::Millisecond) => unpacked
                .as_primitive_opt::<Time32MillisecondType>()
                .ok_or_else(|| exec_datafusion_err!("expected Time32(Millisecond)"))?
                .unary(|ms| i128::from(ms) * 1_000),
            DataType::Time64(TimeUnit::Microsecond) => unpacked
                .as_primitive_opt::<Time64MicrosecondType>()
                .ok_or_else(|| exec_datafusion_err!("expected Time64(Microsecond)"))?
                .unary(i128::from),
            DataType::Time64(TimeUnit::Nanosecond) => unpacked
                .as_primitive_opt::<Time64NanosecondType>()
                .ok_or_else(|| exec_datafusion_err!("expected Time64(Nanosecond)"))?
                .unary(round_half_up_nanos_to_micros),
            other => return Err(unsupported_data_type_exec_err(self.name(), "TIME", other)),
        }
        .with_precision_and_scale(14, 6)?;

        wrap_unary_output(Arc::new(dec_arr), is_scalar)
    }
}

fn eval_time_to_int_unit(
    fn_name: &str,
    target_is_millis: bool,
    args: ScalarFunctionArgs,
) -> Result<ColumnarValue> {
    let ScalarFunctionArgs {
        args, number_rows, ..
    } = args;
    let Some(arg) = args.first() else {
        return Err(invalid_arg_count_exec_err(fn_name, (1, 1), 0));
    };
    if args.len() != 1 {
        return Err(invalid_arg_count_exec_err(fn_name, (1, 1), args.len()));
    }
    let is_scalar = matches!(arg, ColumnarValue::Scalar(_));
    let leaf = unwrap_dictionary_and_ree(&arg.data_type()).clone();
    if matches!(leaf, DataType::Null) || is_empty_or_any_all_null(number_rows, &args) {
        return null_or_empty_result(&DataType::Int64, is_scalar, number_rows);
    }

    let rows = if is_scalar { 1 } else { number_rows };
    let unpacked = unpack_if_encoded(&arg.to_array(rows)?)?;
    let out_arr: Int64Array = if target_is_millis {
        match unpacked.data_type() {
            DataType::Time32(TimeUnit::Second) => unpacked
                .as_primitive_opt::<Time32SecondType>()
                .ok_or_else(|| exec_datafusion_err!("expected Time32(Second)"))?
                .unary(|s| i64::from(s) * 1_000),
            DataType::Time32(TimeUnit::Millisecond) => unpacked
                .as_primitive_opt::<Time32MillisecondType>()
                .ok_or_else(|| exec_datafusion_err!("expected Time32(Millisecond)"))?
                .unary(i64::from),
            DataType::Time64(TimeUnit::Microsecond) => unpacked
                .as_primitive_opt::<Time64MicrosecondType>()
                .ok_or_else(|| exec_datafusion_err!("expected Time64(Microsecond)"))?
                .unary(|us| us.div_euclid(1_000)),
            DataType::Time64(TimeUnit::Nanosecond) => unpacked
                .as_primitive_opt::<Time64NanosecondType>()
                .ok_or_else(|| exec_datafusion_err!("expected Time64(Nanosecond)"))?
                .unary(|ns| ns.div_euclid(1_000_000)),
            other => return Err(unsupported_data_type_exec_err(fn_name, "TIME", other)),
        }
    } else {
        match unpacked.data_type() {
            DataType::Time32(TimeUnit::Second) => unpacked
                .as_primitive_opt::<Time32SecondType>()
                .ok_or_else(|| exec_datafusion_err!("expected Time32(Second)"))?
                .unary(|s| i64::from(s) * 1_000_000),
            DataType::Time32(TimeUnit::Millisecond) => unpacked
                .as_primitive_opt::<Time32MillisecondType>()
                .ok_or_else(|| exec_datafusion_err!("expected Time32(Millisecond)"))?
                .unary(|ms| i64::from(ms) * 1_000),
            DataType::Time64(TimeUnit::Microsecond) => unpacked
                .as_primitive_opt::<Time64MicrosecondType>()
                .ok_or_else(|| exec_datafusion_err!("expected Time64(Microsecond)"))?
                .unary(|us| us),
            DataType::Time64(TimeUnit::Nanosecond) => unpacked
                .as_primitive_opt::<Time64NanosecondType>()
                .ok_or_else(|| exec_datafusion_err!("expected Time64(Nanosecond)"))?
                .unary(|ns| ns.div_euclid(1_000)),
            other => return Err(unsupported_data_type_exec_err(fn_name, "TIME", other)),
        }
    };
    wrap_unary_output(Arc::new(out_arr), is_scalar)
}

macro_rules! define_time_to_int_udf {
    ($struct_name:ident, $udf_name:expr_2021, $is_millis:expr_2021) => {
        #[derive(Debug, PartialEq, Eq, Hash)]
        pub struct $struct_name {
            signature: Signature,
        }

        impl Default for $struct_name {
            fn default() -> Self {
                Self::new()
            }
        }

        impl $struct_name {
            pub fn new() -> Self {
                Self {
                    signature: Signature::any(1, Volatility::Immutable),
                }
            }
        }

        impl ScalarUDFImpl for $struct_name {
            fn name(&self) -> &str {
                $udf_name
            }

            fn signature(&self) -> &Signature {
                &self.signature
            }

            fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
                internal_err!(
                    "`return_type` should not be called; `return_field_from_args` is used instead"
                )
            }

            fn return_field_from_args(&self, _args: ReturnFieldArgs) -> Result<FieldRef> {
                Ok(Arc::new(Field::new(self.name(), DataType::Int64, true)))
            }

            fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
                eval_time_to_int_unit(self.name(), $is_millis, args)
            }
        }
    };
}

define_time_to_int_udf!(TimeToMillis, "spark_time_to_millis", true);
define_time_to_int_udf!(TimeToMicros, "spark_time_to_micros", false);

fn decimal_seconds_to_time_micros_i128<D: DecimalType>(
    values: &PrimitiveArray<D>,
    to_i128: impl Fn(D::Native) -> i128,
) -> Result<Time64MicrosecondArray> {
    let scale = i32::from(values.scale());
    let shift = 9 - scale;
    if shift >= 0 {
        let exp = shift as u32;
        let factor_opt = 10_i128.checked_pow(exp);
        values.try_unary(|raw| {
            let v = to_i128(raw);
            if v < 0 {
                return exec_err!(
                    "[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION] Invalid TIME value: must be between 00:00:00 and 23:59:59.999999999."
                );
            }
            if v == 0 {
                return Ok(0_i64);
            }
            let Some(nanos) = factor_opt.and_then(|f| v.checked_mul(f)) else {
                return exec_err!(
                    "[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION] Overflow in TIME conversion."
                );
            };
            if !(0..NANOS_PER_DAY_I128).contains(&nanos) {
                return exec_err!(
                    "[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION] Invalid TIME value: must be between 00:00:00 and 23:59:59.999999999, but got {nanos} nanoseconds."
                );
            }
            Ok((nanos as i64) / 1_000)
        })
    } else {
        let excess = shift.unsigned_abs();
        let divisor_opt = 10_i128.checked_pow(excess);
        values.try_unary(|raw| {
            let v = to_i128(raw);
            if v == 0 {
                return Ok(0_i64);
            }
            let Some(divisor) = divisor_opt else {
                return exec_err!(
                    "[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION] Overflow in TIME conversion."
                );
            };
            if v % divisor != 0 {
                return exec_err!(
                    "[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION] Overflow in TIME conversion."
                );
            }
            let nanos = v / divisor;
            if !(0..NANOS_PER_DAY_I128).contains(&nanos) {
                return exec_err!(
                    "[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION] Invalid TIME value: must be between 00:00:00 and 23:59:59.999999999, but got {nanos} nanoseconds."
                );
            }
            Ok((nanos as i64) / 1_000)
        })
    }
}

fn decimal_seconds_to_time_micros_i256(
    values: &PrimitiveArray<Decimal256Type>,
) -> Result<Time64MicrosecondArray> {
    let scale = i32::from(values.scale());
    let shift = 9 - scale;
    let max_nanos = i256::from_i128(NANOS_PER_DAY_I128);
    if shift >= 0 {
        let exp = shift as u32;
        let factor_opt = checked_pow10_i256(exp);
        values.try_unary(|v| {
            if v < i256::ZERO {
                return exec_err!(
                    "[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION] Invalid TIME value: must be between 00:00:00 and 23:59:59.999999999."
                );
            }
            if v == i256::ZERO {
                return Ok(0_i64);
            }
            let Some(nanos) = factor_opt.and_then(|f| v.checked_mul(f)) else {
                return exec_err!(
                    "[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION] Overflow in TIME conversion."
                );
            };
            if nanos >= max_nanos {
                return exec_err!(
                    "[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION] Invalid TIME value: must be between 00:00:00 and 23:59:59.999999999."
                );
            }
            let Some(nanos_i64) = nanos.to_i128().and_then(|m| i64::try_from(m).ok()) else {
                return exec_err!(
                    "[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION] Overflow in TIME conversion."
                );
            };
            Ok(nanos_i64 / 1_000)
        })
    } else {
        let excess = shift.unsigned_abs();
        let divisor_opt = checked_pow10_i256(excess);
        values.try_unary(|v| {
            if v == i256::ZERO {
                return Ok(0_i64);
            }
            let Some(divisor) = divisor_opt else {
                return exec_err!(
                    "[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION] Overflow in TIME conversion."
                );
            };
            let Some(rem) = v.checked_rem(divisor) else {
                return exec_err!(
                    "[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION] Overflow in TIME conversion."
                );
            };
            if rem != i256::ZERO {
                return exec_err!(
                    "[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION] Overflow in TIME conversion."
                );
            }
            let Some(nanos) = v.checked_div(divisor) else {
                return exec_err!(
                    "[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION] Overflow in TIME conversion."
                );
            };
            if nanos < i256::ZERO || nanos >= max_nanos {
                return exec_err!(
                    "[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION] Invalid TIME value: must be between 00:00:00 and 23:59:59.999999999."
                );
            }
            let Some(nanos_i64) = nanos.to_i128().and_then(|m| i64::try_from(m).ok()) else {
                return exec_err!(
                    "[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION] Overflow in TIME conversion."
                );
            };
            Ok(nanos_i64 / 1_000)
        })
    }
}

/// Spark-compatible `time_from_seconds(numeric)` -> `Time64(Microsecond)` (`SparkEpochTimeUdf` `op = 2`),
/// truncating sub-microsecond nanoseconds `10^{-7}..10^{-9}` and raising
/// `[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION]` regardless of `ansi_mode`.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct TimeFromSeconds {
    signature: Signature,
    ansi_mode: bool,
}

impl TimeFromSeconds {
    pub fn new(ansi_mode: bool) -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
            ansi_mode,
        }
    }

    pub fn ansi_mode(&self) -> bool {
        self.ansi_mode
    }
}

impl ScalarUDFImpl for TimeFromSeconds {
    fn name(&self) -> &str {
        "spark_time_from_seconds"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    fn return_field_from_args(&self, _args: ReturnFieldArgs) -> Result<FieldRef> {
        Ok(Arc::new(Field::new(
            self.name(),
            DataType::Time64(TimeUnit::Microsecond),
            true,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs {
            args, number_rows, ..
        } = args;
        let Some(arg) = args.first() else {
            return Err(invalid_arg_count_exec_err(self.name(), (1, 1), 0));
        };
        if args.len() != 1 {
            return Err(invalid_arg_count_exec_err(self.name(), (1, 1), args.len()));
        }
        let out_dt = DataType::Time64(TimeUnit::Microsecond);
        let is_scalar = matches!(arg, ColumnarValue::Scalar(_));
        let leaf = unwrap_dictionary_and_ree(&arg.data_type()).clone();
        if matches!(leaf, DataType::Null) || is_empty_or_any_all_null(number_rows, &args) {
            return null_or_empty_result(&out_dt, is_scalar, number_rows);
        }

        let rows = if is_scalar { 1 } else { number_rows };
        let unpacked = unpack_if_encoded(&arg.to_array(rows)?)?;

        fn eval_float_time<T>(arr: &PrimitiveArray<T>) -> Result<Time64MicrosecondArray>
        where
            T: ArrowPrimitiveType,
            T::Native: Into<f64>,
        {
            arr.try_unary(|v| {
                let d: f64 = v.into();
                if !d.is_finite() {
                    return exec_err!(
                        "[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION] Cannot convert NaN or Infinite value to TIME."
                    );
                }
                let nanos = (d * 1_000_000_000.0) as i64;
                if !(0..NANOS_PER_DAY_I64).contains(&nanos) {
                    return exec_err!(
                        "[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION] Invalid TIME value: must be between 00:00:00 and 23:59:59.999999999, but got {nanos} nanoseconds."
                    );
                }
                Ok(nanos / 1_000)
            })
        }

        let out_arr: Time64MicrosecondArray = match unpacked.data_type() {
            DataType::Float16 => eval_float_time(
                unpacked
                    .as_primitive_opt::<Float16Type>()
                    .ok_or_else(|| exec_datafusion_err!("expected Float16Array"))?,
            )?,
            DataType::Float32 => eval_float_time(
                unpacked
                    .as_primitive_opt::<Float32Type>()
                    .ok_or_else(|| exec_datafusion_err!("expected Float32Array"))?,
            )?,
            DataType::Float64 => eval_float_time(
                unpacked
                    .as_primitive_opt::<Float64Type>()
                    .ok_or_else(|| exec_datafusion_err!("expected Float64Array"))?,
            )?,
            DataType::Decimal32(..) => decimal_seconds_to_time_micros_i128(
                unpacked
                    .as_primitive_opt::<Decimal32Type>()
                    .ok_or_else(|| exec_datafusion_err!("expected Decimal32Array"))?,
                i128::from,
            )?,
            DataType::Decimal64(..) => decimal_seconds_to_time_micros_i128(
                unpacked
                    .as_primitive_opt::<Decimal64Type>()
                    .ok_or_else(|| exec_datafusion_err!("expected Decimal64Array"))?,
                i128::from,
            )?,
            DataType::Decimal128(..) => decimal_seconds_to_time_micros_i128(
                unpacked
                    .as_primitive_opt::<Decimal128Type>()
                    .ok_or_else(|| exec_datafusion_err!("expected Decimal128Array"))?,
                |x| x,
            )?,
            DataType::Decimal256(..) => decimal_seconds_to_time_micros_i256(
                unpacked
                    .as_primitive_opt::<Decimal256Type>()
                    .ok_or_else(|| exec_datafusion_err!("expected Decimal256Array"))?,
            )?,
            _ => {
                let unpacked_ref = unpacked.as_ref();
                downcast_integer_array!(unpacked_ref => {
                    unpacked_ref.try_unary(|v| {
                        let wide = i128::from(v);
                        if !(0..86_400_i128).contains(&wide) {
                            return exec_err!(
                                "[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION] Invalid TIME value: must be between 00:00:00 and 23:59:59.999999999."
                            );
                        }
                        Ok((wide as i64) * 1_000_000)
                    })?
                }
                other => {
                    return Err(unsupported_data_type_exec_err(
                        self.name(),
                        "NUMERIC",
                        other,
                    ));
                })
            }
        };

        wrap_unary_output(Arc::new(out_arr), is_scalar)
    }
}

fn eval_integral_to_time(
    fn_name: &str,
    upper_exclusive: i128,
    micros_multiplier: i64,
    args: ScalarFunctionArgs,
) -> Result<ColumnarValue> {
    let ScalarFunctionArgs {
        args, number_rows, ..
    } = args;
    let Some(arg) = args.first() else {
        return Err(invalid_arg_count_exec_err(fn_name, (1, 1), 0));
    };
    if args.len() != 1 {
        return Err(invalid_arg_count_exec_err(fn_name, (1, 1), args.len()));
    }
    let out_dt = DataType::Time64(TimeUnit::Microsecond);
    let is_scalar = matches!(arg, ColumnarValue::Scalar(_));
    let leaf = unwrap_dictionary_and_ree(&arg.data_type()).clone();
    if matches!(leaf, DataType::Null) || is_empty_or_any_all_null(number_rows, &args) {
        return null_or_empty_result(&out_dt, is_scalar, number_rows);
    }

    let rows = if is_scalar { 1 } else { number_rows };
    let unpacked = unpack_if_encoded(&arg.to_array(rows)?)?;
    let unpacked_ref = unpacked.as_ref();
    let out_arr: Time64MicrosecondArray = downcast_integer_array!(unpacked_ref => {
        unpacked_ref.try_unary(|v| {
            let wide = i128::from(v);
            if !(0..upper_exclusive).contains(&wide) {
                return exec_err!(
                    "[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION] Invalid TIME value: must be between 00:00:00 and 23:59:59.999999999."
                );
            }
            Ok((wide as i64) * micros_multiplier)
        })?
    }
    other => {
        return Err(unsupported_data_type_exec_err(fn_name, "INTEGRAL", other));
    });
    wrap_unary_output(Arc::new(out_arr), is_scalar)
}

macro_rules! define_integral_time_from_udf {
    ($struct_name:ident, $udf_name:expr_2021, $upper_exclusive:expr_2021, $micros_mul:expr_2021) => {
        #[derive(Debug, PartialEq, Eq, Hash)]
        pub struct $struct_name {
            signature: Signature,
            ansi_mode: bool,
        }

        impl $struct_name {
            pub fn new(ansi_mode: bool) -> Self {
                Self {
                    signature: Signature::any(1, Volatility::Immutable),
                    ansi_mode,
                }
            }

            pub fn ansi_mode(&self) -> bool {
                self.ansi_mode
            }
        }

        impl ScalarUDFImpl for $struct_name {
            fn name(&self) -> &str {
                $udf_name
            }

            fn signature(&self) -> &Signature {
                &self.signature
            }

            fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
                internal_err!(
                    "`return_type` should not be called; `return_field_from_args` is used instead"
                )
            }

            fn return_field_from_args(&self, _args: ReturnFieldArgs) -> Result<FieldRef> {
                Ok(Arc::new(Field::new(
                    self.name(),
                    DataType::Time64(TimeUnit::Microsecond),
                    true,
                )))
            }

            fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
                eval_integral_to_time(self.name(), $upper_exclusive, $micros_mul, args)
            }
        }
    };
}

define_integral_time_from_udf!(TimeFromMillis, "spark_time_from_millis", 86_400_000, 1_000);
define_integral_time_from_udf!(TimeFromMicros, "spark_time_from_micros", 86_400_000_000, 1);
