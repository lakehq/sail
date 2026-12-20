// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, ArrowNativeTypeOp, ArrowPrimitiveType, AsArray, Decimal128Array, Int64Array,
    PrimitiveArray, StringBuilder, Time64MicrosecondArray, Time64NanosecondArray,
    TimestampMicrosecondArray, downcast_integer_array, new_null_array,
};
use arrow::datatypes::{
    ArrowTimestampType, DataType, Decimal32Type, Decimal64Type, Decimal128Type, Decimal256Type,
    DecimalType, Field, FieldRef, Float16Type, Float32Type, Float64Type, Int64Type,
    Time64MicrosecondType, TimeUnit, TimestampMicrosecondType, i256,
};
use datafusion_common::{Result, ScalarValue, exec_datafusion_err, exec_err, internal_err};
use datafusion_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion_expr::{
    ColumnarValue, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use sail_common::datetime::calendar::{MICROS_PER_DAY, NANOS_PER_DAY, ticks_per_second};
use sail_common::datetime::timezone::{SparkTimeZone, UtcSpan};
use sail_common_datafusion::data_type::{unpacked_values_nullable, unwrap_dictionary_and_ree};
use sail_common_datafusion::metadata::field_with_time_precision;
use sail_common_datafusion::session::time_zone::effective_query_start_utc_micros;

use crate::error::{invalid_arg_count_exec_err, unsupported_data_type_exec_err};
use crate::scalar::datetime::time::time_data_type_for_precision;
use crate::scalar::datetime::utils::common::{
    StrMemo, StringArgAccessor, cast_arg_to_int64, resolve_required_spark_tz, scalar_str_ref,
    short_circuit_empty_or_null, to_primitive_array, unpack_array_if_encoded, with_time_array,
    with_timestamp_array, wrap_columnar_output,
};
use crate::scalar::datetime::utils::format::{DateTimeFormat, WideDateTimeFormatInput};

const DEFAULT_UNIXTIME_FORMAT: &str = "yyyy-MM-dd HH:mm:ss";
const TS_DEC_OVF: &str = "[DATETIME_OVERFLOW] Datetime operation overflow: create a TIMESTAMP from decimal seconds since the epoch.";
const TS_DEC_RND: &str = "ArithmeticException: Rounding necessary";
const TIME_OOB: &str = "[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION] Invalid TIME value: must be between 00:00:00 and 23:59:59.999999999.";
const TIME_OVF: &str =
    "[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION] Overflow in TIME conversion.";

#[inline]
fn trunc_prec(v: i64, max_p: u8, p: u8) -> i64 {
    let p = p.min(max_p);
    if p == max_p {
        v
    } else {
        let f = 10_i64.pow(u32::from(max_p - p));
        v.div_euclid(f) * f
    }
}

fn unary_nullable(args: &ReturnFieldArgs, floats_nullable: bool) -> bool {
    args.arg_fields.first().is_none_or(|f| {
        let leaf = unwrap_dictionary_and_ree(f.data_type());
        f.is_nullable()
            || unpacked_values_nullable(f.data_type())
            || leaf.is_null()
            || (floats_nullable
                && matches!(
                    leaf,
                    DataType::Float16 | DataType::Float32 | DataType::Float64
                ))
    })
}

fn prep_unary(
    fn_name: &str,
    out_dt: &DataType,
    args: &ScalarFunctionArgs,
) -> Result<std::result::Result<(ArrayRef, bool), ColumnarValue>> {
    let [arg] = args.args.as_slice() else {
        return Err(invalid_arg_count_exec_err(fn_name, (1, 1), args.args.len()));
    };
    if let Some(short) = short_circuit_empty_or_null(&args.args, args.number_rows, out_dt)? {
        return Ok(Err(short));
    }
    let is_scalar = matches!(arg, ColumnarValue::Scalar(_));
    let rows = if is_scalar { 1 } else { args.number_rows };
    Ok(Ok((
        unpack_array_if_encoded(&arg.to_array(rows)?)?,
        is_scalar,
    )))
}

// ---------------------------------------------------------------------------
// Clock UDFs (`current_date`, `current_time`, `localtimestamp`)
// ---------------------------------------------------------------------------

macro_rules! define_clock_udf {
    ($name:ident, $sql:expr_2021, $has_p:tt, $out_dt:expr_2021, $eval:expr_2021) => {
        #[derive(Debug, PartialEq, Eq, Hash)]
        pub struct $name {
            session_timezone: Arc<str>,
            parsed_tz: Option<SparkTimeZone>,
            precision: u8,
            signature: Signature,
        }
        impl $name {
            define_clock_udf!(@ctor $has_p);
            pub fn session_timezone(&self) -> &str {
                &self.session_timezone
            }
        }
        impl ScalarUDFImpl for $name {
            fn name(&self) -> &str {
                $sql
            }
            fn signature(&self) -> &Signature {
                &self.signature
            }
            fn return_type(&self, _: &[DataType]) -> Result<DataType> {
                internal_err!(
                    "`return_type` should not be called; `return_field_from_args` is used instead"
                )
            }
            fn return_field_from_args(&self, _: ReturnFieldArgs) -> Result<FieldRef> {
                Ok(Arc::new(Field::new(
                    self.name(),
                    ($out_dt)(self.precision),
                    false,
                )))
            }
            fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
                let tz = resolve_required_spark_tz(self.parsed_tz, &self.session_timezone)?;
                let now_us = effective_query_start_utc_micros(&args.config_options, None);
                Ok(ColumnarValue::Scalar(($eval)(
                    tz,
                    self.precision,
                    now_us,
                    0_u32,
                )?))
            }
            fn should_evaluate_const(&self, _: &[&ScalarValue]) -> bool {
                false
            }
            fn simplify(&self, _: Vec<Expr>, info: &SimplifyContext) -> Result<ExprSimplifyResult> {
                let tz = resolve_required_spark_tz(self.parsed_tz, &self.session_timezone)?;
                let (now_us, sub_ns) = match info.query_execution_start_time() {
                    Some(dt) => (
                        dt.timestamp_micros(),
                        chrono::Timelike::nanosecond(&dt) % 1_000,
                    ),
                    None => (effective_query_start_utc_micros(info.config_options(), None), 0),
                };
                Ok(ExprSimplifyResult::Simplified(Expr::Literal(
                    ($eval)(tz, self.precision, now_us, sub_ns)?,
                    None,
                )))
            }
        }
    };
    (@ctor false) => {
        pub fn new(session_timezone: Arc<str>) -> Self {
            let parsed_tz = SparkTimeZone::parse(&session_timezone).ok();
            Self {
                session_timezone,
                parsed_tz,
                precision: 0,
                signature: Signature::nullary(Volatility::Stable),
            }
        }
    };
    (@ctor true) => {
        pub fn new(session_timezone: Arc<str>, precision: u8) -> Self {
            let parsed_tz = SparkTimeZone::parse(&session_timezone).ok();
            Self {
                session_timezone,
                parsed_tz,
                precision: precision.min(9),
                signature: Signature::nullary(Volatility::Stable),
            }
        }
        pub fn precision(&self) -> u8 {
            self.precision
        }
    };
}

fn local_ts_unit(p: u8) -> TimeUnit {
    match p {
        0 => TimeUnit::Second,
        1..=3 => TimeUnit::Millisecond,
        4..=6 => TimeUnit::Microsecond,
        _ => TimeUnit::Nanosecond,
    }
}

define_clock_udf!(
    CurrentDate,
    "current_date",
    false,
    |_| DataType::Date32,
    |tz: SparkTimeZone, _: u8, us: i64, _: u32| -> Result<ScalarValue> {
        Ok(ScalarValue::Date32(Some(
            tz.current_date_days(us)
                .ok_or_else(|| exec_datafusion_err!("[DATETIME_OVERFLOW] current_date overflow"))?,
        )))
    }
);

define_clock_udf!(
    CurrentTime,
    "current_time",
    true,
    time_data_type_for_precision,
    |tz: SparkTimeZone, p: u8, us: i64, sub_ns: u32| -> Result<ScalarValue> {
        let off = tz.offset_secs_at_utc_ticks(us, TimeUnit::Microsecond);
        let local_us = i128::from(us) + i128::from(off) * 1_000_000;
        let tod_ns = (local_us.rem_euclid(i128::from(MICROS_PER_DAY)) * 1_000) as i64
            + i64::from(sub_ns % 1_000);
        let ns = trunc_prec(tod_ns, 9, p);
        Ok(match p {
            0 => ScalarValue::Time32Second(Some(ns.div_euclid(1_000_000_000) as i32)),
            1..=3 => ScalarValue::Time32Millisecond(Some(ns.div_euclid(1_000_000) as i32)),
            4..=6 => ScalarValue::Time64Microsecond(Some(ns.div_euclid(1_000))),
            _ => ScalarValue::Time64Nanosecond(Some(ns)),
        })
    }
);

define_clock_udf!(
    LocalTimestamp,
    "localtimestamp",
    true,
    |p: u8| DataType::Timestamp(local_ts_unit(p), None),
    |tz: SparkTimeZone, p: u8, us: i64, sub_ns: u32| -> Result<ScalarValue> {
        let local_us = tz
            .utc_to_local_ticks(us, TimeUnit::Microsecond)
            .ok_or_else(|| exec_datafusion_err!("[DATETIME_OVERFLOW] localtimestamp overflow"))?;
        Ok(match local_ts_unit(p) {
            TimeUnit::Second => {
                ScalarValue::TimestampSecond(Some(local_us.div_euclid(1_000_000)), None)
            }
            TimeUnit::Millisecond => ScalarValue::TimestampMillisecond(
                Some(trunc_prec(local_us, 6, p).div_euclid(1_000)),
                None,
            ),
            TimeUnit::Microsecond => {
                ScalarValue::TimestampMicrosecond(Some(trunc_prec(local_us, 6, p)), None)
            }
            TimeUnit::Nanosecond => {
                let ns = local_us
                    .checked_mul(1_000)
                    .and_then(|v| v.checked_add(i64::from(sub_ns % 1_000)))
                    .ok_or_else(|| {
                        exec_datafusion_err!(
                            "[DATETIME_OVERFLOW] localtimestamp nanosecond overflow"
                        )
                    })?;
                ScalarValue::TimestampNanosecond(Some(trunc_prec(ns, 9, p)), None)
            }
        })
    }
);

// ---------------------------------------------------------------------------
// `from_unixtime(sec[, format])`
// ---------------------------------------------------------------------------

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct FromUnixTime {
    session_timezone: Arc<str>,
    parsed_tz: Option<SparkTimeZone>,
    signature: Signature,
}

impl FromUnixTime {
    pub fn new(session_timezone: Arc<str>) -> Self {
        let parsed_tz = SparkTimeZone::parse(&session_timezone).ok();
        Self {
            session_timezone,
            parsed_tz,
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
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }
    fn return_field_from_args(&self, _: ReturnFieldArgs) -> Result<FieldRef> {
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
        let sec_dt = sec_arg.data_type();
        let sec_leaf = unwrap_dictionary_and_ree(&sec_dt);
        if !sec_leaf.is_numeric() && !sec_leaf.is_string() && !sec_leaf.is_null() {
            return Err(unsupported_data_type_exec_err(
                self.name(),
                "BIGINT",
                sec_leaf,
            ));
        }
        if let Some(fmt_arg) = args.get(1) {
            let fmt_dt = fmt_arg.data_type();
            let fmt_leaf = unwrap_dictionary_and_ree(&fmt_dt);
            if !fmt_leaf.is_string() && !fmt_leaf.is_null() {
                return Err(unsupported_data_type_exec_err(
                    self.name(),
                    "STRING",
                    fmt_leaf,
                ));
            }
        }
        if let Some(short) = short_circuit_empty_or_null(&args, number_rows, &DataType::Utf8)? {
            return Ok(short);
        }
        let all_scalars = args.iter().all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let rows = if all_scalars { 1 } else { number_rows };
        let sec_prim = if *sec_leaf == DataType::Int64 {
            let sec_arr = unpack_array_if_encoded(&sec_arg.to_array(rows)?)?;
            to_primitive_array::<Int64Type>(&sec_arr, "seconds", self.name())?
        } else {
            cast_arg_to_int64(sec_arg, false, rows, self.name())?
        };
        if sec_prim.null_count() == sec_prim.len() {
            return wrap_columnar_output(new_null_array(&DataType::Utf8, rows), all_scalars);
        }

        let spark_tz = resolve_required_spark_tz(self.parsed_tz, &self.session_timezone)?;
        let raw_tz = self.session_timezone.as_ref();
        let mut span: Option<UtcSpan> = None;
        let mut builder =
            StringBuilder::with_capacity(sec_prim.len(), sec_prim.len().saturating_mul(24));

        let static_fmt = match args.get(1) {
            None => Some(DateTimeFormat::for_formatting_cached(
                DEFAULT_UNIXTIME_FORMAT,
            )?),
            Some(ColumnarValue::Scalar(sv)) => match scalar_str_ref(sv)? {
                Some(pat) => Some(DateTimeFormat::for_formatting_cached(pat)?),
                None => {
                    return wrap_columnar_output(
                        new_null_array(&DataType::Utf8, rows),
                        all_scalars,
                    );
                }
            },
            Some(_) => None,
        };

        if let Some(fmt) = static_fmt {
            for i in 0..sec_prim.len() {
                if sec_prim.is_null(i) {
                    builder.append_null();
                } else {
                    let input = WideDateTimeFormatInput::from_utc_ticks_with_span(
                        sec_prim.value(i).wrapping_mul(1_000_000),
                        TimeUnit::Microsecond,
                        spark_tz,
                        raw_tz,
                        &mut span,
                    )?;
                    fmt.write_into(input, &mut builder)?;
                    builder.append_value("");
                }
            }
        } else if let Some(fmt_arg) = args.get(1) {
            let fmt_dt = fmt_arg.data_type();
            let fmt_leaf = unwrap_dictionary_and_ree(&fmt_dt);
            if !fmt_leaf.is_string() {
                return Err(unsupported_data_type_exec_err(
                    self.name(),
                    "STRING",
                    fmt_leaf,
                ));
            }
            let fmt_acc = StringArgAccessor::try_from_columnar(fmt_arg, sec_prim.len())?;
            if sec_prim.len() != fmt_acc.len() {
                return exec_err!(
                    "from_unixtime: seconds length ({}) does not match format length ({})",
                    sec_prim.len(),
                    fmt_acc.len()
                );
            }
            let mut memo = StrMemo::<Arc<DateTimeFormat>>::new();
            for i in 0..sec_prim.len() {
                let Some(pat) = (!sec_prim.is_null(i))
                    .then(|| fmt_acc.value_at(i))
                    .flatten()
                else {
                    builder.append_null();
                    continue;
                };
                let fmt = memo.get_or_try_insert(pat, DateTimeFormat::for_formatting_cached)?;
                let input = WideDateTimeFormatInput::from_utc_ticks_with_span(
                    sec_prim.value(i).wrapping_mul(1_000_000),
                    TimeUnit::Microsecond,
                    spark_tz,
                    raw_tz,
                    &mut span,
                )?;
                fmt.write_into(input, &mut builder)?;
                builder.append_value("");
            }
        }
        wrap_columnar_output(Arc::new(builder.finish()), all_scalars)
    }
}

// ---------------------------------------------------------------------------
// Unified numeric <-> timestamp / time kernels
// ---------------------------------------------------------------------------

trait ExactDecInt: ArrowNativeTypeOp + Copy + Ord {
    fn from_i128(v: i128) -> Self;
    fn into_i64(self) -> Option<i64>;
}
impl ExactDecInt for i128 {
    #[inline]
    fn from_i128(v: i128) -> Self {
        v
    }
    #[inline]
    fn into_i64(self) -> Option<i64> {
        i64::try_from(self).ok()
    }
}
impl ExactDecInt for i256 {
    #[inline]
    fn from_i128(v: i128) -> Self {
        i256::from_i128(v)
    }
    #[inline]
    fn into_i64(self) -> Option<i64> {
        self.to_i128().and_then(|v| i64::try_from(v).ok())
    }
}

struct ExactScaleSpec {
    target_exp: i32,
    min_incl: i128,
    max_incl: i128,
    post_div: i64,
    overflow_msg: &'static str,
    rounding_msg: &'static str,
}

fn scale_exact_decimal<D: DecimalType, W: ExactDecInt, Out: ArrowPrimitiveType<Native = i64>>(
    values: &PrimitiveArray<D>,
    spec: &ExactScaleSpec,
    to_wide: impl Fn(D::Native) -> W,
) -> Result<PrimitiveArray<Out>> {
    let shift = spec.target_exp - i32::from(values.scale());
    let (zero, ten) = (W::ZERO, W::from_i128(10));
    let (min_w, max_w) = (W::from_i128(spec.min_incl), W::from_i128(spec.max_incl));
    if shift >= 0 {
        let factor = ten.pow_checked(shift as u32).ok();
        values.try_unary::<_, Out, _>(|raw| {
            let v = to_wide(raw);
            if v == zero {
                return Ok(0);
            }
            let Some(scaled) = (v >= zero || spec.min_incl < 0)
                .then(|| factor.and_then(|f| v.mul_checked(f).ok()))
                .flatten()
                .filter(|&s| s >= min_w && s <= max_w)
                .and_then(W::into_i64)
            else {
                return exec_err!("{}", spec.overflow_msg);
            };
            Ok(scaled / spec.post_div)
        })
    } else {
        let divisor_opt = ten.pow_checked(shift.unsigned_abs()).ok();
        values.try_unary::<_, Out, _>(|raw| {
            let v = to_wide(raw);
            if v == zero {
                return Ok(0);
            }
            let Some(divisor) = divisor_opt else {
                return exec_err!("{}", spec.rounding_msg);
            };
            let Ok((q, r)) = v.div_rem_checked(divisor) else {
                return exec_err!("{}", spec.overflow_msg);
            };
            if q > max_w || q < min_w || (q == max_w && r > zero) || (q == min_w && r < zero) {
                return exec_err!("{}", spec.overflow_msg);
            }
            if r != zero {
                return exec_err!("{}", spec.rounding_msg);
            }
            let Some(out) = q.into_i64() else {
                return exec_err!("{}", spec.overflow_msg);
            };
            Ok(out / spec.post_div)
        })
    }
}

fn eval_numeric_seconds<Out: ArrowPrimitiveType<Native = i64>>(
    fn_name: &str,
    unpacked: &ArrayRef,
    spec: &ExactScaleSpec,
    eval_f64: impl Fn(f64) -> Result<Option<i64>>,
    eval_i128: impl Fn(i128) -> Result<i64>,
) -> Result<PrimitiveArray<Out>> {
    fn map_float<T, Out>(
        arr: &PrimitiveArray<T>,
        f: &impl Fn(f64) -> Result<Option<i64>>,
    ) -> Result<PrimitiveArray<Out>>
    where
        T: ArrowPrimitiveType,
        T::Native: Into<f64>,
        Out: ArrowPrimitiveType<Native = i64>,
    {
        let mut b = arrow::array::PrimitiveBuilder::<Out>::with_capacity(arr.len());
        for i in 0..arr.len() {
            if arr.is_null(i) {
                b.append_null();
            } else {
                b.append_option(f(arr.value(i).into())?);
            }
        }
        Ok(b.finish())
    }
    match unpacked.data_type() {
        DataType::Float16 => map_float(
            &to_primitive_array::<Float16Type>(unpacked, "arg", fn_name)?,
            &eval_f64,
        ),
        DataType::Float32 => map_float(
            &to_primitive_array::<Float32Type>(unpacked, "arg", fn_name)?,
            &eval_f64,
        ),
        DataType::Float64 => map_float(
            &to_primitive_array::<Float64Type>(unpacked, "arg", fn_name)?,
            &eval_f64,
        ),
        DataType::Decimal32(..) => scale_exact_decimal(
            &to_primitive_array::<Decimal32Type>(unpacked, "arg", fn_name)?,
            spec,
            i128::from,
        ),
        DataType::Decimal64(..) => scale_exact_decimal(
            &to_primitive_array::<Decimal64Type>(unpacked, "arg", fn_name)?,
            spec,
            i128::from,
        ),
        DataType::Decimal128(..) => scale_exact_decimal(
            &to_primitive_array::<Decimal128Type>(unpacked, "arg", fn_name)?,
            spec,
            |x| x,
        ),
        DataType::Decimal256(..) => scale_exact_decimal(
            &to_primitive_array::<Decimal256Type>(unpacked, "arg", fn_name)?,
            spec,
            |x| x,
        ),
        _ => {
            let arr_ref = unpacked.as_ref();
            downcast_integer_array!(arr_ref => {
                arr_ref.try_unary::<_, Out, _>(|v| eval_i128(i128::from(v)))
            }
            other => Err(unsupported_data_type_exec_err(fn_name, "NUMERIC", other)))
        }
    }
}

fn eval_timestamp_seconds(fn_name: &str, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
    let out_dt = DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC")));
    let (unpacked, is_scalar) = match prep_unary(fn_name, &out_dt, &args)? {
        Ok(v) => v,
        Err(short) => return Ok(short),
    };
    let spec = ExactScaleSpec {
        target_exp: 6,
        min_incl: i128::from(i64::MIN),
        max_incl: i128::from(i64::MAX),
        post_div: 1,
        overflow_msg: TS_DEC_OVF,
        rounding_msg: TS_DEC_RND,
    };
    let ts: TimestampMicrosecondArray = eval_numeric_seconds(
        fn_name,
        &unpacked,
        &spec,
        |d| Ok(d.is_finite().then_some((d * 1_000_000.0) as i64)),
        |wide| {
            wide.checked_mul(1_000_000)
                .and_then(|m| i64::try_from(m).ok())
                .ok_or_else(|| {
                    exec_datafusion_err!(
                        "[DATETIME_OVERFLOW] Datetime operation overflow: create a TIMESTAMP from {wide} seconds since the epoch."
                    )
                })
        },
    )?;
    wrap_columnar_output(Arc::new(ts.with_timezone("UTC")), is_scalar)
}

fn time_from_seconds_needs_nanos(arg_dt: &DataType) -> bool {
    match unwrap_dictionary_and_ree(arg_dt) {
        DataType::Float16 | DataType::Float32 | DataType::Float64 => true,
        DataType::Decimal32(_, s)
        | DataType::Decimal64(_, s)
        | DataType::Decimal128(_, s)
        | DataType::Decimal256(_, s) => *s > 6,
        _ => false,
    }
}

fn eval_time_from_seconds(fn_name: &str, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
    // Spark's `TimeFromSeconds` declares `TimeType(6)` (`TIME(6)`). For `Null`, integral types,
    // and `Decimal*(p, s <= 6)`, exact values fit losslessly in canonical `Time64(Microsecond)`.
    // For `Float*` and `Decimal*(p, s > 6)`, we emit `Time64(Nanosecond)` tagged with
    // `sail:time_precision = "6"` so exact nanosecond ticks are retained without truncation.
    let emit_nanos = args.return_field.data_type() == &DataType::Time64(TimeUnit::Nanosecond);
    let out_dt = if emit_nanos {
        DataType::Time64(TimeUnit::Nanosecond)
    } else {
        DataType::Time64(TimeUnit::Microsecond)
    };
    let (unpacked, is_scalar) = match prep_unary(fn_name, &out_dt, &args)? {
        Ok(v) => v,
        Err(short) => return Ok(short),
    };
    let post_div = if emit_nanos { 1 } else { 1_000 };
    let int_scale = if emit_nanos { 1_000_000_000 } else { 1_000_000 };
    let spec = ExactScaleSpec {
        target_exp: 9,
        min_incl: 0,
        max_incl: i128::from(NANOS_PER_DAY - 1),
        post_div,
        overflow_msg: TIME_OOB,
        rounding_msg: TIME_OVF,
    };
    let eval_f64 = |d: f64| {
        if !d.is_finite() {
            return exec_err!(
                "[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION] Cannot convert NaN or Infinite value to TIME."
            );
        }
        let nanos = (d * 1_000_000_000.0) as i64;
        if d < 0.0 || !(0..NANOS_PER_DAY).contains(&nanos) {
            return exec_err!("{TIME_OOB}");
        }
        Ok(Some(nanos / post_div))
    };
    let eval_i128 = |wide: i128| {
        if !(0..86_400_i128).contains(&wide) {
            return exec_err!("{TIME_OOB}");
        }
        Ok((wide as i64) * int_scale)
    };
    let out: ArrayRef = if emit_nanos {
        let arr: Time64NanosecondArray =
            eval_numeric_seconds(fn_name, &unpacked, &spec, eval_f64, eval_i128)?;
        Arc::new(arr)
    } else {
        let arr: Time64MicrosecondArray =
            eval_numeric_seconds(fn_name, &unpacked, &spec, eval_f64, eval_i128)?;
        Arc::new(arr)
    };
    wrap_columnar_output(out, is_scalar)
}

fn eval_integral_to_ts(
    fn_name: &str,
    label: &str,
    scale: i128,
    args: ScalarFunctionArgs,
) -> Result<ColumnarValue> {
    let out_dt = DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC")));
    let (unpacked, is_scalar) = match prep_unary(fn_name, &out_dt, &args)? {
        Ok(v) => v,
        Err(short) => return Ok(short),
    };
    let arr_ref = unpacked.as_ref();
    let ts: TimestampMicrosecondArray = downcast_integer_array!(arr_ref => {
        arr_ref.try_unary::<_, TimestampMicrosecondType, _>(|v| {
            let wide = i128::from(v);
            wide.checked_mul(scale).and_then(|m| i64::try_from(m).ok()).ok_or_else(|| {
                exec_datafusion_err!(
                    "[DATETIME_OVERFLOW] Datetime operation overflow: create a TIMESTAMP from {wide} {label} since the epoch."
                )
            })
        })?
    }
    other => return Err(unsupported_data_type_exec_err(fn_name, "INTEGRAL", other)));
    wrap_columnar_output(Arc::new(ts.with_timezone("UTC")), is_scalar)
}

fn eval_integral_to_time(
    fn_name: &str,
    upper_excl: i128,
    us_mul: i64,
    args: ScalarFunctionArgs,
) -> Result<ColumnarValue> {
    let (unpacked, is_scalar) =
        match prep_unary(fn_name, &DataType::Time64(TimeUnit::Microsecond), &args)? {
            Ok(v) => v,
            Err(short) => return Ok(short),
        };
    let arr_ref = unpacked.as_ref();
    let out: Time64MicrosecondArray = downcast_integer_array!(arr_ref => {
        arr_ref.try_unary::<_, Time64MicrosecondType, _>(|v| {
            let wide = i128::from(v);
            if !(0..upper_excl).contains(&wide) {
                return exec_err!("{TIME_OOB}");
            }
            Ok((wide as i64) * us_mul)
        })?
    }
    other => return Err(unsupported_data_type_exec_err(fn_name, "INTEGRAL", other)));
    wrap_columnar_output(Arc::new(out), is_scalar)
}

fn eval_ts_to_unix(
    fn_name: &str,
    target: TimeUnit,
    args: ScalarFunctionArgs,
) -> Result<ColumnarValue> {
    let (unpacked, is_scalar) = match prep_unary(fn_name, &DataType::Int64, &args)? {
        Ok(v) => v,
        Err(short) => return Ok(short),
    };
    if !matches!(unpacked.data_type(), DataType::Timestamp(_, _)) {
        return exec_err!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve `{fn_name}` due to data type mismatch: The first parameter requires the \"TIMESTAMP\" or \"TIMESTAMP_NTZ\" type, however got \"{}\".",
            unpacked.data_type()
        );
    }
    let dst = ticks_per_second(target);
    let out: Int64Array = with_timestamp_array!(&unpacked, |T, arr| {
        let src = ticks_per_second(<T as ArrowTimestampType>::UNIT);
        if src == dst {
            Ok(Int64Array::new(arr.values().clone(), arr.nulls().cloned()))
        } else if src > dst {
            let div = src / dst;
            Ok(arr.unary::<_, Int64Type>(|v| v.div_euclid(div)))
        } else {
            let mul = dst / src;
            arr.try_unary::<_, Int64Type, _>(|v| {
                v.checked_mul(mul).ok_or_else(|| {
                    exec_datafusion_err!(
                        "[DATETIME_OVERFLOW] Datetime operation overflow converting {v} to epoch integer."
                    )
                })
            })
        }
    })?;
    wrap_columnar_output(Arc::new(out), is_scalar)
}

fn eval_time_to_seconds(fn_name: &str, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
    let (unpacked, is_scalar) = match prep_unary(fn_name, &DataType::Decimal128(14, 6), &args)? {
        Ok(v) => v,
        Err(short) => return Ok(short),
    };
    let dec: Decimal128Array = with_time_array!(&unpacked, |_T, arr, unit| {
        Ok(match unit {
            TimeUnit::Second => arr.unary::<_, Decimal128Type>(|s| i128::from(s) * 1_000_000),
            TimeUnit::Millisecond => arr.unary::<_, Decimal128Type>(|ms| i128::from(ms) * 1_000),
            TimeUnit::Microsecond => arr.unary::<_, Decimal128Type>(i128::from),
            TimeUnit::Nanosecond => arr.unary::<_, Decimal128Type>(|ns| {
                let n = i128::from(ns);
                let (q, r) = (n / 1_000, (n % 1_000).abs());
                if r >= 500 {
                    if n >= 0 { q + 1 } else { q - 1 }
                } else {
                    q
                }
            }),
        })
    })?
    .with_precision_and_scale(14, 6)?;
    wrap_columnar_output(Arc::new(dec), is_scalar)
}

fn eval_time_to_int(
    fn_name: &str,
    millis: bool,
    args: ScalarFunctionArgs,
) -> Result<ColumnarValue> {
    let (unpacked, is_scalar) = match prep_unary(fn_name, &DataType::Int64, &args)? {
        Ok(v) => v,
        Err(short) => return Ok(short),
    };
    if !millis
        && unpacked.data_type() == &DataType::Time64(TimeUnit::Microsecond)
        && let Some(arr) = unpacked.as_primitive_opt::<Time64MicrosecondType>()
    {
        return wrap_columnar_output(
            Arc::new(Int64Array::new(arr.values().clone(), arr.nulls().cloned())),
            is_scalar,
        );
    }
    let dst = if millis { 1_000 } else { 1_000_000 };
    let out: Int64Array = with_time_array!(&unpacked, |_T, arr, unit| {
        let src = ticks_per_second(unit);
        Ok(if src == dst {
            arr.unary::<_, Int64Type>(crate::scalar::datetime::utils::common::time_tick_i64)
        } else if src > dst {
            let div = src / dst;
            arr.unary::<_, Int64Type>(|v| {
                crate::scalar::datetime::utils::common::time_tick_i64(v).div_euclid(div)
            })
        } else {
            let mul = dst / src;
            arr.unary::<_, Int64Type>(|v| {
                crate::scalar::datetime::utils::common::time_tick_i64(v) * mul
            })
        })
    })?;
    wrap_columnar_output(Arc::new(out), is_scalar)
}

macro_rules! define_epoch_udf {
    ($name:ident, $sql:expr_2021, $dt:expr_2021, $null:expr_2021, $eval:expr_2021) => {
        #[derive(Debug, PartialEq, Eq, Hash)]
        pub struct $name {
            signature: Signature,
        }
        impl Default for $name {
            fn default() -> Self {
                Self::new()
            }
        }
        impl $name {
            pub fn new() -> Self {
                Self {
                    signature: Signature::any(1, Volatility::Immutable),
                }
            }
        }
        impl ScalarUDFImpl for $name {
            fn name(&self) -> &str {
                $sql
            }
            fn signature(&self) -> &Signature {
                &self.signature
            }
            fn return_type(&self, _: &[DataType]) -> Result<DataType> {
                internal_err!(
                    "`return_type` should not be called; `return_field_from_args` is used instead"
                )
            }
            fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
                Ok(Arc::new(Field::new(self.name(), $dt, ($null)(&args))))
            }
            fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
                ($eval)(self.name(), args)
            }
        }
    };
}

define_epoch_udf!(
    TimestampSeconds,
    "spark_timestamp_seconds",
    DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
    |a: &ReturnFieldArgs| unary_nullable(a, true),
    eval_timestamp_seconds
);
define_epoch_udf!(
    TimestampMillis,
    "spark_timestamp_millis",
    DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
    |a: &ReturnFieldArgs| unary_nullable(a, false),
    |n: &str, a: ScalarFunctionArgs| eval_integral_to_ts(n, "milliseconds", 1_000, a)
);
define_epoch_udf!(
    TimestampMicros,
    "spark_timestamp_micros",
    DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
    |a: &ReturnFieldArgs| unary_nullable(a, false),
    |n: &str, a: ScalarFunctionArgs| eval_integral_to_ts(n, "microseconds", 1, a)
);
define_epoch_udf!(
    UnixSeconds,
    "spark_unix_seconds",
    DataType::Int64,
    |a: &ReturnFieldArgs| unary_nullable(a, false),
    |n: &str, a: ScalarFunctionArgs| eval_ts_to_unix(n, TimeUnit::Second, a)
);
define_epoch_udf!(
    UnixMillis,
    "spark_unix_millis",
    DataType::Int64,
    |a: &ReturnFieldArgs| unary_nullable(a, false),
    |n: &str, a: ScalarFunctionArgs| eval_ts_to_unix(n, TimeUnit::Millisecond, a)
);
define_epoch_udf!(
    UnixMicros,
    "spark_unix_micros",
    DataType::Int64,
    |a: &ReturnFieldArgs| unary_nullable(a, false),
    |n: &str, a: ScalarFunctionArgs| eval_ts_to_unix(n, TimeUnit::Microsecond, a)
);
define_epoch_udf!(
    TimeToSeconds,
    "spark_time_to_seconds",
    DataType::Decimal128(14, 6),
    |_: &ReturnFieldArgs| true,
    eval_time_to_seconds
);
define_epoch_udf!(
    TimeToMillis,
    "spark_time_to_millis",
    DataType::Int64,
    |_: &ReturnFieldArgs| true,
    |n: &str, a: ScalarFunctionArgs| eval_time_to_int(n, true, a)
);
define_epoch_udf!(
    TimeToMicros,
    "spark_time_to_micros",
    DataType::Int64,
    |_: &ReturnFieldArgs| true,
    |n: &str, a: ScalarFunctionArgs| eval_time_to_int(n, false, a)
);
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct TimeFromSeconds {
    signature: Signature,
}

impl Default for TimeFromSeconds {
    fn default() -> Self {
        Self::new()
    }
}

impl TimeFromSeconds {
    pub fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for TimeFromSeconds {
    fn name(&self) -> &str {
        "spark_time_from_seconds"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let needs_nanos = args
            .arg_fields
            .first()
            .is_some_and(|f| time_from_seconds_needs_nanos(f.data_type()));
        let field = if needs_nanos {
            field_with_time_precision(
                Field::new(self.name(), DataType::Time64(TimeUnit::Nanosecond), true),
                6,
            )
        } else {
            Field::new(self.name(), DataType::Time64(TimeUnit::Microsecond), true)
        };
        Ok(Arc::new(field))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        eval_time_from_seconds(self.name(), args)
    }
}
define_epoch_udf!(
    TimeFromMillis,
    "spark_time_from_millis",
    DataType::Time64(TimeUnit::Microsecond),
    |_: &ReturnFieldArgs| true,
    |n: &str, a: ScalarFunctionArgs| eval_integral_to_time(n, 86_400_000, 1_000, a)
);
define_epoch_udf!(
    TimeFromMicros,
    "spark_time_from_micros",
    DataType::Time64(TimeUnit::Microsecond),
    |_: &ReturnFieldArgs| true,
    |n: &str, a: ScalarFunctionArgs| eval_integral_to_time(n, 86_400_000_000, 1, a)
);
