// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, PrimitiveArray, PrimitiveBuilder, new_empty_array, new_null_array,
};
use arrow::datatypes::{
    DataType, Date32Type, Date64Type, Field, FieldRef, TimeUnit, TimestampMicrosecondType,
};
use datafusion_common::{Result, ScalarValue, exec_datafusion_err, exec_err, internal_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use sail_common::datetime::calendar::{
    MICROS_PER_DAY, MICROS_PER_SECOND, MILLIS_PER_DAY, civil_to_micros_i64,
};
use sail_common::datetime::timezone::{LocalSafeSpan, SparkTimeZone};
use sail_common_datafusion::array::record_batch::cast_timestamp_array_tz_and_unit_masked;
use sail_common_datafusion::data_type::{unpacked_values_nullable, unwrap_dictionary_and_ree};

use crate::error::{invalid_arg_count_exec_err, unsupported_data_type_exec_err};
use crate::scalar::datetime::utils::common::{
    StringArgAccessor, is_empty_or_any_all_null, resolve_optional_spark_tz, to_primitive_array,
    unpack_columnar_to_array, wrap_columnar_output,
};
use crate::scalar::datetime::utils::format::DateTimeFormat;
use crate::scalar::string::utils::memo::StrMemo;

pub mod numeric;

#[derive(Clone, Copy)]
enum FixedDateTimePattern {
    /// `yyyy/MM/dd HH:mm:ss` or `yyyy-MM-dd HH:mm:ss`
    YmdHms { date_sep: u8 },
}

impl FixedDateTimePattern {
    fn from_format(format: &str) -> Option<Self> {
        match format {
            "yyyy/MM/dd HH:mm:ss" => Some(Self::YmdHms { date_sep: b'/' }),
            "yyyy-MM-dd HH:mm:ss" => Some(Self::YmdHms { date_sep: b'-' }),
            _ => None,
        }
    }

    #[inline]
    fn parse_local_micros(self, value: &str) -> Option<i64> {
        match self {
            Self::YmdHms { date_sep } => {
                let Ok(
                    [
                        y0,
                        y1,
                        y2,
                        y3,
                        s0,
                        m0,
                        m1,
                        s1,
                        d0,
                        d1,
                        sp,
                        h0,
                        h1,
                        c0,
                        mi0,
                        mi1,
                        c1,
                        sc0,
                        sc1,
                    ],
                ) = <[u8; 19]>::try_from(value.as_bytes())
                else {
                    return None;
                };
                if s0 != date_sep || s1 != date_sep || sp != b' ' || c0 != b':' || c1 != b':' {
                    return None;
                }
                let y_hi = parse_2_digits(y0, y1)?;
                let y_lo = parse_2_digits(y2, y3)?;
                let year = i64::from(y_hi) * 100 + i64::from(y_lo);
                // `yyyy` is YearOfEra (1..=9999); let the general parser reject year 0000.
                if year == 0 {
                    return None;
                }
                let month = parse_2_digits(m0, m1)?;
                let day = parse_2_digits(d0, d1)?;
                let hour = parse_2_digits(h0, h1)?;
                let minute = parse_2_digits(mi0, mi1)?;
                let second = parse_2_digits(sc0, sc1)?;
                civil_to_micros_i64(year, month, day, hour, minute, second, 0)
            }
        }
    }
}

#[inline]
fn parse_2_digits(b0: u8, b1: u8) -> Option<u8> {
    let d0 = b0.wrapping_sub(b'0');
    let d1 = b1.wrapping_sub(b'0');
    (d0 <= 9 && d1 <= 9).then_some(d0 * 10 + d1)
}

/// Spark 2-argument formatted timestamp parser (`to_timestamp(str, fmt)`,
/// `to_timestamp_ltz(str, fmt)`, `to_timestamp_ntz(str, fmt)`, `try_to_timestamp(str, fmt)`).
/// All 1-argument `to_timestamp*` / `CAST` / `TRY_CAST` operations route through `SparkCast`.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct Timestamp {
    timezone: Option<Arc<str>>,
    parsed_timezone: Option<SparkTimeZone>,
    is_ltz: bool,
    ansi_mode: bool,
    is_try: bool,
    signature: Signature,
}

impl Timestamp {
    pub fn try_new(timezone: Option<Arc<str>>, ansi_mode: bool, is_try: bool) -> Result<Self> {
        let parsed_timezone = timezone
            .as_deref()
            .map(|tz| SparkTimeZone::parse(tz).map_err(|e| exec_datafusion_err!("{e}")))
            .transpose()?;
        let is_ltz = timezone.is_some();
        Ok(Self {
            timezone,
            parsed_timezone,
            is_ltz,
            ansi_mode,
            is_try,
            signature: Signature::user_defined(Volatility::Immutable),
        })
    }

    pub fn with_is_ltz(mut self, is_ltz: bool) -> Self {
        self.is_ltz = is_ltz;
        self
    }

    pub fn timezone(&self) -> Option<&str> {
        self.timezone.as_deref()
    }

    pub fn is_ltz(&self) -> bool {
        self.is_ltz
    }

    pub fn ansi_mode(&self) -> bool {
        self.ansi_mode
    }

    pub fn is_try(&self) -> bool {
        self.is_try
    }

    fn timestamp_type(&self) -> DataType {
        DataType::Timestamp(TimeUnit::Microsecond, self.is_ltz.then(|| Arc::from("UTC")))
    }

    fn null_on_error(&self) -> bool {
        self.is_try || !self.ansi_mode
    }

    /// Handles 2-argument `to_timestamp*(typed_ts_or_date, fmt)`: ignores format completely when
    /// arg 1 is already a typed `DATE` or `TIMESTAMP` (including `NULL` format), and converts
    /// `TIMESTAMP_LTZ <-> TIMESTAMP_NTZ` using the session time zone so wall-clock semantics are
    /// preserved across daylight-saving overlaps.
    fn eval_typed_2arg(
        &self,
        arg: &ColumnarValue,
        spark_tz: &SparkTimeZone,
        rows: usize,
        all_scalars: bool,
    ) -> Result<ColumnarValue> {
        let arr = unpack_columnar_to_array(arg, rows)?;
        if matches!(arr.data_type(), DataType::Timestamp(_, _)) {
            let out = cast_timestamp_array_tz_and_unit_masked(
                &arr,
                &self.timestamp_type(),
                *spark_tz,
                self.is_try,
                None,
            )?;
            return wrap_columnar_output(out, all_scalars);
        }

        let safe = self.is_try;
        let out_tz = self.is_ltz.then(|| Arc::from("UTC"));
        let mut span: Option<LocalSafeSpan> = None;

        let values: Vec<Option<i64>> = match arr.data_type() {
            DataType::Date32 => {
                let d32 = to_primitive_array::<Date32Type>(&arr, "date", self.name())?;
                (0..d32.len())
                    .map(|i| {
                        if d32.is_null(i) {
                            return Ok(None);
                        }
                        let days = d32.value(i);
                        let res = if self.is_ltz {
                            spark_tz.days_to_utc_ticks_with_span(
                                days,
                                TimeUnit::Microsecond,
                                &mut span,
                            )
                        } else {
                            i64::from(days).checked_mul(MICROS_PER_DAY)
                        };
                        match res {
                            Some(v) => Ok(Some(v)),
                            None if safe => Ok(None),
                            None => exec_err!(
                                "[DATETIME_OVERFLOW] Date {days} overflows Timestamp(Microsecond)"
                            ),
                        }
                    })
                    .collect::<Result<_>>()?
            }
            DataType::Date64 => {
                let d64 = to_primitive_array::<Date64Type>(&arr, "date", self.name())?;
                (0..d64.len())
                    .map(|i| {
                        if d64.is_null(i) {
                            return Ok(None);
                        }
                        let days_i64 = d64.value(i).div_euclid(MILLIS_PER_DAY);
                        let res = i32::try_from(days_i64).ok().and_then(|days| {
                            if self.is_ltz {
                                spark_tz.days_to_utc_ticks_with_span(
                                    days,
                                    TimeUnit::Microsecond,
                                    &mut span,
                                )
                            } else {
                                i64::from(days).checked_mul(MICROS_PER_DAY)
                            }
                        });
                        match res {
                            Some(v) => Ok(Some(v)),
                            None if safe => Ok(None),
                            None => exec_err!(
                                "[DATETIME_OVERFLOW] Date64 overflows Timestamp(Microsecond)"
                            ),
                        }
                    })
                    .collect::<Result<_>>()?
            }
            other => {
                return Err(unsupported_data_type_exec_err(
                    self.name(),
                    "STRING, DATE, or TIMESTAMP",
                    other,
                ));
            }
        };
        let out: ArrayRef = Arc::new(
            PrimitiveArray::<TimestampMicrosecondType>::from_iter(values).with_timezone_opt(out_tz),
        );
        wrap_columnar_output(out, all_scalars)
    }
}

impl ScalarUDFImpl for Timestamp {
    fn name(&self) -> &str {
        if self.is_ltz {
            "spark_timestamp"
        } else {
            "spark_timestamp_ntz"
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
        let nullable = self.null_on_error()
            || args.arg_fields.iter().any(|f| {
                f.is_nullable()
                    || unwrap_dictionary_and_ree(f.data_type()).is_null()
                    || unpacked_values_nullable(f.data_type())
            });
        Ok(Arc::new(Field::new(
            self.name(),
            self.timestamp_type(),
            nullable,
        )))
    }

    fn is_strict(&self) -> bool {
        // Typed DATE/TIMESTAMP inputs ignore a NULL format argument, returning non-null.
        false
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let [first, fmt] = arg_types else {
            return Err(invalid_arg_count_exec_err(
                self.name(),
                (2, 2),
                arg_types.len(),
            ));
        };
        let first_coerced = match unwrap_dictionary_and_ree(first) {
            dt if dt.is_string()
                || matches!(
                    dt,
                    DataType::Date32
                        | DataType::Date64
                        | DataType::Timestamp(_, _)
                        | DataType::Null
                ) =>
            {
                first.clone()
            }
            _ => {
                return Err(unsupported_data_type_exec_err(
                    self.name(),
                    "STRING, DATE, or TIMESTAMP",
                    first,
                ));
            }
        };
        let fmt_coerced = match unwrap_dictionary_and_ree(fmt) {
            dt if dt.is_string() => fmt.clone(),
            DataType::Null => DataType::Utf8,
            _ => {
                return Err(unsupported_data_type_exec_err(self.name(), "STRING", fmt));
            }
        };
        Ok(vec![first_coerced, fmt_coerced])
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs {
            args,
            number_rows,
            config_options,
            ..
        } = args;
        let [arg, fmt] = args.as_slice() else {
            return Err(invalid_arg_count_exec_err(self.name(), (2, 2), args.len()));
        };
        let out_dt = self.timestamp_type();
        if number_rows == 0 {
            return Ok(ColumnarValue::Array(new_empty_array(&out_dt)));
        }

        let all_scalars = matches!(
            (arg, fmt),
            (ColumnarValue::Scalar(_), ColumnarValue::Scalar(_))
        );
        let rows = if all_scalars { 1 } else { number_rows };
        let arg_dt = arg.data_type();
        let arg_leaf = unwrap_dictionary_and_ree(&arg_dt);
        if matches!(arg_leaf, DataType::Null) {
            return Ok(if all_scalars {
                ColumnarValue::Scalar(ScalarValue::try_new_null(&out_dt)?)
            } else {
                ColumnarValue::Array(new_null_array(&out_dt, rows))
            });
        }
        if matches!(
            arg_leaf,
            DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, _)
        ) {
            if is_empty_or_any_all_null(rows, &[arg]) {
                return Ok(if all_scalars {
                    ColumnarValue::Scalar(ScalarValue::try_new_null(&out_dt)?)
                } else {
                    ColumnarValue::Array(new_null_array(&out_dt, rows))
                });
            }
            let spark_tz = resolve_optional_spark_tz(
                self.parsed_timezone,
                self.timezone.as_deref(),
                &config_options,
            )?;
            return self.eval_typed_2arg(arg, &spark_tz, rows, all_scalars);
        }

        if is_empty_or_any_all_null(rows, &[arg, fmt]) {
            return Ok(if all_scalars {
                ColumnarValue::Scalar(ScalarValue::try_new_null(&out_dt)?)
            } else {
                ColumnarValue::Array(new_null_array(&out_dt, rows))
            });
        }

        let spark_tz = resolve_optional_spark_tz(
            self.parsed_timezone,
            self.timezone.as_deref(),
            &config_options,
        )?;
        let fmt_acc = StringArgAccessor::try_from_columnar(fmt, rows)?;

        let val_acc = StringArgAccessor::try_from_columnar(arg, rows)?;
        if val_acc.len() != fmt_acc.len() {
            return exec_err!("spark_timestamp value and format arrays must have the same length");
        }
        let safe = self.null_on_error();
        let is_ltz = self.is_ltz;
        let parse_one = |s: &str, compiled: &DateTimeFormat| -> Result<Option<i64>> {
            let res = compiled.parse_wide(s).and_then(|parsed| {
                if is_ltz {
                    parsed.to_utc_ticks(TimeUnit::Microsecond, &spark_tz)
                } else {
                    parsed.to_ntz_ticks(TimeUnit::Microsecond, true)
                }
            });
            match res {
                Ok(v) => Ok(Some(v)),
                Err(_) if safe => Ok(None),
                Err(e) => {
                    exec_err!("[CANNOT_PARSE_TIMESTAMP] Text '{s}' could not be parsed: {e}")
                }
            }
        };

        let mut builder =
            PrimitiveBuilder::<TimestampMicrosecondType>::with_capacity(val_acc.len());
        if let Some(scalar_pat) = fmt_acc.as_scalar_str() {
            let Some(pat) = scalar_pat else {
                return wrap_columnar_output(new_null_array(&out_dt, val_acc.len()), all_scalars);
            };
            let compiled = DateTimeFormat::for_parsing_cached(pat)?;
            if let Some(fast) = FixedDateTimePattern::from_format(pat) {
                if !is_ltz {
                    for i in 0..val_acc.len() {
                        match val_acc.value_at(i) {
                            None => builder.append_null(),
                            Some(s) => match fast.parse_local_micros(s) {
                                Some(local_micros) => builder.append_value(local_micros),
                                None => builder.append_option(parse_one(s, compiled.as_ref())?),
                            },
                        }
                    }
                } else if let Some(fixed_secs) = spark_tz.fixed_offset_secs() {
                    let fixed_offset_micros = i64::from(fixed_secs) * MICROS_PER_SECOND;
                    for i in 0..val_acc.len() {
                        match val_acc.value_at(i) {
                            None => builder.append_null(),
                            Some(s) => {
                                if let Some(local_micros) = fast.parse_local_micros(s)
                                    && let Some(utc_micros) =
                                        local_micros.checked_sub(fixed_offset_micros)
                                {
                                    builder.append_value(utc_micros);
                                } else {
                                    builder.append_option(parse_one(s, compiled.as_ref())?);
                                }
                            }
                        }
                    }
                } else {
                    let mut local_span: Option<LocalSafeSpan> = None;
                    for i in 0..val_acc.len() {
                        match val_acc.value_at(i) {
                            None => builder.append_null(),
                            Some(s) => {
                                if let Some(local_micros) = fast.parse_local_micros(s)
                                    && let Some(utc_micros) = spark_tz.local_to_utc_ticks_with_span(
                                        local_micros,
                                        TimeUnit::Microsecond,
                                        &mut local_span,
                                    )
                                {
                                    builder.append_value(utc_micros);
                                } else {
                                    builder.append_option(parse_one(s, compiled.as_ref())?);
                                }
                            }
                        }
                    }
                }
            } else {
                for i in 0..val_acc.len() {
                    match val_acc.value_at(i) {
                        None => builder.append_null(),
                        Some(s) => builder.append_option(parse_one(s, compiled.as_ref())?),
                    }
                }
            }
        } else {
            let mut fmt_memo = StrMemo::<Arc<DateTimeFormat>>::new();
            for i in 0..val_acc.len() {
                let (Some(s), Some(pat)) = (val_acc.value_at(i), fmt_acc.value_at(i)) else {
                    builder.append_null();
                    continue;
                };
                let compiled =
                    fmt_memo.get_or_try_insert_ref(pat, DateTimeFormat::for_parsing_cached)?;
                builder.append_option(parse_one(s, compiled.as_ref())?);
            }
        }

        let tz_label = self.is_ltz.then(|| Arc::from("UTC"));
        let out: ArrayRef = Arc::new(builder.finish().with_timezone_opt(tz_label));
        wrap_columnar_output(out, all_scalars)
    }
}
