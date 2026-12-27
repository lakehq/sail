// SPDX-License-Identifier: Apache-2.0

use std::cell::Cell;
use std::fmt::Display;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, Int64Array, Int64Builder, new_empty_array, new_null_array,
};
use arrow::datatypes::{DataType, Date32Type, Date64Type, Field, FieldRef, TimeUnit};
use datafusion_common::{
    DataFusionError, Result, ScalarValue, exec_datafusion_err, exec_err, internal_err,
};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use sail_common::datetime::calendar::{MICROS_PER_SECOND, MILLIS_PER_DAY, NANOS_PER_MICRO};
use sail_common::datetime::timezone::{LocalSafeSpan, SparkTimeZone};
use sail_common_datafusion::array::encoding::invoke_lifted_columnar;
use sail_common_datafusion::data_type::{unpacked_values_nullable, unwrap_dictionary_and_ree};

use crate::error::{invalid_arg_count_exec_err, unsupported_data_type_exec_err};
use crate::scalar::datetime::utils::common::{
    PinnedTimeZone, StringArgAccessor, scalar_str_ref, short_circuit_empty_or_null,
    with_timestamp_array,
};
use crate::scalar::datetime::utils::format::{DateTimeFormat, FixedDateTimePattern};
use crate::scalar::string::utils::memo::StrMemo;

const DEFAULT_PATTERN: &str = "yyyy-MM-dd HH:mm:ss";

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct UnixTimestamp {
    signature: Signature,
    session_timezone: PinnedTimeZone,
    ansi_mode: bool,
}

impl UnixTimestamp {
    pub fn new(session_timezone: Arc<str>, ansi_mode: bool) -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
            session_timezone: PinnedTimeZone::new(session_timezone),
            ansi_mode,
        }
    }

    pub fn session_timezone(&self) -> &str {
        self.session_timezone.as_str()
    }

    pub fn ansi_mode(&self) -> bool {
        self.ansi_mode
    }
}

#[inline]
fn date32_to_epoch_secs(
    days: i32,
    spark_tz: &SparkTimeZone,
    local_span: &Cell<Option<LocalSafeSpan>>,
) -> Result<i64> {
    let mut s = local_span.get();
    let res = spark_tz.days_to_utc_ticks_with_span(days, TimeUnit::Second, &mut s);
    local_span.set(s);
    res.ok_or_else(|| {
        exec_datafusion_err!("[DATETIME_OVERFLOW] Date32 {days} overflows unix_timestamp seconds")
    })
}

impl ScalarUDFImpl for UnixTimestamp {
    fn name(&self) -> &str {
        "spark_unix_timestamp"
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
        if !matches!(arg_types.len(), 1 | 2) {
            return Err(invalid_arg_count_exec_err(
                self.name(),
                (1, 2),
                arg_types.len(),
            ));
        }
        let Some(first) = arg_types.first() else {
            return Err(invalid_arg_count_exec_err(self.name(), (1, 2), 0));
        };
        let first_coerced = match unwrap_dictionary_and_ree(first) {
            DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
            | DataType::Date32
            | DataType::Date64
            | DataType::Timestamp(_, _)
            | DataType::Null => first.clone(),
            _ => {
                return Err(unsupported_data_type_exec_err(
                    self.name(),
                    "STRING, DATE, TIMESTAMP or NULL",
                    first,
                ));
            }
        };

        let mut coerced = vec![first_coerced];
        if let Some(format) = arg_types.get(1) {
            match unwrap_dictionary_and_ree(format) {
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
                    coerced.push(format.clone());
                }
                DataType::Null => coerced.push(DataType::Utf8),
                _ => {
                    return Err(unsupported_data_type_exec_err(
                        self.name(),
                        "STRING",
                        format,
                    ));
                }
            }
        }
        Ok(coerced)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let nullable = !self.ansi_mode
            || args.arg_fields.iter().any(|field| {
                field.is_nullable()
                    || unwrap_dictionary_and_ree(field.data_type()).is_null()
                    || unpacked_values_nullable(field.data_type())
            });
        Ok(Arc::new(Field::new(self.name(), DataType::Int64, nullable)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs {
            args, number_rows, ..
        } = args;
        let Some(first) = args.first() else {
            return Err(invalid_arg_count_exec_err(self.name(), (1, 2), 0));
        };
        if args.len() > 2 {
            return Err(invalid_arg_count_exec_err(self.name(), (1, 2), args.len()));
        }
        let first_dt = first.data_type();
        let first_leaf = unwrap_dictionary_and_ree(&first_dt);

        // Typed `DATE` and `TIMESTAMP*` ignore any second `format` argument.
        match first_leaf {
            DataType::Date32 | DataType::Date64 => {
                if number_rows == 0 {
                    return Ok(ColumnarValue::Array(new_empty_array(&DataType::Int64)));
                }
                return self.invoke_with_date(first, number_rows);
            }
            DataType::Timestamp(_, _) => {
                if number_rows == 0 {
                    return Ok(ColumnarValue::Array(new_empty_array(&DataType::Int64)));
                }
                return invoke_with_timestamp(first, number_rows);
            }
            DataType::Null => {
                return Ok(
                    short_circuit_empty_or_null(&args, number_rows, &DataType::Int64)?
                        .unwrap_or_else(|| ColumnarValue::Scalar(ScalarValue::Int64(None))),
                );
            }
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {}
            other => {
                return exec_err!("spark_unix_timestamp function unsupported data type: {other}");
            }
        }

        if let Some(short) = short_circuit_empty_or_null(&args, number_rows, &DataType::Int64)? {
            return Ok(short);
        }

        let safe = !self.ansi_mode;
        let spark_tz = self.session_timezone.resolve()?;

        match args.as_slice() {
            [val_arg] => {
                let format = DateTimeFormat::for_parsing_cached(DEFAULT_PATTERN)?;
                let fixed = FixedDateTimePattern::from_format(DEFAULT_PATTERN);
                self.eval_with_compiled_format(
                    val_arg,
                    number_rows,
                    format.as_ref(),
                    fixed,
                    &spark_tz,
                    safe,
                )
            }
            [val_arg, ColumnarValue::Scalar(fmt_sv)] => {
                let Some(pattern) = scalar_str_ref(fmt_sv)? else {
                    return Ok(if matches!(val_arg, ColumnarValue::Scalar(_)) {
                        ColumnarValue::Scalar(ScalarValue::Int64(None))
                    } else {
                        ColumnarValue::Array(new_null_array(&DataType::Int64, number_rows))
                    });
                };
                let format = DateTimeFormat::for_parsing_cached(pattern)?;
                let fixed = FixedDateTimePattern::from_format(pattern);
                self.eval_with_compiled_format(
                    val_arg,
                    number_rows,
                    format.as_ref(),
                    fixed,
                    &spark_tz,
                    safe,
                )
            }
            [val_arg, ColumnarValue::Array(fmt_arr)] => {
                let fmt_acc = StringArgAccessor::try_from_array(fmt_arr)?;
                let val_acc = StringArgAccessor::try_from_columnar(val_arg, fmt_acc.len())?;
                if val_acc.len() != fmt_acc.len() {
                    return exec_err!(
                        "spark_unix_timestamp value and format arrays must have the same length"
                    );
                }
                let mut fmt_memo =
                    StrMemo::<(Arc<DateTimeFormat>, Option<FixedDateTimePattern>)>::new();
                let mut local_span: Option<LocalSafeSpan> = None;
                let mut b = Int64Builder::with_capacity(val_acc.len());
                for i in 0..val_acc.len() {
                    match (val_acc.value_at(i), fmt_acc.value_at(i)) {
                        (Some(v), Some(pat)) => {
                            let (format, fixed) = fmt_memo.get_or_try_insert_ref(pat, |p| {
                                Ok((
                                    DateTimeFormat::for_parsing_cached(p)?,
                                    FixedDateTimePattern::from_format(p),
                                ))
                            })?;
                            b.append_option(formatted_string_to_seconds(
                                v,
                                format.as_ref(),
                                *fixed,
                                &spark_tz,
                                &mut local_span,
                                safe,
                            )?);
                        }
                        _ => b.append_null(),
                    }
                }
                Ok(ColumnarValue::Array(Arc::new(b.finish())))
            }
            other => Err(invalid_arg_count_exec_err(self.name(), (1, 2), other.len())),
        }
    }
}

fn invoke_with_timestamp(first: &ColumnarValue, number_rows: usize) -> Result<ColumnarValue> {
    invoke_lifted_columnar(first, number_rows, |arr| {
        with_timestamp_array!(arr, |T, typed| {
            // Spark `ToTimestamp.eval` (`datetimeExpressions.scala:2161-2163`):
            // `Timestamp(us)` truncates toward zero (`micros / 1_000_000`), and `Timestamp(ns)`
            // floors to `epochMicros = floorDiv(nanos, 1_000)` before truncating toward zero to seconds.
            let out: Int64Array = match <T as arrow::datatypes::ArrowTimestampType>::UNIT {
                TimeUnit::Second => {
                    // K2: zero-copy buffer reinterpretation on Timestamp(Second, _).
                    Int64Array::new(typed.values().clone(), typed.nulls().cloned())
                }
                TimeUnit::Millisecond => typed.unary(|v| v / 1_000),
                TimeUnit::Microsecond => typed.unary(|v| v / MICROS_PER_SECOND),
                TimeUnit::Nanosecond => {
                    typed.unary(|v| v.div_euclid(NANOS_PER_MICRO) / MICROS_PER_SECOND)
                }
            };
            Ok(Arc::new(out) as ArrayRef)
        })
    })
}

impl UnixTimestamp {
    fn eval_with_compiled_format(
        &self,
        val_arg: &ColumnarValue,
        number_rows: usize,
        format: &DateTimeFormat,
        fixed: Option<FixedDateTimePattern>,
        spark_tz: &SparkTimeZone,
        safe: bool,
    ) -> Result<ColumnarValue> {
        let mut local_span: Option<LocalSafeSpan> = None;
        invoke_lifted_columnar(val_arg, number_rows, |arr| {
            if arr.data_type() == &DataType::Null || arr.null_count() == arr.len() {
                return Ok(new_null_array(&DataType::Int64, arr.len()));
            }
            let acc = StringArgAccessor::try_from_array(arr)?;
            let mut b = Int64Builder::with_capacity(acc.len());
            for i in 0..acc.len() {
                match acc.value_at(i) {
                    None => b.append_null(),
                    Some(s) => b.append_option(formatted_string_to_seconds(
                        s,
                        format,
                        fixed,
                        spark_tz,
                        &mut local_span,
                        safe,
                    )?),
                }
            }
            Ok(Arc::new(b.finish()))
        })
    }

    fn invoke_with_date(&self, first: &ColumnarValue, number_rows: usize) -> Result<ColumnarValue> {
        let spark_tz = self.session_timezone.resolve()?;
        let local_span = Cell::new(None::<LocalSafeSpan>);
        invoke_lifted_columnar(first, number_rows, |arr| match arr.data_type() {
            DataType::Date32 => {
                let a = arr
                    .as_primitive_opt::<Date32Type>()
                    .ok_or_else(|| exec_datafusion_err!("expected Date32"))?;
                let res: Int64Array =
                    a.try_unary(|d| date32_to_epoch_secs(d, &spark_tz, &local_span))?;
                Ok(Arc::new(res))
            }
            DataType::Date64 => {
                let a = arr
                    .as_primitive_opt::<Date64Type>()
                    .ok_or_else(|| exec_datafusion_err!("expected Date64"))?;
                let res: Int64Array = a.try_unary(|ms| {
                    let days = i32::try_from(ms.div_euclid(MILLIS_PER_DAY)).map_err(|_| {
                        exec_datafusion_err!(
                            "[DATETIME_OVERFLOW] Date64 value {ms} out of Date32 range"
                        )
                    })?;
                    date32_to_epoch_secs(days, &spark_tz, &local_span)
                })?;
                Ok(Arc::new(res))
            }
            DataType::Null => Ok(new_null_array(&DataType::Int64, arr.len())),
            other => exec_err!("expected Date32 or Date64, got {other}"),
        })
    }
}

#[inline]
fn formatted_string_to_seconds(
    value: &str,
    format: &DateTimeFormat,
    fixed: Option<FixedDateTimePattern>,
    session_tz: &SparkTimeZone,
    local_span: &mut Option<LocalSafeSpan>,
    safe: bool,
) -> Result<Option<i64>> {
    // K2: 19-byte ASCII fast-path + `LocalSafeSpan` cache (zero `DateTimeFormat` dispatch, zero `i128`).
    if let Some(fixed) = fixed
        && let Some(local_us) = fixed.parse_local_micros(value)
        && let Some(utc_us) =
            session_tz.local_to_utc_ticks_with_span(local_us, TimeUnit::Microsecond, local_span)
    {
        return Ok(Some(utc_us / MICROS_PER_SECOND));
    }

    // K1 + K2: zero-alloc `parse_wide_opt` when `safe == true` + `to_utc_micros_with_span`.
    if safe {
        let Some(parsed) = format.parse_wide_opt(value) else {
            return Ok(None);
        };
        let Ok(utc_micros) = parsed.to_utc_micros_with_span(session_tz, local_span) else {
            return Ok(None);
        };
        return Ok(Some(utc_micros / MICROS_PER_SECOND));
    }

    let parsed = format.parse_wide(value).map_err(timestamp_parse_error)?;
    let utc_micros = parsed
        .to_utc_micros_with_span(session_tz, local_span)
        .map_err(timestamp_parse_error)?;
    // Spark `unix_timestamp` truncates toward zero (`micros / 1_000_000`).
    Ok(Some(utc_micros / MICROS_PER_SECOND))
}

#[cold]
fn timestamp_parse_error(error: impl Display) -> DataFusionError {
    exec_datafusion_err!("Error parsing timestamp: [CANNOT_PARSE_TIMESTAMP] {error}")
}
