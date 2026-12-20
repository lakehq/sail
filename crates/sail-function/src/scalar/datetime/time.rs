// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, Time32MillisecondArray, Time32SecondArray, Time64MicrosecondArray,
    Time64NanosecondArray, new_empty_array, new_null_array,
};
use arrow::datatypes::{ArrowTimestampType, DataType, Field, FieldRef, TimeUnit};
use datafusion_common::config::ConfigOptions;
use datafusion_common::{Result, ScalarValue, exec_datafusion_err, exec_err, internal_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use sail_common::datetime::calendar::{
    NANOS_PER_DAY, NANOS_PER_MICRO, NANOS_PER_MILLI, NANOS_PER_SECOND, ticks_per_day,
    ticks_per_second,
};
use sail_common::datetime::parse::parse_time_nanoseconds;
use sail_common::datetime::timezone::{SparkTimeZone, UtcSpan};
use sail_common_datafusion::data_type::{unpacked_values_nullable, unwrap_dictionary_and_ree};
use sail_common_datafusion::session::time_zone::session_spark_time_zone;

use crate::error::{invalid_arg_count_exec_err, unsupported_data_type_exec_err};
use crate::scalar::datetime::make_date::finish_columnar;
use crate::scalar::datetime::utils::common::{
    StrMemo, StringArgAccessor, short_circuit_empty_or_null, strip_dict_and_ree,
    unpack_array_if_encoded, with_time_array, with_timestamp_array,
};
use crate::scalar::datetime::utils::format::DateTimeFormat;

const DEFAULT_TIME_PATTERN: &str = "HH:mm:ss.SSSSSS";

pub fn time_data_type_for_precision(precision: u8) -> DataType {
    match precision {
        0 => DataType::Time32(TimeUnit::Second),
        1..=3 => DataType::Time32(TimeUnit::Millisecond),
        4..=6 => DataType::Time64(TimeUnit::Microsecond),
        _ => DataType::Time64(TimeUnit::Nanosecond),
    }
}

pub fn time_precision_for_data_type(dt: &DataType) -> Option<u8> {
    match dt {
        DataType::Time32(TimeUnit::Second) => Some(0),
        DataType::Time32(TimeUnit::Millisecond) => Some(3),
        DataType::Time64(TimeUnit::Microsecond) => Some(6),
        DataType::Time64(TimeUnit::Nanosecond) => Some(9),
        _ => None,
    }
}

#[inline]
fn truncate_nanos(nanos: i64, precision: u8) -> i64 {
    let p = precision.min(9);
    if p == 9 {
        nanos
    } else {
        let factor = 10_i64.pow(9 - u32::from(p));
        nanos.div_euclid(factor) * factor
    }
}

fn finish_time_array_from_nanos(values: Vec<Option<i64>>, precision: u8) -> ArrayRef {
    match precision {
        0 => Arc::new(Time32SecondArray::from_iter(values.into_iter().map(|v| {
            v.map(|ns| truncate_nanos(ns, precision).div_euclid(NANOS_PER_SECOND) as i32)
        }))),
        1..=3 => Arc::new(Time32MillisecondArray::from_iter(values.into_iter().map(
            |v| v.map(|ns| truncate_nanos(ns, precision).div_euclid(NANOS_PER_MILLI) as i32),
        ))),
        4..=6 => Arc::new(Time64MicrosecondArray::from_iter(values.into_iter().map(
            |v| v.map(|ns| truncate_nanos(ns, precision).div_euclid(NANOS_PER_MICRO)),
        ))),
        _ => Arc::new(Time64NanosecondArray::from_iter(
            values
                .into_iter()
                .map(|v| v.map(|ns| truncate_nanos(ns, precision))),
        )),
    }
}

#[inline]
fn timestamp_ticks_to_tod_nanos(
    ticks: i64,
    unit: TimeUnit,
    tz: Option<&SparkTimeZone>,
    cached_span: &mut Option<UtcSpan>,
) -> i64 {
    let tps = i128::from(ticks_per_second(unit));
    let npt = i128::from(NANOS_PER_SECOND / ticks_per_second(unit));
    let tpd = i128::from(ticks_per_day(unit));
    let local_tod = match tz {
        None => i128::from(ticks).rem_euclid(tpd),
        Some(spark_tz) => {
            let off = spark_tz.offset_secs_at_utc_ticks_with_span(ticks, unit, cached_span);
            (i128::from(ticks) + i128::from(off) * tps).rem_euclid(tpd)
        }
    };
    ((local_tod * npt).rem_euclid(i128::from(NANOS_PER_DAY))) as i64
}

/// Spark-compatible `to_time` / `try_to_time` (`is_cast == false`) and
/// `CAST` / `TRY_CAST` to `TIME(p)` (`is_cast == true`).
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct Time {
    signature: Signature,
    is_try: bool,
    timezone: Option<Arc<str>>,
    parsed_timezone: Option<SparkTimeZone>,
    ansi_mode: bool,
    precision: u8,
    is_cast: bool,
}

impl Time {
    pub fn new(is_try: bool) -> Self {
        Self::from_parts(is_try, None, true, 6, false)
    }

    pub fn new_cast(
        ansi_mode: bool,
        timezone: Option<Arc<str>>,
        precision: u8,
        is_try: bool,
    ) -> Self {
        Self::from_parts(is_try, timezone, ansi_mode, precision, true)
    }

    pub fn from_parts(
        is_try: bool,
        timezone: Option<Arc<str>>,
        ansi_mode: bool,
        precision: u8,
        is_cast: bool,
    ) -> Self {
        let parsed_timezone = timezone
            .as_deref()
            .and_then(|s| SparkTimeZone::parse(s).ok());
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
            is_try,
            timezone,
            parsed_timezone,
            ansi_mode,
            precision: precision.min(9),
            is_cast,
        }
    }

    pub fn is_try(&self) -> bool {
        self.is_try
    }
    pub fn timezone(&self) -> Option<&str> {
        self.timezone.as_deref()
    }
    pub fn timezone_arc(&self) -> Option<&Arc<str>> {
        self.timezone.as_ref()
    }
    pub fn ansi_mode(&self) -> bool {
        self.ansi_mode
    }
    pub fn precision(&self) -> u8 {
        self.precision
    }
    pub fn is_cast(&self) -> bool {
        self.is_cast
    }
    pub fn null_on_error(&self) -> bool {
        self.is_try || (self.is_cast && !self.ansi_mode)
    }

    fn target_data_type(&self) -> DataType {
        if self.is_cast {
            time_data_type_for_precision(self.precision)
        } else {
            DataType::Time64(TimeUnit::Microsecond)
        }
    }

    fn resolve_spark_tz(&self, config: &ConfigOptions) -> Result<SparkTimeZone> {
        if let Some(tz) = self.parsed_timezone {
            return Ok(tz);
        }
        match self.timezone.as_deref() {
            Some(tz) => SparkTimeZone::parse(tz).map_err(|e| exec_datafusion_err!("{e}")),
            None => Ok(session_spark_time_zone(config)),
        }
    }

    fn invoke_cast(
        &self,
        arg: &ColumnarValue,
        config: &ConfigOptions,
        number_rows: usize,
    ) -> Result<ColumnarValue> {
        let out_dt = self.target_data_type();
        let is_scalar = matches!(arg, ColumnarValue::Scalar(_));
        let rows = if is_scalar { 1 } else { number_rows };
        let leaf_dt = unwrap_dictionary_and_ree(&arg.data_type()).clone();

        if matches!(leaf_dt, DataType::Null) {
            return Ok(if is_scalar {
                ColumnarValue::Scalar(ScalarValue::try_new_null(&out_dt)?)
            } else if number_rows == 0 {
                ColumnarValue::Array(new_empty_array(&out_dt))
            } else {
                ColumnarValue::Array(new_null_array(&out_dt, number_rows))
            });
        }

        let values: Vec<Option<i64>> = if leaf_dt.is_string() {
            let safe = self.null_on_error();
            let acc = StringArgAccessor::try_from_columnar(arg, rows)?;
            (0..acc.len())
                .map(|i| match acc.value_at(i) {
                    None => Ok(None),
                    Some(s) => match parse_time_nanoseconds(s) {
                        Some(ns) => Ok(Some(ns)),
                        None if safe => Ok(None),
                        None => exec_err!(
                            "[CAST_INVALID_INPUT] The value '{s}' of the type \"STRING\" cannot be cast to \"TIME({})\" because it is malformed.",
                            self.precision
                        ),
                    },
                })
                .collect::<Result<_>>()?
        } else {
            let arr = unpack_array_if_encoded(&arg.to_array(rows)?)?;
            match &leaf_dt {
                DataType::Time32(_) | DataType::Time64(_) => {
                    with_time_array!(&arr, |_T, a, unit| {
                        let scale = NANOS_PER_SECOND / ticks_per_second(unit);
                        Ok((0..a.len())
                            .map(|i| {
                                (!a.is_null(i)).then(|| {
                                    crate::scalar::datetime::utils::common::time_tick_i64(
                                        a.value(i),
                                    )
                                    .saturating_mul(scale)
                                })
                            })
                            .collect())
                    })?
                }
                DataType::Timestamp(_, tz_opt) => {
                    let spark_tz = tz_opt
                        .is_some()
                        .then(|| self.resolve_spark_tz(config))
                        .transpose()?;
                    let mut cached_span = None;
                    with_timestamp_array!(&arr, |T, a| {
                        Ok((0..a.len())
                            .map(|i| {
                                (!a.is_null(i)).then(|| {
                                    timestamp_ticks_to_tod_nanos(
                                        a.value(i),
                                        T::UNIT,
                                        spark_tz.as_ref(),
                                        &mut cached_span,
                                    )
                                })
                            })
                            .collect())
                    })?
                }
                other => {
                    return Err(unsupported_data_type_exec_err(
                        self.name(),
                        "STRING, TIME, TIMESTAMP or NULL",
                        other,
                    ));
                }
            }
        };

        finish_columnar(
            finish_time_array_from_nanos(values, self.precision),
            is_scalar,
        )
    }

    fn invoke_parse_function(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs {
            args, number_rows, ..
        } = args;
        let Some(first) = args.first() else {
            return Err(invalid_arg_count_exec_err(self.name(), (1, 2), 0));
        };
        if args.len() > 2 {
            return Err(invalid_arg_count_exec_err(self.name(), (1, 2), args.len()));
        }
        for (idx, a) in args.iter().enumerate() {
            let dt = a.data_type();
            let leaf = unwrap_dictionary_and_ree(&dt);
            if !leaf.is_string() && !leaf.is_null() {
                let ord = if idx == 0 { "first" } else { "second" };
                return exec_err!(
                    "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve `{}` due to data type mismatch: The {ord} parameter requires the \"STRING\" type, however got \"{leaf}\".",
                    self.name()
                );
            }
        }
        let out_dt = DataType::Time64(TimeUnit::Microsecond);
        if let Some(short) = short_circuit_empty_or_null(&args, number_rows, &out_dt)? {
            return Ok(short);
        }

        let all_scalars = args.iter().all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let rows = if all_scalars { 1 } else { number_rows };
        let val_acc = StringArgAccessor::try_from_columnar(first, rows)?;

        let out: Time64MicrosecondArray = if let Some(fmt_arg) = args.get(1) {
            let fmt_acc = StringArgAccessor::try_from_columnar(fmt_arg, rows)?;
            if val_acc.len() != fmt_acc.len() {
                return exec_err!(
                    "{}: value array length ({}) does not match format array length ({})",
                    self.name(),
                    val_acc.len(),
                    fmt_acc.len()
                );
            }
            let is_try = self.is_try;
            let mut fmt_memo = StrMemo::<Option<Arc<DateTimeFormat>>>::new();
            (0..val_acc.len())
                .map(|i| {
                    let (Some(value), Some(pattern)) = (val_acc.value_at(i), fmt_acc.value_at(i))
                    else {
                        return Ok(None);
                    };
                    let compiled_opt = fmt_memo.get_or_try_insert(pattern, |pat| {
                        match DateTimeFormat::for_time_parsing_cached(pat) {
                            Ok(f) => Ok(Some(f)),
                            Err(_) if is_try => Ok(None),
                            Err(e) => Err(e),
                        }
                    })?;
                    match compiled_opt {
                        Some(format) => match format.parse_wide(value) {
                            Ok(parsed) => Ok(Some(parsed.to_time_nanos().div_euclid(NANOS_PER_MICRO))),
                            Err(_) if is_try => Ok(None),
                            Err(_) => exec_err!(
                                "[CANNOT_PARSE_TIME] The input string '{value}' cannot be parsed to a TIME value because it does not match to the datetime format '{pattern}'."
                            ),
                        },
                        None => Ok(None),
                    }
                })
                .collect::<Result<_>>()?
        } else {
            (0..val_acc.len())
                .map(|i| match val_acc.value_at(i) {
                    None => Ok(None),
                    Some(s) => match parse_time_nanoseconds(s) {
                        Some(ns) => Ok(Some(ns.div_euclid(NANOS_PER_MICRO))),
                        None if self.is_try => Ok(None),
                        None => exec_err!(
                            "[CANNOT_PARSE_TIME] The input string '{s}' cannot be parsed to a TIME value because it does not match to the datetime format '{DEFAULT_TIME_PATTERN}'."
                        ),
                    },
                })
                .collect::<Result<_>>()?
        };
        finish_columnar(Arc::new(out), all_scalars)
    }
}

impl ScalarUDFImpl for Time {
    fn name(&self) -> &str {
        match (self.is_cast, self.is_try) {
            (true, true) => "spark_try_cast_time",
            (true, false) => "spark_cast_time",
            (false, true) => "try_to_time",
            (false, false) => "to_time",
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
        let target_dt = self.target_data_type();
        let nullable = if self.is_cast {
            match args.arg_fields {
                [arg] => {
                    let arg_null = arg.is_nullable() || unpacked_values_nullable(arg.data_type());
                    let leaf = unwrap_dictionary_and_ree(arg.data_type());
                    if !self.is_try {
                        arg_null || leaf.is_string()
                    } else {
                        match leaf {
                            DataType::Null => arg_null,
                            dt if dt == &target_dt
                                && time_precision_for_data_type(dt) == Some(self.precision) =>
                            {
                                arg_null
                            }
                            _ => true,
                        }
                    }
                }
                _ => true,
            }
        } else {
            true
        };
        Ok(Arc::new(Field::new(self.name(), target_dt, nullable)))
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let max_args = if self.is_cast { 1 } else { 2 };
        let range = (1_i32, max_args as i32);
        if !(1..=max_args).contains(&arg_types.len()) {
            return Err(invalid_arg_count_exec_err(
                self.name(),
                range,
                arg_types.len(),
            ));
        }
        let Some(first) = arg_types.first() else {
            return Err(invalid_arg_count_exec_err(self.name(), range, 0));
        };
        let first_coerced = if self.is_cast {
            match unwrap_dictionary_and_ree(first) {
                DataType::Utf8
                | DataType::LargeUtf8
                | DataType::Utf8View
                | DataType::Time32(_)
                | DataType::Time64(_)
                | DataType::Timestamp(_, _)
                | DataType::Null => strip_dict_and_ree(first),
                other => {
                    return Err(unsupported_data_type_exec_err(
                        self.name(),
                        "STRING, TIME, TIMESTAMP or NULL",
                        other,
                    ));
                }
            }
        } else {
            match unwrap_dictionary_and_ree(first) {
                dt if dt.is_string() => strip_dict_and_ree(first),
                DataType::Null => DataType::Utf8,
                other => {
                    return exec_err!(
                        "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve `{}` due to data type mismatch: The first parameter requires the \"STRING\" type, however got \"{other}\".",
                        self.name()
                    );
                }
            }
        };
        let mut coerced = vec![first_coerced];
        if let Some(format) = arg_types.get(1) {
            match unwrap_dictionary_and_ree(format) {
                dt if dt.is_string() => coerced.push(strip_dict_and_ree(format)),
                DataType::Null => coerced.push(DataType::Utf8),
                other => {
                    return exec_err!(
                        "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve `{}` due to data type mismatch: The second parameter requires the \"STRING\" type, however got \"{other}\".",
                        self.name()
                    );
                }
            }
        }
        Ok(coerced)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if self.is_cast {
            let Some(first) = args.args.first() else {
                return Err(invalid_arg_count_exec_err(self.name(), (1, 1), 0));
            };
            self.invoke_cast(first, &args.config_options, args.number_rows)
        } else {
            self.invoke_parse_function(args)
        }
    }
}
