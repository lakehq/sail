// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, PrimitiveArray, Time32MillisecondBuilder, Time32SecondBuilder,
    Time64MicrosecondArray, Time64MicrosecondBuilder, Time64NanosecondBuilder, new_empty_array,
    new_null_array,
};
use arrow::datatypes::{
    DataType, Field, FieldRef, Time32MillisecondType, Time32SecondType, Time64MicrosecondType,
    Time64NanosecondType, TimeUnit, TimestampMicrosecondType, TimestampMillisecondType,
    TimestampNanosecondType, TimestampSecondType,
};
use datafusion_common::config::ConfigOptions;
use datafusion_common::{Result, ScalarValue, exec_datafusion_err, exec_err, internal_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use sail_common::datetime::parse::parse_time_nanoseconds;
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common_datafusion::data_type::{unpacked_values_nullable, unwrap_dictionary_and_ree};
use sail_common_datafusion::session::time_zone::session_spark_time_zone;

use crate::error::{invalid_arg_count_exec_err, unsupported_data_type_exec_err};
use crate::scalar::datetime::utils::exec::{
    StringColumnAccessor, is_empty_or_any_all_null, scalar_string_value,
};
use crate::scalar::datetime::utils::format::DateTimeFormat;

const DEFAULT_TIME_PATTERN: &str = "HH:mm:ss.SSSSSS";

const NANOS_PER_DAY: i128 = 86_400_000_000_000;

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

fn truncate_nanos_to_precision(nanos: i64, precision: u8) -> i64 {
    let p = precision.min(9);
    if p == 9 {
        nanos
    } else {
        let factor = 10_i64.pow(9 - u32::from(p));
        nanos.div_euclid(factor) * factor
    }
}

fn time_scalar_from_nanos(nanos: Option<i64>, precision: u8) -> ScalarValue {
    let truncated = nanos.map(|ns| truncate_nanos_to_precision(ns, precision));
    match precision {
        0 => ScalarValue::Time32Second(truncated.map(|ns| ns.div_euclid(1_000_000_000) as i32)),
        1..=3 => {
            ScalarValue::Time32Millisecond(truncated.map(|ns| ns.div_euclid(1_000_000) as i32))
        }
        4..=6 => ScalarValue::Time64Microsecond(truncated.map(|ns| ns.div_euclid(1_000))),
        _ => ScalarValue::Time64Nanosecond(truncated),
    }
}

fn finish_time_array_from_nanos(values: Vec<Option<i64>>, precision: u8) -> ArrayRef {
    match precision {
        0 => {
            let mut b = Time32SecondBuilder::with_capacity(values.len());
            for v in values {
                b.append_option(v.map(|ns| {
                    truncate_nanos_to_precision(ns, precision).div_euclid(1_000_000_000) as i32
                }));
            }
            Arc::new(b.finish())
        }
        1..=3 => {
            let mut b = Time32MillisecondBuilder::with_capacity(values.len());
            for v in values {
                b.append_option(v.map(|ns| {
                    truncate_nanos_to_precision(ns, precision).div_euclid(1_000_000) as i32
                }));
            }
            Arc::new(b.finish())
        }
        4..=6 => {
            let mut b = Time64MicrosecondBuilder::with_capacity(values.len());
            for v in values {
                b.append_option(
                    v.map(|ns| truncate_nanos_to_precision(ns, precision).div_euclid(1_000)),
                );
            }
            Arc::new(b.finish())
        }
        _ => {
            let mut b = Time64NanosecondBuilder::with_capacity(values.len());
            for v in values {
                b.append_option(v.map(|ns| truncate_nanos_to_precision(ns, precision)));
            }
            Arc::new(b.finish())
        }
    }
}

fn timestamp_ticks_to_time_of_day_nanos(
    ticks: i64,
    unit: TimeUnit,
    tz: Option<&SparkTimeZone>,
) -> i64 {
    let (ticks_per_sec, nanos_per_tick): (i128, i128) = match unit {
        TimeUnit::Second => (1, 1_000_000_000),
        TimeUnit::Millisecond => (1_000, 1_000_000),
        TimeUnit::Microsecond => (1_000_000, 1_000),
        TimeUnit::Nanosecond => (1_000_000_000, 1),
    };
    let ticks_per_day = 86_400_i128 * ticks_per_sec;
    let local_tod_ticks: i128 = match tz {
        None => i128::from(ticks).rem_euclid(ticks_per_day),
        Some(spark_tz) => {
            let offset_secs = spark_tz.offset_secs_at_utc_ticks(ticks, unit);
            (i128::from(ticks) + i128::from(offset_secs) * ticks_per_sec).rem_euclid(ticks_per_day)
        }
    };
    ((local_tod_ticks * nanos_per_tick).rem_euclid(NANOS_PER_DAY)) as i64
}

fn unpack_if_encoded(array: &ArrayRef) -> Result<ArrayRef> {
    let leaf = unwrap_dictionary_and_ree(array.data_type()).clone();
    if &leaf != array.data_type() {
        Ok(arrow::compute::cast(array.as_ref(), &leaf)?)
    } else {
        Ok(Arc::clone(array))
    }
}

/// Spark-compatible `to_time` / `try_to_time` (`is_cast == false`) and
/// `CAST` / `TRY_CAST` to `TIME(p)` (`is_cast == true`).
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct Time {
    signature: Signature,
    is_try: bool,
    timezone: Option<Arc<str>>,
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
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
            is_try,
            timezone,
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
        match &self.timezone {
            Some(tz) => SparkTimeZone::parse(tz).map_err(|e| exec_datafusion_err!("{e}")),
            None => Ok(session_spark_time_zone(config)),
        }
    }

    fn string_to_time_us_default(value: &str, is_try: bool) -> Result<Option<i64>> {
        if let Some(nanos) = parse_time_nanoseconds(value) {
            return Ok(Some(nanos.div_euclid(1_000)));
        }
        if is_try {
            Ok(None)
        } else {
            exec_err!(
                "[CANNOT_PARSE_TIME] The input string '{value}' cannot be parsed to a TIME value because it does not match to the datetime format '{DEFAULT_TIME_PATTERN}'."
            )
        }
    }

    fn string_to_time_us_with_format(
        value: &str,
        pattern: &str,
        format: &DateTimeFormat,
        is_try: bool,
    ) -> Result<Option<i64>> {
        match format.parse_wide(value) {
            Ok(parsed) => Ok(Some(parsed.to_time_nanos().div_euclid(1_000))),
            Err(_) if is_try => Ok(None),
            Err(_) => exec_err!(
                "[CANNOT_PARSE_TIME] The input string '{value}' cannot be parsed to a TIME value because it does not match to the datetime format '{pattern}'."
            ),
        }
    }

    fn get_or_parse_format<'a>(
        cache: &'a mut HashMap<String, Option<DateTimeFormat>>,
        pattern: &str,
        is_try: bool,
    ) -> Result<Option<&'a DateTimeFormat>> {
        let format = match cache.entry(pattern.to_string()) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => {
                let format = match DateTimeFormat::for_time_parsing(pattern) {
                    Ok(format) => Some(format),
                    Err(_) if is_try => None,
                    Err(e) => return Err(e),
                };
                entry.insert(format)
            }
        };
        Ok(format.as_ref())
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
            return if is_scalar {
                Ok(ColumnarValue::Scalar(time_scalar_from_nanos(
                    None,
                    self.precision,
                )))
            } else if number_rows == 0 {
                Ok(ColumnarValue::Array(new_empty_array(&out_dt)))
            } else {
                Ok(ColumnarValue::Array(new_null_array(&out_dt, number_rows)))
            };
        }

        if leaf_dt.is_string() {
            let safe = self.null_on_error();
            if is_scalar {
                let ColumnarValue::Scalar(sv) = arg else {
                    return internal_err!("expected scalar");
                };
                let Some(s) = scalar_string_value(sv)? else {
                    return Ok(ColumnarValue::Scalar(time_scalar_from_nanos(
                        None,
                        self.precision,
                    )));
                };
                return match parse_time_nanoseconds(s) {
                    Some(ns) => Ok(ColumnarValue::Scalar(time_scalar_from_nanos(
                        Some(ns),
                        self.precision,
                    ))),
                    None if safe => Ok(ColumnarValue::Scalar(time_scalar_from_nanos(
                        None,
                        self.precision,
                    ))),
                    None => exec_err!(
                        "[CAST_INVALID_INPUT] The value '{s}' of the type \"STRING\" cannot be cast to \"TIME({})\" because it is malformed.",
                        self.precision
                    ),
                };
            }
            let arr = arg.to_array(rows)?;
            let accessor = StringColumnAccessor::try_new(arr.as_ref())?;
            let mut values = Vec::with_capacity(accessor.len());
            for i in 0..accessor.len() {
                match accessor.value_at(i) {
                    None => values.push(None),
                    Some(s) => match parse_time_nanoseconds(s) {
                        Some(ns) => values.push(Some(ns)),
                        None if safe => values.push(None),
                        None => {
                            return exec_err!(
                                "[CAST_INVALID_INPUT] The value '{s}' of the type \"STRING\" cannot be cast to \"TIME({})\" because it is malformed.",
                                self.precision
                            );
                        }
                    },
                }
            }
            return Ok(ColumnarValue::Array(finish_time_array_from_nanos(
                values,
                self.precision,
            )));
        }

        let arr = unpack_if_encoded(&arg.to_array(rows)?)?;
        let mut values = Vec::with_capacity(arr.len());

        match &leaf_dt {
            DataType::Time32(TimeUnit::Second) => {
                let a = arr
                    .as_primitive_opt::<Time32SecondType>()
                    .ok_or_else(|| exec_datafusion_err!("expected Time32(Second) array"))?;
                for i in 0..a.len() {
                    if a.is_null(i) {
                        values.push(None);
                    } else {
                        values.push(Some(i64::from(a.value(i)).saturating_mul(1_000_000_000)));
                    }
                }
            }
            DataType::Time32(TimeUnit::Millisecond) => {
                let a = arr
                    .as_primitive_opt::<Time32MillisecondType>()
                    .ok_or_else(|| exec_datafusion_err!("expected Time32(Millisecond) array"))?;
                for i in 0..a.len() {
                    if a.is_null(i) {
                        values.push(None);
                    } else {
                        values.push(Some(i64::from(a.value(i)).saturating_mul(1_000_000)));
                    }
                }
            }
            DataType::Time64(TimeUnit::Microsecond) => {
                let a = arr
                    .as_primitive_opt::<Time64MicrosecondType>()
                    .ok_or_else(|| exec_datafusion_err!("expected Time64(Microsecond) array"))?;
                for i in 0..a.len() {
                    if a.is_null(i) {
                        values.push(None);
                    } else {
                        values.push(Some(a.value(i).saturating_mul(1_000)));
                    }
                }
            }
            DataType::Time64(TimeUnit::Nanosecond) => {
                let a = arr
                    .as_primitive_opt::<Time64NanosecondType>()
                    .ok_or_else(|| exec_datafusion_err!("expected Time64(Nanosecond) array"))?;
                for i in 0..a.len() {
                    if a.is_null(i) {
                        values.push(None);
                    } else {
                        values.push(Some(a.value(i)));
                    }
                }
            }
            DataType::Timestamp(unit, tz_opt) => {
                let spark_tz = if tz_opt.is_some() {
                    Some(self.resolve_spark_tz(config)?)
                } else {
                    None
                };
                let mut extract =
                    |a_len: usize, is_null: &dyn Fn(usize) -> bool, val: &dyn Fn(usize) -> i64| {
                        for i in 0..a_len {
                            if is_null(i) {
                                values.push(None);
                            } else {
                                values.push(Some(timestamp_ticks_to_time_of_day_nanos(
                                    val(i),
                                    *unit,
                                    spark_tz.as_ref(),
                                )));
                            }
                        }
                    };
                match unit {
                    TimeUnit::Second => {
                        let a: &PrimitiveArray<TimestampSecondType> = arr
                            .as_primitive_opt()
                            .ok_or_else(|| exec_datafusion_err!("expected Timestamp(Second)"))?;
                        extract(a.len(), &|i| a.is_null(i), &|i| a.value(i));
                    }
                    TimeUnit::Millisecond => {
                        let a: &PrimitiveArray<TimestampMillisecondType> =
                            arr.as_primitive_opt().ok_or_else(|| {
                                exec_datafusion_err!("expected Timestamp(Millisecond)")
                            })?;
                        extract(a.len(), &|i| a.is_null(i), &|i| a.value(i));
                    }
                    TimeUnit::Microsecond => {
                        let a: &PrimitiveArray<TimestampMicrosecondType> =
                            arr.as_primitive_opt().ok_or_else(|| {
                                exec_datafusion_err!("expected Timestamp(Microsecond)")
                            })?;
                        extract(a.len(), &|i| a.is_null(i), &|i| a.value(i));
                    }
                    TimeUnit::Nanosecond => {
                        let a: &PrimitiveArray<TimestampNanosecondType> =
                            arr.as_primitive_opt().ok_or_else(|| {
                                exec_datafusion_err!("expected Timestamp(Nanosecond)")
                            })?;
                        extract(a.len(), &|i| a.is_null(i), &|i| a.value(i));
                    }
                }
            }
            other => {
                return Err(unsupported_data_type_exec_err(
                    self.name(),
                    "STRING, TIME, TIMESTAMP or NULL",
                    other,
                ));
            }
        }

        let out_arr = finish_time_array_from_nanos(values, self.precision);
        if is_scalar {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                out_arr.as_ref(),
                0,
            )?))
        } else {
            Ok(ColumnarValue::Array(out_arr))
        }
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
        let first_leaf = unwrap_dictionary_and_ree(&first.data_type()).clone();
        if !first_leaf.is_string() && !matches!(first_leaf, DataType::Null) {
            return exec_err!(
                "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve `{}` due to data type mismatch: The first parameter requires the \"STRING\" type, however got \"{first_leaf}\".",
                self.name()
            );
        }
        if let Some(fmt_arg) = args.get(1) {
            let fmt_leaf = unwrap_dictionary_and_ree(&fmt_arg.data_type()).clone();
            if !fmt_leaf.is_string() && !matches!(fmt_leaf, DataType::Null) {
                return exec_err!(
                    "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve `{}` due to data type mismatch: The second parameter requires the \"STRING\" type, however got \"{fmt_leaf}\".",
                    self.name()
                );
            }
        }

        let out_dt = DataType::Time64(TimeUnit::Microsecond);
        let all_scalars = args.iter().all(|a| matches!(a, ColumnarValue::Scalar(_)));
        if is_empty_or_any_all_null(number_rows, &args) {
            return if all_scalars {
                Ok(ColumnarValue::Scalar(ScalarValue::Time64Microsecond(None)))
            } else if number_rows == 0 {
                Ok(ColumnarValue::Array(new_empty_array(&out_dt)))
            } else {
                Ok(ColumnarValue::Array(new_null_array(&out_dt, number_rows)))
            };
        }

        let is_scalar = all_scalars;
        let rows = if is_scalar { 1 } else { number_rows };
        let val_accessor = StringColumnAccessor::try_from_columnar(first, rows)?;

        let out_arr: ArrayRef = if let Some(fmt_arg) = args.get(1) {
            let fmt_accessor = StringColumnAccessor::try_from_columnar(fmt_arg, rows)?;
            if val_accessor.len() != fmt_accessor.len() {
                return exec_err!(
                    "{}: value array length ({}) does not match format array length ({})",
                    self.name(),
                    val_accessor.len(),
                    fmt_accessor.len()
                );
            }
            let mut cache = HashMap::new();
            let mut builder = Time64MicrosecondBuilder::with_capacity(val_accessor.len());
            for i in 0..val_accessor.len() {
                match (val_accessor.value_at(i), fmt_accessor.value_at(i)) {
                    (Some(value), Some(pattern)) => {
                        match Self::get_or_parse_format(&mut cache, pattern, self.is_try)? {
                            Some(format) => {
                                builder.append_option(Self::string_to_time_us_with_format(
                                    value,
                                    pattern,
                                    format,
                                    self.is_try,
                                )?)
                            }
                            None => builder.append_null(),
                        }
                    }
                    _ => builder.append_null(),
                }
            }
            Arc::new(builder.finish()) as ArrayRef
        } else {
            let out: Time64MicrosecondArray = (0..val_accessor.len())
                .map(|i| match val_accessor.value_at(i) {
                    Some(s) => Self::string_to_time_us_default(s, self.is_try),
                    None => Ok(None),
                })
                .collect::<Result<_>>()?;
            Arc::new(out) as ArrayRef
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

impl ScalarUDFImpl for Time {
    fn name(&self) -> &str {
        if self.is_cast {
            if self.is_try {
                "spark_try_cast_time"
            } else {
                "spark_cast_time"
            }
        } else if self.is_try {
            "try_to_time"
        } else {
            "to_time"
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
                    let arg_nullable =
                        arg.is_nullable() || unpacked_values_nullable(arg.data_type());
                    let leaf_dt = unwrap_dictionary_and_ree(arg.data_type());
                    if !self.is_try {
                        // `Cast.forceNullable(from, TimeType)`: `true` for String, `false` for Null/Timestamp/Time.
                        arg_nullable || leaf_dt.is_string()
                    } else {
                        // `TRY_CAST`: `child.nullable || !Cast.canUpCast(from, TimeType)`
                        match leaf_dt {
                            DataType::Null => arg_nullable,
                            dt if dt == &target_dt
                                && time_precision_for_data_type(dt) == Some(self.precision) =>
                            {
                                arg_nullable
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
        let max_args = if self.is_cast { 1_usize } else { 2_usize };
        let expected_range = (1_i32, if self.is_cast { 1_i32 } else { 2_i32 });
        if !(1..=max_args).contains(&arg_types.len()) {
            return Err(invalid_arg_count_exec_err(
                self.name(),
                expected_range,
                arg_types.len(),
            ));
        }
        let Some(first) = arg_types.first() else {
            return Err(invalid_arg_count_exec_err(self.name(), expected_range, 0));
        };
        let mut coerced = arg_types.to_vec();
        if self.is_cast {
            match unwrap_dictionary_and_ree(first) {
                DataType::Utf8
                | DataType::LargeUtf8
                | DataType::Utf8View
                | DataType::Time32(_)
                | DataType::Time64(_)
                | DataType::Timestamp(_, _)
                | DataType::Null => {}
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
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {}
                DataType::Null => {
                    if let Some(slot) = coerced.get_mut(0) {
                        *slot = DataType::Utf8;
                    }
                }
                other => {
                    return exec_err!(
                        "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve `{}` due to data type mismatch: The first parameter requires the \"STRING\" type, however got \"{other}\".",
                        self.name()
                    );
                }
            }
        }
        if let Some(format) = arg_types.get(1) {
            match unwrap_dictionary_and_ree(format) {
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {}
                DataType::Null => {
                    if let Some(slot) = coerced.get_mut(1) {
                        *slot = DataType::Utf8;
                    }
                }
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
