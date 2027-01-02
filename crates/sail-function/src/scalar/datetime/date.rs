// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::sync::Arc;

use datafusion::arrow::array::{Array, Date32Array, new_null_array};
use datafusion::arrow::datatypes::{DataType, Date32Type, Field, FieldRef, TimeUnit};
use datafusion_common::{Result, ScalarValue, exec_datafusion_err, exec_err, internal_err};
use datafusion_expr::preimage::PreimageResult;
use datafusion_expr::simplify::SimplifyContext;
use datafusion_expr::{
    ColumnarValue, Expr, ExprSchemable, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl,
    Signature, Volatility,
};
use datafusion_expr_common::interval_arithmetic::Interval;
use sail_common::datetime::timezone::{MAX_ZONE_OFFSET_SECS, SparkTimeZone};
use sail_common_datafusion::array::encoding::unpack_encoded_columnar;
use sail_common_datafusion::data_type::{logical_values_nullable, unwrap_dictionary_and_ree};
use sail_common_datafusion::utils::items::ItemTaker;
use sail_sql_analyzer::parser::parse_date;

use crate::scalar::datetime::utils::common::string_array_iter;
use crate::scalar::datetime::utils::format::DateTimeFormat;

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct Date {
    signature: Signature,
    is_try: bool,
}

impl Date {
    /// Creates a Date.
    ///
    /// When `is_try` is true, returns NULL on invalid input (for try_cast).
    /// When `is_try` is false, throws an error on invalid input (for cast).
    pub fn new(is_try: bool) -> Self {
        Self {
            signature: Signature::variadic_any(Volatility::Immutable),
            is_try,
        }
    }

    pub fn is_try(&self) -> bool {
        self.is_try
    }

    /// Compute the local epoch day directly in `tz`. A valid date can be outside the range of a
    /// timestamp after applying the session offset.
    fn spark_tz_date(
        &self,
        timestamp: ColumnarValue,
        unit: TimeUnit,
        tz: SparkTimeZone,
    ) -> Result<ColumnarValue> {
        let scalar = matches!(timestamp, ColumnarValue::Scalar(_));
        let array = timestamp.to_array(1)?;
        let ticks = datafusion::arrow::compute::cast(&array, &DataType::Int64)?;
        let ticks = datafusion_common::cast::as_int64_array(&ticks)?;
        let mut cached_span = None;
        let days = ticks
            .iter()
            .map(|value| {
                let Some(value) = value else {
                    return Ok(None);
                };
                match tz.utc_ticks_to_days_with_span(value, unit, &mut cached_span) {
                    Some(day) => Ok(Some(day)),
                    None if self.is_try => Ok(None),
                    None => exec_err!("[DATETIME_OVERFLOW] date out of range"),
                }
            })
            .collect::<Result<Date32Array>>()?;
        if scalar {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &days, 0,
            )?))
        } else {
            Ok(ColumnarValue::Array(Arc::new(days)))
        }
    }

    pub fn string_to_date32(value: &str, is_try: bool) -> Result<Option<i32>> {
        match parse_date(value).and_then(|date| Ok(Date32Type::from_naive_date(date.try_into()?))) {
            Ok(v) => Ok(Some(v)),
            Err(_e) if is_try => Ok(None),
            Err(_) => {
                let sql_value = value.replace('\\', "\\\\").replace('\'', "\\'");
                Err(exec_datafusion_err!(
                    "[CAST_INVALID_INPUT] The value '{sql_value}' of the type \"STRING\" cannot be cast to \"DATE\" because it is malformed. Correct the value as per the syntax, or change its target type. Use `try_cast` to tolerate malformed input and return NULL instead."
                ))
            }
        }
    }

    fn formatted_string_to_date32(
        value: &str,
        format: &DateTimeFormat,
        is_try: bool,
    ) -> Result<Option<i32>> {
        match format
            .parse_date_value(value)
            .map(Date32Type::from_naive_date)
        {
            Ok(v) => Ok(Some(v)),
            Err(_e) if is_try => Ok(None),
            Err(e) => Err(e),
        }
    }
}

impl ScalarUDFImpl for Date {
    fn name(&self) -> &str {
        "spark_date"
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
        let nullable = match args.arg_fields {
            [timestamp, zone]
                if !self.is_try
                    && matches!(
                        unwrap_dictionary_and_ree(timestamp.data_type()),
                        DataType::Timestamp(_, _)
                    )
                    && {
                        let zone_leaf = unwrap_dictionary_and_ree(zone.data_type());
                        zone_leaf == &DataType::Int32 || zone_leaf.is_string()
                    } =>
            {
                timestamp.is_nullable()
                    || logical_values_nullable(timestamp.data_type())
                    || zone.is_nullable()
                    || logical_values_nullable(zone.data_type())
            }
            _ => true,
        };
        Ok(Arc::new(Field::new(
            self.name(),
            DataType::Date32,
            nullable,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs { args, .. } = args;
        let (arg, format) = match args.len() {
            1 => (args.one()?, None),
            2 => {
                let (arg, format) = args.two()?;
                (arg, Some(format))
            }
            _ => return exec_err!("spark_date requires 1 or 2 arguments"),
        };
        let arg = unpack_encoded_columnar(arg)?;
        let format = format.map(unpack_encoded_columnar).transpose()?;
        if let DataType::Timestamp(unit, _) = arg.data_type() {
            return match &format {
                Some(ColumnarValue::Scalar(ScalarValue::Int32(Some(offset)))) => {
                    self.spark_tz_date(arg, unit, SparkTimeZone::FixedOffset(*offset))
                }
                Some(ColumnarValue::Scalar(scalar)) if scalar.is_null() => match arg {
                    ColumnarValue::Array(arr) => Ok(ColumnarValue::Array(new_null_array(
                        &DataType::Date32,
                        arr.len(),
                    ))),
                    ColumnarValue::Scalar(_) => {
                        Ok(ColumnarValue::Scalar(ScalarValue::Date32(None)))
                    }
                },
                Some(ColumnarValue::Scalar(scalar))
                    if let Some(Some(tz_str)) = scalar.try_as_str() =>
                {
                    let tz =
                        SparkTimeZone::parse(tz_str).map_err(|e| exec_datafusion_err!("{e}"))?;
                    self.spark_tz_date(arg, unit, tz)
                }
                _ => exec_err!(
                    "spark_date expects a constant time zone argument for timestamp input"
                ),
            };
        }
        let is_try = self.is_try;
        match (arg, format) {
            (ColumnarValue::Array(array), Some(ColumnarValue::Array(format_array))) => {
                parse_array_with_format_array(&array, &format_array, is_try)
            }
            (ColumnarValue::Scalar(scalar), Some(ColumnarValue::Array(format_array))) => {
                let arrays = ColumnarValue::values_to_arrays(&[
                    ColumnarValue::Scalar(scalar),
                    ColumnarValue::Array(format_array),
                ])?;
                let array = arrays[0].clone();
                let format_array = arrays[1].clone();
                parse_array_with_format_array(&array, &format_array, is_try)
            }
            (ColumnarValue::Array(array), format) => {
                let format = match format {
                    Some(ColumnarValue::Scalar(scalar)) => {
                        match parse_scalar_date_format(&scalar)? {
                            Some(format) => Some(format),
                            None => {
                                return Ok(ColumnarValue::Array(new_null_array(
                                    &DataType::Date32,
                                    array.len(),
                                )));
                            }
                        }
                    }
                    Some(ColumnarValue::Array(_)) => unreachable!(),
                    None => None,
                };
                let array = string_array_iter(array.as_ref())?
                    .map(|value| {
                        value
                            .map(|value| match &format {
                                Some(format) => {
                                    Self::formatted_string_to_date32(value, format, is_try)
                                }
                                None => Self::string_to_date32(value, is_try),
                            })
                            .transpose()
                            .map(Option::flatten)
                    })
                    .collect::<Result<Date32Array>>()?;
                Ok(ColumnarValue::Array(Arc::new(array)))
            }
            (ColumnarValue::Scalar(scalar), format) => {
                let format = match format {
                    Some(ColumnarValue::Scalar(scalar)) => {
                        match parse_scalar_date_format(&scalar)? {
                            Some(format) => Some(format),
                            None => {
                                return Ok(ColumnarValue::Scalar(ScalarValue::Date32(None)));
                            }
                        }
                    }
                    Some(ColumnarValue::Array(_)) => unreachable!(),
                    None => None,
                };
                let value = match scalar.try_as_str() {
                    Some(x) => x
                        .map(|v| match &format {
                            Some(format) => Self::formatted_string_to_date32(v, format, is_try),
                            None => Self::string_to_date32(v, is_try),
                        })
                        .transpose()?
                        .flatten(),
                    _ => {
                        return exec_err!("expected string scalar for `date`");
                    }
                };
                Ok(ColumnarValue::Scalar(ScalarValue::Date32(value)))
            }
        }
    }

    fn preimage(
        &self,
        args: &[Expr],
        lit_expr: &Expr,
        info: &SimplifyContext,
    ) -> Result<PreimageResult> {
        if self.is_try {
            return Ok(PreimageResult::None);
        }
        let [ts_expr, tz_expr] = args else {
            return Ok(PreimageResult::None);
        };
        let DataType::Timestamp(unit, Some(label)) = ts_expr.get_type(info.schema())? else {
            return Ok(PreimageResult::None);
        };
        let tz = match tz_expr {
            Expr::Literal(ScalarValue::Int32(Some(offset)), _)
                if (-MAX_ZONE_OFFSET_SECS..=MAX_ZONE_OFFSET_SECS).contains(offset) =>
            {
                SparkTimeZone::FixedOffset(*offset)
            }
            Expr::Literal(scalar, _) => {
                let Some(Some(tz_str)) = scalar.try_as_str() else {
                    return Ok(PreimageResult::None);
                };
                let Ok(tz) = SparkTimeZone::parse(tz_str) else {
                    return Ok(PreimageResult::None);
                };
                tz
            }
            _ => return Ok(PreimageResult::None),
        };
        let Expr::Literal(ScalarValue::Date32(Some(days)), _) = lit_expr else {
            return Ok(PreimageResult::None);
        };
        let Some((start, end)) = tz.date_utc_bounds_ticks(*days, unit) else {
            return Ok(PreimageResult::None);
        };
        let make_ts = |ticks: i64| match unit {
            TimeUnit::Second => ScalarValue::TimestampSecond(Some(ticks), Some(Arc::clone(&label))),
            TimeUnit::Millisecond => {
                ScalarValue::TimestampMillisecond(Some(ticks), Some(Arc::clone(&label)))
            }
            TimeUnit::Microsecond => {
                ScalarValue::TimestampMicrosecond(Some(ticks), Some(Arc::clone(&label)))
            }
            TimeUnit::Nanosecond => {
                ScalarValue::TimestampNanosecond(Some(ticks), Some(Arc::clone(&label)))
            }
        };
        Ok(PreimageResult::Range {
            expr: ts_expr.clone(),
            interval: Box::new(Interval::try_new(make_ts(start), make_ts(end))?),
        })
    }
}

fn parse_scalar_date_format(format: &ScalarValue) -> Result<Option<DateTimeFormat>> {
    match format.try_as_str() {
        Some(Some(pattern)) => Ok(Some(DateTimeFormat::for_parsing(pattern)?)),
        Some(None) => Ok(None),
        None => exec_err!("spark_date format argument must be a string scalar"),
    }
}

fn parse_array_with_format_array(
    array: &Arc<dyn datafusion::arrow::array::Array>,
    format_array: &Arc<dyn datafusion::arrow::array::Array>,
    is_try: bool,
) -> Result<ColumnarValue> {
    if array.len() != format_array.len() {
        return exec_err!("spark_date value and format arrays must have the same length");
    }
    let mut cache = HashMap::<String, DateTimeFormat>::new();
    let formats = string_array_iter(format_array.as_ref())?;
    let array = parse_array_with_formats(array, formats, &mut cache, is_try)?;
    Ok(ColumnarValue::Array(Arc::new(array)))
}

fn parse_array_with_formats<'f>(
    array: &Arc<dyn datafusion::arrow::array::Array>,
    formats: impl Iterator<Item = Option<&'f str>>,
    cache: &mut HashMap<String, DateTimeFormat>,
    is_try: bool,
) -> Result<Date32Array> {
    parse_values_with_formats(string_array_iter(array.as_ref())?, formats, cache, is_try)
}

fn parse_values_with_formats<'v, 'f>(
    values: impl Iterator<Item = Option<&'v str>>,
    formats: impl Iterator<Item = Option<&'f str>>,
    cache: &mut HashMap<String, DateTimeFormat>,
    is_try: bool,
) -> Result<Date32Array> {
    values
        .zip(formats)
        .map(|(value, format)| match (value, format) {
            (Some(value), Some(format)) => {
                let format = get_or_parse_format(cache, format)?;
                Date::formatted_string_to_date32(value, format, is_try)
            }
            _ => Ok(None),
        })
        .collect::<Result<_>>()
}

fn get_or_parse_format<'a>(
    cache: &'a mut HashMap<String, DateTimeFormat>,
    pattern: &str,
) -> Result<&'a DateTimeFormat> {
    match cache.entry(pattern.to_string()) {
        Entry::Occupied(entry) => Ok(entry.into_mut()),
        Entry::Vacant(entry) => Ok(entry.insert(DateTimeFormat::for_parsing(pattern)?)),
    }
}
