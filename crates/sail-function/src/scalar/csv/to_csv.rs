// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::*;
use datafusion::arrow::datatypes::*;
use datafusion::error::{DataFusionError, Result};
use datafusion_common::{ScalarValue, exec_datafusion_err, exec_err, internal_err, plan_err};
use datafusion_expr::{
    ColumnarValue, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature,
};
use datafusion_expr_common::signature::Volatility;
use datafusion_functions::utils::make_scalar_function;
use sail_common::datetime::timezone::{SparkTimeZone, UtcSpan};
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;

use crate::scalar::csv::options::{
    CsvFunction, find_option, find_option_with_alias, parse_bool_option, reject_null_entries,
    validate_options,
};
use crate::scalar::datetime::convert_tz::unpack_if_encoded;
use crate::scalar::datetime::utils::format::DateTimeFormat;
use crate::scalar::datetime::utils::structured::{
    DATE_FORMAT_DEFAULT, StructuredDateFormat, StructuredTimestampNtzFormat,
    WRITE_TIMESTAMP_LTZ_DEFAULT, WRITE_TIMESTAMP_NTZ_DEFAULT, format_structured_date32_checked,
    format_structured_date64_checked, format_structured_interval_or_duration,
    format_structured_time32, format_structured_time64, format_structured_timestamp_ltz_with_span,
    format_structured_timestamp_ntz, is_columnar_all_logical_null, is_logical_null,
    short_circuit_empty_or_null_first_arg,
};

#[cfg(test)]
const DEFAULT_SESSION_TIMEZONE: &str = "UTC";

/// UDF implementation of `to_csv`, similar to Spark's `to_csv` / `StructsToCsv`.
/// This function serializes a column of struct values into CSV strings.
///
/// Parameters:
/// - `args[0]`: a `StructArray` — each row is one struct to serialize.
/// - `args[1]` (optional): a `MapArray` of CSV options (e.g. `sep`, `timestampFormat`, `dateFormat`).
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct ToCsv {
    session_timezone: Arc<str>,
    signature: Signature,
}

/// Configuration options for the `to_csv` function.
#[derive(Debug)]
struct ToCsvOptions {
    sep: String,
    quote: char,
    escape: char,
    escape_quotes: bool,
    quote_all: bool,
    null_value: String,
    null_value_set: bool,
    empty_value: String,
    ignore_leading_whitespace: bool,
    ignore_trailing_whitespace: bool,
    timestamp_format: DateTimeFormat,
    timestamp_ntz_format: StructuredTimestampNtzFormat,
    date_format: StructuredDateFormat,
    time_format: Option<DateTimeFormat>,
    timezone: Option<String>,
    parsed_timezone: Option<SparkTimeZone>,
}

impl ToCsvOptions {
    pub const SEP_OPTION: &'static str = "sep";
    pub const DELIMITER_OPTION: &'static str = "delimiter";
    pub const SEP_DEFAULT: &'static str = ",";
    pub const QUOTE_OPTION: &'static str = "quote";
    pub const QUOTE_DEFAULT: char = '"';
    pub const ESCAPE_OPTION: &'static str = "escape";
    pub const ESCAPE_DEFAULT: char = '\\';
    pub const ESCAPE_QUOTES_OPTION: &'static str = "escapeQuotes";
    pub const QUOTE_ALL_OPTION: &'static str = "quoteAll";
    pub const NULL_VALUE_OPTION: &'static str = "nullValue";
    pub const EMPTY_VALUE_OPTION: &'static str = "emptyValue";
    pub const EMPTY_VALUE_DEFAULT: &'static str = "\"\"";
    pub const IGNORE_LEADING_WHITESPACE_OPTION: &'static str = "ignoreLeadingWhiteSpace";
    pub const IGNORE_TRAILING_WHITESPACE_OPTION: &'static str = "ignoreTrailingWhiteSpace";
    pub const TIMESTAMP_FORMAT_OPTION: &'static str = "timestampFormat";
    pub const TIMESTAMP_NTZ_FORMAT_OPTION: &'static str = "timestampNTZFormat";
    pub const DATE_FORMAT_OPTION: &'static str = "dateFormat";
    pub const TIME_FORMAT_OPTION: &'static str = "timeFormat";
    pub const TIMEZONE_OPTION: &'static str = "timeZone";

    fn try_default() -> Result<Self> {
        Ok(Self {
            sep: Self::SEP_DEFAULT.to_string(),
            quote: Self::QUOTE_DEFAULT,
            escape: Self::ESCAPE_DEFAULT,
            escape_quotes: true,
            quote_all: false,
            null_value: String::new(),
            null_value_set: false,
            empty_value: Self::EMPTY_VALUE_DEFAULT.to_string(),
            ignore_leading_whitespace: true,
            ignore_trailing_whitespace: true,
            timestamp_format: DateTimeFormat::for_formatting(WRITE_TIMESTAMP_LTZ_DEFAULT)?,
            timestamp_ntz_format: StructuredTimestampNtzFormat::for_formatting(
                WRITE_TIMESTAMP_NTZ_DEFAULT,
            )?,
            date_format: StructuredDateFormat::for_formatting(DATE_FORMAT_DEFAULT)?,
            time_format: None,
            timezone: None,
            parsed_timezone: None,
        })
    }

    /// Build `ToCsvOptions` from a DataFusion `MapArray` of key-value pairs.
    fn from_map(map: &MapArray) -> Result<Self> {
        validate_options(map, CsvFunction::To)?;

        let sep = find_option_with_alias(map, Self::SEP_OPTION, Self::DELIMITER_OPTION)
            .unwrap_or(Self::SEP_DEFAULT)
            .to_string();

        let quote = parse_char_option(find_option(map, Self::QUOTE_OPTION), Self::QUOTE_DEFAULT);
        let escape = parse_char_option(find_option(map, Self::ESCAPE_OPTION), Self::ESCAPE_DEFAULT);
        let escape_quotes = parse_bool_option(
            find_option(map, Self::ESCAPE_QUOTES_OPTION),
            Self::ESCAPE_QUOTES_OPTION,
            true,
        )?;
        let quote_all = parse_bool_option(
            find_option(map, Self::QUOTE_ALL_OPTION),
            Self::QUOTE_ALL_OPTION,
            false,
        )?;
        let null_value = find_option(map, Self::NULL_VALUE_OPTION);
        let null_value_set = null_value.is_some();
        let null_value = null_value.unwrap_or_default().to_string();
        let empty_value = find_option(map, Self::EMPTY_VALUE_OPTION)
            .unwrap_or(Self::EMPTY_VALUE_DEFAULT)
            .to_string();
        let ignore_leading_whitespace = parse_bool_option(
            find_option(map, Self::IGNORE_LEADING_WHITESPACE_OPTION),
            Self::IGNORE_LEADING_WHITESPACE_OPTION,
            true,
        )?;
        let ignore_trailing_whitespace = parse_bool_option(
            find_option(map, Self::IGNORE_TRAILING_WHITESPACE_OPTION),
            Self::IGNORE_TRAILING_WHITESPACE_OPTION,
            true,
        )?;

        let timestamp_format = DateTimeFormat::for_formatting(
            find_option(map, Self::TIMESTAMP_FORMAT_OPTION).unwrap_or(WRITE_TIMESTAMP_LTZ_DEFAULT),
        )?;
        let timestamp_ntz_format = StructuredTimestampNtzFormat::for_formatting(
            find_option(map, Self::TIMESTAMP_NTZ_FORMAT_OPTION)
                .unwrap_or(WRITE_TIMESTAMP_NTZ_DEFAULT),
        )?;
        let date_format = StructuredDateFormat::for_formatting(
            find_option(map, Self::DATE_FORMAT_OPTION).unwrap_or(DATE_FORMAT_DEFAULT),
        )?;
        let time_format = find_option(map, Self::TIME_FORMAT_OPTION)
            .map(DateTimeFormat::for_time_formatting)
            .transpose()?;
        let timezone = find_option(map, Self::TIMEZONE_OPTION).map(str::to_string);
        let parsed_timezone = timezone
            .as_deref()
            .map(|tz| SparkTimeZone::parse(tz).map_err(|e| exec_datafusion_err!("{e}")))
            .transpose()?;

        Ok(Self {
            sep,
            quote,
            escape,
            escape_quotes,
            quote_all,
            null_value,
            null_value_set,
            empty_value,
            ignore_leading_whitespace,
            ignore_trailing_whitespace,
            timestamp_format,
            timestamp_ntz_format,
            date_format,
            time_format,
            timezone,
            parsed_timezone,
        })
    }
}

impl ToCsv {
    pub const TO_CSV_NAME: &'static str = "to_csv";

    /// Constructor for the UDF.
    ///
    /// `session_timezone` is the Spark session timezone (e.g. `"UTC"`, `"Asia/Shanghai"`).
    /// It is used to localize `TIMESTAMP` (LTZ) values when formatting to CSV,
    /// and for codec serialization in distributed mode.
    pub fn new(session_timezone: Arc<str>) -> Self {
        Self {
            session_timezone,
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }

    pub fn session_timezone(&self) -> &str {
        &self.session_timezone
    }

    fn column_name(args: &[Expr]) -> String {
        let Some(input) = args.first() else {
            return format!("{}()", Self::TO_CSV_NAME);
        };
        format!("{}({})", Self::TO_CSV_NAME, input.schema_name())
    }
}

impl ScalarUDFImpl for ToCsv {
    fn name(&self) -> &str {
        Self::TO_CSV_NAME
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    /// Spark: `StructsToCsv.nullable = true`, unconditional.
    /// <https://github.com/apache/spark/blob/v4.2.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/csvExpressions.scala#L227>
    fn return_field_from_args(&self, _args: ReturnFieldArgs) -> Result<FieldRef> {
        Ok(Arc::new(Field::new(self.name(), DataType::Utf8, true)))
    }

    fn schema_name(&self, args: &[Expr]) -> Result<String> {
        Ok(Self::column_name(args))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs {
            args,
            number_rows,
            return_field,
            ..
        } = args;
        if !(1..=2).contains(&args.len()) {
            return exec_err!(
                "`{}` function requires 1 or 2 arguments, got {}",
                Self::TO_CSV_NAME,
                args.len()
            );
        }
        if number_rows == 0 {
            return Ok(ColumnarValue::Array(new_empty_array(
                return_field.data_type(),
            )));
        }
        if let Some(first_arg) = args.first()
            && is_columnar_all_logical_null(first_arg, number_rows)
        {
            if let Some(opts_arg) = args.get(1) {
                let opts_arr = match opts_arg {
                    ColumnarValue::Array(arr) => Arc::clone(arr),
                    ColumnarValue::Scalar(s) => s.to_array_of_size(1)?,
                };
                let unpacked_opts = unpack_if_encoded(&opts_arr)?;
                if !unpacked_opts.data_type().is_null() {
                    let map = unpacked_opts
                        .as_any()
                        .downcast_ref::<MapArray>()
                        .ok_or_else(|| {
                            DataFusionError::Execution(format!(
                                "`{}` function requires a MapArray as second argument",
                                Self::TO_CSV_NAME
                            ))
                        })?;
                    reject_null_entries(map, CsvFunction::To)?;
                }
            }
            if let Some(out) =
                short_circuit_empty_or_null_first_arg(&args, number_rows, return_field.data_type())?
            {
                return Ok(out);
            }
        }
        let session_timezone = self.session_timezone.to_string();
        make_scalar_function(
            move |inner_args| spark_to_csv_inner(inner_args, session_timezone.as_str()),
            vec![],
        )(&args)
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        match arg_types {
            [struct_dt] if matches!(unwrap_dictionary_and_ree(struct_dt), DataType::Struct(_)) => {
                Ok(vec![unwrap_dictionary_and_ree(struct_dt).clone()])
            }
            [struct_dt, opts_dt]
                if matches!(unwrap_dictionary_and_ree(struct_dt), DataType::Struct(_))
                    && matches!(unwrap_dictionary_and_ree(opts_dt), DataType::Map(_, _)) =>
            {
                Ok(vec![
                    unwrap_dictionary_and_ree(struct_dt).clone(),
                    unwrap_dictionary_and_ree(opts_dt).clone(),
                ])
            }
            _ => plan_err!(
                "`{}` function requires 1 or 2 arguments: a struct and an optional options map, got {:?}",
                Self::TO_CSV_NAME,
                arg_types
            ),
        }
    }
}

fn spark_to_csv_inner(args: &[ArrayRef], session_timezone: &str) -> Result<ArrayRef> {
    let Some(first_arg) = args.first() else {
        return exec_err!(
            "`{}` function requires 1 or 2 arguments, got {}",
            ToCsv::TO_CSV_NAME,
            args.len()
        );
    };
    if args.len() > 2 {
        return exec_err!(
            "`{}` function requires 1 or 2 arguments, got {}",
            ToCsv::TO_CSV_NAME,
            args.len()
        );
    }

    let unpacked_first = unpack_if_encoded(first_arg)?;
    let struct_array = unpacked_first
        .as_any()
        .downcast_ref::<StructArray>()
        .ok_or_else(|| {
            DataFusionError::Execution(format!(
                "`{}` function requires a StructArray as first argument",
                ToCsv::TO_CSV_NAME
            ))
        })?;

    let num_rows = struct_array.len();
    let has_non_null = (0..num_rows).any(|i| !is_logical_null(struct_array, i));

    let mut options: ToCsvOptions = if let Some(opts) = args.get(1) {
        let unpacked_opts = unpack_if_encoded(opts)?;
        let map = unpacked_opts
            .as_any()
            .downcast_ref::<MapArray>()
            .ok_or_else(|| {
                DataFusionError::Execution(format!(
                    "`{}` function requires a MapArray as second argument",
                    ToCsv::TO_CSV_NAME
                ))
            })?;
        reject_null_entries(map, CsvFunction::To)?;
        if has_non_null {
            ToCsvOptions::from_map(map)?
        } else {
            ToCsvOptions::try_default()?
        }
    } else {
        ToCsvOptions::try_default()?
    };

    if has_non_null && options.parsed_timezone.is_none() {
        let raw_tz_id = options.timezone.as_deref().unwrap_or(session_timezone);
        options.parsed_timezone =
            Some(SparkTimeZone::parse(raw_tz_id).map_err(|e| exec_datafusion_err!("{e}"))?);
    }

    let fields = struct_array.fields();
    let columns = struct_array.columns();

    let mut builder = StringBuilder::with_capacity(num_rows, 0);
    let mut row = String::new();
    let mut cached_span: Option<UtcSpan> = None;

    for row_idx in 0..num_rows {
        if struct_array.is_null(row_idx) {
            builder.append_null();
            continue;
        }

        row.clear();
        for (col_idx, (field, col)) in fields.iter().zip(columns.iter()).enumerate() {
            if col_idx > 0 {
                row.push_str(&options.sep);
            }
            if is_logical_null(col.as_ref(), row_idx) {
                row.push_str(&write_csv_null_field(&options));
            } else {
                let value_str = format_field_to_csv(
                    col,
                    row_idx,
                    field.data_type(),
                    Some(field.as_ref()),
                    &options,
                    session_timezone,
                    &mut cached_span,
                )?;
                row.push_str(&write_csv_field(&value_str, &options));
            }
        }

        builder.append_value(&row);
    }

    Ok(Arc::new(builder.finish()))
}

fn format_timestamp_field(
    array: &ArrayRef,
    row_idx: usize,
    time_unit: &TimeUnit,
    tz_opt: &Option<Arc<str>>,
    options: &ToCsvOptions,
    session_timezone: &str,
    cached_span: &mut Option<UtcSpan>,
) -> Result<String> {
    let ticks = match time_unit {
        TimeUnit::Second => array
            .as_any()
            .downcast_ref::<TimestampSecondArray>()
            .ok_or_else(|| DataFusionError::Execution("Expected TimestampSecondArray".to_string()))?
            .value(row_idx),
        TimeUnit::Millisecond => array
            .as_any()
            .downcast_ref::<TimestampMillisecondArray>()
            .ok_or_else(|| {
                DataFusionError::Execution("Expected TimestampMillisecondArray".to_string())
            })?
            .value(row_idx),
        TimeUnit::Microsecond => array
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .ok_or_else(|| {
                DataFusionError::Execution("Expected TimestampMicrosecondArray".to_string())
            })?
            .value(row_idx),
        TimeUnit::Nanosecond => array
            .as_any()
            .downcast_ref::<TimestampNanosecondArray>()
            .ok_or_else(|| {
                DataFusionError::Execution("Expected TimestampNanosecondArray".to_string())
            })?
            .value(row_idx),
    };

    let raw_tz_id = options.timezone.as_deref().unwrap_or(session_timezone);
    if tz_opt.is_some() {
        let zone = match options.parsed_timezone {
            Some(z) => z,
            None => SparkTimeZone::parse(raw_tz_id).map_err(|e| exec_datafusion_err!("{e}"))?,
        };
        format_structured_timestamp_ltz_with_span(
            ticks,
            *time_unit,
            &options.timestamp_format,
            zone,
            raw_tz_id,
            cached_span,
        )
    } else {
        format_structured_timestamp_ntz(ticks, *time_unit, &options.timestamp_ntz_format)
    }
}

fn format_field_to_csv(
    array: &ArrayRef,
    row_idx: usize,
    data_type: &DataType,
    field: Option<&Field>,
    options: &ToCsvOptions,
    session_timezone: &str,
    cached_span: &mut Option<UtcSpan>,
) -> Result<String> {
    match data_type {
        DataType::Dictionary(_, value_type) => {
            let sliced = array.slice(row_idx, 1);
            let unpacked = unpack_if_encoded(&sliced)?;
            if is_logical_null(unpacked.as_ref(), 0) {
                return Ok(String::new());
            }
            format_field_to_csv(
                &unpacked,
                0,
                value_type,
                field,
                options,
                session_timezone,
                cached_span,
            )
        }
        DataType::RunEndEncoded(_, values_field) => {
            let sliced = array.slice(row_idx, 1);
            let unpacked = unpack_if_encoded(&sliced)?;
            if is_logical_null(unpacked.as_ref(), 0) {
                return Ok(String::new());
            }
            let next_field = field
                .filter(|f| !f.metadata().is_empty())
                .or(Some(values_field.as_ref()));
            format_field_to_csv(
                &unpacked,
                0,
                values_field.data_type(),
                next_field,
                options,
                session_timezone,
                cached_span,
            )
        }
        DataType::Timestamp(time_unit, tz_opt) => format_timestamp_field(
            array,
            row_idx,
            time_unit,
            tz_opt,
            options,
            session_timezone,
            cached_span,
        ),
        DataType::Date32 => {
            let arr = array
                .as_any()
                .downcast_ref::<Date32Array>()
                .ok_or_else(|| DataFusionError::Execution("Expected Date32Array".to_string()))?;
            format_structured_date32_checked(arr.value(row_idx), &options.date_format)
        }
        DataType::Date64 => {
            let arr = array
                .as_any()
                .downcast_ref::<Date64Array>()
                .ok_or_else(|| DataFusionError::Execution("Expected Date64Array".to_string()))?;
            format_structured_date64_checked(arr.value(row_idx), &options.date_format)
        }
        DataType::Duration(_) | DataType::Interval(_) => {
            format_structured_interval_or_duration(array.as_ref(), row_idx, field)
        }
        DataType::Time32(TimeUnit::Second) => {
            let arr = array
                .as_any()
                .downcast_ref::<Time32SecondArray>()
                .ok_or_else(|| {
                    DataFusionError::Execution("Expected Time32SecondArray".to_string())
                })?;
            format_structured_time32(
                arr.value(row_idx),
                TimeUnit::Second,
                options.time_format.as_ref(),
            )
        }
        DataType::Time32(TimeUnit::Millisecond) => {
            let arr = array
                .as_any()
                .downcast_ref::<Time32MillisecondArray>()
                .ok_or_else(|| {
                    DataFusionError::Execution("Expected Time32MillisecondArray".to_string())
                })?;
            format_structured_time32(
                arr.value(row_idx),
                TimeUnit::Millisecond,
                options.time_format.as_ref(),
            )
        }
        DataType::Time64(TimeUnit::Microsecond) => {
            let arr = array
                .as_any()
                .downcast_ref::<Time64MicrosecondArray>()
                .ok_or_else(|| {
                    DataFusionError::Execution("Expected Time64MicrosecondArray".to_string())
                })?;
            format_structured_time64(
                arr.value(row_idx),
                TimeUnit::Microsecond,
                options.time_format.as_ref(),
            )
        }
        DataType::Time64(TimeUnit::Nanosecond) => {
            let arr = array
                .as_any()
                .downcast_ref::<Time64NanosecondArray>()
                .ok_or_else(|| {
                    DataFusionError::Execution("Expected Time64NanosecondArray".to_string())
                })?;
            format_structured_time64(
                arr.value(row_idx),
                TimeUnit::Nanosecond,
                options.time_format.as_ref(),
            )
        }
        DataType::List(elem_field) => {
            let arr = array
                .as_any()
                .downcast_ref::<ListArray>()
                .ok_or_else(|| DataFusionError::Execution("Expected ListArray".to_string()))?;
            format_list_to_csv(
                &arr.value(row_idx),
                elem_field.data_type(),
                Some(elem_field.as_ref()),
                options,
                session_timezone,
                cached_span,
            )
        }
        DataType::LargeList(elem_field) => {
            let arr = array
                .as_any()
                .downcast_ref::<LargeListArray>()
                .ok_or_else(|| DataFusionError::Execution("Expected LargeListArray".to_string()))?;
            format_list_to_csv(
                &arr.value(row_idx),
                elem_field.data_type(),
                Some(elem_field.as_ref()),
                options,
                session_timezone,
                cached_span,
            )
        }
        DataType::ListView(elem_field) => {
            let arr = array
                .as_any()
                .downcast_ref::<ListViewArray>()
                .ok_or_else(|| DataFusionError::Execution("Expected ListViewArray".to_string()))?;
            format_list_to_csv(
                &arr.value(row_idx),
                elem_field.data_type(),
                Some(elem_field.as_ref()),
                options,
                session_timezone,
                cached_span,
            )
        }
        DataType::LargeListView(elem_field) => {
            let arr = array
                .as_any()
                .downcast_ref::<LargeListViewArray>()
                .ok_or_else(|| {
                    DataFusionError::Execution("Expected LargeListViewArray".to_string())
                })?;
            format_list_to_csv(
                &arr.value(row_idx),
                elem_field.data_type(),
                Some(elem_field.as_ref()),
                options,
                session_timezone,
                cached_span,
            )
        }
        DataType::FixedSizeList(elem_field, _) => {
            let arr = array
                .as_any()
                .downcast_ref::<FixedSizeListArray>()
                .ok_or_else(|| {
                    DataFusionError::Execution("Expected FixedSizeListArray".to_string())
                })?;
            format_list_to_csv(
                &arr.value(row_idx),
                elem_field.data_type(),
                Some(elem_field.as_ref()),
                options,
                session_timezone,
                cached_span,
            )
        }
        DataType::Map(_, _) => {
            let arr = array
                .as_any()
                .downcast_ref::<MapArray>()
                .ok_or_else(|| DataFusionError::Execution("Expected MapArray".to_string()))?;
            format_map_to_csv(arr, row_idx, options, session_timezone, cached_span)
        }
        DataType::Struct(_) => {
            let arr = array
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(|| DataFusionError::Execution("Expected StructArray".to_string()))?;
            format_struct_to_csv(arr, row_idx, options, session_timezone, cached_span)
        }
        _ => {
            let scalar = ScalarValue::try_from_array(array, row_idx)?;
            Ok(scalar_to_display_string(&scalar))
        }
    }
}

fn format_list_to_csv(
    values: &ArrayRef,
    element_type: &DataType,
    element_field: Option<&Field>,
    options: &ToCsvOptions,
    session_timezone: &str,
    cached_span: &mut Option<UtcSpan>,
) -> Result<String> {
    let mut output = String::from("[");
    for i in 0..values.len() {
        if i > 0 {
            output.push(',');
        }
        if is_logical_null(values.as_ref(), i) {
            append_nested_null(&mut output, options);
        } else {
            if i > 0 {
                output.push(' ');
            }
            output.push_str(&format_field_to_csv(
                values,
                i,
                element_type,
                element_field,
                options,
                session_timezone,
                cached_span,
            )?);
        }
    }
    output.push(']');
    Ok(output)
}

fn format_map_to_csv(
    map_array: &MapArray,
    index: usize,
    options: &ToCsvOptions,
    session_timezone: &str,
    cached_span: &mut Option<UtcSpan>,
) -> Result<String> {
    let entries = map_array.value(index);
    let struct_array = entries
        .as_any()
        .downcast_ref::<StructArray>()
        .ok_or_else(|| {
            DataFusionError::Execution("Map entries should be StructArray".to_string())
        })?;
    let fields = struct_array.fields();
    let (Some(key_field), Some(val_field), Some(keys), Some(values)) = (
        fields.first(),
        fields.get(1),
        struct_array.columns().first(),
        struct_array.columns().get(1),
    ) else {
        return exec_err!("Map entries struct must have 2 columns");
    };
    let key_type = key_field.data_type();
    let value_type = val_field.data_type();

    let mut output = String::from("{");
    for i in 0..keys.len() {
        if i > 0 {
            output.push_str(", ");
        }
        output.push_str(&format_field_to_csv(
            keys,
            i,
            key_type,
            Some(key_field.as_ref()),
            options,
            session_timezone,
            cached_span,
        )?);
        output.push_str(" ->");
        if is_logical_null(values.as_ref(), i) {
            append_nested_null(&mut output, options);
        } else {
            output.push(' ');
            output.push_str(&format_field_to_csv(
                values,
                i,
                value_type,
                Some(val_field.as_ref()),
                options,
                session_timezone,
                cached_span,
            )?);
        }
    }
    output.push('}');
    Ok(output)
}

fn format_struct_to_csv(
    struct_array: &StructArray,
    index: usize,
    options: &ToCsvOptions,
    session_timezone: &str,
    cached_span: &mut Option<UtcSpan>,
) -> Result<String> {
    let fields = struct_array.fields();
    let columns = struct_array.columns();
    let mut output = String::from("{");

    for (i, (field, column)) in fields.iter().zip(columns.iter()).enumerate() {
        if i > 0 {
            output.push(',');
        }
        if is_logical_null(column.as_ref(), index) {
            append_nested_null(&mut output, options);
        } else {
            if i > 0 {
                output.push(' ');
            }
            output.push_str(&format_field_to_csv(
                column,
                index,
                field.data_type(),
                Some(field.as_ref()),
                options,
                session_timezone,
                cached_span,
            )?);
        }
    }
    output.push('}');
    Ok(output)
}

fn append_nested_null(output: &mut String, options: &ToCsvOptions) {
    if options.null_value_set {
        // Spark prefixes nested nullValue with a space, including first list/struct elements.
        output.push(' ');
        output.push_str(&options.null_value);
    }
}

/// Converts a `ScalarValue` to its plain display string (no type annotations).
///
/// This mirrors what Spark outputs: just the value, no quotes around strings,
/// no type prefix.
fn scalar_to_display_string(scalar: &ScalarValue) -> String {
    match scalar {
        ScalarValue::Utf8(Some(s))
        | ScalarValue::LargeUtf8(Some(s))
        | ScalarValue::Utf8View(Some(s)) => s.clone(),
        ScalarValue::Boolean(Some(b)) => b.to_string(),
        ScalarValue::Int8(Some(v)) => v.to_string(),
        ScalarValue::Int16(Some(v)) => v.to_string(),
        ScalarValue::Int32(Some(v)) => v.to_string(),
        ScalarValue::Int64(Some(v)) => v.to_string(),
        ScalarValue::UInt8(Some(v)) => v.to_string(),
        ScalarValue::UInt16(Some(v)) => v.to_string(),
        ScalarValue::UInt32(Some(v)) => v.to_string(),
        ScalarValue::UInt64(Some(v)) => v.to_string(),
        ScalarValue::Float16(Some(v)) => format_float32(v.to_f32()),
        ScalarValue::Float32(Some(v)) => format_float32(*v),
        ScalarValue::Float64(Some(v)) => format_float64(*v),
        ScalarValue::Binary(Some(v))
        | ScalarValue::LargeBinary(Some(v))
        | ScalarValue::BinaryView(Some(v))
        | ScalarValue::FixedSizeBinary(_, Some(v)) => format_binary(v),
        ScalarValue::Decimal32(Some(v), p, scale) => Decimal32Type::format_decimal(*v, *p, *scale),
        ScalarValue::Decimal64(Some(v), p, scale) => Decimal64Type::format_decimal(*v, *p, *scale),
        ScalarValue::Decimal128(Some(v), p, scale) => {
            Decimal128Type::format_decimal(*v, *p, *scale)
        }
        ScalarValue::Decimal256(Some(v), p, scale) => {
            Decimal256Type::format_decimal(*v, *p, *scale)
        }
        _ => String::new(),
    }
}

fn format_binary(value: &[u8]) -> String {
    let mut output = String::from("[");
    for (i, byte) in value.iter().enumerate() {
        if i > 0 {
            output.push(' ');
        }
        let _ = std::fmt::Write::write_fmt(&mut output, format_args!("{byte:02X}"));
    }
    output.push(']');
    output
}

fn format_float32(value: f32) -> String {
    if value.is_nan() {
        "NaN".to_string()
    } else if value.is_infinite() {
        if value.is_sign_positive() {
            "Infinity".to_string()
        } else {
            "-Infinity".to_string()
        }
    } else {
        value.to_string()
    }
}

fn format_float64(value: f64) -> String {
    if value.is_nan() {
        "NaN".to_string()
    } else if value.is_infinite() {
        if value.is_sign_positive() {
            "Infinity".to_string()
        } else {
            "-Infinity".to_string()
        }
    } else {
        value.to_string()
    }
}

/// Reads a single-character CSV option. `validate_options` already rejects a value longer than one
/// character (with Spark's message), so an empty value maps to `'\0'` and anything else to its
/// first character; this never has to error.
fn parse_char_option(value: Option<&str>, default: char) -> char {
    match value {
        None => default,
        Some(value) => value.chars().next().unwrap_or('\0'),
    }
}

/// Applies Spark CSV writer-style field preparation and quoting:
/// - leading/trailing whitespace is trimmed by default
/// - empty strings use `emptyValue`, which defaults to `""`
/// - fields are quoted for separator/newline, `quoteAll`, or quote characters when escaping is enabled
/// - quote and escape characters are escaped after quoting, even when quoting was forced by another reason
/// - NULL fields are handled upstream and never reach this function
fn write_csv_field(value: &str, options: &ToCsvOptions) -> String {
    let value = trim_csv_field(value, options);
    if value.is_empty() {
        write_csv_replacement(&options.empty_value, options)
    } else {
        quote_csv_field(value, options)
    }
}

fn write_csv_null_field(options: &ToCsvOptions) -> String {
    write_csv_replacement(&options.null_value, options)
}

fn write_csv_replacement(value: &str, options: &ToCsvOptions) -> String {
    let value = trim_csv_field(value, options);
    let quoted_empty = format!("{}{}", options.quote, options.quote);
    if value == quoted_empty {
        return value.to_string();
    }
    quote_csv_field(value, options)
}

fn trim_csv_field<'a>(mut value: &'a str, options: &ToCsvOptions) -> &'a str {
    if options.ignore_leading_whitespace {
        value = value.trim_start();
    }
    if options.ignore_trailing_whitespace {
        value = value.trim_end();
    }
    value
}

fn quote_csv_field(value: &str, options: &ToCsvOptions) -> String {
    let contains_quote = value.contains(options.quote);
    let needs_quoting = options.quote_all
        || value.contains(&options.sep)
        || value.contains('\n')
        || value.contains('\r')
        || (options.escape_quotes && contains_quote);

    if needs_quoting {
        let mut output = String::with_capacity(value.len() + 2);
        output.push(options.quote);
        for ch in value.chars() {
            if ch == options.quote || ch == options.escape {
                output.push(options.escape);
            }
            output.push(ch);
        }
        output.push(options.quote);
        output
    } else {
        value.to_string()
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::arrow::array::{
        BooleanArray, Date32Array, Decimal128Array, FixedSizeListArray, Float32Array, Float64Array,
        Int32Array, Int64Array, ListArray, StringArray, StructArray,
    };
    use datafusion::arrow::buffer::OffsetBuffer;
    use datafusion::arrow::datatypes::{DataType, Field, Fields};

    use super::*;

    impl Default for ToCsvOptions {
        fn default() -> Self {
            Self::try_default().unwrap()
        }
    }

    // ---------------------------------------------------------------------------
    // Helper: build a StructArray from columns, with optional row-level nulls.
    // ---------------------------------------------------------------------------
    fn make_struct_array(
        fields: Fields,
        columns: Vec<ArrayRef>,
        nulls: Option<Vec<bool>>,
    ) -> ArrayRef {
        Arc::new(StructArray::new(fields, columns, nulls.map(Into::into))) as ArrayRef
    }

    // ---------------------------------------------------------------------------
    // Basic correctness
    // ---------------------------------------------------------------------------

    /// named_struct('a', 1, 'b', 2) → "1,2"  (matches the Spark docs example exactly)
    #[test]
    fn test_to_csv_spark_docs_example() -> Result<()> {
        let fields = Fields::from(vec![
            Arc::new(Field::new("a", DataType::Int32, true)),
            Arc::new(Field::new("b", DataType::Int32, true)),
        ]);
        let col_a = Arc::new(Int32Array::from(vec![Some(1)])) as ArrayRef;
        let col_b = Arc::new(Int32Array::from(vec![Some(2)])) as ArrayRef;

        let struct_array = make_struct_array(fields, vec![col_a, col_b], None);
        let result = spark_to_csv_inner(&[struct_array], DEFAULT_SESSION_TIMEZONE)?;

        let output = result.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(output.value(0), "1,2");
        Ok(())
    }

    /// Basic struct with INT and STRING fields, including a null field value.
    #[test]
    fn test_to_csv_simple_struct() -> Result<()> {
        let fields = Fields::from(vec![
            Arc::new(Field::new("a", DataType::Int32, true)),
            Arc::new(Field::new("b", DataType::Utf8, true)),
        ]);
        let col_a = Arc::new(Int32Array::from(vec![Some(1), Some(2), None])) as ArrayRef;
        let col_b = Arc::new(StringArray::from(vec![
            Some("hello"),
            Some("world"),
            Some("x"),
        ])) as ArrayRef;

        let struct_array = make_struct_array(fields, vec![col_a, col_b], None);
        let result = spark_to_csv_inner(&[struct_array], DEFAULT_SESSION_TIMEZONE)?;

        let output = result.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(output.value(0), "1,hello");
        assert_eq!(output.value(1), "2,world");
        assert_eq!(output.value(2), ",x"); // null int → empty string
        Ok(())
    }

    /// Null struct rows produce null CSV output (not an empty string).
    #[test]
    fn test_to_csv_null_row() -> Result<()> {
        let fields = Fields::from(vec![Arc::new(Field::new("x", DataType::Int32, true))]);
        let col_x = Arc::new(Int32Array::from(vec![Some(42), Some(99)])) as ArrayRef;

        // row 0 valid, row 1 null at the struct level
        let struct_array = make_struct_array(fields, vec![col_x], Some(vec![true, false]));
        let result = spark_to_csv_inner(&[struct_array], DEFAULT_SESSION_TIMEZONE)?;

        let output = result.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(output.value(0), "42");
        assert!(output.is_null(1)); // struct-level null → CSV null, not ""
        Ok(())
    }

    // ---------------------------------------------------------------------------
    // Numeric types
    // ---------------------------------------------------------------------------

    /// Boolean values serialize as "true" / "false", null boolean → empty string.
    #[test]
    fn test_to_csv_boolean_values() -> Result<()> {
        let fields = Fields::from(vec![Arc::new(Field::new("flag", DataType::Boolean, true))]);
        let col = Arc::new(BooleanArray::from(vec![Some(true), Some(false), None])) as ArrayRef;

        let struct_array = make_struct_array(fields, vec![col], None);
        let result = spark_to_csv_inner(&[struct_array], DEFAULT_SESSION_TIMEZONE)?;

        let output = result.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(output.value(0), "true");
        assert_eq!(output.value(1), "false");
        assert_eq!(output.value(2), ""); // null → empty string
        Ok(())
    }

    /// Float64 and Int64 are serialised correctly.
    #[test]
    fn test_to_csv_float_and_long() -> Result<()> {
        let fields = Fields::from(vec![
            Arc::new(Field::new("score", DataType::Float64, true)),
            Arc::new(Field::new("count", DataType::Int64, true)),
        ]);
        let col_score = Arc::new(Float64Array::from(vec![Some(1.5), Some(0.0), None])) as ArrayRef;
        let col_count =
            Arc::new(Int64Array::from(vec![Some(1_000_000), Some(0), Some(-7)])) as ArrayRef;

        let struct_array = make_struct_array(fields, vec![col_score, col_count], None);
        let result = spark_to_csv_inner(&[struct_array], DEFAULT_SESSION_TIMEZONE)?;

        let output = result.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(output.value(0), "1.5,1000000");
        assert_eq!(output.value(1), "0,0");
        assert_eq!(output.value(2), ",-7"); // null float → empty string
        Ok(())
    }

    #[test]
    fn test_to_csv_float32_uses_float_display() -> Result<()> {
        let fields = Fields::from(vec![Arc::new(Field::new("value", DataType::Float32, true))]);
        let col = Arc::new(Float32Array::from(vec![
            Some(1.2_f32),
            Some(f32::NAN),
            Some(f32::INFINITY),
            Some(f32::NEG_INFINITY),
        ])) as ArrayRef;

        let struct_array = make_struct_array(fields, vec![col], None);
        let result = spark_to_csv_inner(&[struct_array], DEFAULT_SESSION_TIMEZONE)?;

        let output = result.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(output.value(0), "1.2");
        assert_eq!(output.value(1), "NaN");
        assert_eq!(output.value(2), "Infinity");
        assert_eq!(output.value(3), "-Infinity");
        Ok(())
    }

    #[test]
    fn test_to_csv_binary_display_string() {
        assert_eq!(
            scalar_to_display_string(&ScalarValue::Binary(Some(vec![0x61, 0x62, 0x63]))),
            "[61 62 63]"
        );
        assert_eq!(
            scalar_to_display_string(&ScalarValue::Binary(Some(vec![0x1a, 0xc0]))),
            "[1A C0]"
        );
    }

    /// DECIMAL(5,2) values are formatted as fixed-point strings (e.g. 999 → "9.99").
    #[test]
    fn test_to_csv_decimal_field() -> Result<()> {
        let fields = Fields::from(vec![Arc::new(Field::new(
            "price",
            DataType::Decimal128(5, 2),
            true,
        ))]);
        // Decimal128 stores the unscaled integer: 9.99 → 999, 12.34 → 1234
        let col = Arc::new(
            Decimal128Array::from(vec![Some(999i128), Some(1234i128), None])
                .with_precision_and_scale(5, 2)
                .unwrap(),
        ) as ArrayRef;

        let struct_array = make_struct_array(fields, vec![col], None);
        let result = spark_to_csv_inner(&[struct_array], DEFAULT_SESSION_TIMEZONE)?;

        let output = result.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(output.value(0), "9.99");
        assert_eq!(output.value(1), "12.34");
        assert_eq!(output.value(2), ""); // null decimal → empty string
        Ok(())
    }

    // ---------------------------------------------------------------------------
    // Timestamp handling
    // ---------------------------------------------------------------------------

    /// DECIMAL and TIMESTAMP together — mirrors test_from_csv_decimal_and_timestamp.
    #[test]
    fn test_to_csv_decimal_and_timestamp() -> Result<()> {
        let fields = Fields::from(vec![
            Arc::new(Field::new("price", DataType::Decimal128(5, 2), true)),
            Arc::new(Field::new(
                "created",
                DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
                true,
            )),
        ]);

        // 9.99 → 999 unscaled; 2023-01-01 00:00:00 UTC in micros
        let col_price = Arc::new(
            Decimal128Array::from(vec![Some(999i128), None])
                .with_precision_and_scale(5, 2)
                .unwrap(),
        ) as ArrayRef;
        let micros_2023: i64 = 1672531200 * 1_000_000; // 2023-01-01 00:00:00 UTC
        let col_ts = Arc::new(
            TimestampMicrosecondArray::from(vec![Some(micros_2023), Some(micros_2023)])
                .with_timezone("UTC"),
        ) as ArrayRef;

        let struct_array = make_struct_array(fields, vec![col_price, col_ts], None);
        let result = spark_to_csv_inner(&[struct_array], DEFAULT_SESSION_TIMEZONE)?;

        let output = result.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(output.value(0), "9.99,2023-01-01T00:00:00.000Z");
        assert_eq!(output.value(1), ",2023-01-01T00:00:00.000Z"); // null price → ""
        Ok(())
    }

    /// Timestamp default format: %Y-%m-%dT%H:%M:%S%.3f with UTC offset (ISO 8601),
    /// matching Spark's default `to_csv` timestamp serialization behaviour
    #[test]
    fn test_to_csv_timestamp_default_format() -> Result<()> {
        // 2015-08-26 00:00:00 UTC in microseconds
        let micros: i64 = 1440547200 * 1_000_000;
        let fields = Fields::from(vec![Arc::new(Field::new(
            "time",
            DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
            true,
        ))]);
        let col_ts =
            Arc::new(TimestampMicrosecondArray::from(vec![Some(micros)]).with_timezone("UTC"))
                as ArrayRef;

        let struct_array = make_struct_array(fields, vec![col_ts], None);
        let result = spark_to_csv_inner(&[struct_array], DEFAULT_SESSION_TIMEZONE)?;

        let output = result.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(output.value(0), "2015-08-26T00:00:00.000Z");
        Ok(())
    }

    /// Session timezone shifts the formatted timestamp — mirrors
    /// test_from_csv_timestamp_uses_session_timezone.
    ///
    /// 1970-01-01 00:00:00 UTC = 1970-01-01 08:00:00 Asia/Shanghai (UTC+8).
    #[test]
    fn test_to_csv_timestamp_uses_session_timezone() -> Result<()> {
        let micros: i64 = 0; // Unix epoch in microseconds
        let fields = Fields::from(vec![Arc::new(Field::new(
            "created",
            DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("Asia/Shanghai"))),
            true,
        ))]);
        let col_ts = Arc::new(
            TimestampMicrosecondArray::from(vec![Some(micros)]).with_timezone("Asia/Shanghai"),
        ) as ArrayRef;

        let struct_array = make_struct_array(fields, vec![col_ts], None);
        let result = spark_to_csv_inner(&[struct_array], "Asia/Shanghai")?;

        let output = result.as_any().downcast_ref::<StringArray>().unwrap();
        // UTC epoch localised to Asia/Shanghai is 08:00:00
        assert_eq!(output.value(0), "1970-01-01T08:00:00.000+08:00");
        Ok(())
    }

    // ---------------------------------------------------------------------------
    // Date handling
    // ---------------------------------------------------------------------------

    /// Date32 values are formatted with the default dateFormat (%Y-%m-%d).
    #[test]
    fn test_to_csv_date32_field() -> Result<()> {
        let fields = Fields::from(vec![Arc::new(Field::new("d", DataType::Date32, true))]);
        // Arrow Date32: days since 1970-01-01
        // 2015-08-26 = 16673 days after epoch
        let col = Arc::new(Date32Array::from(vec![Some(16673i32), None])) as ArrayRef;

        let struct_array = make_struct_array(fields, vec![col], None);
        let result = spark_to_csv_inner(&[struct_array], DEFAULT_SESSION_TIMEZONE)?;

        let output = result.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(output.value(0), "2015-08-26");
        assert_eq!(output.value(1), ""); // null date → empty string
        Ok(())
    }

    // ---------------------------------------------------------------------------
    // Options
    // ---------------------------------------------------------------------------

    /// Custom separator via the options map changes the CSV delimiter.
    /// This mirrors the `sep` / `delimiter` option from Spark.
    ///
    /// Tests the separator option by constructing `ToCsvOptions` directly.
    /// End-to-end option parsing via `MapArray` is covered by the BDD feature tests.
    #[test]
    fn test_to_csv_custom_separator() -> Result<()> {
        let fields = Fields::from(vec![
            Arc::new(Field::new("a", DataType::Int32, true)),
            Arc::new(Field::new("b", DataType::Int32, true)),
        ]);
        let col_a = Arc::new(Int32Array::from(vec![Some(1)])) as ArrayRef;
        let col_b = Arc::new(Int32Array::from(vec![Some(2)])) as ArrayRef;

        let struct_array = Arc::new(StructArray::new(fields, vec![col_a, col_b], None)) as ArrayRef;

        // Use the options struct directly with a pipe separator
        let options = ToCsvOptions {
            sep: "|".to_string(),
            ..ToCsvOptions::default()
        };

        let struct_arr = struct_array.as_any().downcast_ref::<StructArray>().unwrap();
        let fields = struct_arr.fields();
        let columns = struct_arr.columns();
        let parts: Vec<String> = fields
            .iter()
            .enumerate()
            .map(|(i, f)| {
                format_field_to_csv(
                    &columns[i],
                    0,
                    f.data_type(),
                    Some(f.as_ref()),
                    &options,
                    DEFAULT_SESSION_TIMEZONE,
                    &mut None,
                )
            })
            .collect::<Result<_>>()?;

        assert_eq!(parts.join(&options.sep), "1|2");
        Ok(())
    }

    // ---------------------------------------------------------------------------
    // Complex types (ARRAY, MAP, nested STRUCT)
    // ---------------------------------------------------------------------------

    /// ARRAY and MAP fields that are null serialize as empty strings —
    /// mirrors test_from_csv_schema_with_list_and_map.
    #[test]
    fn test_to_csv_null_array_and_map_fields() -> Result<()> {
        // Build a ListArray with one null entry
        let list_field = Arc::new(Field::new("item", DataType::Int32, true));
        let offsets = OffsetBuffer::new(vec![0i32, 0].into()); // one empty/null list
        let values = Arc::new(Int32Array::from(Vec::<Option<i32>>::new())) as ArrayRef;
        let list_array = Arc::new(ListArray::new(
            list_field.clone(),
            offsets,
            values,
            Some(vec![false].into()), // null bitmap: the single entry is null
        )) as ArrayRef;

        let fields = Fields::from(vec![
            Arc::new(Field::new("id", DataType::Int32, true)),
            Arc::new(Field::new("tags", DataType::List(list_field), true)),
        ]);
        let col_id = Arc::new(Int32Array::from(vec![Some(1)])) as ArrayRef;

        let struct_array = make_struct_array(fields, vec![col_id, list_array], None);
        let result = spark_to_csv_inner(&[struct_array], DEFAULT_SESSION_TIMEZONE)?;

        let output = result.as_any().downcast_ref::<StringArray>().unwrap();
        // id=1, tags=null → "1,"
        assert_eq!(output.value(0), "1,");
        Ok(())
    }

    #[test]
    fn test_to_csv_fixed_size_list_slice_uses_row_offset() -> Result<()> {
        let item_field = Arc::new(Field::new("item", DataType::Int32, true));
        let values =
            Arc::new(Int32Array::from(vec![Some(1), Some(2), Some(3), Some(4)])) as ArrayRef;
        let fixed_array = Arc::new(FixedSizeListArray::try_new(
            item_field.clone(),
            2,
            values,
            None,
        )?);
        let sliced = Arc::new(fixed_array.slice(1, 1)) as ArrayRef;

        let fields = Fields::from(vec![Arc::new(Field::new(
            "items",
            DataType::FixedSizeList(item_field, 2),
            true,
        ))]);
        let struct_array = make_struct_array(fields, vec![sliced], None);
        let result = spark_to_csv_inner(&[struct_array], DEFAULT_SESSION_TIMEZONE)?;

        let output = result.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(output.value(0), "\"[3, 4]\"");
        Ok(())
    }

    #[test]
    fn test_to_csv_nested_null_value_matches_spark_spacing() -> Result<()> {
        let options = ToCsvOptions {
            null_value: "-".to_string(),
            null_value_set: true,
            ..ToCsvOptions::default()
        };

        let values = Arc::new(Int32Array::from(vec![None, Some(1)])) as ArrayRef;
        assert_eq!(
            format_list_to_csv(
                &values,
                &DataType::Int32,
                None,
                &options,
                DEFAULT_SESSION_TIMEZONE,
                &mut None,
            )?,
            "[ -, 1]"
        );

        let fields = Fields::from(vec![
            Arc::new(Field::new("a", DataType::Int32, true)),
            Arc::new(Field::new("b", DataType::Int32, true)),
        ]);
        let col_a = Arc::new(Int32Array::from(vec![None])) as ArrayRef;
        let col_b = Arc::new(Int32Array::from(vec![Some(1)])) as ArrayRef;
        let struct_array = StructArray::new(fields, vec![col_a, col_b], None);
        assert_eq!(
            format_struct_to_csv(
                &struct_array,
                0,
                &options,
                DEFAULT_SESSION_TIMEZONE,
                &mut None,
            )?,
            "{ -, 1}"
        );
        Ok(())
    }

    /// Nested STRUCT fields that are null serialize as empty strings —
    /// mirrors test_from_csv_schema_nested_struct.
    #[test]
    fn test_to_csv_nested_struct_null() -> Result<()> {
        let inner_fields = Fields::from(vec![
            Arc::new(Field::new("city", DataType::Utf8, true)),
            Arc::new(Field::new("zip", DataType::Int32, true)),
        ]);
        let inner_city = Arc::new(StringArray::from(vec![Option::<&str>::None])) as ArrayRef;
        let inner_zip = Arc::new(Int32Array::from(vec![Option::<i32>::None])) as ArrayRef;

        // The inner struct itself is null
        let inner_struct = Arc::new(StructArray::new(
            inner_fields.clone(),
            vec![inner_city, inner_zip],
            Some(vec![false].into()), // null bitmap: the single row is null
        )) as ArrayRef;

        let outer_fields = Fields::from(vec![
            Arc::new(Field::new("id", DataType::Int32, true)),
            Arc::new(Field::new("addr", DataType::Struct(inner_fields), true)),
        ]);
        let col_id = Arc::new(Int32Array::from(vec![Some(42)])) as ArrayRef;

        let struct_array = make_struct_array(outer_fields, vec![col_id, inner_struct], None);
        let result = spark_to_csv_inner(&[struct_array], DEFAULT_SESSION_TIMEZONE)?;

        let output = result.as_any().downcast_ref::<StringArray>().unwrap();
        // id=42, addr=null struct → "42,"
        assert_eq!(output.value(0), "42,");
        Ok(())
    }

    /// Date64 values are formatted with dateFormat (similar to Date32).
    #[test]
    fn test_to_csv_date64_field() -> Result<()> {
        let fields = Fields::from(vec![Arc::new(Field::new("d", DataType::Date64, true))]);
        // Arrow Date64: milliseconds since epoch
        let millis: i64 = 1440547200 * 1_000; // 2015-08-26 in millis
        let col = Arc::new(Date64Array::from(vec![Some(millis), None])) as ArrayRef;

        let struct_array = make_struct_array(fields, vec![col], None);
        let result = spark_to_csv_inner(&[struct_array], DEFAULT_SESSION_TIMEZONE)?;

        let output = result.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(output.value(0), "2015-08-26");
        assert_eq!(output.value(1), "");
        Ok(())
    }

    /// All timestamp time_unit variants (Second, Millisecond, Microsecond, Nanosecond)
    /// are normalised to microseconds and formatted identically
    #[test]
    fn test_to_csv_timestamp_all_time_units() -> Result<()> {
        let secs: i64 = 1440547200; // 2015-08-26 00:00:00 UTC

        // --- Second ---
        let fields = Fields::from(vec![Arc::new(Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Second, Some(Arc::from("UTC"))),
            true,
        ))]);
        let col =
            Arc::new(TimestampSecondArray::from(vec![Some(secs)]).with_timezone("UTC")) as ArrayRef;
        let result = spark_to_csv_inner(
            &[make_struct_array(fields, vec![col], None)],
            DEFAULT_SESSION_TIMEZONE,
        )?;
        assert_eq!(
            result
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0),
            "2015-08-26T00:00:00.000Z"
        );

        // --- Millisecond ---
        let fields = Fields::from(vec![Arc::new(Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Millisecond, Some(Arc::from("UTC"))),
            true,
        ))]);
        let col = Arc::new(
            TimestampMillisecondArray::from(vec![Some(secs * 1_000)]).with_timezone("UTC"),
        ) as ArrayRef;
        let result = spark_to_csv_inner(
            &[make_struct_array(fields, vec![col], None)],
            DEFAULT_SESSION_TIMEZONE,
        )?;
        assert_eq!(
            result
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0),
            "2015-08-26T00:00:00.000Z"
        );

        // --- Microsecond ---
        let fields = Fields::from(vec![Arc::new(Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
            true,
        ))]);
        let col = Arc::new(
            TimestampMicrosecondArray::from(vec![Some(secs * 1_000_000)]).with_timezone("UTC"),
        ) as ArrayRef;
        let result = spark_to_csv_inner(
            &[make_struct_array(fields, vec![col], None)],
            DEFAULT_SESSION_TIMEZONE,
        )?;
        assert_eq!(
            result
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0),
            "2015-08-26T00:00:00.000Z"
        );

        // --- Nanosecond ---
        let fields = Fields::from(vec![Arc::new(Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Nanosecond, Some(Arc::from("UTC"))),
            true,
        ))]);
        let col = Arc::new(
            TimestampNanosecondArray::from(vec![Some(secs * 1_000_000_000)]).with_timezone("UTC"),
        ) as ArrayRef;
        let result = spark_to_csv_inner(
            &[make_struct_array(fields, vec![col], None)],
            DEFAULT_SESSION_TIMEZONE,
        )?;
        assert_eq!(
            result
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0),
            "2015-08-26T00:00:00.000Z"
        );

        Ok(())
    }

    /// Custom timestampFormat option changes the output format.
    #[test]
    fn test_to_csv_custom_timestamp_format() -> Result<()> {
        let micros: i64 = 1440547200 * 1_000_000; // 2015-08-26 00:00:00 UTC

        // Manually construct options with custom format
        let options = ToCsvOptions {
            timestamp_format: DateTimeFormat::for_formatting("dd/MM/yyyy")?,
            ..ToCsvOptions::default()
        };

        let fields = Fields::from(vec![Arc::new(Field::new(
            "time",
            DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
            true,
        ))]);
        let col_ts =
            Arc::new(TimestampMicrosecondArray::from(vec![Some(micros)]).with_timezone("UTC"))
                as ArrayRef;

        let binding = make_struct_array(fields, vec![col_ts], None);
        let struct_arr = binding.as_any().downcast_ref::<StructArray>().unwrap();

        let field = &struct_arr.fields()[0];
        let result = format_field_to_csv(
            &struct_arr.columns()[0],
            0,
            field.data_type(),
            Some(field.as_ref()),
            &options,
            DEFAULT_SESSION_TIMEZONE,
            &mut None,
        )?;

        assert_eq!(result, "26/08/2015");
        Ok(())
    }

    /// Fields containing the separator are quoted per RFC4180, matches Spark behaviour
    #[test]
    fn test_to_csv_quoting_separator_in_field() -> Result<()> {
        let fields = Fields::from(vec![
            Arc::new(Field::new("a", DataType::Utf8, true)),
            Arc::new(Field::new("b", DataType::Int32, true)),
        ]);
        let col_a = Arc::new(StringArray::from(vec![Some("hello,world")])) as ArrayRef;
        let col_b = Arc::new(Int32Array::from(vec![Some(2)])) as ArrayRef;

        let struct_array = make_struct_array(fields, vec![col_a, col_b], None);
        let result = spark_to_csv_inner(&[struct_array], DEFAULT_SESSION_TIMEZONE)?;

        let output = result.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(output.value(0), "\"hello,world\",2");
        Ok(())
    }

    /// Fields containing double quotes are quoted and inner quotes escaped with backslash
    #[test]
    fn test_to_csv_quoting_double_quote_in_field() -> Result<()> {
        let fields = Fields::from(vec![
            Arc::new(Field::new("a", DataType::Utf8, true)),
            Arc::new(Field::new("b", DataType::Int32, true)),
        ]);
        let col_a = Arc::new(StringArray::from(vec![Some("say \"hello\"")])) as ArrayRef;
        let col_b = Arc::new(Int32Array::from(vec![Some(2)])) as ArrayRef;

        let struct_array = make_struct_array(fields, vec![col_a, col_b], None);
        let result = spark_to_csv_inner(&[struct_array], DEFAULT_SESSION_TIMEZONE)?;

        let output = result.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(output.value(0), "\"say \\\"hello\\\"\",2");
        Ok(())
    }

    #[test]
    fn test_to_csv_escape_quotes_false_still_escapes_when_quoted() {
        let options = ToCsvOptions {
            escape_quotes: false,
            ..ToCsvOptions::default()
        };
        assert_eq!(write_csv_field("say \"hello\"", &options), "say \"hello\"");
        assert_eq!(
            write_csv_field("hello, \"world\"", &options),
            "\"hello, \\\"world\\\"\""
        );

        let quote_all_options = ToCsvOptions {
            escape_quotes: false,
            quote_all: true,
            ..ToCsvOptions::default()
        };
        assert_eq!(
            write_csv_field("say \"hello\"", &quote_all_options),
            "\"say \\\"hello\\\"\""
        );
    }

    #[test]
    fn test_to_csv_null_value_uses_writer_quoting() {
        let quote_all_options = ToCsvOptions {
            quote_all: true,
            ..ToCsvOptions::default()
        };
        assert_eq!(write_csv_null_field(&quote_all_options), "\"\"");

        let comma_null_options = ToCsvOptions {
            null_value: ",".to_string(),
            null_value_set: true,
            ..ToCsvOptions::default()
        };
        assert_eq!(write_csv_null_field(&comma_null_options), "\",\"");

        let trimmed_null_options = ToCsvOptions {
            null_value: " , ".to_string(),
            null_value_set: true,
            ..ToCsvOptions::default()
        };
        assert_eq!(write_csv_null_field(&trimmed_null_options), "\",\"");
    }

    #[test]
    fn test_to_csv_empty_value_uses_writer_quoting() {
        assert_eq!(write_csv_field("", &ToCsvOptions::default()), "\"\"");

        let comma_empty_options = ToCsvOptions {
            empty_value: ",".to_string(),
            ..ToCsvOptions::default()
        };
        assert_eq!(write_csv_field("", &comma_empty_options), "\",\"");

        let quote_all_empty_options = ToCsvOptions {
            quote_all: true,
            empty_value: "_".to_string(),
            ..ToCsvOptions::default()
        };
        assert_eq!(write_csv_field("", &quote_all_empty_options), "\"_\"");

        let trimmed_empty_options = ToCsvOptions {
            empty_value: " _ ".to_string(),
            ..ToCsvOptions::default()
        };
        assert_eq!(write_csv_field("", &trimmed_empty_options), "_");
    }

    #[test]
    fn test_to_csv_escapes_literal_escape_character_when_quoted() {
        let options = ToCsvOptions {
            escape: '#',
            ..ToCsvOptions::default()
        };
        assert_eq!(write_csv_field("a#b", &options), "a#b");
        assert_eq!(write_csv_field("a#b,c", &options), "\"a##b,c\"");

        let quote_all_options = ToCsvOptions {
            escape: '#',
            quote_all: true,
            ..ToCsvOptions::default()
        };
        assert_eq!(write_csv_field("a#b", &quote_all_options), "\"a##b\"");
    }

    /// Empty string fields (not null) are always quoted, matches Spark behaviour
    #[test]
    fn test_to_csv_quoting_empty_string_field() -> Result<()> {
        let fields = Fields::from(vec![
            Arc::new(Field::new("a", DataType::Utf8, true)),
            Arc::new(Field::new("b", DataType::Int32, true)),
        ]);
        let col_a = Arc::new(StringArray::from(vec![Some("")])) as ArrayRef;
        let col_b = Arc::new(Int32Array::from(vec![Some(2)])) as ArrayRef;

        let struct_array = make_struct_array(fields, vec![col_a, col_b], None);
        let result = spark_to_csv_inner(&[struct_array], DEFAULT_SESSION_TIMEZONE)?;

        let output = result.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(output.value(0), "\"\",2");
        Ok(())
    }
}
