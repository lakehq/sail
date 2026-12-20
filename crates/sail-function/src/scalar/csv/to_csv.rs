// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::*;
use datafusion::arrow::datatypes::*;
use datafusion::error::{DataFusionError, Result};
use datafusion_common::config::ConfigOptions;
use datafusion_common::{ScalarValue, exec_datafusion_err, exec_err, internal_err, plan_err};
use datafusion_expr::{
    ColumnarValue, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature,
};
use datafusion_expr_common::signature::Volatility;
use datafusion_functions::utils::make_scalar_function;
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;

use crate::scalar::csv::options::{
    CsvFunction, find_option, find_option_with_alias, parse_bool_option, reject_null_entries,
    validate_options,
};
use crate::scalar::datetime::utils::common::{
    is_empty_or_any_all_null, is_valid_spark_timezone_const, unpack_array_if_encoded,
};
use crate::scalar::datetime::utils::format::DateTimeFormat;
use crate::scalar::utils::structured_temporal::{
    StructuredTemporalOptions, format_interval_value, format_temporal_value, resolve_encoded_cell,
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
    parsed_timezone: Option<SparkTimeZone>,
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
    temporal: StructuredTemporalOptions,
}

impl Default for ToCsvOptions {
    fn default() -> Self {
        Self::default_with_tz(
            Arc::from("UTC"),
            SparkTimeZone::FixedOffset(0),
            &ConfigOptions::default(),
        )
    }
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

    fn default_with_tz(
        session_timezone: Arc<str>,
        parsed_tz: SparkTimeZone,
        config: &ConfigOptions,
    ) -> Self {
        Self {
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
            temporal: StructuredTemporalOptions::new(session_timezone, parsed_tz, config),
        }
    }

    /// Build `ToCsvOptions` from a DataFusion `MapArray` of key-value pairs.
    fn from_map(
        map: &MapArray,
        session_timezone: &Arc<str>,
        parsed_tz: Option<SparkTimeZone>,
        config: &ConfigOptions,
    ) -> Result<Self> {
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

        let (tz_id, tz) = match find_option(map, Self::TIMEZONE_OPTION) {
            Some(tz_str) => (Arc::from(tz_str), is_valid_spark_timezone_const(tz_str)?),
            None => (
                Arc::clone(session_timezone),
                match parsed_tz {
                    Some(tz) => tz,
                    None => is_valid_spark_timezone_const(session_timezone)?,
                },
            ),
        };
        let mut temporal = StructuredTemporalOptions::new(tz_id, tz, config);
        temporal.timestamp_format = find_option(map, Self::TIMESTAMP_FORMAT_OPTION)
            .map(DateTimeFormat::for_formatting_cached)
            .transpose()?;
        temporal.timestamp_ntz_format = find_option(map, Self::TIMESTAMP_NTZ_FORMAT_OPTION)
            .map(DateTimeFormat::for_formatting_cached)
            .transpose()?;
        temporal.date_format = find_option(map, Self::DATE_FORMAT_OPTION)
            .map(DateTimeFormat::for_formatting_cached)
            .transpose()?;
        temporal.time_format = find_option(map, Self::TIME_FORMAT_OPTION)
            .map(DateTimeFormat::for_time_formatting_cached)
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
            temporal,
        })
    }
}

impl ToCsv {
    pub const TO_CSV_NAME: &'static str = "to_csv";

    pub fn new(session_timezone: Arc<str>) -> Self {
        let parsed_timezone = SparkTimeZone::parse(&session_timezone).ok();
        Self {
            session_timezone,
            parsed_timezone,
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
            config_options,
            ..
        } = args;
        if !(1..=2).contains(&args.len()) {
            return exec_err!(
                "`{}` function requires 1 or 2 arguments, got {}",
                Self::TO_CSV_NAME,
                args.len()
            );
        }
        if let Some(opts_arg) = args.get(1) {
            let opts_arr = unpack_array_if_encoded(&opts_arg.to_array(1)?)?;
            if let Some(map) = opts_arr.as_map_opt() {
                reject_null_entries(map, CsvFunction::To)?;
            }
        }
        let Some(first_arg) = args.first() else {
            return exec_err!(
                "`{}` function requires 1 or 2 arguments, got 0",
                Self::TO_CSV_NAME
            );
        };
        let dt = return_field.data_type();
        if number_rows == 0 {
            return Ok(ColumnarValue::Array(new_empty_array(dt)));
        }
        if is_empty_or_any_all_null(number_rows, std::slice::from_ref(first_arg)) {
            return if args.iter().all(|a| matches!(a, ColumnarValue::Scalar(_))) {
                Ok(ColumnarValue::Scalar(ScalarValue::try_new_null(dt)?))
            } else {
                Ok(ColumnarValue::Array(new_null_array(dt, number_rows)))
            };
        }
        let session_timezone = Arc::clone(&self.session_timezone);
        let parsed_timezone = self.parsed_timezone;
        make_scalar_function(
            move |inner_args| {
                spark_to_csv_inner_with_config(
                    inner_args,
                    &session_timezone,
                    parsed_timezone,
                    &config_options,
                )
            },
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

fn spark_to_csv_inner_with_config(
    args: &[ArrayRef],
    session_timezone: &Arc<str>,
    parsed_timezone: Option<SparkTimeZone>,
    config: &ConfigOptions,
) -> Result<ArrayRef> {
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

    let unpacked_first = unpack_array_if_encoded(first_arg)?;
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
    let has_non_null = struct_array.logical_null_count() < num_rows;

    let options = if let Some(opts) = args.get(1) {
        let unpacked_opts = unpack_array_if_encoded(opts)?;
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
            ToCsvOptions::from_map(map, session_timezone, parsed_timezone, config)?
        } else {
            ToCsvOptions::default()
        }
    } else if has_non_null {
        let tz = match parsed_timezone {
            Some(tz) => tz,
            None => is_valid_spark_timezone_const(session_timezone)?,
        };
        ToCsvOptions::default_with_tz(Arc::clone(session_timezone), tz, config)
    } else {
        ToCsvOptions::default()
    };

    let fields = struct_array.fields();
    let columns = struct_array.columns();

    let mut builder = StringBuilder::with_capacity(num_rows, 0);
    let mut row = String::new();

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
            match resolve_encoded_cell(col.as_ref(), row_idx)? {
                None => row.push_str(&write_csv_null_field(&options)),
                Some((leaf_arr, leaf_idx)) => {
                    let value_str =
                        format_leaf_to_csv(leaf_arr, leaf_idx, Some(field.as_ref()), &options)?;
                    row.push_str(&write_csv_field(&value_str, &options));
                }
            }
        }

        builder.append_value(&row);
    }

    Ok(Arc::new(builder.finish()))
}

fn format_leaf_to_csv(
    array: &dyn Array,
    row_idx: usize,
    field: Option<&Field>,
    options: &ToCsvOptions,
) -> Result<String> {
    if let Some(formatted) = format_temporal_value(array, row_idx, &options.temporal)? {
        return Ok(formatted);
    }
    if let Some(formatted) = format_interval_value(array, row_idx, field)? {
        return Ok(formatted);
    }
    match array.data_type() {
        DataType::List(elem_field) => {
            let arr = array
                .as_list_opt::<i32>()
                .ok_or_else(|| exec_datafusion_err!("Expected ListArray"))?;
            format_list_to_csv(&arr.value(row_idx), Some(elem_field.as_ref()), options)
        }
        DataType::LargeList(elem_field) => {
            let arr = array
                .as_list_opt::<i64>()
                .ok_or_else(|| exec_datafusion_err!("Expected LargeListArray"))?;
            format_list_to_csv(&arr.value(row_idx), Some(elem_field.as_ref()), options)
        }
        DataType::FixedSizeList(elem_field, _) => {
            let arr = array
                .as_fixed_size_list_opt()
                .ok_or_else(|| exec_datafusion_err!("Expected FixedSizeListArray"))?;
            format_list_to_csv(&arr.value(row_idx), Some(elem_field.as_ref()), options)
        }
        DataType::Map(_, _) => {
            let arr = array
                .as_map_opt()
                .ok_or_else(|| exec_datafusion_err!("Expected MapArray"))?;
            format_map_to_csv(arr, row_idx, options)
        }
        DataType::Struct(_) => {
            let arr = array
                .as_struct_opt()
                .ok_or_else(|| exec_datafusion_err!("Expected StructArray"))?;
            format_struct_to_csv(arr, row_idx, options)
        }
        _ => {
            let scalar = ScalarValue::try_from_array(array, row_idx)?;
            Ok(scalar_to_display_string(&scalar))
        }
    }
}

fn format_list_to_csv(
    values: &ArrayRef,
    element_field: Option<&Field>,
    options: &ToCsvOptions,
) -> Result<String> {
    let mut output = String::from("[");
    for i in 0..values.len() {
        if i > 0 {
            output.push(',');
        }
        match resolve_encoded_cell(values.as_ref(), i)? {
            None => append_nested_null(&mut output, options),
            Some((leaf_arr, leaf_idx)) => {
                if i > 0 {
                    output.push(' ');
                }
                output.push_str(&format_leaf_to_csv(
                    leaf_arr,
                    leaf_idx,
                    element_field,
                    options,
                )?);
            }
        }
    }
    output.push(']');
    Ok(output)
}

fn format_map_to_csv(map_array: &MapArray, index: usize, options: &ToCsvOptions) -> Result<String> {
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

    let mut output = String::from("{");
    for i in 0..keys.len() {
        if i > 0 {
            output.push_str(", ");
        }
        if let Some((leaf_k, k_idx)) = resolve_encoded_cell(keys.as_ref(), i)? {
            output.push_str(&format_leaf_to_csv(
                leaf_k,
                k_idx,
                Some(key_field.as_ref()),
                options,
            )?);
        }
        output.push_str(" ->");
        match resolve_encoded_cell(values.as_ref(), i)? {
            None => append_nested_null(&mut output, options),
            Some((leaf_v, v_idx)) => {
                output.push(' ');
                output.push_str(&format_leaf_to_csv(
                    leaf_v,
                    v_idx,
                    Some(val_field.as_ref()),
                    options,
                )?);
            }
        }
    }
    output.push('}');
    Ok(output)
}

fn format_struct_to_csv(
    struct_array: &StructArray,
    index: usize,
    options: &ToCsvOptions,
) -> Result<String> {
    let fields = struct_array.fields();
    let columns = struct_array.columns();
    let mut output = String::from("{");

    for (i, (field, column)) in fields.iter().zip(columns.iter()).enumerate() {
        if i > 0 {
            output.push(',');
        }
        match resolve_encoded_cell(column.as_ref(), index)? {
            None => append_nested_null(&mut output, options),
            Some((leaf_arr, leaf_idx)) => {
                if i > 0 {
                    output.push(' ');
                }
                output.push_str(&format_leaf_to_csv(
                    leaf_arr,
                    leaf_idx,
                    Some(field.as_ref()),
                    options,
                )?);
            }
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
        ScalarValue::Float32(Some(v)) => format_float32(*v),
        ScalarValue::Float64(Some(v)) => format_float64(*v),
        ScalarValue::Binary(Some(v))
        | ScalarValue::LargeBinary(Some(v))
        | ScalarValue::BinaryView(Some(v))
        | ScalarValue::FixedSizeBinary(_, Some(v)) => format_binary(v),
        ScalarValue::Decimal128(Some(v), p, scale) => {
            Decimal128Type::format_decimal(*v, *p, *scale)
        }
        _ => String::new(),
    }
}

fn format_binary(value: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";

    let mut output = String::from("[");
    for (i, byte) in value.iter().enumerate() {
        if i > 0 {
            output.push(' ');
        }
        output.push(HEX[(byte >> 4) as usize] as char);
        output.push(HEX[(byte & 0x0f) as usize] as char);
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

fn parse_char_option(value: Option<&str>, default: char) -> char {
    match value {
        None => default,
        Some(value) => value.chars().next().unwrap_or('\0'),
    }
}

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

    fn spark_to_csv_inner(args: &[ArrayRef], session_timezone: &str) -> Result<ArrayRef> {
        let tz_arc: Arc<str> = Arc::from(session_timezone);
        spark_to_csv_inner_with_config(
            args,
            &tz_arc,
            SparkTimeZone::parse(session_timezone).ok(),
            &ConfigOptions::default(),
        )
    }

    fn make_struct_array(
        fields: Fields,
        columns: Vec<ArrayRef>,
        nulls: Option<Vec<bool>>,
    ) -> ArrayRef {
        Arc::new(StructArray::new(fields, columns, nulls.map(Into::into))) as ArrayRef
    }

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
        assert_eq!(output.value(2), ",x");
        Ok(())
    }

    #[test]
    fn test_to_csv_null_row() -> Result<()> {
        let fields = Fields::from(vec![Arc::new(Field::new("x", DataType::Int32, true))]);
        let col_x = Arc::new(Int32Array::from(vec![Some(42), Some(99)])) as ArrayRef;

        let struct_array = make_struct_array(fields, vec![col_x], Some(vec![true, false]));
        let result = spark_to_csv_inner(&[struct_array], DEFAULT_SESSION_TIMEZONE)?;

        let output = result.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(output.value(0), "42");
        assert!(output.is_null(1));
        Ok(())
    }

    #[test]
    fn test_to_csv_boolean_values() -> Result<()> {
        let fields = Fields::from(vec![Arc::new(Field::new("flag", DataType::Boolean, true))]);
        let col = Arc::new(BooleanArray::from(vec![Some(true), Some(false), None])) as ArrayRef;

        let struct_array = make_struct_array(fields, vec![col], None);
        let result = spark_to_csv_inner(&[struct_array], DEFAULT_SESSION_TIMEZONE)?;

        let output = result.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(output.value(0), "true");
        assert_eq!(output.value(1), "false");
        assert_eq!(output.value(2), "");
        Ok(())
    }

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
        assert_eq!(output.value(2), ",-7");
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

    #[test]
    fn test_to_csv_decimal_field() -> Result<()> {
        let fields = Fields::from(vec![Arc::new(Field::new(
            "price",
            DataType::Decimal128(5, 2),
            true,
        ))]);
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
        assert_eq!(output.value(2), "");
        Ok(())
    }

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

        let col_price = Arc::new(
            Decimal128Array::from(vec![Some(999i128), None])
                .with_precision_and_scale(5, 2)
                .unwrap(),
        ) as ArrayRef;
        let micros_2023: i64 = 1672531200 * 1_000_000;
        let col_ts = Arc::new(
            TimestampMicrosecondArray::from(vec![Some(micros_2023), Some(micros_2023)])
                .with_timezone("UTC"),
        ) as ArrayRef;

        let struct_array = make_struct_array(fields, vec![col_price, col_ts], None);
        let result = spark_to_csv_inner(&[struct_array], DEFAULT_SESSION_TIMEZONE)?;

        let output = result.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(output.value(0), "9.99,2023-01-01T00:00:00.000Z");
        assert_eq!(output.value(1), ",2023-01-01T00:00:00.000Z");
        Ok(())
    }

    #[test]
    fn test_to_csv_timestamp_default_format() -> Result<()> {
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

    #[test]
    fn test_to_csv_timestamp_uses_session_timezone() -> Result<()> {
        let micros: i64 = 0;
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
        assert_eq!(output.value(0), "1970-01-01T08:00:00.000+08:00");
        Ok(())
    }

    #[test]
    fn test_to_csv_date32_field() -> Result<()> {
        let fields = Fields::from(vec![Arc::new(Field::new("d", DataType::Date32, true))]);
        let col = Arc::new(Date32Array::from(vec![Some(16673i32), None])) as ArrayRef;

        let struct_array = make_struct_array(fields, vec![col], None);
        let result = spark_to_csv_inner(&[struct_array], DEFAULT_SESSION_TIMEZONE)?;

        let output = result.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(output.value(0), "2015-08-26");
        assert_eq!(output.value(1), "");
        Ok(())
    }

    #[test]
    fn test_to_csv_custom_separator() -> Result<()> {
        let fields = Fields::from(vec![
            Arc::new(Field::new("a", DataType::Int32, true)),
            Arc::new(Field::new("b", DataType::Int32, true)),
        ]);
        let col_a = Arc::new(Int32Array::from(vec![Some(1)])) as ArrayRef;
        let col_b = Arc::new(Int32Array::from(vec![Some(2)])) as ArrayRef;

        let struct_array = Arc::new(StructArray::new(fields, vec![col_a, col_b], None)) as ArrayRef;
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
            .map(|(i, f)| format_leaf_to_csv(columns[i].as_ref(), 0, Some(f.as_ref()), &options))
            .collect::<Result<_>>()?;

        assert_eq!(parts.join(&options.sep), "1|2");
        Ok(())
    }

    #[test]
    fn test_to_csv_null_array_and_map_fields() -> Result<()> {
        let list_field = Arc::new(Field::new("item", DataType::Int32, true));
        let offsets = OffsetBuffer::new(vec![0i32, 0].into());
        let values = Arc::new(Int32Array::from(Vec::<Option<i32>>::new())) as ArrayRef;
        let list_array = Arc::new(ListArray::new(
            list_field.clone(),
            offsets,
            values,
            Some(vec![false].into()),
        )) as ArrayRef;

        let fields = Fields::from(vec![
            Arc::new(Field::new("id", DataType::Int32, true)),
            Arc::new(Field::new("tags", DataType::List(list_field), true)),
        ]);
        let col_id = Arc::new(Int32Array::from(vec![Some(1)])) as ArrayRef;

        let struct_array = make_struct_array(fields, vec![col_id, list_array], None);
        let result = spark_to_csv_inner(&[struct_array], DEFAULT_SESSION_TIMEZONE)?;

        let output = result.as_any().downcast_ref::<StringArray>().unwrap();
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
        assert_eq!(format_list_to_csv(&values, None, &options)?, "[ -, 1]");

        let fields = Fields::from(vec![
            Arc::new(Field::new("a", DataType::Int32, true)),
            Arc::new(Field::new("b", DataType::Int32, true)),
        ]);
        let col_a = Arc::new(Int32Array::from(vec![None])) as ArrayRef;
        let col_b = Arc::new(Int32Array::from(vec![Some(1)])) as ArrayRef;
        let struct_array = StructArray::new(fields, vec![col_a, col_b], None);
        assert_eq!(format_struct_to_csv(&struct_array, 0, &options)?, "{ -, 1}");
        Ok(())
    }

    #[test]
    fn test_to_csv_nested_struct_null() -> Result<()> {
        let inner_fields = Fields::from(vec![
            Arc::new(Field::new("city", DataType::Utf8, true)),
            Arc::new(Field::new("zip", DataType::Int32, true)),
        ]);
        let inner_city = Arc::new(StringArray::from(vec![Option::<&str>::None])) as ArrayRef;
        let inner_zip = Arc::new(Int32Array::from(vec![Option::<i32>::None])) as ArrayRef;

        let inner_struct = Arc::new(StructArray::new(
            inner_fields.clone(),
            vec![inner_city, inner_zip],
            Some(vec![false].into()),
        )) as ArrayRef;

        let outer_fields = Fields::from(vec![
            Arc::new(Field::new("id", DataType::Int32, true)),
            Arc::new(Field::new("addr", DataType::Struct(inner_fields), true)),
        ]);
        let col_id = Arc::new(Int32Array::from(vec![Some(42)])) as ArrayRef;

        let struct_array = make_struct_array(outer_fields, vec![col_id, inner_struct], None);
        let result = spark_to_csv_inner(&[struct_array], DEFAULT_SESSION_TIMEZONE)?;

        let output = result.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(output.value(0), "42,");
        Ok(())
    }

    #[test]
    fn test_to_csv_date64_field() -> Result<()> {
        let fields = Fields::from(vec![Arc::new(Field::new("d", DataType::Date64, true))]);
        let millis: i64 = 1440547200 * 1_000;
        let col = Arc::new(Date64Array::from(vec![Some(millis), None])) as ArrayRef;

        let struct_array = make_struct_array(fields, vec![col], None);
        let result = spark_to_csv_inner(&[struct_array], DEFAULT_SESSION_TIMEZONE)?;

        let output = result.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(output.value(0), "2015-08-26");
        assert_eq!(output.value(1), "");
        Ok(())
    }

    #[test]
    fn test_to_csv_timestamp_all_time_units() -> Result<()> {
        let secs: i64 = 1440547200;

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

    #[test]
    fn test_to_csv_custom_timestamp_format() -> Result<()> {
        let micros: i64 = 1440547200 * 1_000_000;
        let mut options = ToCsvOptions::default();
        options.temporal.timestamp_format =
            Some(DateTimeFormat::for_formatting_cached("dd/MM/yyyy")?);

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
        let result = format_leaf_to_csv(
            struct_arr.columns()[0].as_ref(),
            0,
            Some(field.as_ref()),
            &options,
        )?;
        assert_eq!(result, "26/08/2015");
        Ok(())
    }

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
