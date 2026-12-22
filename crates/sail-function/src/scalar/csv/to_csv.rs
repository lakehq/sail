// SPDX-License-Identifier: Apache-2.0

use std::fmt::Write as _;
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
use sail_common::spec::SparkIntervalMetadata;
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;
use sail_common_datafusion::display::{spark_f32_to_string, spark_f64_to_string};
use sail_common_datafusion::formatter::{write_hex_bytes, write_interval_cell};

use crate::scalar::csv::options::{
    CsvFunction, find_option, find_option_with_alias, parse_bool_option, reject_null_entries,
    validate_options,
};
use crate::scalar::datetime::utils::common::unpack_array_if_encoded;
use crate::scalar::datetime::utils::structured::{
    PinnedTimeZone, ResolvedWriteTemporalOptions, StructuredTemporalOptions,
    coerce_string_options_map, interval_metadata_for_field, resolve_encoded_cell,
    short_circuit_first_arg_empty_or_null, write_temporal_value,
};

/// UDF implementation of `to_csv`, similar to Spark's `to_csv` / `StructsToCsv`.
/// This function serializes a column of struct values into CSV strings.
///
/// Parameters:
/// - `args[0]`: a `StructArray` — each row is one struct to serialize.
/// - `args[1]` (optional): a `MapArray` of CSV options (e.g. `sep`, `timestampFormat`, `dateFormat`).
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct ToCsv {
    session_timezone: PinnedTimeZone,
    signature: Signature,
}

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
    temporal: ResolvedWriteTemporalOptions,
}

impl ToCsvOptions {
    const SEP_OPTION: &'static str = "sep";
    const DELIMITER_OPTION: &'static str = "delimiter";
    const SEP_DEFAULT: &'static str = ",";
    const QUOTE_OPTION: &'static str = "quote";
    const QUOTE_DEFAULT: char = '"';
    const ESCAPE_OPTION: &'static str = "escape";
    const ESCAPE_DEFAULT: char = '\\';
    const ESCAPE_QUOTES_OPTION: &'static str = "escapeQuotes";
    const QUOTE_ALL_OPTION: &'static str = "quoteAll";
    const NULL_VALUE_OPTION: &'static str = "nullValue";
    const EMPTY_VALUE_OPTION: &'static str = "emptyValue";
    const EMPTY_VALUE_DEFAULT: &'static str = "\"\"";
    const IGNORE_LEADING_WHITESPACE_OPTION: &'static str = "ignoreLeadingWhiteSpace";
    const IGNORE_TRAILING_WHITESPACE_OPTION: &'static str = "ignoreTrailingWhiteSpace";

    fn default_with_tz(session_timezone: &PinnedTimeZone, config: &ConfigOptions) -> Result<Self> {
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
            temporal: StructuredTemporalOptions::new(session_timezone, config)?
                .into_write_options()?,
        })
    }

    fn from_map(
        map: &MapArray,
        session_timezone: &PinnedTimeZone,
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
        let temporal =
            StructuredTemporalOptions::from_lookup(session_timezone, config, true, |k| {
                find_option(map, k)
            })?
            .into_write_options()?;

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
        Self {
            session_timezone: PinnedTimeZone::new(session_timezone),
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }

    pub fn session_timezone(&self) -> &str {
        self.session_timezone.as_str()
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
        let opts_map_arr = if let Some(opts_arg) = args.get(1) {
            let opts_arr = unpack_array_if_encoded(&opts_arg.to_array(1)?)?;
            if let Some(map) = opts_arr.as_map_opt() {
                reject_null_entries(map, CsvFunction::To)?;
                Some(opts_arr)
            } else {
                None
            }
        } else {
            None
        };
        let dt = return_field.data_type();
        if let Some(short) = short_circuit_first_arg_empty_or_null(&args, dt, number_rows)? {
            return Ok(short);
        }
        let Some(first_arg) = args.first() else {
            return exec_err!(
                "`{}` function requires 1 or 2 arguments, got 0",
                Self::TO_CSV_NAME
            );
        };

        let mut options = match opts_map_arr.as_ref().and_then(|arr| arr.as_map_opt()) {
            Some(map) => ToCsvOptions::from_map(map, &self.session_timezone, &config_options)?,
            None => ToCsvOptions::default_with_tz(&self.session_timezone, &config_options)?,
        };

        let all_scalars = args.iter().all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let raw_array = match first_arg {
            ColumnarValue::Array(arr) => unpack_array_if_encoded(arr)?,
            ColumnarValue::Scalar(s) => {
                unpack_array_if_encoded(&s.to_array_of_size(if all_scalars {
                    1
                } else {
                    number_rows
                })?)?
            }
        };
        let struct_array = raw_array
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(|| {
                DataFusionError::Execution(format!(
                    "`{}` function requires a StructArray as first argument",
                    Self::TO_CSV_NAME
                ))
            })?;
        let array = serialize_struct_array_to_csv(struct_array, &mut options)?;
        if all_scalars {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &array, 0,
            )?))
        } else {
            Ok(ColumnarValue::Array(array))
        }
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        match arg_types {
            [struct_dt] if matches!(unwrap_dictionary_and_ree(struct_dt), DataType::Struct(_)) => {
                Ok(vec![unwrap_dictionary_and_ree(struct_dt).clone()])
            }
            [struct_dt, opts_dt]
                if matches!(unwrap_dictionary_and_ree(struct_dt), DataType::Struct(_)) =>
            {
                let coerced_opts = coerce_string_options_map(opts_dt, Self::TO_CSV_NAME)?;
                Ok(vec![
                    unwrap_dictionary_and_ree(struct_dt).clone(),
                    coerced_opts,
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

fn serialize_struct_array_to_csv(
    struct_array: &StructArray,
    options: &mut ToCsvOptions,
) -> Result<ArrayRef> {
    let num_rows = struct_array.len();
    let fields = struct_array.fields();
    let columns = struct_array.columns();
    let qualifiers = fields
        .iter()
        .map(|f| interval_metadata_for_field(Some(f.as_ref())))
        .collect::<Result<Vec<_>>>()?;

    let mut builder = StringBuilder::with_capacity(num_rows, 0);
    let mut row = String::new();
    let mut cell_buf = String::with_capacity(64);

    for row_idx in 0..num_rows {
        if struct_array.is_null(row_idx) {
            builder.append_null();
            continue;
        }

        row.clear();
        for (col_idx, (col, &qualifier)) in columns.iter().zip(qualifiers.iter()).enumerate() {
            if col_idx > 0 {
                row.push_str(&options.sep);
            }
            match resolve_encoded_cell(col.as_ref(), row_idx)? {
                None => row.push_str(&write_csv_null_field(options)),
                Some((leaf_arr, leaf_idx)) => {
                    cell_buf.clear();
                    write_leaf_to_csv(leaf_arr, leaf_idx, qualifier, options, &mut cell_buf)?;
                    row.push_str(&write_csv_field(&cell_buf, options));
                }
            }
        }

        builder.append_value(&row);
    }

    Ok(Arc::new(builder.finish()))
}

fn write_leaf_to_csv(
    array: &dyn Array,
    row_idx: usize,
    qualifier: Option<SparkIntervalMetadata>,
    options: &mut ToCsvOptions,
    out: &mut String,
) -> Result<()> {
    if write_temporal_value(array, row_idx, &mut options.temporal, out)? {
        return Ok(());
    }
    if write_interval_cell(array, row_idx, qualifier, out)? {
        return Ok(());
    }
    match array.data_type() {
        DataType::List(elem_field) => {
            let arr = array
                .as_list_opt::<i32>()
                .ok_or_else(|| exec_datafusion_err!("Expected ListArray"))?;
            write_list_to_csv(&arr.value(row_idx), Some(elem_field.as_ref()), options, out)
        }
        DataType::LargeList(elem_field) => {
            let arr = array
                .as_list_opt::<i64>()
                .ok_or_else(|| exec_datafusion_err!("Expected LargeListArray"))?;
            write_list_to_csv(&arr.value(row_idx), Some(elem_field.as_ref()), options, out)
        }
        DataType::FixedSizeList(elem_field, _) => {
            let arr = array
                .as_fixed_size_list_opt()
                .ok_or_else(|| exec_datafusion_err!("Expected FixedSizeListArray"))?;
            write_list_to_csv(&arr.value(row_idx), Some(elem_field.as_ref()), options, out)
        }
        DataType::Map(_, _) => {
            let arr = array
                .as_map_opt()
                .ok_or_else(|| exec_datafusion_err!("Expected MapArray"))?;
            write_map_to_csv(arr, row_idx, options, out)
        }
        DataType::Struct(_) => {
            let arr = array
                .as_struct_opt()
                .ok_or_else(|| exec_datafusion_err!("Expected StructArray"))?;
            write_struct_to_csv(arr, row_idx, options, out)
        }
        _ => {
            let scalar = ScalarValue::try_from_array(array, row_idx)?;
            write_scalar_display(&scalar, out);
            Ok(())
        }
    }
}

fn write_list_to_csv(
    values: &ArrayRef,
    element_field: Option<&Field>,
    options: &mut ToCsvOptions,
    output: &mut String,
) -> Result<()> {
    let elem_qualifier = interval_metadata_for_field(element_field)?;
    output.push('[');
    for i in 0..values.len() {
        if i > 0 {
            output.push(',');
        }
        match resolve_encoded_cell(values.as_ref(), i)? {
            None => append_nested_null(output, options),
            Some((leaf_arr, leaf_idx)) => {
                if i > 0 {
                    output.push(' ');
                }
                write_leaf_to_csv(leaf_arr, leaf_idx, elem_qualifier, options, output)?;
            }
        }
    }
    output.push(']');
    Ok(())
}

fn write_map_to_csv(
    map_array: &MapArray,
    index: usize,
    options: &mut ToCsvOptions,
    output: &mut String,
) -> Result<()> {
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
    let key_qualifier = interval_metadata_for_field(Some(key_field.as_ref()))?;
    let val_qualifier = interval_metadata_for_field(Some(val_field.as_ref()))?;

    output.push('{');
    for i in 0..keys.len() {
        if i > 0 {
            output.push_str(", ");
        }
        if let Some((leaf_k, k_idx)) = resolve_encoded_cell(keys.as_ref(), i)? {
            write_leaf_to_csv(leaf_k, k_idx, key_qualifier, options, output)?;
        }
        output.push_str(" ->");
        match resolve_encoded_cell(values.as_ref(), i)? {
            None => append_nested_null(output, options),
            Some((leaf_v, v_idx)) => {
                output.push(' ');
                write_leaf_to_csv(leaf_v, v_idx, val_qualifier, options, output)?;
            }
        }
    }
    output.push('}');
    Ok(())
}

fn write_struct_to_csv(
    struct_array: &StructArray,
    index: usize,
    options: &mut ToCsvOptions,
    output: &mut String,
) -> Result<()> {
    let fields = struct_array.fields();
    let columns = struct_array.columns();
    output.push('{');

    for (i, (field, column)) in fields.iter().zip(columns.iter()).enumerate() {
        if i > 0 {
            output.push(',');
        }
        match resolve_encoded_cell(column.as_ref(), index)? {
            None => append_nested_null(output, options),
            Some((leaf_arr, leaf_idx)) => {
                if i > 0 {
                    output.push(' ');
                }
                let qualifier = interval_metadata_for_field(Some(field.as_ref()))?;
                write_leaf_to_csv(leaf_arr, leaf_idx, qualifier, options, output)?;
            }
        }
    }
    output.push('}');
    Ok(())
}

fn append_nested_null(output: &mut String, options: &ToCsvOptions) {
    if options.null_value_set {
        // Spark prefixes nested nullValue with a space, including first list/struct elements.
        output.push(' ');
        output.push_str(&options.null_value);
    }
}

/// Writes a `ScalarValue` in its plain display form (no type annotations or quotes around strings).
fn write_scalar_display(scalar: &ScalarValue, out: &mut String) {
    match scalar {
        ScalarValue::Utf8(Some(s))
        | ScalarValue::LargeUtf8(Some(s))
        | ScalarValue::Utf8View(Some(s)) => out.push_str(s),
        ScalarValue::Boolean(Some(b)) => {
            let _ = write!(out, "{b}");
        }
        ScalarValue::Int8(Some(v)) => {
            let _ = write!(out, "{v}");
        }
        ScalarValue::Int16(Some(v)) => {
            let _ = write!(out, "{v}");
        }
        ScalarValue::Int32(Some(v)) => {
            let _ = write!(out, "{v}");
        }
        ScalarValue::Int64(Some(v)) => {
            let _ = write!(out, "{v}");
        }
        ScalarValue::UInt8(Some(v)) => {
            let _ = write!(out, "{v}");
        }
        ScalarValue::UInt16(Some(v)) => {
            let _ = write!(out, "{v}");
        }
        ScalarValue::UInt32(Some(v)) => {
            let _ = write!(out, "{v}");
        }
        ScalarValue::UInt64(Some(v)) => {
            let _ = write!(out, "{v}");
        }
        ScalarValue::Float32(Some(v)) => out.push_str(&spark_f32_to_string(*v)),
        ScalarValue::Float64(Some(v)) => out.push_str(&spark_f64_to_string(*v)),
        ScalarValue::Binary(Some(v))
        | ScalarValue::LargeBinary(Some(v))
        | ScalarValue::BinaryView(Some(v))
        | ScalarValue::FixedSizeBinary(_, Some(v)) => write_hex_bytes(v, out),
        ScalarValue::Decimal128(Some(v), p, scale) => {
            out.push_str(&Decimal128Type::format_decimal(*v, *p, *scale));
        }
        _ => {}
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
