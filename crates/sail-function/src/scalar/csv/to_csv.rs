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
use sail_common::spec::SparkIntervalMetadata;
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;
use sail_common_datafusion::formatter::write_interval_cell;

use crate::scalar::csv::options::{
    CsvFunction, find_option, find_option_with_alias, parse_bool_option, reject_null_entries,
    validate_options,
};
use crate::scalar::datetime::utils::common::unpack_array_if_encoded;
use crate::scalar::utils::structured::{
    PinnedTimeZone, ResolvedWriteTemporalOptions, StructuredTemporalOptions,
    coerce_string_options_map, interval_metadata_for_field, resolve_encoded_cell,
    short_circuit_first_arg_empty_or_null, write_primitive_cell_display, write_temporal_value,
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
                None => write_csv_null_field(options, &mut row),
                Some((leaf_arr, leaf_idx)) => {
                    cell_buf.clear();
                    write_leaf_to_csv(leaf_arr, leaf_idx, qualifier, options, &mut cell_buf)?;
                    write_csv_field(&cell_buf, options, &mut row);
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
    if write_temporal_value(array, row_idx, &mut options.temporal, out)?
        || write_interval_cell(array, row_idx, qualifier, out)?
        || write_primitive_cell_display(array, row_idx, out)?
    {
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
        DataType::ListView(elem_field) => {
            let arr = array
                .as_list_view_opt::<i32>()
                .ok_or_else(|| exec_datafusion_err!("Expected ListViewArray"))?;
            write_list_to_csv(&arr.value(row_idx), Some(elem_field.as_ref()), options, out)
        }
        DataType::LargeListView(elem_field) => {
            let arr = array
                .as_list_view_opt::<i64>()
                .ok_or_else(|| exec_datafusion_err!("Expected LargeListViewArray"))?;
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
        other => exec_err!("to_csv does not support data type: {other}"),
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

fn parse_char_option(value: Option<&str>, default: char) -> char {
    match value {
        None => default,
        Some(value) => value.chars().next().unwrap_or('\0'),
    }
}

fn write_csv_field(value: &str, options: &ToCsvOptions, out: &mut String) {
    let value = trim_csv_field(value, options);
    if value.is_empty() {
        write_csv_replacement(&options.empty_value, options, out);
    } else {
        quote_csv_field(value, options, out);
    }
}

fn write_csv_null_field(options: &ToCsvOptions, out: &mut String) {
    write_csv_replacement(&options.null_value, options, out);
}

fn is_quoted_empty(value: &str, quote: char) -> bool {
    let mut chars = value.chars();
    chars.next() == Some(quote) && chars.next() == Some(quote) && chars.next().is_none()
}

fn write_csv_replacement(value: &str, options: &ToCsvOptions, out: &mut String) {
    let value = trim_csv_field(value, options);
    if is_quoted_empty(value, options.quote) {
        out.push_str(value);
        return;
    }
    quote_csv_field(value, options, out);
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

fn quote_csv_field(value: &str, options: &ToCsvOptions, out: &mut String) {
    let contains_quote = value.contains(options.quote);
    let needs_quoting = options.quote_all
        || value.contains(&options.sep)
        || value.contains('\n')
        || value.contains('\r')
        || (options.escape_quotes && contains_quote);

    if needs_quoting {
        out.push(options.quote);
        for ch in value.chars() {
            if ch == options.quote || ch == options.escape {
                out.push(options.escape);
            }
            out.push(ch);
        }
        out.push(options.quote);
    } else {
        out.push_str(value);
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::arrow::array::{
        BooleanArray, Date32Array, Date64Array, Decimal128Array, FixedSizeListArray, Float32Array,
        Float64Array, Int32Array, Int64Array, ListArray, StringArray, StructArray,
    };
    use datafusion::arrow::buffer::OffsetBuffer;
    use datafusion::arrow::datatypes::{DataType, Field, Fields};

    use super::*;
    use crate::scalar::datetime::utils::format::DateTimeFormat;

    const DEFAULT_SESSION_TIMEZONE: &str = "UTC";

    fn make_struct_array(
        fields: Fields,
        columns: Vec<ArrayRef>,
        nulls: Option<Vec<bool>>,
    ) -> ArrayRef {
        Arc::new(StructArray::new(fields, columns, nulls.map(Into::into))) as ArrayRef
    }

    fn default_test_options() -> ToCsvOptions {
        ToCsvOptions::default_with_tz(
            &PinnedTimeZone::new(DEFAULT_SESSION_TIMEZONE),
            &ConfigOptions::default(),
        )
        .unwrap()
    }

    fn run_to_csv(struct_array: ArrayRef, tz: &str) -> Result<ArrayRef> {
        let num_rows = struct_array.len();
        let arg_field = Arc::new(Field::new("s", struct_array.data_type().clone(), true));
        let udf = ToCsv::new(Arc::from(tz));
        let return_field = Arc::new(Field::new("to_csv", DataType::Utf8, true));
        let out = udf.invoke_with_args(ScalarFunctionArgs {
            args: vec![ColumnarValue::Array(struct_array)],
            arg_fields: vec![arg_field],
            number_rows: num_rows,
            return_field,
            config_options: Arc::new(ConfigOptions::default()),
        })?;
        out.to_array(num_rows)
    }

    fn scalar_to_display_string(scalar: &ScalarValue) -> String {
        let mut out = String::new();
        if !scalar.is_null() {
            write_primitive_cell_display(&scalar.to_array().unwrap(), 0, &mut out).unwrap();
        }
        out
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
        let result = run_to_csv(struct_array, DEFAULT_SESSION_TIMEZONE)?;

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
        let result = run_to_csv(struct_array, DEFAULT_SESSION_TIMEZONE)?;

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
        let result = run_to_csv(struct_array, DEFAULT_SESSION_TIMEZONE)?;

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
        let result = run_to_csv(struct_array, DEFAULT_SESSION_TIMEZONE)?;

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
        let result = run_to_csv(struct_array, DEFAULT_SESSION_TIMEZONE)?;

        let output = result.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(output.value(0), "1.5,1000000");
        assert_eq!(output.value(1), "0.0,0");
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
        let result = run_to_csv(struct_array, DEFAULT_SESSION_TIMEZONE)?;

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
        let result = run_to_csv(struct_array, DEFAULT_SESSION_TIMEZONE)?;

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
        let result = run_to_csv(struct_array, DEFAULT_SESSION_TIMEZONE)?;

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
        let result = run_to_csv(struct_array, DEFAULT_SESSION_TIMEZONE)?;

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
        let result = run_to_csv(struct_array, "Asia/Shanghai")?;

        let output = result.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(output.value(0), "1970-01-01T08:00:00.000+08:00");
        Ok(())
    }

    #[test]
    fn test_to_csv_date32_field() -> Result<()> {
        let fields = Fields::from(vec![Arc::new(Field::new("d", DataType::Date32, true))]);
        let col = Arc::new(Date32Array::from(vec![Some(16673i32), None])) as ArrayRef;

        let struct_array = make_struct_array(fields, vec![col], None);
        let result = run_to_csv(struct_array, DEFAULT_SESSION_TIMEZONE)?;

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
        let struct_arr = StructArray::new(fields, vec![col_a, col_b], None);

        let mut options = ToCsvOptions {
            sep: "|".to_string(),
            ..default_test_options()
        };
        let result = serialize_struct_array_to_csv(&struct_arr, &mut options)?;
        let output = result.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(output.value(0), "1|2");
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
        let result = run_to_csv(struct_array, DEFAULT_SESSION_TIMEZONE)?;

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
        let result = run_to_csv(struct_array, DEFAULT_SESSION_TIMEZONE)?;

        let output = result.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(output.value(0), "\"[3, 4]\"");
        Ok(())
    }

    #[test]
    fn test_to_csv_nested_null_value_matches_spark_spacing() -> Result<()> {
        let mut options = ToCsvOptions {
            null_value: "-".to_string(),
            null_value_set: true,
            ..default_test_options()
        };

        let values = Arc::new(Int32Array::from(vec![None, Some(1)])) as ArrayRef;
        let mut list_out = String::new();
        write_list_to_csv(&values, None, &mut options, &mut list_out)?;
        assert_eq!(list_out, "[ -, 1]");

        let fields = Fields::from(vec![
            Arc::new(Field::new("a", DataType::Int32, true)),
            Arc::new(Field::new("b", DataType::Int32, true)),
        ]);
        let col_a = Arc::new(Int32Array::from(vec![None])) as ArrayRef;
        let col_b = Arc::new(Int32Array::from(vec![Some(1)])) as ArrayRef;
        let struct_array = StructArray::new(fields, vec![col_a, col_b], None);
        let mut struct_out = String::new();
        write_struct_to_csv(&struct_array, 0, &mut options, &mut struct_out)?;
        assert_eq!(struct_out, "{ -, 1}");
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
        let result = run_to_csv(struct_array, DEFAULT_SESSION_TIMEZONE)?;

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
        let result = run_to_csv(struct_array, DEFAULT_SESSION_TIMEZONE)?;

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
        let result = run_to_csv(
            make_struct_array(fields, vec![col], None),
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
        let result = run_to_csv(
            make_struct_array(fields, vec![col], None),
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
        let result = run_to_csv(
            make_struct_array(fields, vec![col], None),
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
        let result = run_to_csv(
            make_struct_array(fields, vec![col], None),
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
        let mut options = default_test_options();
        options.temporal.timestamp_format = DateTimeFormat::for_formatting_cached("dd/MM/yyyy")?;

        let fields = Fields::from(vec![Arc::new(Field::new(
            "time",
            DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
            true,
        ))]);
        let col_ts =
            Arc::new(TimestampMicrosecondArray::from(vec![Some(micros)]).with_timezone("UTC"))
                as ArrayRef;
        let struct_arr = StructArray::new(fields, vec![col_ts], None);
        let result = serialize_struct_array_to_csv(&struct_arr, &mut options)?;
        let output = result.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(output.value(0), "26/08/2015");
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
        let result = run_to_csv(struct_array, DEFAULT_SESSION_TIMEZONE)?;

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
        let result = run_to_csv(struct_array, DEFAULT_SESSION_TIMEZONE)?;

        let output = result.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(output.value(0), "\"say \\\"hello\\\"\",2");
        Ok(())
    }

    fn csv_field_str(value: &str, options: &ToCsvOptions) -> String {
        let mut out = String::new();
        write_csv_field(value, options, &mut out);
        out
    }

    fn csv_null_str(options: &ToCsvOptions) -> String {
        let mut out = String::new();
        write_csv_null_field(options, &mut out);
        out
    }

    #[test]
    fn test_to_csv_escape_quotes_false_still_escapes_when_quoted() {
        let options = ToCsvOptions {
            escape_quotes: false,
            ..default_test_options()
        };
        assert_eq!(csv_field_str("say \"hello\"", &options), "say \"hello\"");
        assert_eq!(
            csv_field_str("hello, \"world\"", &options),
            "\"hello, \\\"world\\\"\""
        );

        let quote_all_options = ToCsvOptions {
            escape_quotes: false,
            quote_all: true,
            ..default_test_options()
        };
        assert_eq!(
            csv_field_str("say \"hello\"", &quote_all_options),
            "\"say \\\"hello\\\"\""
        );
    }

    #[test]
    fn test_to_csv_null_value_uses_writer_quoting() {
        let quote_all_options = ToCsvOptions {
            quote_all: true,
            ..default_test_options()
        };
        assert_eq!(csv_null_str(&quote_all_options), "\"\"");

        let comma_null_options = ToCsvOptions {
            null_value: ",".to_string(),
            null_value_set: true,
            ..default_test_options()
        };
        assert_eq!(csv_null_str(&comma_null_options), "\",\"");

        let trimmed_null_options = ToCsvOptions {
            null_value: " , ".to_string(),
            null_value_set: true,
            ..default_test_options()
        };
        assert_eq!(csv_null_str(&trimmed_null_options), "\",\"");
    }

    #[test]
    fn test_to_csv_empty_value_uses_writer_quoting() {
        assert_eq!(csv_field_str("", &default_test_options()), "\"\"");

        let comma_empty_options = ToCsvOptions {
            empty_value: ",".to_string(),
            ..default_test_options()
        };
        assert_eq!(csv_field_str("", &comma_empty_options), "\",\"");

        let quote_all_empty_options = ToCsvOptions {
            quote_all: true,
            empty_value: "_".to_string(),
            ..default_test_options()
        };
        assert_eq!(csv_field_str("", &quote_all_empty_options), "\"_\"");

        let trimmed_empty_options = ToCsvOptions {
            empty_value: " _ ".to_string(),
            ..default_test_options()
        };
        assert_eq!(csv_field_str("", &trimmed_empty_options), "_");
    }

    #[test]
    fn test_to_csv_escapes_literal_escape_character_when_quoted() {
        let options = ToCsvOptions {
            escape: '#',
            ..default_test_options()
        };
        assert_eq!(csv_field_str("a#b", &options), "a#b");
        assert_eq!(csv_field_str("a#b,c", &options), "\"a##b,c\"");

        let quote_all_options = ToCsvOptions {
            escape: '#',
            quote_all: true,
            ..default_test_options()
        };
        assert_eq!(csv_field_str("a#b", &quote_all_options), "\"a##b\"");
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
        let result = run_to_csv(struct_array, DEFAULT_SESSION_TIMEZONE)?;

        let output = result.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(output.value(0), "\"\",2");
        Ok(())
    }
}
