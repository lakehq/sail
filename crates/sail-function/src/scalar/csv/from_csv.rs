// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::sync::Arc;

use datafusion::arrow::array::*;
use datafusion::arrow::datatypes::*;
use datafusion::error::{DataFusionError, Result};
use datafusion_common::{ScalarValue, exec_datafusion_err, exec_err, internal_err, plan_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature,
};
use datafusion_expr_common::signature::Volatility;
use datafusion_functions::utils::make_scalar_function;
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common::spec;
use sail_common_datafusion::data_type::{DataTypeResolver, unwrap_dictionary_and_ree};

use crate::scalar::csv::options::{
    CsvFunction, find_option, find_option_with_alias, reject_null_entries, validate_options,
};
use crate::scalar::datetime::convert_tz::unpack_if_encoded;
use crate::scalar::datetime::interval::{
    string_to_day_time_interval, string_to_year_month_interval,
};
use crate::scalar::datetime::utils::exec::{StringColumnAccessor, scalar_string_value};
use crate::scalar::datetime::utils::format::DateTimeFormat;
use crate::scalar::datetime::utils::structured::{
    date32_to_date64_millis, is_columnar_all_logical_null, parse_structured_date32,
    parse_structured_time_nanos, parse_structured_timestamp, scale_time_nanos_to_unit,
    short_circuit_empty_or_null_first_arg,
};
use crate::utils::nested::downcast_arg;

const DEFAULT_SESSION_TIMEZONE: &str = "UTC";

/// UDF implementation of `from_csv`, similar to Spark's `from_csv`.
/// This function parses a column of CSV entries using a specified schema string
/// and returns a `StructArray` with the parsed fields.
///
/// Parameters include:
/// - The first input is a `StringArray` containing the CSV-formatted values.
/// - The second input is a `StringArray` specifying the schema for parsing, using SQL-like types
///   (e.g., "name STRING, age INT") for the CSV data.
/// - Optionally, a third input can be provided as a `MapArray` containing options related to the parsing.
///   This may include a "sep" field to specify a custom separator, with the default being a comma (",").
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct FromCSV {
    session_timezone: Arc<str>,
    timestamp_ntz: bool,
    signature: Signature,
}

/// Configuration options for the `from_csv` function.
/// Read defaults use `None` (flexible Spark ISO parsing), compiling strict `DateTimeFormat`
/// patterns only when explicitly specified in the options map.
#[derive(Debug, Default)]
struct FromCSVOptions {
    sep: String,
    timestamp_format: Option<DateTimeFormat>,
    timestamp_ntz_format: Option<DateTimeFormat>,
    date_format: Option<DateTimeFormat>,
    time_format: Option<DateTimeFormat>,
    timezone: Option<SparkTimeZone>,
    fail_fast: bool,
}

impl FromCSVOptions {
    pub const SEP_OPTION: &'static str = "sep";
    pub const DELIMITER_OPTION: &'static str = "delimiter";
    pub const SEP_DEFAULT: &'static str = ",";
    pub const TIMESTAMP_FORMAT_OPTION: &'static str = "timestampFormat";
    pub const TIMESTAMP_NTZ_FORMAT_OPTION: &'static str = "timestampNTZFormat";
    pub const DATE_FORMAT_OPTION: &'static str = "dateFormat";
    pub const TIME_FORMAT_OPTION: &'static str = "timeFormat";
    pub const TIMEZONE_OPTION: &'static str = "timeZone";

    fn default_options() -> Self {
        Self {
            sep: Self::SEP_DEFAULT.to_string(),
            timestamp_format: None,
            timestamp_ntz_format: None,
            date_format: None,
            time_format: None,
            timezone: None,
            fail_fast: false,
        }
    }

    /// Build `FromCSVOptions` from a DataFusion `MapArray` of key-value pairs.
    fn from_map(map: &MapArray) -> Result<Self> {
        validate_options(map, CsvFunction::From)?;

        let sep = find_option_with_alias(map, Self::SEP_OPTION, Self::DELIMITER_OPTION)
            .unwrap_or(Self::SEP_DEFAULT)
            .to_string();

        let timestamp_format = find_option(map, Self::TIMESTAMP_FORMAT_OPTION)
            .map(DateTimeFormat::for_parsing)
            .transpose()?;

        let timestamp_ntz_format = find_option(map, Self::TIMESTAMP_NTZ_FORMAT_OPTION)
            .map(DateTimeFormat::for_parsing)
            .transpose()?;

        let date_format = find_option(map, Self::DATE_FORMAT_OPTION)
            .map(DateTimeFormat::for_parsing)
            .transpose()?;

        let time_format = find_option(map, Self::TIME_FORMAT_OPTION)
            .map(DateTimeFormat::for_time_parsing)
            .transpose()?;

        let timezone = find_option(map, Self::TIMEZONE_OPTION)
            .map(|tz| SparkTimeZone::parse(tz).map_err(|e| exec_datafusion_err!("{e}")))
            .transpose()?;
        let fail_fast =
            find_option(map, "mode").is_some_and(|mode| mode.eq_ignore_ascii_case("FAILFAST"));

        Ok(Self {
            sep,
            timestamp_format,
            timestamp_ntz_format,
            date_format,
            time_format,
            timezone,
            fail_fast,
        })
    }
}

impl FromCSV {
    pub const FROM_CSV_NAME: &'static str = "from_csv";

    /// Constructor for the UDF.
    ///
    /// `session_timezone` is the Spark session timezone (e.g. `"UTC"`, `"Asia/Shanghai"`).
    /// It is used to interpret bare `TIMESTAMP` (LTZ) strings that carry no explicit offset.
    pub fn new(session_timezone: Arc<str>) -> Self {
        Self {
            session_timezone,
            timestamp_ntz: false,
            // Unformatted time-only timestamps resolve against the current date.
            signature: Signature::user_defined(Volatility::Stable),
        }
    }

    pub fn with_timestamp_ntz(mut self, timestamp_ntz: bool) -> Self {
        self.timestamp_ntz = timestamp_ntz;
        self
    }

    pub fn timestamp_ntz(&self) -> bool {
        self.timestamp_ntz
    }

    pub fn session_timezone(&self) -> &str {
        &self.session_timezone
    }
}

impl ScalarUDFImpl for FromCSV {
    fn name(&self) -> &str {
        Self::FROM_CSV_NAME
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    /// Determines the return type of the function based on the schema string and separator
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let ReturnFieldArgs {
            arg_fields,
            scalar_arguments,
        } = args;
        let ([csv, _] | [csv, _, _]) = arg_fields else {
            return plan_err!(
                "`{}` function requires 2 or 3 arguments, got {}",
                Self::FROM_CSV_NAME,
                arg_fields.len()
            );
        };
        let schema_str = match scalar_arguments.get(1).and_then(|opt| opt.as_ref()) {
            Some(scalar) => match scalar_string_value(scalar).ok().flatten() {
                Some(s) => s,
                None => {
                    return plan_err!(
                        "`{}` function requires the schema argument to be a string literal",
                        Self::FROM_CSV_NAME
                    );
                }
            },
            None => {
                return plan_err!(
                    "`{}` function requires the schema argument to be a string literal",
                    Self::FROM_CSV_NAME
                );
            }
        };

        let dt = DataType::Struct(parse_csv_schema_with_tz(
            schema_str,
            &self.session_timezone,
            self.timestamp_ntz,
        )?);
        Ok(Arc::new(Field::new(self.name(), dt, csv.is_nullable())))
    }

    /// Executes the function with given arguments and produces the resulting array
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs {
            args,
            number_rows,
            return_field,
            ..
        } = args;
        if !(2..=3).contains(&args.len()) {
            return exec_err!(
                "`{}` function requires 2 or 3 arguments, got {}",
                Self::FROM_CSV_NAME,
                args.len()
            );
        }
        if number_rows == 0 {
            return Ok(ColumnarValue::Array(new_empty_array(
                return_field.data_type(),
            )));
        }
        if let Some(csv_arg) = args.first()
            && is_columnar_all_logical_null(csv_arg, number_rows)
        {
            if let Some(opts_arg) = args.get(2) {
                let opts_arr = match opts_arg {
                    ColumnarValue::Array(arr) => Arc::clone(arr),
                    ColumnarValue::Scalar(s) => s.to_array_of_size(1)?,
                };
                let unpacked_opts = unpack_if_encoded(&opts_arr)?;
                if !unpacked_opts.data_type().is_null() {
                    let map = downcast_arg!(&unpacked_opts, MapArray);
                    reject_null_entries(map, CsvFunction::From)?;
                }
            }
            if let Some(out) =
                short_circuit_empty_or_null_first_arg(&args, number_rows, return_field.data_type())?
            {
                return Ok(out);
            }
        }
        let session_timezone = self.session_timezone.to_string();
        let timestamp_ntz = self.timestamp_ntz;
        make_scalar_function(
            move |inner_args| {
                spark_from_csv_inner_with_tz(inner_args, session_timezone.as_str(), timestamp_ntz)
            },
            vec![],
        )(&args)
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let is_str_or_null = |dt: &DataType| {
            let leaf = unwrap_dictionary_and_ree(dt);
            leaf.is_string() || leaf.is_null()
        };
        match arg_types {
            [csv_dt, schema_dt] if is_str_or_null(csv_dt) && is_str_or_null(schema_dt) => {
                Ok(vec![DataType::Utf8, DataType::Utf8])
            }
            [csv_dt, schema_dt, opts_dt]
                if is_str_or_null(csv_dt)
                    && is_str_or_null(schema_dt)
                    && matches!(
                        unwrap_dictionary_and_ree(opts_dt),
                        DataType::Map(_, _) | DataType::Null
                    ) =>
            {
                let coerced_opts = if unwrap_dictionary_and_ree(opts_dt).is_null() {
                    DataType::Map(
                        Arc::new(Field::new(
                            "entries",
                            DataType::Struct(
                                vec![
                                    Field::new(
                                        spec::SAIL_MAP_KEY_FIELD_NAME,
                                        DataType::Utf8,
                                        false,
                                    ),
                                    Field::new(
                                        spec::SAIL_MAP_VALUE_FIELD_NAME,
                                        DataType::Utf8,
                                        true,
                                    ),
                                ]
                                .into(),
                            ),
                            false,
                        )),
                        false,
                    )
                } else {
                    unwrap_dictionary_and_ree(opts_dt).clone()
                };
                Ok(vec![DataType::Utf8, DataType::Utf8, coerced_opts])
            }
            _ => plan_err!(
                "`{}` function requires 2 or 3 arguments, got {}",
                Self::FROM_CSV_NAME,
                arg_types.len()
            ),
        }
    }
}

/// Core implementation of the `from_csv` function logic.
fn spark_from_csv_inner_with_tz(
    args: &[ArrayRef],
    session_timezone: &str,
    timestamp_ntz: bool,
) -> Result<ArrayRef> {
    let (Some(csv_arg), Some(schema_arg)) = (args.first(), args.get(1)) else {
        return exec_err!(
            "`{}` function requires 2 or 3 arguments, got {}",
            FromCSV::FROM_CSV_NAME,
            args.len()
        );
    };
    if args.len() > 3 {
        return exec_err!(
            "`{}` function requires 2 or 3 arguments, got {}",
            FromCSV::FROM_CSV_NAME,
            args.len()
        );
    }

    let array = StringColumnAccessor::try_from_array(csv_arg.as_ref())?;
    let schema_col = StringColumnAccessor::try_from_array(schema_arg.as_ref())?;
    let Some(schema_str) = schema_col.value_at(0) else {
        return exec_err!(
            "`{}` function requires a schema string, got an empty string",
            FromCSV::FROM_CSV_NAME
        );
    };

    let has_non_null = (0..array.len()).any(|i| !array.is_null_at(i));

    let options: FromCSVOptions = if let Some(options) = args.get(2) {
        let unpacked_opts = unpack_if_encoded(options)?;
        let map = downcast_arg!(&unpacked_opts, MapArray);
        reject_null_entries(map, CsvFunction::From)?;
        if has_non_null {
            FromCSVOptions::from_map(map)?
        } else {
            FromCSVOptions::default_options()
        }
    } else {
        FromCSVOptions::default_options()
    };

    let fields: Fields = parse_csv_schema_with_tz(schema_str, session_timezone, timestamp_ntz)?;
    // The schema is constant for the batch; decode interval qualifiers before the row loop.
    let interval_qualifiers = fields
        .iter()
        .map(|field| {
            field
                .metadata()
                .get(spec::SAIL_SPARK_INTERVAL_METADATA_KEY)
                .map(|metadata| {
                    spec::SparkIntervalMetadata::from_json(metadata)
                        .map_err(|e| DataFusionError::Execution(e.to_string()))
                })
                .transpose()
        })
        .collect::<Result<Vec<_>>>()?;

    let mut children_scalars: Vec<Vec<ScalarValue>> =
        vec![Vec::with_capacity(array.len()); fields.len()];
    let mut validity: Vec<bool> = Vec::with_capacity(array.len());

    let resolved_tz = if has_non_null {
        match options.timezone {
            Some(tz) => Some(tz),
            None => Some(
                SparkTimeZone::parse(session_timezone).map_err(|e| exec_datafusion_err!("{e}"))?,
            ),
        }
    } else {
        None
    };

    for i in 0..array.len() {
        let Some(line) = array.value_at(i) else {
            for (col_scalars, field) in children_scalars.iter_mut().zip(fields.iter()) {
                col_scalars.push(ScalarValue::try_new_null(field.data_type())?);
            }
            validity.push(false);
            continue;
        };
        let tz = resolved_tz
            .as_ref()
            .ok_or_else(|| exec_datafusion_err!("session timezone missing for non-null CSV row"))?;
        let values: Vec<ScalarValue> =
            parse_csv_line_to_scalar_values(line, &options, &fields, &interval_qualifiers, tz)?;
        for (col_scalars, value) in children_scalars.iter_mut().zip(values) {
            col_scalars.push(value);
        }
        validity.push(true);
    }

    let children_arrays: Vec<ArrayRef> = children_scalars
        .into_iter()
        .map(|arr| ScalarValue::iter_to_array(arr))
        .collect::<Result<_>>()?;

    Ok(Arc::new(StructArray::new(
        fields,
        children_arrays,
        Some(validity.into()),
    )))
}

/// Parses a single CSV line into a collection of `ScalarValue`s based on field types.
///
/// This function takes a CSV line and splits it according to the specified separator,
/// then converts each value into a `ScalarValue` guided by the provided field data types.
/// It can handle different types of CSV fields, including timestamps with specific formatting.
///
/// # Parameters
/// - `line`: The string representation of a single CSV line to be parsed.
/// - `options`: `FromCSVOptions` detailing parsing settings such as separator and timestamp format.
/// - `fields`: The `Fields` that define the structural and type constraints for each parsed column.
/// - `interval_qualifiers`: Decoded interval metadata in the same order as `fields`.
///
/// # Returns
/// A `Result` containing a `Vec<ScalarValue>` after successful parsing of the CSV line.
///
/// # Errors
/// Returns an error if:
/// - The number of values in the line does not match the number of fields indicated by the schema.
/// - The string values cannot be converted into the types specified by the schema due to format issues.
fn parse_csv_line_to_scalar_values(
    line: &str,
    options: &FromCSVOptions,
    fields: &Fields,
    interval_qualifiers: &[Option<spec::SparkIntervalMetadata>],
    effective_tz: &SparkTimeZone,
) -> Result<Vec<ScalarValue>> {
    let values: Vec<&str> = line.split(&options.sep).map(|s| s.trim()).collect();

    if values.len() != fields.len() {
        return exec_err!(
            "CSV line has {} values but schema expects {} fields: '{}'",
            values.len(),
            fields.len(),
            line
        );
    }

    values
        .iter()
        .zip(fields.iter().zip(interval_qualifiers))
        .map(|(value, (field, qualifier))| {
            if value.is_empty() {
                ScalarValue::try_new_null(field.data_type())
            } else {
                match field.data_type() {
                    DataType::Duration(TimeUnit::Microsecond)
                    | DataType::Interval(IntervalUnit::YearMonth) => {
                        parse_csv_interval(value, field.data_type(), *qualifier, options.fail_fast)
                    }
                    DataType::Timestamp(_, _) => {
                        match parse_timestamp(field.data_type(), value, options, effective_tz) {
                            Err(_) if !options.fail_fast => {
                                ScalarValue::try_new_null(field.data_type())
                            }
                            res => res,
                        }
                    }
                    DataType::Date32 | DataType::Date64 => {
                        match parse_date(field.data_type(), value, options, effective_tz) {
                            Err(_) if !options.fail_fast => {
                                ScalarValue::try_new_null(field.data_type())
                            }
                            res => res,
                        }
                    }
                    DataType::Time32(_) | DataType::Time64(_) => {
                        match parse_time(field.data_type(), value, options) {
                            Err(_) if !options.fail_fast => {
                                ScalarValue::try_new_null(field.data_type())
                            }
                            res => res,
                        }
                    }
                    _ => ScalarValue::try_from_string(value.to_string(), field.data_type()),
                }
            }
        })
        .collect()
}

fn parse_csv_interval(
    value: &str,
    data_type: &DataType,
    qualifier: Option<spec::SparkIntervalMetadata>,
    fail_fast: bool,
) -> Result<ScalarValue> {
    let result = match data_type {
        DataType::Duration(TimeUnit::Microsecond) => string_to_day_time_interval(value, qualifier)
            .map(|value| ScalarValue::DurationMicrosecond(Some(value))),
        DataType::Interval(IntervalUnit::YearMonth) => {
            string_to_year_month_interval(value, qualifier)
                .map(|value| ScalarValue::IntervalYearMonth(Some(value)))
        }
        other => return exec_err!("expected an ANSI interval type, got {other}"),
    };
    match result {
        Err(_) if !fail_fast => ScalarValue::try_new_null(data_type),
        result => result,
    }
}

/// Parses a timestamp from a string value using a specified format.
///
/// This function attempts to parse the input string `value` into a timestamp,
/// using the Java-compatible format specified in `options`.
///
/// # Parameters
/// - `data_type`: The data type of the timestamp, used to ensure proper conversion.
///
/// - `value`: The string representation of the date or datetime to be parsed.
///
/// - `options`: An instance of `FromCSVOptions` that contains the format
///   to use when parsing the timestamp.
///
/// # Returns
/// A `ScalarValue` representing the parsed timestamp, or an error message if
/// parsing fails due to incompatible formats or input.
///
/// # Errors
/// Returns an error if the input `value` doesn't match the expected `format`,
/// or if parsing the date/time fails.
fn parse_timestamp(
    data_type: &DataType,
    value: &str,
    options: &FromCSVOptions,
    effective_tz: &SparkTimeZone,
) -> Result<ScalarValue> {
    let DataType::Timestamp(time_unit, timezone) = data_type else {
        return exec_err!(
            "Expected timestamp data type for CSV timestamp parsing, got {data_type:?}"
        );
    };
    let is_ltz = timezone.is_some();
    let fmt = if is_ltz {
        options.timestamp_format.as_ref()
    } else {
        options.timestamp_ntz_format.as_ref()
    };
    let ticks = parse_structured_timestamp(value, *time_unit, is_ltz, fmt, effective_tz)?;
    let out_tz = timezone.as_ref().map(|_| Arc::from("UTC"));
    match time_unit {
        TimeUnit::Second => Ok(ScalarValue::TimestampSecond(Some(ticks), out_tz)),
        TimeUnit::Millisecond => Ok(ScalarValue::TimestampMillisecond(Some(ticks), out_tz)),
        TimeUnit::Microsecond => Ok(ScalarValue::TimestampMicrosecond(Some(ticks), out_tz)),
        TimeUnit::Nanosecond => Ok(ScalarValue::TimestampNanosecond(Some(ticks), out_tz)),
    }
}

fn parse_date(
    data_type: &DataType,
    value: &str,
    options: &FromCSVOptions,
    effective_tz: &SparkTimeZone,
) -> Result<ScalarValue> {
    let days = parse_structured_date32(value, options.date_format.as_ref(), Some(effective_tz))?;
    match data_type {
        DataType::Date32 => Ok(ScalarValue::Date32(Some(days))),
        DataType::Date64 => Ok(ScalarValue::Date64(Some(date32_to_date64_millis(days)?))),
        _ => exec_err!("Expected date data type for CSV date parsing, got {data_type:?}"),
    }
}

fn parse_time(data_type: &DataType, value: &str, options: &FromCSVOptions) -> Result<ScalarValue> {
    let nanos = parse_structured_time_nanos(value, options.time_format.as_ref())?;
    match data_type {
        DataType::Time32(TimeUnit::Second) => {
            let secs = scale_time_nanos_to_unit(nanos, TimeUnit::Second)?;
            let v = i32::try_from(secs)
                .map_err(|_| exec_datafusion_err!("Time32(Second) overflow: {secs}"))?;
            Ok(ScalarValue::Time32Second(Some(v)))
        }
        DataType::Time32(TimeUnit::Millisecond) => {
            let millis = scale_time_nanos_to_unit(nanos, TimeUnit::Millisecond)?;
            let v = i32::try_from(millis)
                .map_err(|_| exec_datafusion_err!("Time32(Millisecond) overflow: {millis}"))?;
            Ok(ScalarValue::Time32Millisecond(Some(v)))
        }
        DataType::Time64(TimeUnit::Microsecond) => Ok(ScalarValue::Time64Microsecond(Some(
            scale_time_nanos_to_unit(nanos, TimeUnit::Microsecond)?,
        ))),
        DataType::Time64(TimeUnit::Nanosecond) => Ok(ScalarValue::Time64Nanosecond(Some(nanos))),
        other => exec_err!("Expected time data type for CSV time parsing, got {other:?}"),
    }
}

fn parse_csv_schema_with_tz(
    schema: &str,
    session_timezone: &str,
    timestamp_ntz: bool,
) -> Result<Fields> {
    let schema = schema.trim();
    let data_type = sail_sql_analyzer::data_type::parse_schema(schema)
        .map_err(|e| DataFusionError::Plan(format!("Failed to parse schema '{schema}': {e}")))?;
    let spec::DataType::Struct { fields } = data_type else {
        return Err(DataFusionError::Plan(format!(
            "Expected STRUCT schema, got: {data_type:?}"
        )));
    };

    let mut seen: HashSet<String> = HashSet::with_capacity(fields.len());
    for f in fields.iter() {
        let name = f.name.clone();
        if !seen.insert(name.clone()) {
            return Err(DataFusionError::Plan(format!(
                "Duplicate field name '{name}'"
            )));
        }
        validate_csv_data_type(&f.data_type)?;
    }
    create_data_type_resolver(session_timezone, timestamp_ntz)
        .resolve_fields(&fields)
        .map_err(|e| DataFusionError::Plan(e.to_string()))
}

/// Parses a raw SQL type string into an Arrow `DataType`.
pub fn parse_data_type(raw: &str) -> Result<DataType> {
    parse_data_type_with_session_timezone(raw, DEFAULT_SESSION_TIMEZONE)
}

fn parse_data_type_with_session_timezone(raw: &str, session_timezone: &str) -> Result<DataType> {
    let data_type = sail_sql_analyzer::data_type::parse_data_type(raw)
        .map_err(|e| DataFusionError::Plan(format!("Failed to parse SQL type '{raw}': {e}")))?;
    resolve_arrow_data_type(&data_type, session_timezone)
}

fn create_data_type_resolver(session_timezone: &str, timestamp_ntz: bool) -> DataTypeResolver {
    DataTypeResolver {
        session_timezone: Arc::from(session_timezone),
        default_timestamp_ltz: !timestamp_ntz,
        use_large_var_types: false,
    }
}

fn resolve_arrow_data_type(dt: &spec::DataType, session_timezone: &str) -> Result<DataType> {
    validate_csv_data_type(dt)?;
    let dt = match dt {
        spec::DataType::UserDefined { sql_type, .. } => sql_type,
        dt => dt,
    };
    create_data_type_resolver(session_timezone, false)
        .resolve_data_type(dt)
        .map_err(|e| DataFusionError::Plan(e.to_string()))
}

fn validate_csv_data_type(dt: &spec::DataType) -> Result<()> {
    match dt {
        // CSV parsing does not decode or validate WKB values.
        spec::DataType::Geometry { .. } | spec::DataType::Geography { .. } => {
            plan_err!("Unsupported data type in from_csv schema: {dt:?}")
        }
        spec::DataType::List { data_type, .. }
        | spec::DataType::FixedSizeList { data_type, .. }
        | spec::DataType::LargeList { data_type, .. } => validate_csv_data_type(data_type),
        spec::DataType::Struct { fields } => fields
            .iter()
            .try_for_each(|field| validate_csv_data_type(&field.data_type)),
        spec::DataType::Union { union_fields, .. } => union_fields
            .iter()
            .try_for_each(|(_, field)| validate_csv_data_type(&field.data_type)),
        spec::DataType::Map {
            key_type,
            value_type,
            ..
        }
        | spec::DataType::Dictionary {
            key_type,
            value_type,
        } => {
            validate_csv_data_type(key_type)?;
            validate_csv_data_type(value_type)
        }
        spec::DataType::UserDefined { sql_type, .. } => validate_csv_data_type(sql_type),
        _ => Ok(()),
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion_common::internal_err;
    use sail_common::spec::{
        SAIL_LIST_FIELD_NAME, SAIL_MAP_KEY_FIELD_NAME, SAIL_MAP_VALUE_FIELD_NAME,
    };

    use super::*;

    fn spark_from_csv_inner(args: &[ArrayRef], session_timezone: &str) -> Result<ArrayRef> {
        spark_from_csv_inner_with_tz(args, session_timezone, false)
    }

    fn parse_csv_schema(schema: &str, session_timezone: &str) -> Result<Fields> {
        parse_csv_schema_with_tz(schema, session_timezone, false)
    }

    /// Unit test for `spark_from_csv_inner` that verifies CSV parsing into a `StructArray`.
    /// This test simulates a column of CSV lines and checks:
    /// - correct parsing of valid rows
    /// - handling of null rows
    /// - correct nullability for missing fields
    #[test]
    fn test_from_csv_simple_struct() -> Result<()> {
        // Input CSV lines for the column ("name,age"), including a null and an empty field
        let csv_data = vec![Some("alice,30"), Some("bob,25"), None, Some("charlie,")];

        // Wrap input as Arrow StringArray
        let input_array = Arc::new(StringArray::from(csv_data)) as ArrayRef;

        // Define the schema: name is a string, age is an int
        let schema_str = Arc::new(StringArray::from(vec!["name STRING, age INT"])) as ArrayRef;

        // Execute the function with CSV column and schema
        let result = spark_from_csv_inner(&[input_array, schema_str], DEFAULT_SESSION_TIMEZONE)?;

        // Downcast the result to a StructArray
        let struct_array = result.as_any().downcast_ref::<StructArray>();

        let Some(struct_array) = struct_array else {
            return internal_err!("[test][{}] Expected StructArray", FromCSV::FROM_CSV_NAME);
        };

        // There should be 4 entries total, and 1 null struct (the third)
        assert_eq!(struct_array.len(), 4);
        assert_eq!(struct_array.null_count(), 1);

        // Check the `name` field (Utf8)
        let name_array = struct_array.column_by_name("name");

        let Some(name_array) = name_array else {
            return internal_err!(
                "[test][{}] Expected `name` field not found",
                FromCSV::FROM_CSV_NAME
            );
        };

        let name_array = name_array.as_any().downcast_ref::<StringArray>();

        let Some(name_array) = name_array else {
            return internal_err!("[test][{}] Expected StringArray", FromCSV::FROM_CSV_NAME);
        };

        assert_eq!(name_array.value(0), "alice");
        assert_eq!(name_array.value(1), "bob");
        assert!(name_array.is_null(2)); // Entire struct was null
        assert_eq!(name_array.value(3), "charlie");

        // Check the `age` field (Int32)
        let age_array = struct_array.column_by_name("age");

        let Some(age_array) = age_array else {
            return internal_err!(
                "[test][{}] Expected `age` field not found",
                FromCSV::FROM_CSV_NAME
            );
        };

        let age_array = age_array.as_any().downcast_ref::<Int32Array>();

        let Some(age_array) = age_array else {
            return internal_err!("[test][{}] Expected Int32Array", FromCSV::FROM_CSV_NAME);
        };

        assert_eq!(age_array.value(0), 30);
        assert_eq!(age_array.value(1), 25);
        assert!(age_array.is_null(2)); // Struct was null
        assert!(age_array.is_null(3)); // Empty value parsed as null

        Ok(())
    }

    macro_rules! downcast_option {
        ($opt:expr_2021, $typ:ty, $err_msg:expr_2021) => {{
            let some_value = $opt;
            let some_value = match some_value {
                Some(value) => value,
                None => return internal_err!(concat!("[test][{}] ", $err_msg), FromCSV::FROM_CSV_NAME),
            };
            let downcasted_value = some_value.as_any().downcast_ref::<$typ>();
            match downcasted_value {
                Some(downcasted_value) => downcasted_value,
                None => return internal_err!(concat!("[test][{}] ", stringify!(Expected $typ)), FromCSV::FROM_CSV_NAME),
            }
        }};
    }

    #[test]
    fn test_from_csv_decimal_and_timestamp() -> Result<()> {
        let csv_data = vec![
            Some("9.99,2023-01-01 00:00:00"),
            Some("12.34,2024-05-06 15:45:00"),
            None,
            Some(",2025-01-01 12:00:00"),
            Some("7.77,"),
        ];
        let input_array = Arc::new(StringArray::from(csv_data)) as ArrayRef;
        let schema_str = Arc::new(StringArray::from(vec![
            "price DECIMAL(5,2), created TIMESTAMP",
        ])) as ArrayRef;
        let result = spark_from_csv_inner(&[input_array, schema_str], DEFAULT_SESSION_TIMEZONE)?;

        let struct_array: &StructArray = downcast_option!(
            result.as_any().downcast_ref::<StructArray>(),
            StructArray,
            "Expected StructArray"
        );

        assert_eq!(struct_array.len(), 5);
        assert_eq!(struct_array.null_count(), 1);

        let price_array: &Decimal128Array = downcast_option!(
            struct_array.column_by_name("price"),
            Decimal128Array,
            "Expected `price` field not found"
        );
        assert_eq!(price_array.value(0), 999);
        assert_eq!(price_array.value(1), 1234);
        assert!(price_array.is_null(2));
        assert!(price_array.is_null(3));
        assert_eq!(price_array.value(4), 777);

        let ts_array: &TimestampMicrosecondArray = downcast_option!(
            struct_array.column_by_name("created"),
            TimestampMicrosecondArray,
            "Expected `created` field not found"
        );
        assert_eq!(ts_array.value(0), 1672531200000000);
        assert_eq!(ts_array.value(1), 1715010300000000);
        assert!(ts_array.is_null(2));
        assert_eq!(ts_array.value(3), 1735732800000000);
        assert!(ts_array.is_null(4));

        Ok(())
    }

    #[test]
    fn test_from_csv_timestamp_uses_session_timezone() -> Result<()> {
        let csv_data = vec![Some("1970-01-01 00:00:00")];
        let input_array = Arc::new(StringArray::from(csv_data)) as ArrayRef;
        let schema_str = Arc::new(StringArray::from(vec!["created TIMESTAMP"])) as ArrayRef;
        let result = spark_from_csv_inner(&[input_array, schema_str], "Asia/Shanghai")?;

        let struct_array: &StructArray = downcast_option!(
            result.as_any().downcast_ref::<StructArray>(),
            StructArray,
            "Expected StructArray"
        );
        let ts_array: &TimestampMicrosecondArray = downcast_option!(
            struct_array.column_by_name("created"),
            TimestampMicrosecondArray,
            "Expected `created` field not found"
        );
        assert_eq!(ts_array.timezone(), Some("UTC"));
        assert_eq!(ts_array.value(0), -28_800_000_000);

        Ok(())
    }

    #[test]
    fn test_parse_data_type_array_struct_map() -> Result<()> {
        // ARRAY<INT> -> List(Int32)
        let dt = parse_data_type("ARRAY<INT>")?;
        let DataType::List(field) = &dt else {
            return internal_err!("expected List, got {:?}", dt);
        };
        assert_eq!(field.name(), SAIL_LIST_FIELD_NAME);
        assert_eq!(field.data_type(), &DataType::Int32);

        // STRUCT<a INT, b STRING> -> Struct with fields a, b
        let dt = parse_data_type("STRUCT<a INT, b STRING>")?;
        let DataType::Struct(fields) = &dt else {
            return internal_err!("expected Struct, got {:?}", dt);
        };
        assert_eq!(fields.len(), 2);
        assert_eq!(fields[0].name(), "a");
        assert_eq!(fields[0].data_type(), &DataType::Int32);
        assert_eq!(fields[1].name(), "b");
        assert_eq!(fields[1].data_type(), &DataType::Utf8);

        // MAP<STRING, INT> -> Map with key Utf8, value Int32
        let dt = parse_data_type("MAP<STRING, INT>")?;
        let DataType::Map(field, _) = &dt else {
            return internal_err!("expected Map, got {:?}", dt);
        };
        let DataType::Struct(entries) = field.data_type() else {
            return internal_err!("Map entries should be Struct");
        };
        let key_field = entries
            .iter()
            .find(|f| f.name() == SAIL_MAP_KEY_FIELD_NAME)
            .unwrap();
        let value_field = entries
            .iter()
            .find(|f| f.name() == SAIL_MAP_VALUE_FIELD_NAME)
            .unwrap();
        assert_eq!(key_field.data_type(), &DataType::Utf8);
        assert_eq!(value_field.data_type(), &DataType::Int32);

        Ok(())
    }

    #[test]
    fn test_parse_data_type_timestamp_respects_time_unit_and_timezone() -> Result<()> {
        let dt = parse_data_type("TIMESTAMP")?;
        assert_eq!(
            dt,
            DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC")))
        );

        let dt = parse_data_type_with_session_timezone("TIMESTAMP(3)", "Asia/Shanghai")?;
        assert_eq!(
            dt,
            DataType::Timestamp(TimeUnit::Millisecond, Some(Arc::from("UTC")))
        );

        let dt = parse_data_type_with_session_timezone("TIMESTAMP_NTZ(9)", "Asia/Shanghai")?;
        assert_eq!(dt, DataType::Timestamp(TimeUnit::Nanosecond, None));

        Ok(())
    }

    #[test]
    fn test_parse_csv_schema_nested_struct() -> Result<()> {
        let fields = parse_csv_schema(
            "id INT, addr STRUCT<city STRING, zip INT>",
            DEFAULT_SESSION_TIMEZONE,
        )?;
        assert_eq!(fields.len(), 2);
        assert_eq!(fields[0].name(), "id");
        assert_eq!(fields[0].data_type(), &DataType::Int32);

        let DataType::Struct(nested) = fields[1].data_type() else {
            return internal_err!("expected nested Struct, got {:?}", fields[1].data_type());
        };
        assert_eq!(nested.len(), 2);
        assert_eq!(nested[0].name(), "city");
        assert_eq!(nested[0].data_type(), &DataType::Utf8);
        assert_eq!(nested[1].name(), "zip");
        assert_eq!(nested[1].data_type(), &DataType::Int32);

        Ok(())
    }

    #[test]
    fn test_from_csv_schema_with_list_and_map() -> Result<()> {
        let csv_data = vec![Some("1,,")];
        let input_array = Arc::new(StringArray::from(csv_data)) as ArrayRef;
        let schema_str = Arc::new(StringArray::from(vec![
            "id INT, tags ARRAY<INT>, m MAP<STRING, INT>",
        ])) as ArrayRef;
        let result = spark_from_csv_inner(&[input_array, schema_str], DEFAULT_SESSION_TIMEZONE)?;

        let struct_array: &StructArray = downcast_option!(
            result.as_any().downcast_ref::<StructArray>(),
            StructArray,
            "Expected StructArray"
        );
        assert_eq!(struct_array.len(), 1);

        let id_col = struct_array.column_by_name("id").unwrap();
        assert_eq!(id_col.data_type(), &DataType::Int32);

        let tags_col = struct_array.column_by_name("tags").unwrap();
        assert!(matches!(tags_col.data_type(), DataType::List(_)));
        assert!(tags_col.is_null(0));

        let m_col = struct_array.column_by_name("m").unwrap();
        assert!(matches!(m_col.data_type(), DataType::Map(_, _)));
        assert!(m_col.is_null(0));

        Ok(())
    }

    #[test]
    fn test_from_csv_schema_nested_struct() -> Result<()> {
        let csv_data = vec![Some("42,")];
        let input_array = Arc::new(StringArray::from(csv_data)) as ArrayRef;
        let schema_str = Arc::new(StringArray::from(vec![
            "id INT, addr STRUCT<city STRING, zip INT>",
        ])) as ArrayRef;
        let result = spark_from_csv_inner(&[input_array, schema_str], DEFAULT_SESSION_TIMEZONE)?;

        let struct_array: &StructArray = downcast_option!(
            result.as_any().downcast_ref::<StructArray>(),
            StructArray,
            "Expected StructArray"
        );
        assert_eq!(struct_array.len(), 1);

        let id_col = struct_array.column_by_name("id").unwrap();
        assert_eq!(id_col.data_type(), &DataType::Int32);
        let id_arr = id_col.as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(id_arr.value(0), 42);

        let addr_col = struct_array.column_by_name("addr").unwrap();
        assert!(matches!(addr_col.data_type(), DataType::Struct(_)));
        assert!(addr_col.is_null(0));

        Ok(())
    }
}
