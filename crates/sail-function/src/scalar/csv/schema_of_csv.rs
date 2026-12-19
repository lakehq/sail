// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, MapArray, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, TimeUnit};
use datafusion_common::{DataFusionError, Result, exec_datafusion_err, internal_err, plan_err};
use datafusion_expr::function::Hint;
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature,
};
use datafusion_expr_common::signature::Volatility;
use datafusion_functions::downcast_arg;
use datafusion_functions::utils::make_scalar_function;
use sail_common::datetime::timezone::SparkTimeZone;

use crate::scalar::csv::options::{
    CsvFunction, find_option, find_option_with_alias, parse_bool_option, reject_null_entries,
    validate_options,
};
use crate::scalar::datetime::convert_tz::unpack_if_encoded;
use crate::scalar::datetime::utils::exec::StringColumnAccessor;
use crate::scalar::datetime::utils::format::DateTimeFormat;
use crate::scalar::datetime::utils::structured::{DATE_FORMAT_DEFAULT, parse_structured_timestamp};
use crate::utils::schema_inference::{type_coercion, validation};

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SchemaOfCsv {
    signature: Signature,
    session_timezone: Arc<str>,
    timestamp_ntz: bool,
}

impl Default for SchemaOfCsv {
    fn default() -> Self {
        Self::new()
    }
}

impl SchemaOfCsv {
    pub const SCHEMA_OF_CSV_NAME: &'static str = "schema_of_csv";

    pub fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
            session_timezone: Arc::from("UTC"),
            timestamp_ntz: false,
        }
    }

    pub fn with_session_timezone(mut self, session_timezone: Arc<str>) -> Self {
        self.session_timezone = session_timezone;
        self
    }

    pub fn session_timezone(&self) -> &Arc<str> {
        &self.session_timezone
    }

    pub fn with_timestamp_ntz(mut self, timestamp_ntz: bool) -> Self {
        self.timestamp_ntz = timestamp_ntz;
        self
    }

    pub fn timestamp_ntz(&self) -> bool {
        self.timestamp_ntz
    }
}

impl ScalarUDFImpl for SchemaOfCsv {
    fn name(&self) -> &str {
        Self::SCHEMA_OF_CSV_NAME
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    fn return_field_from_args(&self, _args: ReturnFieldArgs) -> Result<FieldRef> {
        // `schema_of_csv` only accepts a foldable, non-null input and always
        // produces a DDL string, so the result is never null. Spark marks the
        // output of a successful foldable call as non-nullable.
        Ok(Arc::new(Field::new(self.name(), DataType::Utf8, false)))
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        type_coercion::coerce_types(self.name(), arg_types, true)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        validation::validate_literal_args(self.name(), &args.args)?;
        let session_timezone = Arc::clone(&self.session_timezone);
        let timestamp_ntz = self.timestamp_ntz;
        let hints = vec![Hint::AcceptsSingular, Hint::AcceptsSingular];
        make_scalar_function(
            move |inner_args| {
                schema_of_csv_inner(inner_args, session_timezone.as_ref(), timestamp_ntz)
            },
            hints,
        )(&args.args)
    }
}

#[derive(Debug)]
struct SchemaOfCsvOptions {
    sep: String,
    prefer_date: bool,
    timestamp_format: Option<DateTimeFormat>,
    timestamp_ntz_format: Option<DateTimeFormat>,
    date_format: Option<DateTimeFormat>,
    timezone: SparkTimeZone,
    timestamp_ntz: bool,
}

impl SchemaOfCsvOptions {
    fn try_default(session_timezone: &str, timestamp_ntz: bool) -> Result<Self> {
        let timezone =
            SparkTimeZone::parse(session_timezone).map_err(|e| exec_datafusion_err!("{e}"))?;
        Ok(Self {
            sep: ",".to_string(),
            prefer_date: true,
            timestamp_format: None,
            timestamp_ntz_format: None,
            date_format: Some(DateTimeFormat::for_parsing(DATE_FORMAT_DEFAULT)?),
            timezone,
            timestamp_ntz,
        })
    }

    fn from_map(map_array: &MapArray, session_timezone: &str, timestamp_ntz: bool) -> Result<Self> {
        reject_null_entries(map_array, CsvFunction::SchemaOf)?;
        validate_options(map_array, CsvFunction::SchemaOf)?;

        let sep = find_option_with_alias(map_array, "sep", "delimiter")
            .unwrap_or(",")
            .to_string();
        let prefer_date =
            parse_bool_option(find_option(map_array, "preferDate"), "preferDate", true)?;
        let timestamp_format = find_option(map_array, "timestampFormat")
            .map(DateTimeFormat::for_parsing)
            .transpose()?;
        let timestamp_ntz_format = find_option(map_array, "timestampNTZFormat")
            .map(DateTimeFormat::for_parsing)
            .transpose()?;
        let date_format = match find_option(map_array, "dateFormat") {
            Some(fmt) => Some(DateTimeFormat::for_parsing(fmt)?),
            None if prefer_date => Some(DateTimeFormat::for_parsing(DATE_FORMAT_DEFAULT)?),
            None => None,
        };
        let tz_str = find_option(map_array, "timeZone").unwrap_or(session_timezone);
        let timezone = SparkTimeZone::parse(tz_str).map_err(|e| exec_datafusion_err!("{e}"))?;

        Ok(Self {
            sep,
            prefer_date,
            timestamp_format,
            timestamp_ntz_format,
            date_format,
            timezone,
            timestamp_ntz,
        })
    }
}

fn schema_of_csv_inner(
    args: &[ArrayRef],
    session_timezone: &str,
    timestamp_ntz: bool,
) -> Result<ArrayRef> {
    validation::validate_args_len(SchemaOfCsv::SCHEMA_OF_CSV_NAME, args)?;
    let Some(first_arg) = args.first() else {
        return Err(DataFusionError::Execution(
            "No value passed into input".to_string(),
        ));
    };
    let rows = StringColumnAccessor::try_from_array(first_arg.as_ref())?;
    let options = if let Some(arg) = args.get(1) {
        let unpacked = unpack_if_encoded(arg)?;
        SchemaOfCsvOptions::from_map(
            downcast_arg!(&unpacked, MapArray),
            session_timezone,
            timestamp_ntz,
        )?
    } else {
        SchemaOfCsvOptions::try_default(session_timezone, timestamp_ntz)?
    };
    if rows.len() == 0 {
        return Err(DataFusionError::Execution(
            "No value passed into input".to_string(),
        ));
    }
    let Some(csv_row) = rows.value_at(0) else {
        // Spark rejects a null `csv` argument with a DATATYPE_MISMATCH at
        // analysis time, since the input must be a foldable, non-null value.
        return plan_err!(
            "For function `{}`, the csv must not be null",
            SchemaOfCsv::SCHEMA_OF_CSV_NAME
        );
    };
    let ddl = infer_csv_schema(csv_row, &options);
    Ok(Arc::new(StringArray::from(vec![ddl])))
}

fn infer_csv_schema(csv_row: &str, options: &SchemaOfCsvOptions) -> String {
    let fields = csv_row
        .split(&options.sep)
        .map(str::trim)
        .enumerate()
        .map(|(index, value)| format!("_c{index}: {}", infer_csv_field_type(value, options)))
        .collect::<Vec<_>>()
        .join(", ");
    format!("STRUCT<{fields}>")
}

fn infer_csv_field_type(value: &str, options: &SchemaOfCsvOptions) -> &'static str {
    if value.is_empty() {
        return "STRING";
    }
    if value.eq_ignore_ascii_case("true") || value.eq_ignore_ascii_case("false") {
        return "BOOLEAN";
    }
    if value.parse::<i32>().is_ok() {
        return "INT";
    }
    if value.parse::<i64>().is_ok() {
        return "BIGINT";
    }
    if value.contains(['.', 'e', 'E']) && value.parse::<f64>().is_ok() {
        return "DOUBLE";
    }
    if options.prefer_date
        && let Some(ref date_format) = options.date_format
        && date_format
            .parse_wide(value)
            .and_then(|parsed| parsed.to_date32())
            .is_ok()
    {
        return "DATE";
    }
    if options.timestamp_ntz
        && parse_structured_timestamp(
            value,
            TimeUnit::Microsecond,
            false,
            options.timestamp_ntz_format.as_ref(),
            &options.timezone,
        )
        .is_ok()
    {
        return "TIMESTAMP_NTZ";
    }
    if parse_structured_timestamp(
        value,
        TimeUnit::Microsecond,
        true,
        options.timestamp_format.as_ref(),
        &options.timezone,
    )
    .is_ok()
    {
        return "TIMESTAMP";
    }
    "STRING"
}
