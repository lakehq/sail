// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::sync::Arc;

use datafusion::arrow::array::*;
use datafusion::arrow::datatypes::*;
use datafusion::error::{DataFusionError, Result};
use datafusion_common::config::ConfigOptions;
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
use crate::scalar::datetime::interval::{
    string_to_day_time_interval, string_to_year_month_interval,
};
use crate::scalar::datetime::utils::common::{
    StringArgAccessor, is_empty_or_any_all_null, is_valid_spark_timezone_const,
    make_timestamp_scalar, scalar_str_ref, unpack_array_if_encoded,
};
use crate::scalar::datetime::utils::format::DateTimeFormat;
use crate::scalar::utils::structured_temporal::{
    ParsedTemporalValue, StructuredTemporalOptions, parse_temporal_value,
};

const DEFAULT_SESSION_TIMEZONE: &str = "UTC";

/// UDF implementation of `from_csv`, similar to Spark's `from_csv`.
/// This function parses a column of CSV entries using a specified schema string
/// and returns a `StructArray` with the parsed fields.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct FromCSV {
    session_timezone: Arc<str>,
    parsed_timezone: Option<SparkTimeZone>,
    timestamp_ntz: bool,
    signature: Signature,
}

/// Configuration options for the `from_csv` function.
/// Read defaults use `None` (flexible Spark ISO parsing), compiling strict `DateTimeFormat`
/// patterns only when explicitly specified in the options map.
#[derive(Debug)]
struct FromCSVOptions {
    sep: String,
    temporal: StructuredTemporalOptions,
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

    fn default_with_tz(
        session_timezone: Arc<str>,
        parsed_tz: SparkTimeZone,
        config: &ConfigOptions,
    ) -> Self {
        Self {
            sep: Self::SEP_DEFAULT.to_string(),
            temporal: StructuredTemporalOptions::new(session_timezone, parsed_tz, config),
            fail_fast: false,
        }
    }

    /// Build `FromCSVOptions` from a DataFusion `MapArray` of key-value pairs.
    fn from_map(
        map: &MapArray,
        session_timezone: &Arc<str>,
        parsed_tz: Option<SparkTimeZone>,
        config: &ConfigOptions,
    ) -> Result<Self> {
        validate_options(map, CsvFunction::From)?;

        let sep = find_option_with_alias(map, Self::SEP_OPTION, Self::DELIMITER_OPTION)
            .unwrap_or(Self::SEP_DEFAULT)
            .to_string();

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
            .map(DateTimeFormat::for_parsing_cached)
            .transpose()?;
        temporal.timestamp_ntz_format = find_option(map, Self::TIMESTAMP_NTZ_FORMAT_OPTION)
            .map(DateTimeFormat::for_parsing_cached)
            .transpose()?;
        temporal.date_format = find_option(map, Self::DATE_FORMAT_OPTION)
            .map(DateTimeFormat::for_parsing_cached)
            .transpose()?;
        temporal.time_format = find_option(map, Self::TIME_FORMAT_OPTION)
            .map(DateTimeFormat::for_time_parsing_cached)
            .transpose()?;
        let fail_fast =
            find_option(map, "mode").is_some_and(|mode| mode.eq_ignore_ascii_case("FAILFAST"));

        Ok(Self {
            sep,
            temporal,
            fail_fast,
        })
    }
}

impl FromCSV {
    pub const FROM_CSV_NAME: &'static str = "from_csv";

    pub fn new(session_timezone: Arc<str>) -> Self {
        let parsed_timezone = SparkTimeZone::parse(&session_timezone).ok();
        Self {
            session_timezone,
            parsed_timezone,
            timestamp_ntz: false,
            signature: Signature::user_defined(Volatility::Immutable),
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

fn string_options_map_type() -> DataType {
    DataType::Map(
        Arc::new(Field::new(
            spec::SAIL_MAP_FIELD_NAME,
            DataType::Struct(
                vec![
                    Field::new(spec::SAIL_MAP_KEY_FIELD_NAME, DataType::Utf8, false),
                    Field::new(spec::SAIL_MAP_VALUE_FIELD_NAME, DataType::Utf8, true),
                ]
                .into(),
            ),
            false,
        )),
        false,
    )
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
        let Some(schema_str) = scalar_arguments
            .get(1)
            .and_then(|opt| opt.as_ref())
            .and_then(|scalar| scalar_str_ref(scalar).ok().flatten())
        else {
            return plan_err!(
                "`{}` function requires the schema argument to be a string literal",
                Self::FROM_CSV_NAME
            );
        };

        let dt = DataType::Struct(parse_csv_schema_with_tz(
            schema_str,
            &self.session_timezone,
            self.timestamp_ntz,
        )?);
        Ok(Arc::new(Field::new(self.name(), dt, csv.is_nullable())))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs {
            args,
            number_rows,
            return_field,
            config_options,
            ..
        } = args;
        if !(2..=3).contains(&args.len()) {
            return exec_err!(
                "`{}` function requires 2 or 3 arguments, got {}",
                Self::FROM_CSV_NAME,
                args.len()
            );
        }
        if let Some(opts_arg) = args.get(2) {
            let opts_arr = unpack_array_if_encoded(&opts_arg.to_array(1)?)?;
            if let Some(map) = opts_arr.as_map_opt() {
                reject_null_entries(map, CsvFunction::From)?;
            }
        }
        let Some(first_arg) = args.first() else {
            return exec_err!(
                "`{}` function requires 2 or 3 arguments, got 0",
                Self::FROM_CSV_NAME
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
        let timestamp_ntz = self.timestamp_ntz;
        make_scalar_function(
            move |inner_args| {
                spark_from_csv_inner_with_tz(
                    inner_args,
                    &session_timezone,
                    parsed_timezone,
                    timestamp_ntz,
                    &config_options,
                )
            },
            vec![],
        )(&args)
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let coerce_str_arg = |dt: &DataType| -> Option<DataType> {
            let leaf = unwrap_dictionary_and_ree(dt);
            if leaf.is_string() {
                Some(leaf.clone())
            } else if leaf.is_null() {
                Some(DataType::Utf8)
            } else {
                None
            }
        };
        match arg_types {
            [csv_dt, schema_dt] => {
                if let (Some(c), Some(s)) = (coerce_str_arg(csv_dt), coerce_str_arg(schema_dt)) {
                    return Ok(vec![c, s]);
                }
            }
            [csv_dt, schema_dt, opts_dt] => {
                if let (Some(c), Some(s)) = (coerce_str_arg(csv_dt), coerce_str_arg(schema_dt))
                    && matches!(
                        unwrap_dictionary_and_ree(opts_dt),
                        DataType::Map(_, _) | DataType::Null
                    )
                {
                    return Ok(vec![c, s, string_options_map_type()]);
                }
            }
            _ => {}
        }
        plan_err!(
            "`{}` function requires 2 or 3 arguments, got {}",
            Self::FROM_CSV_NAME,
            arg_types.len()
        )
    }
}

fn spark_from_csv_inner_with_tz(
    args: &[ArrayRef],
    session_timezone: &Arc<str>,
    parsed_timezone: Option<SparkTimeZone>,
    timestamp_ntz: bool,
    config: &ConfigOptions,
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

    let array = StringArgAccessor::try_from_array(csv_arg)?;
    let schema_col = StringArgAccessor::try_from_array(schema_arg)?;
    let Some(schema_str) = schema_col.value_at(0) else {
        return exec_err!(
            "`{}` function requires a schema string, got an empty string",
            FromCSV::FROM_CSV_NAME
        );
    };

    let has_non_null = !array.is_all_null();
    let options = if let Some(opts) = args.get(2) {
        let unpacked_opts = unpack_array_if_encoded(opts)?;
        let map = unpacked_opts
            .as_map_opt()
            .ok_or_else(|| exec_datafusion_err!("expected MapArray for from_csv options"))?;
        reject_null_entries(map, CsvFunction::From)?;
        if has_non_null {
            FromCSVOptions::from_map(map, session_timezone, parsed_timezone, config)?
        } else {
            FromCSVOptions::default_with_tz(
                Arc::clone(session_timezone),
                SparkTimeZone::FixedOffset(0),
                config,
            )
        }
    } else if has_non_null {
        let tz = match parsed_timezone {
            Some(tz) => tz,
            None => is_valid_spark_timezone_const(session_timezone)?,
        };
        FromCSVOptions::default_with_tz(Arc::clone(session_timezone), tz, config)
    } else {
        FromCSVOptions::default_with_tz(
            Arc::clone(session_timezone),
            SparkTimeZone::FixedOffset(0),
            config,
        )
    };

    let fields: Fields = parse_csv_schema_with_tz(schema_str, session_timezone, timestamp_ntz)?;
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

    for i in 0..array.len() {
        let Some(line) = array.value_at(i) else {
            for (col_scalars, field) in children_scalars.iter_mut().zip(fields.iter()) {
                col_scalars.push(ScalarValue::try_new_null(field.data_type())?);
            }
            validity.push(false);
            continue;
        };
        let values =
            parse_csv_line_to_scalar_values(line, &options, &fields, &interval_qualifiers)?;
        for (col_scalars, value) in children_scalars.iter_mut().zip(values) {
            col_scalars.push(value);
        }
        validity.push(true);
    }

    let children_arrays: Vec<ArrayRef> = children_scalars
        .into_iter()
        .map(ScalarValue::iter_to_array)
        .collect::<Result<_>>()?;

    Ok(Arc::new(StructArray::new(
        fields,
        children_arrays,
        Some(validity.into()),
    )))
}

fn parsed_temporal_to_scalar(parsed: ParsedTemporalValue) -> ScalarValue {
    match parsed {
        ParsedTemporalValue::Date32(v) => ScalarValue::Date32(Some(v)),
        ParsedTemporalValue::Date64(v) => ScalarValue::Date64(Some(v)),
        ParsedTemporalValue::Time32Second(v) => ScalarValue::Time32Second(Some(v)),
        ParsedTemporalValue::Time32Millisecond(v) => ScalarValue::Time32Millisecond(Some(v)),
        ParsedTemporalValue::Time64Microsecond(v) => ScalarValue::Time64Microsecond(Some(v)),
        ParsedTemporalValue::Time64Nanosecond(v) => ScalarValue::Time64Nanosecond(Some(v)),
        ParsedTemporalValue::Timestamp {
            ticks,
            unit,
            is_ltz,
        } => make_timestamp_scalar(ticks, unit, is_ltz.then(|| Arc::from("UTC"))),
    }
}

fn parse_csv_line_to_scalar_values(
    line: &str,
    options: &FromCSVOptions,
    fields: &Fields,
    interval_qualifiers: &[Option<spec::SparkIntervalMetadata>],
) -> Result<Vec<ScalarValue>> {
    let values: Vec<&str> = line.split(&options.sep).map(str::trim).collect();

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
                return ScalarValue::try_new_null(field.data_type());
            }
            match field.data_type() {
                DataType::Duration(TimeUnit::Microsecond)
                | DataType::Interval(IntervalUnit::YearMonth) => {
                    parse_csv_interval(value, field.data_type(), *qualifier, options.fail_fast)
                }
                DataType::Timestamp(_, _)
                | DataType::Date32
                | DataType::Date64
                | DataType::Time32(_)
                | DataType::Time64(_) => {
                    match parse_temporal_value(value, field.data_type(), &options.temporal) {
                        Ok(parsed) => Ok(parsed_temporal_to_scalar(parsed)),
                        Err(_) if !options.fail_fast => {
                            ScalarValue::try_new_null(field.data_type())
                        }
                        Err(err) => Err(err),
                    }
                }
                _ => ScalarValue::try_from_string(value.to_string(), field.data_type()),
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
        let tz_arc: Arc<str> = Arc::from(session_timezone);
        spark_from_csv_inner_with_tz(
            args,
            &tz_arc,
            SparkTimeZone::parse(session_timezone).ok(),
            false,
            &ConfigOptions::default(),
        )
    }

    fn parse_csv_schema(schema: &str, session_timezone: &str) -> Result<Fields> {
        parse_csv_schema_with_tz(schema, session_timezone, false)
    }

    #[test]
    fn test_from_csv_simple_struct() -> Result<()> {
        let csv_data = vec![Some("alice,30"), Some("bob,25"), None, Some("charlie,")];
        let input_array = Arc::new(StringArray::from(csv_data)) as ArrayRef;
        let schema_str = Arc::new(StringArray::from(vec!["name STRING, age INT"])) as ArrayRef;
        let result = spark_from_csv_inner(&[input_array, schema_str], DEFAULT_SESSION_TIMEZONE)?;

        let struct_array = result.as_any().downcast_ref::<StructArray>();
        let Some(struct_array) = struct_array else {
            return internal_err!("[test][{}] Expected StructArray", FromCSV::FROM_CSV_NAME);
        };
        assert_eq!(struct_array.len(), 4);
        assert_eq!(struct_array.null_count(), 1);

        let name_array = struct_array
            .column_by_name("name")
            .and_then(|c| c.as_any().downcast_ref::<StringArray>())
            .ok_or_else(|| {
                datafusion_common::internal_datafusion_err!("[test] Expected StringArray")
            })?;
        assert_eq!(name_array.value(0), "alice");
        assert_eq!(name_array.value(1), "bob");
        assert!(name_array.is_null(2));
        assert_eq!(name_array.value(3), "charlie");

        let age_array = struct_array
            .column_by_name("age")
            .and_then(|c| c.as_any().downcast_ref::<Int32Array>())
            .ok_or_else(|| {
                datafusion_common::internal_datafusion_err!("[test] Expected Int32Array")
            })?;
        assert_eq!(age_array.value(0), 30);
        assert_eq!(age_array.value(1), 25);
        assert!(age_array.is_null(2));
        assert!(age_array.is_null(3));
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
        let dt = parse_data_type("ARRAY<INT>")?;
        let DataType::List(field) = &dt else {
            return internal_err!("expected List, got {:?}", dt);
        };
        assert_eq!(field.name(), SAIL_LIST_FIELD_NAME);
        assert_eq!(field.data_type(), &DataType::Int32);

        let dt = parse_data_type("STRUCT<a INT, b STRING>")?;
        let DataType::Struct(fields) = &dt else {
            return internal_err!("expected Struct, got {:?}", dt);
        };
        assert_eq!(fields.len(), 2);
        assert_eq!(fields[0].name(), "a");
        assert_eq!(fields[0].data_type(), &DataType::Int32);
        assert_eq!(fields[1].name(), "b");
        assert_eq!(fields[1].data_type(), &DataType::Utf8);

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
        assert_eq!(
            struct_array.column_by_name("id").unwrap().data_type(),
            &DataType::Int32
        );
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
        let id_arr = struct_array
            .column_by_name("id")
            .unwrap()
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(id_arr.value(0), 42);
        let addr_col = struct_array.column_by_name("addr").unwrap();
        assert!(matches!(addr_col.data_type(), DataType::Struct(_)));
        assert!(addr_col.is_null(0));
        Ok(())
    }
}
