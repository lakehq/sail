// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::sync::Arc;

use datafusion::arrow::array::*;
use datafusion::arrow::datatypes::*;
use datafusion::error::{DataFusionError, Result};
use datafusion_common::config::ConfigOptions;
use datafusion_common::{ScalarValue, exec_err, internal_err, plan_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature,
};
use datafusion_expr_common::signature::Volatility;
use sail_common::spec;
use sail_common_datafusion::data_type::{
    DataTypeResolver, unpacked_values_nullable, unwrap_dictionary_and_ree,
};

use crate::scalar::csv::options::{
    CsvFunction, find_option, find_option_with_alias, reject_null_entries, validate_options,
};
use crate::scalar::datetime::interval::{
    string_to_day_time_interval, string_to_year_month_interval,
};
use crate::scalar::datetime::utils::common::{
    StringArgAccessor, scalar_str_ref, unpack_array_if_encoded,
};
use crate::scalar::datetime::utils::structured::{
    PinnedTimeZone, StructuredTemporalOptions, coerce_string_options_map,
    interval_metadata_for_field, parse_structured_temporal_scalar,
    short_circuit_first_arg_empty_or_null,
};

/// UDF implementation of `from_csv`, similar to Spark's `from_csv`.
/// This function parses a column of CSV entries using a specified schema string
/// and returns a `StructArray` with the parsed fields.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct FromCSV {
    session_timezone: PinnedTimeZone,
    default_timestamp_ntz: bool,
    signature: Signature,
}

#[derive(Debug)]
struct FromCSVOptions {
    sep: String,
    temporal: StructuredTemporalOptions,
    fail_fast: bool,
}

impl FromCSVOptions {
    const SEP_OPTION: &'static str = "sep";
    const DELIMITER_OPTION: &'static str = "delimiter";
    const SEP_DEFAULT: &'static str = ",";

    fn default_with_tz(session_timezone: &PinnedTimeZone, config: &ConfigOptions) -> Result<Self> {
        Ok(Self {
            sep: Self::SEP_DEFAULT.to_string(),
            temporal: StructuredTemporalOptions::new(session_timezone, config)?,
            fail_fast: false,
        })
    }

    fn from_map(
        map: &MapArray,
        session_timezone: &PinnedTimeZone,
        config: &ConfigOptions,
    ) -> Result<Self> {
        validate_options(map, CsvFunction::From)?;
        let sep = find_option_with_alias(map, Self::SEP_OPTION, Self::DELIMITER_OPTION)
            .unwrap_or(Self::SEP_DEFAULT)
            .to_string();
        let temporal =
            StructuredTemporalOptions::from_lookup(session_timezone, config, false, |k| {
                find_option(map, k)
            })?;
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
        Self {
            session_timezone: PinnedTimeZone::new(session_timezone),
            default_timestamp_ntz: false,
            signature: Signature::user_defined(Volatility::Stable),
        }
    }

    pub fn with_timestamp_ntz(mut self, timestamp_ntz: bool) -> Self {
        self.default_timestamp_ntz = timestamp_ntz;
        self
    }

    pub fn session_timezone(&self) -> &str {
        self.session_timezone.as_str()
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

        let dt = DataType::Struct(resolve_csv_schema_fields(
            schema_str,
            self.session_timezone.as_str(),
            self.default_timestamp_ntz,
        )?);
        let nullable = csv.is_nullable()
            || csv.data_type().is_null()
            || unpacked_values_nullable(csv.data_type());
        Ok(Arc::new(Field::new(self.name(), dt, nullable)))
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
        let opts_map_arr = if let Some(opts_arg) = args.get(2) {
            let opts_arr = unpack_array_if_encoded(&opts_arg.to_array(1)?)?;
            if let Some(map) = opts_arr.as_map_opt() {
                reject_null_entries(map, CsvFunction::From)?;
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
                "`{}` function requires 2 or 3 arguments, got 0",
                Self::FROM_CSV_NAME
            );
        };
        let DataType::Struct(fields) = dt else {
            return exec_err!(
                "`{}` expected STRUCT return type, got {dt}",
                Self::FROM_CSV_NAME
            );
        };

        let options = match opts_map_arr.as_ref().and_then(|arr| arr.as_map_opt()) {
            Some(map) => FromCSVOptions::from_map(map, &self.session_timezone, &config_options)?,
            None => FromCSVOptions::default_with_tz(&self.session_timezone, &config_options)?,
        };

        let all_scalars = args.iter().all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let rows = StringArgAccessor::try_from_columnar(
            first_arg,
            if all_scalars { 1 } else { number_rows },
        )?;
        let array = parse_csv_rows(&rows, fields, &options)?;
        if all_scalars {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &array, 0,
            )?))
        } else {
            Ok(ColumnarValue::Array(array))
        }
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
                if let (Some(c), Some(s)) = (coerce_str_arg(csv_dt), coerce_str_arg(schema_dt)) {
                    let coerced_opts = coerce_string_options_map(opts_dt, Self::FROM_CSV_NAME)?;
                    return Ok(vec![c, s, coerced_opts]);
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

fn parse_csv_rows(
    array: &StringArgAccessor,
    fields: &Fields,
    options: &FromCSVOptions,
) -> Result<ArrayRef> {
    let interval_qualifiers = fields
        .iter()
        .map(|field| interval_metadata_for_field(Some(field.as_ref())))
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
        let values = parse_csv_line_to_scalar_values(line, options, fields, &interval_qualifiers)?;
        for (col_scalars, value) in children_scalars.iter_mut().zip(values) {
            col_scalars.push(value);
        }
        validity.push(true);
    }

    let children_arrays: Vec<ArrayRef> = children_scalars
        .into_iter()
        .map(ScalarValue::iter_to_array)
        .collect::<Result<_>>()?;

    Ok(Arc::new(StructArray::try_new(
        fields.clone(),
        children_arrays,
        Some(validity.into()),
    )?))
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
                    match parse_structured_temporal_scalar(
                        value,
                        field.data_type(),
                        &options.temporal,
                    ) {
                        Ok(scalar) => Ok(scalar),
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

fn resolve_csv_schema_fields(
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
    let resolver = DataTypeResolver {
        session_timezone: Arc::from(session_timezone),
        default_timestamp_ltz: !timestamp_ntz,
        use_large_var_types: false,
    };
    resolver
        .resolve_fields(&fields)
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
