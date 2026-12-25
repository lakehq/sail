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
use crate::scalar::datetime::utils::common::{
    StringArgAccessor, scalar_str_ref, unpack_array_if_encoded,
};
use crate::scalar::utils::structured::{
    PinnedTimeZone, StructuredTemporalOptions, coerce_string_options_map,
    interval_metadata_for_field, parse_structured_ansi_interval_scalar,
    parse_structured_temporal_field_scalar, short_circuit_first_arg_empty_or_null,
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

    pub fn default_timestamp_ntz(&self) -> bool {
        self.default_timestamp_ntz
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
                    match parse_structured_temporal_field_scalar(
                        value,
                        field.as_ref(),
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
    match parse_structured_ansi_interval_scalar(value, data_type, qualifier) {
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

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion_common::internal_err;
    use sail_common::spec::{
        SAIL_LIST_FIELD_NAME, SAIL_MAP_KEY_FIELD_NAME, SAIL_MAP_VALUE_FIELD_NAME,
    };

    use super::*;

    const DEFAULT_SESSION_TIMEZONE: &str = "UTC";

    fn run_from_csv(csv_data: Vec<Option<&str>>, schema: &str, tz: &str) -> Result<ArrayRef> {
        let num_rows = csv_data.len();
        let input_array = Arc::new(StringArray::from(csv_data)) as ArrayRef;
        let schema_scalar = ScalarValue::Utf8(Some(schema.to_string()));
        let udf = FromCSV::new(Arc::from(tz));
        let arg_fields = vec![
            Arc::new(Field::new("csv", DataType::Utf8, true)),
            Arc::new(Field::new("schema", DataType::Utf8, false)),
        ];
        let return_field = udf.return_field_from_args(ReturnFieldArgs {
            arg_fields: &arg_fields,
            scalar_arguments: &[None, Some(&schema_scalar)],
        })?;
        let out = udf.invoke_with_args(ScalarFunctionArgs {
            args: vec![
                ColumnarValue::Array(input_array),
                ColumnarValue::Scalar(schema_scalar),
            ],
            arg_fields,
            number_rows: num_rows,
            return_field,
            config_options: Arc::new(ConfigOptions::default()),
        })?;
        out.to_array(num_rows)
    }

    fn parse_data_type_with_session_timezone(raw: &str, tz: &str) -> Result<DataType> {
        let dt = sail_sql_analyzer::data_type::parse_data_type(raw)
            .map_err(|e| DataFusionError::Plan(e.to_string()))?;
        let resolver = DataTypeResolver {
            session_timezone: Arc::from(tz),
            default_timestamp_ltz: true,
            use_large_var_types: false,
        };
        resolver
            .resolve_data_type(&dt)
            .map_err(|e| DataFusionError::Plan(e.to_string()))
    }

    fn parse_data_type(raw: &str) -> Result<DataType> {
        parse_data_type_with_session_timezone(raw, DEFAULT_SESSION_TIMEZONE)
    }

    #[test]
    fn test_from_csv_simple_struct() -> Result<()> {
        let csv_data = vec![Some("alice,30"), Some("bob,25"), None, Some("charlie,")];
        let result = run_from_csv(csv_data, "name STRING, age INT", DEFAULT_SESSION_TIMEZONE)?;
        let Some(struct_array) = result.as_any().downcast_ref::<StructArray>() else {
            return internal_err!("[test][{}] Expected StructArray", FromCSV::FROM_CSV_NAME);
        };
        assert_eq!(struct_array.len(), 4);
        assert_eq!(struct_array.null_count(), 1);

        let name_array = struct_array
            .column_by_name("name")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(name_array.value(0), "alice");
        assert_eq!(name_array.value(1), "bob");
        assert!(name_array.is_null(2));
        assert_eq!(name_array.value(3), "charlie");

        let age_array = struct_array
            .column_by_name("age")
            .unwrap()
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(age_array.value(0), 30);
        assert_eq!(age_array.value(1), 25);
        assert!(age_array.is_null(2));
        assert!(age_array.is_null(3));
        Ok(())
    }

    macro_rules! downcast_option {
        ($opt:expr_2021, $typ:ty, $err_msg:expr_2021) => {{
            let some_value = match $opt {
                Some(value) => value,
                None => return internal_err!(concat!("[test][{}] ", $err_msg), FromCSV::FROM_CSV_NAME),
            };
            match some_value.as_any().downcast_ref::<$typ>() {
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
        let result = run_from_csv(
            csv_data,
            "price DECIMAL(5,2), created TIMESTAMP",
            DEFAULT_SESSION_TIMEZONE,
        )?;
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
        let result = run_from_csv(
            vec![Some("1970-01-01 00:00:00")],
            "created TIMESTAMP",
            "Asia/Shanghai",
        )?;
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
        assert_eq!(ts_array.timezone(), Some("Asia/Shanghai"));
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
            DataType::Timestamp(TimeUnit::Millisecond, Some(Arc::from("Asia/Shanghai")))
        );

        let dt = parse_data_type_with_session_timezone("TIMESTAMP_NTZ(9)", "Asia/Shanghai")?;
        assert_eq!(dt, DataType::Timestamp(TimeUnit::Nanosecond, None));
        Ok(())
    }

    #[test]
    fn test_parse_csv_schema_nested_struct() -> Result<()> {
        let fields = resolve_csv_schema_fields(
            "id INT, addr STRUCT<city STRING, zip INT>",
            DEFAULT_SESSION_TIMEZONE,
            false,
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
        let result = run_from_csv(
            vec![Some("1,,")],
            "id INT, tags ARRAY<INT>, m MAP<STRING, INT>",
            DEFAULT_SESSION_TIMEZONE,
        )?;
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
        let result = run_from_csv(
            vec![Some("42,")],
            "id INT, addr STRUCT<city STRING, zip INT>",
            DEFAULT_SESSION_TIMEZONE,
        )?;
        let struct_array: &StructArray = downcast_option!(
            result.as_any().downcast_ref::<StructArray>(),
            StructArray,
            "Expected StructArray"
        );
        assert_eq!(struct_array.len(), 1);

        let id_col = struct_array.column_by_name("id").unwrap();
        assert_eq!(id_col.data_type(), &DataType::Int32);
        assert_eq!(
            id_col
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .value(0),
            42
        );

        let addr_col = struct_array.column_by_name("addr").unwrap();
        assert!(matches!(addr_col.data_type(), DataType::Struct(_)));
        assert!(addr_col.is_null(0));
        Ok(())
    }
}
