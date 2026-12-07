// SPDX-License-Identifier: Apache-2.0

use std::borrow::Cow;
use std::fmt::Write;
use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, DurationMicrosecondArray, FixedSizeBinaryArray,
    IntervalYearMonthArray, StringArray, StringBuilder, UInt64Array, downcast_dictionary_array,
    downcast_run_array,
};
use datafusion::arrow::compute::take;
use datafusion::arrow::datatypes::{
    DataType, Decimal32Type, Decimal64Type, Decimal128Type, Decimal256Type, Field, Float16Type,
    Float32Type, Float64Type, IntervalUnit, Metadata, RunEndIndexType, TimeUnit,
    validate_decimal_precision_and_scale,
};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use datafusion_common::tree_node::TreeNodeRecursion;
use datafusion_common::{
    Result, ScalarValue, exec_err, internal_datafusion_err, internal_err, not_impl_err, plan_err,
};
use datafusion_expr::TypeSignature;
use object_store::path::{Path, PathPart};
use sail_common::spec::{SAIL_SPARK_INTERVAL_METADATA_KEY, SparkIntervalMetadata};
use sail_common::utils::hive_partition::{
    DEFAULT_PARTITION_NAME, escape_path_name, get_partition_value_string,
};
use sail_common_datafusion::display::{
    ArrayFormatter, FormatOptions, spark_f32_to_string, spark_f64_to_string,
};
use sail_common_datafusion::formatter::{
    SparkDayTimeIntervalFormatter, SparkYearMonthIntervalFormatter,
};
use sail_common_datafusion::session::time_zone::spark_session_time_zone;
use sail_common_datafusion::utils::datetime::SparkZone;

/// Returns whether `data_type` has a valid Arrow array layout that will not
/// panic when constructing or formatting arrays from untrusted IPC schemas.
pub(crate) fn has_valid_array_layout(data_type: &DataType) -> bool {
    match data_type {
        DataType::FixedSizeBinary(length) => *length >= 0,
        DataType::Time32(unit) => matches!(unit, TimeUnit::Second | TimeUnit::Millisecond),
        DataType::Time64(unit) => matches!(unit, TimeUnit::Microsecond | TimeUnit::Nanosecond),
        DataType::Decimal32(p, s) => {
            validate_decimal_precision_and_scale::<Decimal32Type>(*p, *s).is_ok()
        }
        DataType::Decimal64(p, s) => {
            validate_decimal_precision_and_scale::<Decimal64Type>(*p, *s).is_ok()
        }
        DataType::Decimal128(p, s) => {
            validate_decimal_precision_and_scale::<Decimal128Type>(*p, *s).is_ok()
        }
        DataType::Decimal256(p, s) => {
            validate_decimal_precision_and_scale::<Decimal256Type>(*p, *s).is_ok()
        }
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::ListView(field)
        | DataType::LargeListView(field) => has_valid_array_layout(field.data_type()),
        DataType::FixedSizeList(field, size) => {
            *size >= 0 && has_valid_array_layout(field.data_type())
        }
        DataType::Struct(fields) => fields
            .iter()
            .all(|field| has_valid_array_layout(field.data_type())),
        DataType::Union(fields, _) => fields
            .iter()
            .all(|(_, field)| has_valid_array_layout(field.data_type())),
        DataType::Map(field, _) => match field.data_type() {
            DataType::Struct(fields) if !field.is_nullable() && fields.len() == 2 => fields
                .iter()
                .all(|child| has_valid_array_layout(child.data_type())),
            _ => false,
        },
        DataType::Dictionary(key, value) => {
            key.is_dictionary_key_type() && has_valid_array_layout(value)
        }
        DataType::RunEndEncoded(run_ends, values) => {
            !run_ends.is_nullable()
                && run_ends.data_type().is_run_ends_type()
                && has_valid_array_layout(values.data_type())
        }
        _ => true,
    }
}

fn unwrapped_partition_type(data_type: &DataType) -> &DataType {
    match data_type {
        DataType::Dictionary(_, value) => unwrapped_partition_type(value),
        DataType::RunEndEncoded(_, values) => unwrapped_partition_type(values.data_type()),
        other => other,
    }
}

fn can_partition_on_type(data_type: &DataType) -> bool {
    match unwrapped_partition_type(data_type) {
        DataType::Null
        | DataType::Boolean
        | DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64
        | DataType::Float16
        | DataType::Float32
        | DataType::Float64
        | DataType::Decimal32(_, _)
        | DataType::Decimal64(_, _)
        | DataType::Decimal128(_, _)
        | DataType::Decimal256(_, _)
        | DataType::Date32
        | DataType::Date64
        | DataType::Time32(_)
        | DataType::Time64(_)
        | DataType::Duration(_)
        | DataType::Interval(_)
        | DataType::Utf8
        | DataType::LargeUtf8
        | DataType::Utf8View
        | DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView
        | DataType::FixedSizeBinary(_)
        | DataType::Timestamp(_, None) => true,
        DataType::Timestamp(_, Some(tz)) => SparkZone::parse(tz).is_ok(),
        DataType::List(_)
        | DataType::LargeList(_)
        | DataType::ListView(_)
        | DataType::LargeListView(_)
        | DataType::FixedSizeList(_, _)
        | DataType::Struct(_)
        | DataType::Map(_, _)
        | DataType::Union(_, _)
        | DataType::Dictionary(_, _)
        | DataType::RunEndEncoded(_, _) => false,
    }
}

fn parse_valid_interval_metadata(
    metadata: &Metadata,
    leaf_type: &DataType,
) -> Result<Option<SparkIntervalMetadata>> {
    let Some(raw) = metadata.get(SAIL_SPARK_INTERVAL_METADATA_KEY) else {
        return Ok(None);
    };
    let parsed =
        SparkIntervalMetadata::from_json(raw).map_err(|e| internal_datafusion_err!("{e}"))?;
    let valid = match (&parsed, leaf_type) {
        (
            SparkIntervalMetadata::YearMonth {
                start_field,
                end_field,
            },
            DataType::Interval(IntervalUnit::YearMonth),
        ) => start_field <= end_field,
        (
            SparkIntervalMetadata::DayTime {
                start_field,
                end_field,
            },
            DataType::Duration(TimeUnit::Microsecond),
        ) => start_field <= end_field,
        _ => false,
    };
    if !valid {
        return plan_err!("invalid Spark interval metadata {raw} for partition type {leaf_type}");
    }
    Ok(Some(parsed))
}

/// Returns whether `field` can be used as a Hive partition column, matching
/// Spark's `PartitioningUtils.canPartitionOn` while supporting Sail's non-nested
/// Arrow types (and rejecting `Struct`, `Variant`, `List*`, `Map`, and `Union`).
pub(crate) fn can_partition_on(field: &Field) -> bool {
    let data_type = field.data_type();
    has_valid_array_layout(data_type)
        && can_partition_on_type(data_type)
        && parse_valid_interval_metadata(field.metadata(), unwrapped_partition_type(data_type))
            .is_ok()
}

/// Checks that `column` can be written in partition directory names for `format_name`.
pub(crate) fn check_partition_column(column: &Field, format_name: &str) -> Result<()> {
    if column.name().is_empty() {
        return plan_err!("{format_name} write does not support an empty partition column name");
    }
    if can_partition_on(column) {
        Ok(())
    } else {
        not_impl_err!(
            "{format_name} write does not support the data type {} of partition column {}",
            column.data_type(),
            column.name()
        )
    }
}

/// Appends `<escape_path_name(column)>=<escaped_value>` to `base` via `PathPart::parse`
/// so `%XX` escapes and non-ASCII Unicode characters are preserved verbatim without
/// `object_store` double-encoding.
pub(crate) fn append_partition_directory(
    base: Path,
    column: &str,
    escaped_value: &str,
) -> Result<Path> {
    let segment = format!("{}={escaped_value}", escape_path_name(column));
    let part = PathPart::parse(&segment)
        .map_err(|e| internal_datafusion_err!("invalid partition path segment {segment}: {e}"))?;
    Ok(base.join(part))
}

/// Formats and escapes partition column values using `field` metadata and optional Spark
/// `session_timezone` (`values` may be encoded as `Dictionary`/`RunEndEncoded` or unwrapped).
pub(crate) fn partition_directory_values_for_field(
    field: &Field,
    values: &ArrayRef,
    session_timezone: Option<&str>,
    ansi_mode: bool,
) -> Result<StringArray> {
    if !can_partition_on(field)
        || !has_valid_array_layout(values.data_type())
        || !can_partition_on_type(values.data_type())
    {
        return plan_err!(
            "partition column {} does not support data type {}",
            field.name(),
            field.data_type()
        );
    }
    if let Some(tz) = session_timezone {
        SparkZone::parse(tz)?;
    }
    format_partition_array(values, field.metadata(), session_timezone, true, ansi_mode)
}

/// Returns whether `data_type` is a string or binary partition key type whose empty values map to
/// [`DEFAULT_PARTITION_NAME`].
#[cfg(test)]
pub(crate) fn is_string_partition_key(data_type: &DataType) -> bool {
    matches!(
        unwrapped_partition_type(data_type),
        DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
            | DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView
            | DataType::FixedSizeBinary(_)
    )
}

/// Formats a single scalar partition value as an unescaped Hive partition value string
/// using the same type formatting and default-partition rules as listing partition writers.
pub fn format_partition_scalar_value(
    field: &Field,
    value: &ScalarValue,
    session_timezone: Option<&str>,
    ansi_mode: bool,
) -> Result<String> {
    let data_type = field.data_type();
    if !can_partition_on(field) {
        return plan_err!("partition column does not support data type {data_type}");
    }
    if let Some(tz) = session_timezone {
        SparkZone::parse(tz)?;
    }
    let array = value.to_array_of_size(1)?;
    let names =
        format_partition_array(&array, field.metadata(), session_timezone, false, ansi_mode)?;
    Ok(names.value(0).to_string())
}

fn format_run_end_array<R: RunEndIndexType>(
    run_array: &datafusion::arrow::array::RunArray<R>,
    metadata: &Metadata,
    session_timezone: Option<&str>,
    escape: bool,
    ansi_mode: bool,
) -> Result<StringArray> {
    if unwrapped_partition_type(run_array.values().data_type()) == &DataType::Null {
        return Ok(StringArray::from_iter_values(std::iter::repeat_n(
            DEFAULT_PARTITION_NAME,
            run_array.len(),
        )));
    }
    let indices: UInt64Array = (0..run_array.len())
        .map(|i| run_array.get_physical_index(i) as u64)
        .collect();
    let expanded = take(run_array.values().as_ref(), &indices, None)?;
    format_partition_array(&expanded, metadata, session_timezone, escape, ansi_mode)
}

fn format_string_partition_value(value: Option<&str>, escape: bool) -> Cow<'_, str> {
    if escape {
        get_partition_value_string(value)
    } else {
        match value {
            None | Some("") => Cow::Borrowed(DEFAULT_PARTITION_NAME),
            Some(s) => Cow::Borrowed(s),
        }
    }
}

fn format_binary_values<'a>(
    iter: impl Iterator<Item = Option<&'a [u8]>>,
    escape: bool,
    fixed_size: bool,
) -> Result<StringArray> {
    let mut builder = StringBuilder::new();
    for bytes in iter {
        let value = match bytes {
            None => None,
            Some(bytes) if fixed_size => {
                Some(Cow::Borrowed(std::str::from_utf8(bytes).map_err(|e| {
                    datafusion_common::exec_datafusion_err!(
                        "fixed-size binary partition key is not valid UTF-8: {e}"
                    )
                })?))
            }
            Some(bytes) => Some(binary_partition_string(bytes)),
        };
        builder.append_value(format_string_partition_value(value.as_deref(), escape));
    }
    Ok(builder.finish())
}

/// Spark converts BINARY keys to Java strings before escaping the directory names.
fn binary_partition_string(mut bytes: &[u8]) -> Cow<'_, str> {
    let mut output = String::new();
    loop {
        match std::str::from_utf8(bytes) {
            Ok(valid) if output.is_empty() => return Cow::Borrowed(valid),
            Ok(valid) => {
                output.push_str(valid);
                return Cow::Owned(output);
            }
            Err(error) => {
                let (valid, invalid) = bytes.split_at(error.valid_up_to());
                output.push_str(&String::from_utf8_lossy(valid));
                output.push(char::REPLACEMENT_CHARACTER);
                // Java consumes an encoded UTF-16 surrogate as one malformed sequence.
                let len = match invalid {
                    [0xed, 0xa0..=0xbf, 0x80..=0xbf, ..] => 3,
                    [0xed, 0xa0..=0xbf, ..] => 2,
                    _ => error.error_len().unwrap_or(invalid.len()),
                };
                bytes = &invalid[len..];
            }
        }
    }
}

fn format_partition_array(
    values: &ArrayRef,
    metadata: &Metadata,
    session_timezone: Option<&str>,
    escape: bool,
    ansi_mode: bool,
) -> Result<StringArray> {
    let len = values.len();
    if len == 0 {
        return Ok(StringArray::from(Vec::<&str>::new()));
    }
    match values.data_type() {
        DataType::Null => Ok(StringArray::from_iter_values(std::iter::repeat_n(
            DEFAULT_PARTITION_NAME,
            len,
        ))),
        DataType::Dictionary(_, value_type) => {
            if unwrapped_partition_type(value_type) == &DataType::Null {
                return Ok(StringArray::from_iter_values(std::iter::repeat_n(
                    DEFAULT_PARTITION_NAME,
                    len,
                )));
            }
            downcast_dictionary_array! {
                values => {
                    let expanded = take(values.values().as_ref(), values.keys(), None)?;
                    format_partition_array(&expanded, metadata, session_timezone, escape, ansi_mode)
                }
                other => internal_err!("expected dictionary partition column, got {other}"),
            }
        }
        DataType::RunEndEncoded(_, _) => downcast_run_array! {
            values => format_run_end_array(values, metadata, session_timezone, escape, ansi_mode),
            other => internal_err!("expected run-end encoded partition column, got {other}"),
        },
        DataType::Utf8 => {
            let Some(arr) = values.as_string_opt::<i32>() else {
                return internal_err!("expected Utf8 partition column");
            };
            Ok(StringArray::from_iter_values(
                arr.iter()
                    .map(|opt| format_string_partition_value(opt, escape)),
            ))
        }
        DataType::LargeUtf8 => {
            let Some(arr) = values.as_string_opt::<i64>() else {
                return internal_err!("expected LargeUtf8 partition column");
            };
            Ok(StringArray::from_iter_values(
                arr.iter()
                    .map(|opt| format_string_partition_value(opt, escape)),
            ))
        }
        DataType::Utf8View => {
            let Some(arr) = values.as_string_view_opt() else {
                return internal_err!("expected Utf8View partition column");
            };
            Ok(StringArray::from_iter_values(
                arr.iter()
                    .map(|opt| format_string_partition_value(opt, escape)),
            ))
        }
        DataType::Binary => {
            let Some(arr) = values.as_binary_opt::<i32>() else {
                return internal_err!("expected Binary partition column");
            };
            format_binary_values(arr.iter(), escape, false)
        }
        DataType::LargeBinary => {
            let Some(arr) = values.as_binary_opt::<i64>() else {
                return internal_err!("expected LargeBinary partition column");
            };
            format_binary_values(arr.iter(), escape, false)
        }
        DataType::BinaryView => {
            let Some(arr) = values.as_binary_view_opt() else {
                return internal_err!("expected BinaryView partition column");
            };
            format_binary_values(arr.iter(), escape, false)
        }
        DataType::FixedSizeBinary(_) => {
            let Some(arr) = values.as_any().downcast_ref::<FixedSizeBinaryArray>() else {
                return internal_err!("expected FixedSizeBinary partition column");
            };
            format_binary_values(arr.iter(), escape, true)
        }
        DataType::Float16 => {
            let Some(arr) = values.as_primitive_opt::<Float16Type>() else {
                return internal_err!("expected Float16 partition column");
            };
            Ok(StringArray::from_iter_values(arr.iter().map(
                |opt| match opt {
                    None => Cow::Borrowed(DEFAULT_PARTITION_NAME),
                    Some(v) => Cow::Owned(spark_f32_to_string(v.to_f32())),
                },
            )))
        }
        DataType::Float32 => {
            let Some(arr) = values.as_primitive_opt::<Float32Type>() else {
                return internal_err!("expected Float32 partition column");
            };
            Ok(StringArray::from_iter_values(arr.iter().map(
                |opt| match opt {
                    None => Cow::Borrowed(DEFAULT_PARTITION_NAME),
                    Some(v) => Cow::Owned(spark_f32_to_string(v)),
                },
            )))
        }
        DataType::Float64 => {
            let Some(arr) = values.as_primitive_opt::<Float64Type>() else {
                return internal_err!("expected Float64 partition column");
            };
            Ok(StringArray::from_iter_values(arr.iter().map(
                |opt| match opt {
                    None => Cow::Borrowed(DEFAULT_PARTITION_NAME),
                    Some(v) => Cow::Owned(spark_f64_to_string(v)),
                },
            )))
        }
        leaf_type => {
            if let Some(interval_meta) = parse_valid_interval_metadata(metadata, leaf_type)? {
                return format_qualified_interval_array(values, interval_meta, escape);
            }
            let options = FormatOptions::new()
                .with_display_error(false)
                .with_timezone(session_timezone);
            let decimal_scale = match leaf_type {
                DataType::Decimal32(_, scale)
                | DataType::Decimal64(_, scale)
                | DataType::Decimal128(_, scale)
                | DataType::Decimal256(_, scale)
                    if !ansi_mode =>
                {
                    Some(*scale)
                }
                _ => None,
            };
            let formatter = ArrayFormatter::try_new(values.as_ref(), &options)?;
            let mut builder = StringBuilder::with_capacity(len, len * 16);
            let mut scratch = String::with_capacity(32);
            for row in 0..len {
                if values.is_null(row) {
                    builder.append_value(DEFAULT_PARTITION_NAME);
                } else {
                    scratch.clear();
                    formatter.value(row).write(&mut scratch)?;
                    if scratch == "ERROR" {
                        return exec_err!(
                            "partition value at row {row} of type {leaf_type} is out of range"
                        );
                    }
                    let text = decimal_scale.map_or(Cow::Borrowed(scratch.as_str()), |scale| {
                        java_decimal_string(&scratch, scale)
                    });
                    builder.append_value(format_string_partition_value(Some(&text), escape));
                }
            }
            Ok(builder.finish())
        }
    }
}

/// Java BigDecimal.toString uses scientific notation for negative scales and adjusted
/// exponents below -6. The unscaled digits retain their trailing zeros.
fn java_decimal_string(plain: &str, scale: i8) -> Cow<'_, str> {
    let magnitude = plain.trim_start_matches('-');
    let digits = if scale < 0 {
        &magnitude[..magnitude
            .len()
            .saturating_sub(usize::from(scale.unsigned_abs()))]
    } else if scale > 6 && magnitude.starts_with("0.000000") {
        magnitude[2..].trim_start_matches('0')
    } else {
        return Cow::Borrowed(plain);
    };
    let digits = if digits.is_empty() { "0" } else { digits };
    let (first, rest) = digits.split_at(1);
    let exponent = digits.len() as i32 - 1 - i32::from(scale);
    let sign = if plain.starts_with('-') { "-" } else { "" };
    let point = if rest.is_empty() { "" } else { "." };
    Cow::Owned(format!("{sign}{first}{point}{rest}E{exponent:+}"))
}

fn format_qualified_interval_array(
    values: &ArrayRef,
    metadata: SparkIntervalMetadata,
    escape: bool,
) -> Result<StringArray> {
    let len = values.len();
    let mut builder = StringBuilder::with_capacity(len, len * 28);
    let mut scratch = String::with_capacity(32);
    match metadata {
        SparkIntervalMetadata::YearMonth {
            start_field,
            end_field,
        } => {
            let Some(arr) = values.as_any().downcast_ref::<IntervalYearMonthArray>() else {
                return internal_err!("expected Interval(YearMonth) partition column");
            };
            for row in 0..len {
                if arr.is_null(row) {
                    builder.append_value(DEFAULT_PARTITION_NAME);
                } else {
                    scratch.clear();
                    write!(
                        scratch,
                        "{}",
                        SparkYearMonthIntervalFormatter(arr.value(row), start_field, end_field)
                    )
                    .map_err(|e| internal_datafusion_err!("{e}"))?;
                    builder.append_value(format_string_partition_value(Some(&scratch), escape));
                }
            }
        }
        SparkIntervalMetadata::DayTime {
            start_field,
            end_field,
        } => {
            let Some(arr) = values.as_any().downcast_ref::<DurationMicrosecondArray>() else {
                return internal_err!("expected Duration(Microsecond) partition column");
            };
            for row in 0..len {
                if arr.is_null(row) {
                    builder.append_value(DEFAULT_PARTITION_NAME);
                } else {
                    scratch.clear();
                    write!(
                        scratch,
                        "{}",
                        SparkDayTimeIntervalFormatter(arr.value(row), start_field, end_field)
                    )
                    .map_err(|e| internal_datafusion_err!("{e}"))?;
                    builder.append_value(format_string_partition_value(Some(&scratch), escape));
                }
            }
        }
    }
    Ok(builder.finish())
}

/// Formats and escapes partition column values for Hive partition directory names.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct HivePartitionValue {
    signature: Signature,
}

impl Default for HivePartitionValue {
    fn default() -> Self {
        Self {
            signature: Signature::one_of(
                vec![
                    TypeSignature::Any(1),
                    TypeSignature::Any(2),
                    TypeSignature::Any(3),
                ],
                Volatility::Stable,
            ),
        }
    }
}

impl ScalarUDFImpl for HivePartitionValue {
    fn name(&self) -> &str {
        "sail_hive_partition_value"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        let data_type = arg_types
            .first()
            .ok_or_else(|| internal_datafusion_err!("missing partition value"))?;
        let field = Field::new("", data_type.clone(), true);
        if !can_partition_on(&field) {
            return plan_err!("{} does not support the data type {data_type}", self.name());
        }
        Ok(DataType::Utf8)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        let field = args
            .arg_fields
            .first()
            .ok_or_else(|| internal_datafusion_err!("missing partition field"))?;
        if !can_partition_on(field) {
            return plan_err!(
                "{} does not support the data type {} of partition column {}",
                self.name(),
                field.data_type(),
                field.name()
            );
        }
        Ok(Arc::new(Field::new(self.name(), DataType::Utf8, false)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let (arg, extra) = args
            .args
            .split_first()
            .ok_or_else(|| internal_datafusion_err!("missing partition value"))?;
        let field = args
            .arg_fields
            .first()
            .ok_or_else(|| internal_datafusion_err!("missing partition field"))?;
        let values = arg.clone().into_array(args.number_rows)?;
        let (extra, ansi_mode) = match extra {
            [
                rest @ ..,
                ColumnarValue::Scalar(ScalarValue::Boolean(Some(ansi))),
            ] => (rest, *ansi),
            rest => (rest, true),
        };
        let session_tz = match extra {
            [] => spark_session_time_zone(&args.config_options),
            [ColumnarValue::Scalar(ScalarValue::Utf8(Some(tz)))] => Some(tz.as_str()),
            _ => return internal_err!("expected a literal partition time zone"),
        };
        let names = partition_directory_values_for_field(field, &values, session_tz, ansi_mode)?;
        Ok(ColumnarValue::Array(Arc::new(names)))
    }
}

/// Lets listing sinks write the Spark Hive null marker as a partition value.
#[derive(Debug)]
pub struct HivePartitionWriteExec {
    input: Arc<dyn ExecutionPlan>,
}

impl HivePartitionWriteExec {
    pub fn new(input: Arc<dyn ExecutionPlan>) -> Self {
        Self { input }
    }

    pub fn input(&self) -> &Arc<dyn ExecutionPlan> {
        &self.input
    }
}

impl DisplayAs for HivePartitionWriteExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "{}", self.name())
    }
}

impl ExecutionPlan for HivePartitionWriteExec {
    fn name(&self) -> &'static str {
        Self::static_name()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.input.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let [input] = children.try_into().map_err(|_| {
            datafusion_common::internal_datafusion_err!("HivePartitionWriteExec expects one child")
        })?;
        Ok(Arc::new(Self::new(input)))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let mut config = context.session_config().clone();
        config
            .options_mut()
            .execution
            .listing_table_hive_default_partition_name
            .clear();
        let context = Arc::new(TaskContext::new(
            context.task_id(),
            context.session_id(),
            config,
            context.scalar_functions().clone(),
            context.higher_order_functions().clone(),
            context.aggregate_functions().clone(),
            context.window_functions().clone(),
            context.runtime_env(),
        ));
        self.input.execute(partition, context)
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{
        BinaryArray, Date64Array, Float32Array, Int32Array, RunArray, TimestampMicrosecondArray,
    };
    use datafusion::arrow::compute::cast;
    use datafusion::arrow::datatypes::{Int8Type, Int32Type, UnionFields, UnionMode};
    use sail_common::spec::YearMonthIntervalField;

    use super::*;

    fn partition_directory_values(data_type: &DataType, values: &ArrayRef) -> Result<StringArray> {
        let field = Field::new("", data_type.clone(), true);
        partition_directory_values_for_field(&field, values, None, true)
    }

    fn names(values: ArrayRef) -> Result<Vec<String>> {
        let names = partition_directory_values(values.data_type(), &values)?;
        Ok(names.iter().flatten().map(str::to_string).collect())
    }

    #[test]
    fn test_partition_directory_values() -> Result<()> {
        let default = DEFAULT_PARTITION_NAME;
        let integers: ArrayRef = Arc::new(Int32Array::from(vec![Some(1), None, Some(-20)]));
        assert_eq!(names(Arc::clone(&integers))?, vec!["1", default, "-20"]);
        assert_eq!(
            names(cast(&integers, &DataType::Decimal128(10, 2))?)?,
            vec!["1.00", default, "-20.00"]
        );
        assert_eq!(
            names(cast(&integers, &DataType::Utf8View)?)?,
            vec!["1", default, "-20"]
        );
        // Both empty strings and NULL map to DEFAULT_PARTITION_NAME; special ASCII chars are escaped
        // while non-ASCII Unicode and Unix spaces are preserved verbatim.
        assert_eq!(
            names(Arc::new(StringArray::from(vec![
                Some(""),
                None,
                Some(default),
                Some("a:b=c'd"),
                Some("h\u{e9}llo \u{65e5}\u{672c}"),
            ])))?,
            vec![
                default,
                default,
                default,
                "a%3Ab%3Dc%27d",
                if cfg!(windows) {
                    "h\u{e9}llo%20\u{65e5}\u{672c}"
                } else {
                    "h\u{e9}llo \u{65e5}\u{672c}"
                },
            ]
        );
        // Binary uses UTF-8 validation + ExternalCatalogUtils escaping, and empty binary -> default.
        assert_eq!(
            names(Arc::new(BinaryArray::from(vec![
                Some(b"".as_slice()),
                None,
                Some(b"a:b".as_slice()),
            ])))?,
            vec![default, default, "a%3Ab"]
        );
        // Floating-point values use Spark/Java FloatingDecimal notation across plain, Dictionary, and REE.
        let floats: ArrayRef = Arc::new(Float32Array::from(vec![
            Some(1.0),
            None,
            Some(-0.0),
            Some(1.5e9),
            Some(f32::INFINITY),
            Some(f32::NEG_INFINITY),
            Some(f32::NAN),
        ]));
        let expected_floats = vec![
            "1.0",
            default,
            "-0.0",
            "1.5E9",
            "Infinity",
            "-Infinity",
            "NaN",
        ];
        assert_eq!(names(Arc::clone(&floats))?, expected_floats);
        assert_eq!(names(cast(&floats, &DataType::Float64)?)?, expected_floats);

        let dictionary =
            DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Float32));
        let dict_array = cast(&floats, &dictionary)?;
        assert!(dict_array.as_dictionary_opt::<Int8Type>().is_some());
        assert_eq!(names(dict_array)?, expected_floats);
        let unwrapped_dict = partition_directory_values(&dictionary, &floats)?;
        assert_eq!(
            unwrapped_dict.iter().flatten().collect::<Vec<_>>(),
            expected_floats
        );

        let run_ends = Int32Array::from(vec![2, 3, 5]);
        let run_vals: ArrayRef = Arc::new(Float32Array::from(vec![Some(1.0), None, Some(-0.0)]));
        let ree: ArrayRef = Arc::new(RunArray::<Int32Type>::try_new(&run_ends, &run_vals)?);
        assert_eq!(names(ree)?, vec!["1.0", "1.0", default, "-0.0", "-0.0"]);

        assert_eq!(
            names(Arc::new(Date64Array::from(vec![
                Some(86_400_000),
                None,
                Some(86_400_001),
            ])))?,
            vec!["1970-01-02", default, "1970-01-02"]
        );
        let timestamps = TimestampMicrosecondArray::from(vec![Some(1_500_000), None]);
        let space = if cfg!(windows) { "%20" } else { " " };
        assert_eq!(
            names(Arc::new(timestamps.clone()))?,
            vec![
                format!("1970-01-01{space}00%3A00%3A01.5"),
                default.to_string()
            ]
        );
        assert_eq!(
            names(Arc::new(timestamps.clone().with_timezone("+08:00")))?,
            vec![
                format!("1970-01-01{space}08%3A00%3A01.5"),
                default.to_string()
            ]
        );
        let tz_field = Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            true,
        );
        let tz_arr: ArrayRef = Arc::new(timestamps.with_timezone("UTC"));
        let tz_override =
            partition_directory_values_for_field(&tz_field, &tz_arr, Some("+05:30:15"), true)?;
        assert_eq!(
            tz_override.iter().flatten().collect::<Vec<_>>(),
            vec![format!("1970-01-01{space}05%3A30%3A16.5").as_str(), default,]
        );

        // Qualified interval metadata is honored and escaped (`'` -> `%27`).
        let mut ym_field = Field::new("iv", DataType::Interval(IntervalUnit::YearMonth), true);
        let meta = SparkIntervalMetadata::YearMonth {
            start_field: YearMonthIntervalField::Year,
            end_field: YearMonthIntervalField::Year,
        }
        .to_json()
        .map_err(|e| internal_datafusion_err!("{e}"))?;
        ym_field
            .metadata_mut()
            .insert(SAIL_SPARK_INTERVAL_METADATA_KEY.to_string(), meta);
        let ym_arr: ArrayRef = Arc::new(IntervalYearMonthArray::from(vec![Some(24), None]));
        let ym_formatted = partition_directory_values_for_field(&ym_field, &ym_arr, None, true)?;
        assert_eq!(
            ym_formatted.iter().flatten().collect::<Vec<_>>(),
            vec![
                format!("INTERVAL{space}%272%27{space}YEAR").as_str(),
                default
            ]
        );
        Ok(())
    }

    #[test]
    fn test_append_partition_directory_avoids_double_encoding() -> Result<()> {
        let base = Path::from("table");
        let p1 = append_partition_directory(base, "a=b", "x%3Ay")?;
        let p2 = append_partition_directory(p1, "c", "h\u{e9}llo")?;
        assert_eq!(p2.as_ref(), "table/a%3Db=x%3Ay/c=h\u{e9}llo");
        Ok(())
    }

    #[test]
    fn test_can_partition_on_and_invalid_arrow_layouts() {
        for unsupported in [
            DataType::Struct(vec![Field::new("a", DataType::Int32, true)].into()),
            DataType::List(Arc::new(Field::new_list_field(DataType::Int32, true))),
            DataType::LargeList(Arc::new(Field::new_list_field(DataType::Int32, true))),
            DataType::ListView(Arc::new(Field::new_list_field(DataType::Int32, true))),
            DataType::LargeListView(Arc::new(Field::new_list_field(DataType::Int32, true))),
            DataType::FixedSizeList(Arc::new(Field::new_list_field(DataType::Int32, true)), 2),
            DataType::Map(
                Arc::new(Field::new(
                    "entries",
                    DataType::Struct(
                        vec![
                            Field::new("key", DataType::Utf8, false),
                            Field::new("value", DataType::Int32, true),
                        ]
                        .into(),
                    ),
                    false,
                )),
                false,
            ),
            DataType::Union(
                UnionFields::from_iter([(0, Arc::new(Field::new("a", DataType::Int32, true)))]),
                UnionMode::Sparse,
            ),
            DataType::Dictionary(
                Box::new(DataType::Int32),
                Box::new(DataType::Struct(
                    vec![Field::new("a", DataType::Int32, true)].into(),
                )),
            ),
            DataType::Timestamp(TimeUnit::Second, Some("Not/AZone".into())),
            DataType::Decimal128(0, 0),
            DataType::Decimal128(99, 0),
            DataType::FixedSizeBinary(-1),
            DataType::Time32(TimeUnit::Microsecond),
            DataType::Time64(TimeUnit::Second),
            DataType::FixedSizeList(Arc::new(Field::new_list_field(DataType::Int32, true)), -1),
            DataType::Dictionary(Box::new(DataType::Utf8), Box::new(DataType::Utf8)),
            DataType::RunEndEncoded(
                Arc::new(Field::new("run_ends", DataType::Utf8, false)),
                Arc::new(Field::new("values", DataType::Int64, true)),
            ),
            DataType::RunEndEncoded(
                Arc::new(Field::new("run_ends", DataType::Int32, true)),
                Arc::new(Field::new("values", DataType::Int64, true)),
            ),
            DataType::Map(
                Arc::new(Field::new(
                    "entries",
                    DataType::Struct(
                        vec![
                            Field::new("key", DataType::Utf8, false),
                            Field::new("value", DataType::Int32, true),
                        ]
                        .into(),
                    ),
                    true,
                )),
                false,
            ),
        ] {
            let field = Field::new("p", unsupported.clone(), true);
            assert!(!can_partition_on(&field), "{unsupported}");
            assert!(check_partition_column(&field, "Parquet").is_err());
        }

        for supported in [
            DataType::FixedSizeBinary(0),
            DataType::FixedSizeBinary(3),
            DataType::Dictionary(
                Box::new(DataType::Int32),
                Box::new(DataType::FixedSizeBinary(3)),
            ),
            DataType::RunEndEncoded(
                Arc::new(Field::new("run_ends", DataType::Int32, false)),
                Arc::new(Field::new("values", DataType::Utf8, true)),
            ),
        ] {
            let field = Field::new("p", supported.clone(), true);
            assert!(can_partition_on(&field), "{supported}");
            assert!(check_partition_column(&field, "Parquet").is_ok());
        }
        assert!(check_partition_column(&Field::new("", DataType::Utf8, true), "Parquet").is_err());
    }
}
