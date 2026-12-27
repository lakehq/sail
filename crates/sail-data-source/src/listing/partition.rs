// SPDX-License-Identifier: Apache-2.0

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::fmt::Write;
use std::num::NonZeroU8;
use std::sync::{Arc, LazyLock};

use arrow::datatypes::{Date32Type, Decimal128Type, Decimal256Type, DecimalType, i256};
use arrow_schema::{DataType, Field, FieldRef, IntervalUnit, Schema, SchemaRef, TimeUnit};
use bigdecimal::{BigDecimal, RoundingMode, ToPrimitive, Zero};
use chrono::NaiveDate;
use datafusion::catalog::Session;
use datafusion_common::{
    Result, ScalarValue, internal_datafusion_err, plan_datafusion_err, plan_err,
};
use datafusion_datasource::ListingTableUrl;
use icu_properties::CodePointMapData;
use icu_properties::props::GeneralCategory;
use object_store::path::Path;
use regex::Regex;
use sail_common::spec;
use sail_common::utils::hive_partition::{DEFAULT_PARTITION_NAME, unescape_path_name};
use sail_common::utils::string::spark_case_insensitive_name_eq;
use sail_common_datafusion::datasource::OptionLayer;
use sail_common_datafusion::session::config::SessionConfigService;
use sail_common_datafusion::session::time_zone::{session_time_zone, spark_session_time_zone};
use sail_common_datafusion::utils::datetime::{SparkZone, arrow_timezone_label};
use sail_function::scalar::conversion::cast_string_to_int32::parse_spark_legacy_string_to_i64;
use sail_function::scalar::datetime::date::Date;
use sail_function::scalar::datetime::timestamp::TimestampParser;
use sail_function::scalar::datetime::utils::parse_time_nanoseconds;
use sail_sql_analyzer::literal::interval::{IntervalValue, parse_interval_with_qualifier};
use sail_sql_analyzer::parser::parse_date;

use crate::url::{ListingReadPath, resolve_base_directory_url};

#[derive(Debug)]
pub(super) struct BasePathOptions {
    roots: HashSet<String>,
    case_sensitive: bool,
    timestamp_type: Option<DataType>,
    supports_time: bool,
    validate: bool,
    ansi: bool,
    ignore_invalid_paths: bool,
    value_time_zone: Option<String>,
    local_timestamp_parser: TimestampParser,
}

impl BasePathOptions {
    fn timestamp_parser(&self, ty: &DataType) -> &TimestampParser {
        if matches!(ty, DataType::Timestamp(_, Some(_))) {
            &self.local_timestamp_parser
        } else {
            &TimestampParser::Ntz
        }
    }
}

pub(super) fn read_option<'a>(options: &'a [OptionLayer], name: &str) -> Option<&'a str> {
    let property = format!("option.{name}");
    options.iter().rev().find_map(|layer| {
        let (items, key) = match layer {
            OptionLayer::OptionList { items } => (items, name),
            OptionLayer::TablePropertyList { items } => (items, property.as_str()),
            _ => return None,
        };
        items
            .iter()
            .rev()
            .find_map(|(k, v)| k.eq_ignore_ascii_case(key).then_some(v.as_str()))
    })
}

pub(super) fn boolean_option(key: &str, value: Option<&str>, default: bool) -> Result<bool> {
    match value {
        None => Ok(default),
        Some(v) if v.eq_ignore_ascii_case("true") => Ok(true),
        Some(v) if v.eq_ignore_ascii_case("false") => Ok(false),
        Some(v) => plan_err!("expected a boolean for {key}, got {v}"),
    }
}

pub(super) fn resolve_base_path(
    ctx: &dyn Session,
    case_sensitive: bool,
    options: &[OptionLayer],
    urls: &[Vec<ListingReadPath>],
    path: Option<&str>,
) -> Result<BasePathOptions> {
    let roots = if let Some(path) = path {
        let url = resolve_base_directory_url(path)?;
        if url.scheme() == "file" && !url.to_file_path().is_ok_and(|p| p.is_dir()) {
            return plan_err!("Option 'basePath' must be an existing directory: {path}");
        }
        let base = ListingTableUrl::try_new(url, None)?;
        for root in urls.iter().flatten() {
            let url = &root.url;
            if base.object_store() != url.object_store()
                || !url.prefix().prefix_matches(base.prefix())
            {
                return plan_err!("Wrong basePath {path} for the root path: {url}");
            }
            if base.prefix() == url.prefix() && !url.is_collection() {
                return plan_err!("Option 'basePath' must be a directory: {path}");
            }
        }
        HashSet::from([qualified_partition_path(&base, base.prefix().as_ref())])
    } else {
        // Spark stops partition discovery at any input directory or parent of an input file.
        urls.iter()
            .flatten()
            .map(|root| {
                let url = &root.url;
                let path = url.prefix().as_ref();
                let directory = if url.is_collection() {
                    path
                } else {
                    parent_and_name(path).0
                };
                qualified_partition_path(url, directory)
            })
            .collect()
    };
    let service = ctx.config().get_extension::<SessionConfigService>();
    let option = |key| {
        service
            .as_ref()
            .map(|s| s.get_option(key))
            .transpose()
            .map(Option::flatten)
    };
    let boolean = |key| boolean_option(key, option(key)?.as_deref(), true);
    let infer = boolean("spark.sql.sources.partitionColumnTypeInference.enabled")?;
    let ignore_invalid_paths = match read_option(options, "ignoreInvalidPartitionPaths") {
        Some(v) => boolean_option("ignoreInvalidPartitionPaths", Some(v), false)?,
        None => {
            let key = "spark.sql.files.ignoreInvalidPartitionPaths";
            boolean_option(key, option(key)?.as_deref(), false)?
        }
    };
    let ntz =
        option("spark.sql.timestampType")?.is_some_and(|v| v.eq_ignore_ascii_case("TIMESTAMP_NTZ"));
    let explicit_time_zone = read_option(options, "timeZone");
    let has_explicit_session_zone =
        explicit_time_zone.is_some() || spark_session_time_zone(ctx.config_options()).is_some();
    let session_zone = session_time_zone(ctx.config_options()).unwrap_or("UTC");
    let timezone = explicit_time_zone.unwrap_or(session_zone);
    SparkZone::parse(timezone)?;
    let timestamp_type = DataType::Timestamp(
        TimeUnit::Microsecond,
        (!ntz).then(|| Arc::from(arrow_timezone_label(session_zone).as_ref())),
    );
    Ok(BasePathOptions {
        roots,
        case_sensitive,
        timestamp_type: infer.then_some(timestamp_type),
        // Spark 4.1 introduced TIME partition discovery. It infers TIME even when
        // the SQL syntax for declaring a TIME column is disabled.
        supports_time: service.is_none() || option("spark.sql.timeType.enabled")?.is_some(),
        validate: boolean("spark.sql.sources.validatePartitionColumns")?,
        ansi: boolean("spark.sql.ansi.enabled")?,
        value_time_zone: has_explicit_session_zone.then(|| timezone.to_owned()),
        local_timestamp_parser: TimestampParser::Ltz {
            default_timezone: timezone.to_owned(),
        },
        ignore_invalid_paths,
    })
}

pub(super) fn resolve_partition_read_options(
    ctx: &dyn Session,
    explicit_time_zone: Option<&str>,
) -> Result<BasePathOptions> {
    let option_layer = explicit_time_zone.map(|tz| OptionLayer::OptionList {
        items: vec![("timeZone".to_string(), tz.to_string())],
    });
    let options = option_layer.as_slice();
    resolve_base_path(ctx, true, options, &[], None)
}

fn directory_names_match(a: &str, b: &str, case_sensitive: bool) -> bool {
    a == b || (!case_sensitive && a.to_lowercase() == b.to_lowercase())
}

pub(super) fn schema_names_match(a: &str, b: &str, case_sensitive: bool) -> bool {
    a == b || (!case_sensitive && spark_case_insensitive_name_eq(a, b))
}

fn parent_and_name(path: &str) -> (&str, &str) {
    path.rsplit_once('/').unwrap_or(("", path))
}

/// Object store paths exclude the scheme and authority. Spark compares qualified directories.
pub(super) fn qualified_partition_path(root: &ListingTableUrl, directory: &str) -> String {
    format!(
        "{}/{directory}",
        &root.get_url()[..url::Position::BeforePath]
    )
}

struct PartitionPath<'a> {
    base: &'a str,
    columns: Vec<(Cow<'a, str>, &'a str)>,
}

/// Hive columns in a URL glob may be separated by ordinary directory components.
pub(super) fn url_partition_columns<'a>(
    root: &ListingTableUrl,
    file: &'a Path,
) -> Result<Vec<(Cow<'a, str>, &'a str)>> {
    let parts = root.strip_prefix(file).ok_or_else(|| {
        internal_datafusion_err!("file {file} is outside the partition discovery root {root}")
    })?;
    let mut directories = parts.collect::<Vec<_>>();
    directories.pop();
    let mut columns = Vec::new();
    for (name, value) in directories
        .into_iter()
        .filter_map(|part| part.split_once('='))
    {
        if name.is_empty() || value.is_empty() {
            return plan_err!("Empty partition column name or value in {file}");
        }
        columns.push((unescape_path_name(name), value));
    }
    Ok(columns)
}

fn partition_path<'a>(
    root: &ListingTableUrl,
    file: &'a Path,
    options: Option<&BasePathOptions>,
) -> Result<Option<PartitionPath<'a>>> {
    let Some(options) = options else {
        let columns = url_partition_columns(root, file)?;
        return Ok(Some(PartitionPath { base: "", columns }));
    };

    let directory = parent_and_name(file.as_ref()).0;
    let mut base = directory;
    let mut columns = Vec::new();
    while !base.is_empty() {
        let (parent, part) = parent_and_name(base);
        if part.eq_ignore_ascii_case("_temporary") {
            return Ok(None);
        }
        if options
            .roots
            .contains(&qualified_partition_path(root, base))
        {
            break;
        }
        if let Some((name, value)) = part.split_once('=') {
            if name.is_empty() || value.is_empty() {
                return plan_err!("Empty partition column name or value in {file}: {part}");
            }
            columns.push((unescape_path_name(name), value));
        } else if !columns.is_empty() {
            break;
        }
        base = parent;
    }
    columns.reverse();
    Ok(Some(PartitionPath {
        base: if columns.is_empty() { directory } else { base },
        columns,
    }))
}

fn java_float<F>(value: &str) -> Option<F>
where
    F: std::str::FromStr
        + std::ops::Neg<Output = F>
        + lexical_core::FromLexicalWithOptions<Options = lexical_core::ParseFloatOptions>,
{
    // Java floating-point parsers accept ASCII whitespace, numeric suffixes, and C99 hex floats.
    let value = value.trim_matches(|c| c <= ' ');
    let unsigned = value.trim_prefix(['+', '-']);
    let number = match unsigned {
        "Infinity" | "NaN" => unsigned.parse::<F>().ok()?,
        _ => {
            let literal = unsigned.trim_suffix(['d', 'D', 'f', 'F']);
            if let Some(hex) = literal
                .strip_prefix("0x")
                .or_else(|| literal.strip_prefix("0X"))
            {
                hex_float::<F>(hex)?
            } else {
                if !literal.starts_with(|c: char| c.is_ascii_digit() || c == '.') {
                    return None;
                }
                literal.parse().ok()?
            }
        }
    };
    Some(if value.starts_with('-') {
        -number
    } else {
        number
    })
}

fn hex_float<F: lexical_core::FromLexicalWithOptions<Options = lexical_core::ParseFloatOptions>>(
    hex: &str,
) -> Option<F> {
    // A Java hex float uses a binary exponent. Express its significand in binary too,
    // so lexical can round the entire value once, including subnormal values.
    const FORMAT: u128 = lexical_core::NumberFormatBuilder::new()
        .mantissa_radix(2)
        .exponent_radix(NonZeroU8::new(10))
        .required_exponent_notation(true)
        .no_special(true)
        .build_strict();
    let (significand, exponent) = hex.split_once(['p', 'P'])?;
    let mut binary = String::new();
    for c in significand.chars() {
        if c == '.' {
            binary.push('.');
        } else {
            write!(binary, "{:04b}", c.to_digit(16)?).ok()?;
        }
    }
    binary.push('p');
    binary.push_str(exponent);
    lexical_core::parse_with_options::<F, FORMAT>(
        binary.as_bytes(),
        &lexical_core::parse_float_options::HEX_FLOAT,
    )
    .ok()
}

// Spark uses yyyy-MM-dd and yyyy-MM-dd HH:mm:ss[.S] during partition inference.
#[expect(clippy::expect_used)]
static PARTITION_DATETIME: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^(?:[0-9]{4}|-[0-9]{4,}|\+[0-9]{5,})-[0-9]{2}-[0-9]{2}(?: [0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9])?)?$")
        .expect("valid partition datetime pattern")
});

// Spark infers TIME using HH:mm:ss[.SSSSSS].
#[expect(clippy::expect_used)]
static PARTITION_TIME: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^(?:[01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9](?:\.[0-9]{1,6})?$")
        .expect("valid partition time pattern")
});

// Java integer and BigDecimal parsers read UTF-16 code units. Each BMP decimal
// digit range consists of ten consecutive characters starting with zero.
static DECIMAL_DIGIT_RANGES: LazyLock<Vec<std::ops::RangeInclusive<u32>>> = LazyLock::new(|| {
    CodePointMapData::<GeneralCategory>::new()
        .iter_ranges_for_value(GeneralCategory::DecimalNumber)
        .take_while(|range| *range.start() <= u32::from(u16::MAX))
        .collect()
});

fn normalize_decimal_digits(value: &str) -> Cow<'_, str> {
    if value.is_ascii() {
        return Cow::Borrowed(value);
    }
    Cow::Owned(
        value
            .chars()
            .map(|c| {
                let code = u32::from(c);
                let index = DECIMAL_DIGIT_RANGES.partition_point(|range| *range.end() < code);
                match DECIMAL_DIGIT_RANGES.get(index) {
                    Some(range) if range.contains(&code) => {
                        char::from(b'0' + (code - range.start()) as u8)
                    }
                    _ => c,
                }
            })
            .collect(),
    )
}

// Spark first constructs a decimal literal, whose precision and scale must fit Decimal128.
fn partition_decimal(value: &str) -> Option<ScalarValue> {
    // Rust BigDecimal also accepts underscores in numeric literals.
    if value.contains('_') {
        return None;
    }
    let decimal = value.parse::<BigDecimal>().ok()?;
    let scale = decimal.fractional_digit_count();
    let precision = if scale < 0 {
        decimal.digits().checked_add(scale.unsigned_abs())?
    } else {
        decimal.digits().max(scale as u64)
    };
    if precision > 38 {
        return None;
    }
    let scale = scale.max(0);
    let (unscaled, _) = decimal.with_scale(scale).into_bigint_and_exponent();
    Some(ScalarValue::Decimal128(
        Some(unscaled.to_i128()?),
        precision as u8,
        scale as i8,
    ))
}

fn infer_partition_type(
    current: &DataType,
    value: &str,
    timestamp_type: &DataType,
    supports_time: bool,
    timestamp_parser: &TimestampParser,
) -> DataType {
    let normalized = normalize_decimal_digits(value);
    let inferred = if normalized.parse::<i32>().is_ok() {
        DataType::Int32
    } else if normalized.parse::<i64>().is_ok() {
        DataType::Int64
    } else if let Some(decimal @ ScalarValue::Decimal128(_, _, 0)) = partition_decimal(&normalized)
    {
        decimal.data_type()
    } else if java_float::<f64>(value).is_some() {
        DataType::Float64
    } else if PARTITION_DATETIME.is_match(value) && value.parse::<NaiveDate>().is_ok() {
        DataType::Date32
    } else {
        let value = unescape_path_name(value);
        if PARTITION_DATETIME.is_match(&value)
            && value.contains(' ')
            && timestamp_parser.parse_unformatted(&value).is_ok()
        {
            timestamp_type.clone()
        } else if supports_time && PARTITION_TIME.is_match(&value) {
            DataType::Time64(TimeUnit::Microsecond)
        } else {
            DataType::Utf8
        }
    };
    merge_partition_types(current, &inferred, timestamp_type)
}

fn merge_partition_types(
    current: &DataType,
    incoming: &DataType,
    timestamp_type: &DataType,
) -> DataType {
    match (current, incoming) {
        (DataType::Null, other) | (other, DataType::Null) => other.clone(),
        (a, b) if a == b => a.clone(),
        (DataType::Int32, DataType::Int64) | (DataType::Int64, DataType::Int32) => DataType::Int64,
        (DataType::Int32, DataType::Float64) | (DataType::Float64, DataType::Int32) => {
            DataType::Float64
        }
        (DataType::Decimal128(a, 0), DataType::Decimal128(b, 0)) => {
            DataType::Decimal128(*a.max(b), 0)
        }
        (DataType::Decimal128(p, 0), DataType::Int32)
        | (DataType::Int32, DataType::Decimal128(p, 0)) => DataType::Decimal128((*p).max(10), 0),
        (DataType::Decimal128(p, 0), DataType::Int64)
        | (DataType::Int64, DataType::Decimal128(p, 0)) => DataType::Decimal128((*p).max(20), 0),
        (DataType::Date32, DataType::Timestamp(..))
        | (DataType::Timestamp(..), DataType::Date32) => timestamp_type.clone(),
        _ => DataType::Utf8,
    }
}

/// Typed partition values indexed by the leaf directory of each file.
pub type BasePathPartitions = HashMap<String, Vec<ScalarValue>>;

#[derive(Default)]
pub(super) struct PartitionDiscovery {
    columns: Option<Vec<(String, DataType)>>,
    base: Option<String>,
    conflicting_bases: bool,
    directories: HashMap<String, Vec<String>>,
}

impl PartitionDiscovery {
    pub(super) fn observe(
        &mut self,
        root: &ListingTableUrl,
        file: &Path,
        options: Option<&BasePathOptions>,
    ) -> Result<bool> {
        let directory =
            options.map(|_| qualified_partition_path(root, parent_and_name(file.as_ref()).0));
        if let Some(values) = directory.as_ref().and_then(|dir| self.directories.get(dir)) {
            return Ok(!values.is_empty());
        }
        let Some(path) = partition_path(root, file, options)? else {
            return Ok(false);
        };
        let parts = path.columns;
        if let Some(options) = options {
            let base = qualified_partition_path(root, path.base);
            self.conflicting_bases |= !options.ignore_invalid_paths
                && self
                    .base
                    .as_ref()
                    .is_some_and(|b| !directory_names_match(b, &base, false));
            self.base.get_or_insert(base);
            if let Some(directory) = directory {
                self.directories.insert(
                    directory,
                    parts.iter().map(|(_, value)| (*value).to_owned()).collect(),
                );
            }
            if parts.is_empty() {
                return Ok(false);
            }
        }
        let columns = self.columns.get_or_insert_with(|| {
            parts
                .iter()
                .map(|(key, _)| (key.to_string(), DataType::Null))
                .collect()
        });
        let case_sensitive = options.is_none_or(|o| o.case_sensitive);
        if columns.len() != parts.len()
            || columns
                .iter()
                .zip(&parts)
                .any(|((key, _), (name, _))| !directory_names_match(key, name, case_sensitive))
        {
            return plan_err!("found mixed partition columns at {file}: {columns:?} and {parts:?}");
        }
        for ((_, ty), (_, value)) in columns.iter_mut().zip(parts) {
            if *ty == DataType::Utf8 || (options.is_some() && value == DEFAULT_PARTITION_NAME) {
                continue;
            }
            *ty = if let Some(options) = options
                && let Some(timestamp_type) = &options.timestamp_type
            {
                infer_partition_type(
                    ty,
                    value,
                    timestamp_type,
                    options.supports_time,
                    options.timestamp_parser(timestamp_type),
                )
            } else {
                DataType::Utf8
            };
        }
        Ok(true)
    }

    pub(super) fn merge(&mut self, other: Self, options: Option<&BasePathOptions>) -> Result<()> {
        self.conflicting_bases |= other.conflicting_bases;
        if let Some(other_base) = other.base {
            if options.is_some_and(|o| !o.ignore_invalid_paths)
                && self
                    .base
                    .as_ref()
                    .is_some_and(|b| !directory_names_match(b, &other_base, false))
            {
                self.conflicting_bases = true;
            }
            self.base.get_or_insert(other_base);
        }
        self.directories.extend(other.directories);
        let Some(other_columns) = other.columns else {
            return Ok(());
        };
        let Some(columns) = self.columns.as_mut() else {
            self.columns = Some(other_columns);
            return Ok(());
        };
        let case_sensitive = options.is_none_or(|o| o.case_sensitive);
        if columns.len() != other_columns.len()
            || columns
                .iter()
                .zip(&other_columns)
                .any(|((key, _), (name, _))| !directory_names_match(key, name, case_sensitive))
        {
            return plan_err!("found mixed partition columns: {columns:?} and {other_columns:?}");
        }
        let timestamp_type = options
            .and_then(|o| o.timestamp_type.as_ref())
            .cloned()
            .unwrap_or(DataType::Utf8);
        for ((_, ty), (_, other_ty)) in columns.iter_mut().zip(other_columns) {
            *ty = merge_partition_types(ty, &other_ty, &timestamp_type);
        }
        Ok(())
    }

    pub(super) fn has_partitions(&self) -> bool {
        self.columns
            .as_ref()
            .is_some_and(|columns| !columns.is_empty())
    }

    pub(super) fn fields(
        &self,
        options: Option<&BasePathOptions>,
        schema: Option<&Schema>,
    ) -> Result<Vec<FieldRef>> {
        if self.conflicting_bases && self.columns.is_some() {
            return plan_err!("Conflicting partition directory structures below basePath");
        }
        Ok(self
            .columns
            .iter()
            .flatten()
            .map(|(key, ty)| {
                // Spark looks up partition name and type overrides using lowercased directory keys.
                if let Some((options, schema)) = options.zip(schema)
                    && let Some(field) = schema.fields().iter().find(|field| {
                        directory_names_match(key, field.name(), options.case_sensitive)
                    })
                {
                    return Arc::new(field.as_ref().clone().with_nullable(true));
                }
                Arc::new(Field::new(key, ty.clone(), options.is_some()))
            })
            .collect())
    }

    pub(super) fn resolve_values(
        self,
        options: &BasePathOptions,
        fields: &[FieldRef],
    ) -> Result<BasePathPartitions> {
        self.directories
            .into_iter()
            .filter(|(_, values)| !values.is_empty())
            .map(|(directory, values)| {
                let values = fields
                    .iter()
                    .zip(values)
                    .map(|(field, value)| cast_partition_value(options, &value, field))
                    .collect::<Result<_>>()?;
                Ok((directory, values))
            })
            .collect()
    }
}

fn truncate_time_nanos_for_field(nanos: i64, field: &Field) -> i64 {
    match sail_common_datafusion::metadata::field_time_precision(field) {
        Some(p) if p < 9 => 10_i64
            .checked_pow(u32::from(9 - p))
            .and_then(|scale| nanos.checked_div(scale).and_then(|q| q.checked_mul(scale)))
            .unwrap_or(nanos),
        _ => nanos,
    }
}

/// Cast a raw catalog value without interpreting file-path escapes.
pub fn cast_catalog_partition_value(
    value: String,
    ty: &DataType,
    ansi: bool,
    session_timezone: &str,
) -> Result<ScalarValue> {
    cast_catalog_partition_value_for_field(
        value,
        &Field::new("", ty.clone(), true),
        ansi,
        session_timezone,
    )
}

/// Cast a raw catalog value according to `field` (preserving `TIME(p)` fractional-second
/// truncation) without interpreting file-path escapes.
pub fn cast_catalog_partition_value_for_field(
    value: String,
    field: &Field,
    ansi: bool,
    session_timezone: &str,
) -> Result<ScalarValue> {
    let ty = field.data_type();
    if value == DEFAULT_PARTITION_NAME {
        return ScalarValue::try_from(ty);
    }
    let narrow_signed_int = |integer: i64| -> Result<ScalarValue> {
        match ty {
            DataType::Int8 => i8::try_from(integer)
                .map(|v| ScalarValue::Int8(Some(v)))
                .map_err(|_| plan_datafusion_err!("integer partition value out of range: {value}")),
            DataType::Int16 => i16::try_from(integer)
                .map(|v| ScalarValue::Int16(Some(v)))
                .map_err(|_| plan_datafusion_err!("integer partition value out of range: {value}")),
            DataType::Int32 => i32::try_from(integer)
                .map(|v| ScalarValue::Int32(Some(v)))
                .map_err(|_| plan_datafusion_err!("integer partition value out of range: {value}")),
            DataType::Int64 => Ok(ScalarValue::Int64(Some(integer))),
            _ => ScalarValue::Int64(Some(integer)).cast_to(ty),
        }
    };
    let scalar = match ty {
        DataType::Date32 => Date::string_to_date32(&value, !ansi).map(ScalarValue::Date32),
        DataType::Timestamp(_, tz) => {
            let parser = match tz {
                Some(_) => TimestampParser::Ltz {
                    default_timezone: session_timezone.to_string(),
                },
                None => TimestampParser::Ntz,
            };
            parser.parse_unformatted(&value).and_then(|micros| {
                ScalarValue::TimestampMicrosecond(Some(micros), tz.clone()).cast_to(ty)
            })
        }
        DataType::Time32(_) | DataType::Time64(_) => parse_time_nanoseconds(&value)
            .ok_or_else(|| plan_datafusion_err!("invalid time partition value: {value}"))
            .and_then(|nanos| {
                let nanos = truncate_time_nanos_for_field(nanos, field);
                ScalarValue::Time64Nanosecond(Some(nanos)).cast_to(ty)
            }),
        ty if ty.is_signed_integer() && !ansi => match parse_spark_legacy_string_to_i64(&value) {
            Some(integer) => narrow_signed_int(integer),
            None => ScalarValue::try_from(ty),
        },
        ty if ty.is_signed_integer() => {
            let integer = value
                .trim_matches(|c: char| c == ' ' || c.is_ascii_control())
                .parse::<i64>()
                .map_err(|_| plan_datafusion_err!("invalid integer partition value: {value}"))?;
            narrow_signed_int(integer)
        }
        DataType::Boolean => match value
            .trim_matches(|c: char| c == ' ' || c.is_ascii_control())
            .to_ascii_lowercase()
            .as_str()
        {
            "t" | "true" | "y" | "yes" | "1" => Ok(ScalarValue::Boolean(Some(true))),
            "f" | "false" | "n" | "no" | "0" => Ok(ScalarValue::Boolean(Some(false))),
            _ => Err(plan_datafusion_err!(
                "invalid boolean partition value: {value}"
            )),
        },
        DataType::Decimal32(precision, scale)
        | DataType::Decimal64(precision, scale)
        | DataType::Decimal128(precision, scale)
        | DataType::Decimal256(precision, scale) => {
            catalog_decimal(&value, *precision, *scale).and_then(|v| v.cast_to(ty))
        }
        DataType::Float32 => java_float::<f32>(catalog_float_literal(&value))
            .map(|v| ScalarValue::Float32(Some(v)))
            .ok_or_else(|| plan_datafusion_err!("invalid float partition value: {value}")),
        DataType::Float64 => java_float::<f64>(catalog_float_literal(&value))
            .map(|v| ScalarValue::Float64(Some(v)))
            .ok_or_else(|| plan_datafusion_err!("invalid double partition value: {value}")),
        DataType::Binary | DataType::BinaryView | DataType::LargeBinary => {
            ScalarValue::Binary(Some(value.into_bytes())).cast_to(ty)
        }
        ty if ty.is_string() => ScalarValue::Utf8(Some(value)).cast_to(ty),
        _ => ScalarValue::try_from_string(value, ty),
    };
    match scalar {
        Err(_) if !ansi => ScalarValue::try_from(ty),
        result => result,
    }
}

fn interval_partition_qualifier(field: &Field) -> Result<spec::SparkIntervalMetadata> {
    match field.metadata().get(spec::SAIL_SPARK_INTERVAL_METADATA_KEY) {
        Some(metadata) => spec::SparkIntervalMetadata::from_json(metadata)
            .map_err(|e| plan_datafusion_err!("{e}")),
        None if matches!(field.data_type(), DataType::Duration(_)) => {
            Ok(spec::SparkIntervalMetadata::DayTime {
                start_field: spec::DayTimeIntervalField::Day,
                end_field: spec::DayTimeIntervalField::Second,
            })
        }
        None => Ok(spec::SparkIntervalMetadata::YearMonth {
            start_field: spec::YearMonthIntervalField::Year,
            end_field: spec::YearMonthIntervalField::Month,
        }),
    }
}

fn parse_interval_partition_value(
    value: &str,
    qualifier: spec::SparkIntervalMetadata,
) -> Result<ScalarValue> {
    match parse_interval_with_qualifier(value, qualifier) {
        Ok(IntervalValue::YearMonth { months, .. }) => {
            Ok(ScalarValue::IntervalYearMonth(Some(months)))
        }
        Ok(IntervalValue::Microsecond { microseconds, .. }) => {
            Ok(ScalarValue::DurationMicrosecond(Some(microseconds)))
        }
        Err(e) => plan_err!("invalid interval partition value {value}: {e}"),
        _ => plan_err!("unexpected interval partition value: {value}"),
    }
}

/// Spark interval casts have stricter lexical rules than SQL literals and directory values.
pub fn cast_interval_partition_value(value: &str, field: &Field) -> Result<ScalarValue> {
    use spec::DayTimeIntervalField::{Day, Hour, Minute, Second};

    #[expect(clippy::expect_used)]
    static LITERAL: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(concat!(
            r"(?i-u)^INTERVAL\s+[+-]?'([+0-9.: -]+)'\s+(?:YEAR|MONTH|DAY|HOUR|MINUTE|SECOND)",
            r"(?:\s+TO\s+(?:MONTH|HOUR|MINUTE|SECOND))?$",
        ))
        .expect("valid interval literal pattern")
    });
    #[expect(clippy::expect_used)]
    static YEAR_MONTH: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"^[+-]?[0-9]+(?:-[0-9]+)?$").expect("valid year-month pattern")
    });
    #[expect(clippy::expect_used)]
    static DAY_TIME: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"^[+-]?([0-9]{1,13})(?: [0-9]{1,2})?(?::[0-9]{1,2}){0,2}(?:\.[0-9]{1,9})?$")
            .expect("valid day-time pattern")
    });

    let qualifier = interval_partition_qualifier(field)?;
    let value = value.trim_matches(|c: char| c == ' ' || c.is_ascii_control());
    let body = LITERAL
        .captures(value)
        .and_then(|c| c.get(1))
        .map_or(value, |m| m.as_str());
    // The qualified parser below checks the exact units, field count and numeric ranges.
    let valid = match qualifier {
        spec::SparkIntervalMetadata::YearMonth { .. } => YEAR_MONTH.is_match(body),
        spec::SparkIntervalMetadata::DayTime { start_field, .. } => {
            let limit = match start_field {
                Day => 9,
                Hour => 10,
                Minute => 12,
                Second => 13,
            };
            DAY_TIME.captures(body).is_some_and(|c| c[1].len() <= limit)
        }
    };
    if !valid {
        return plan_err!("invalid interval partition value: {value}");
    }
    parse_interval_partition_value(value, qualifier)
}

// Spark also accepts case-insensitive special values in casts from strings.
fn catalog_float_literal(value: &str) -> &str {
    let value = value.trim_matches(|c| c <= ' ');
    match value.to_ascii_lowercase().as_str() {
        "inf" | "+inf" | "infinity" | "+infinity" => "Infinity",
        "-inf" | "-infinity" => "-Infinity",
        "nan" => "NaN",
        _ => value,
    }
}

#[expect(clippy::expect_used)]
static CATALOG_DECIMAL: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE]([+-]?[0-9]+))?$")
        .expect("valid decimal pattern")
});

fn catalog_decimal(value: &str, precision: u8, scale: i8) -> Result<ScalarValue> {
    let invalid =
        || plan_datafusion_err!("invalid DECIMAL({precision},{scale}) partition value: {value}");
    // Java BigDecimal bounds the exponent and the resulting scale to signed 32-bit integers.
    let literal = normalize_decimal_digits(value.trim_matches(|c| c <= ' '));
    let captures = CATALOG_DECIMAL.captures(&literal).ok_or_else(invalid)?;
    if let Some(exponent) = captures.get(1) {
        exponent.as_str().parse::<i32>().map_err(|_| invalid())?;
    }
    let decimal = literal.parse::<BigDecimal>().map_err(|_| invalid())?;
    i32::try_from(decimal.fractional_digit_count()).map_err(|_| invalid())?;
    let digits_before_point =
        i128::from(decimal.digits()) - i128::from(decimal.fractional_digit_count());
    // Bound exponent expansion before rounding a scientific-notation value to the target scale.
    let unscaled = if decimal.is_zero() || digits_before_point < -i128::from(scale) {
        Zero::zero()
    } else if digits_before_point > i128::from(precision) - i128::from(scale) {
        return Err(invalid());
    } else {
        decimal
            .with_scale_round(i64::from(scale), RoundingMode::HalfUp)
            .into_bigint_and_exponent()
            .0
    };
    if precision > Decimal128Type::MAX_PRECISION {
        let unscaled = unscaled
            .to_string()
            .parse::<i256>()
            .map_err(|_| invalid())?;
        Decimal256Type::validate_decimal_precision(unscaled, precision, scale)?;
        return Ok(ScalarValue::Decimal256(Some(unscaled), precision, scale));
    }
    let unscaled = unscaled.to_i128().ok_or_else(invalid)?;
    Decimal128Type::validate_decimal_precision(unscaled, precision, scale)?;
    Ok(ScalarValue::Decimal128(Some(unscaled), precision, scale))
}

fn cast_partition_value(
    options: &BasePathOptions,
    value: &str,
    field: &Field,
) -> Result<ScalarValue> {
    cast_partition_value_with_null_name(options, value, field, DEFAULT_PARTITION_NAME)
}

pub(super) fn cast_partition_value_with_null_name(
    options: &BasePathOptions,
    value: &str,
    field: &Field,
    null_partition_name: &str,
) -> Result<ScalarValue> {
    if value.is_empty() {
        return plan_err!("Empty partition column value for {}", field.name());
    }
    let ty = field.data_type();
    if value == null_partition_name || *ty == DataType::Null {
        return ScalarValue::try_from(ty);
    }
    let result = parse_partition_value(value, field, options.value_time_zone.as_deref());
    match result {
        Err(_)
            if !options.validate
                || (!options.ansi
                    && matches!(
                        ty,
                        DataType::Date32
                            | DataType::Date64
                            | DataType::Timestamp(_, _)
                            | DataType::Time32(_)
                            | DataType::Time64(_)
                    )) =>
        {
            ScalarValue::try_from(ty)
        }
        result => result,
    }
}

fn sub_microsecond_nanos(unescaped: &str) -> i64 {
    let Some((_, tail)) = unescaped.split_once('.') else {
        return 0;
    };
    let len = tail.bytes().take_while(u8::is_ascii_digit).take(9).count();
    let Some(digits) = tail.as_bytes().get(..len) else {
        return 0;
    };
    if digits.len() <= 6 {
        return 0;
    }
    let mut sub: i64 = 0;
    for idx in 6..9 {
        sub = sub * 10 + i64::from(digits.get(idx).map_or(0, |b| b - b'0'));
    }
    sub
}

/// The partition writer can emit more days than fit in a Spark microsecond interval.
fn canonical_day_time_nanos(value: &str) -> Option<i128> {
    #[expect(clippy::expect_used)]
    static CANONICAL: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"^INTERVAL '(-?)([0-9]+) ([0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,9})?)' DAY TO SECOND$")
            .expect("valid day-time partition pattern")
    });
    let (_, [sign, days, clock]) = CANONICAL.captures(value)?.extract();
    let magnitude = days.parse::<u64>().ok()?;
    let clock = parse_time_nanoseconds(clock)?;
    let nanos = i128::from(magnitude) * 86_400_000_000_000 + i128::from(clock);
    Some(if sign == "-" { -nanos } else { nanos })
}

fn is_negative_interval_literal(unescaped: &str) -> bool {
    let trimmed = unescaped.trim();
    let outer_neg = trimmed.starts_with('-');
    let inner_neg = trimmed
        .split_once('\'')
        .is_some_and(|(_, rest)| rest.trim_start().starts_with('-'));
    outer_neg ^ inner_neg
}

pub fn parse_partition_value(
    value: &str,
    field: &Field,
    time_zone: Option<&str>,
) -> Result<ScalarValue> {
    let ty = field.data_type();
    match ty {
        DataType::Dictionary(key, inner) => {
            let inner = field.clone().with_data_type(inner.as_ref().clone());
            let value = parse_partition_value(value, &inner, time_zone)?;
            return Ok(ScalarValue::Dictionary(key.clone(), Box::new(value)));
        }
        DataType::RunEndEncoded(ends, values) => {
            let mut inner = field.clone().with_data_type(values.data_type().clone());
            for (k, v) in values.metadata() {
                if !inner.metadata().contains_key(k) {
                    inner.metadata_mut().insert(k.clone(), v.clone());
                }
            }
            let value = parse_partition_value(value, &inner, time_zone)?;
            return Ok(ScalarValue::RunEndEncoded(
                Arc::clone(ends),
                Arc::clone(values),
                Box::new(value),
            ));
        }
        _ => {}
    }
    if matches!(
        ty,
        DataType::Binary
            | DataType::BinaryView
            | DataType::LargeBinary
            | DataType::FixedSizeBinary(_)
    ) {
        let bytes = if matches!(ty, DataType::FixedSizeBinary(_)) {
            // Fixed-size keys written by Sail retain their original byte width.
            unescape_path_name(value).as_bytes().to_vec()
        } else {
            // Spark uses the directory token verbatim for BINARY.
            value.as_bytes().to_vec()
        };
        return ScalarValue::Binary(Some(bytes)).cast_to(ty);
    }
    // Spark parses numeric, date and boolean keys as written.
    let text = if ty.is_numeric()
        || matches!(ty, DataType::Boolean | DataType::Date32 | DataType::Date64)
    {
        Cow::Borrowed(value)
    } else {
        unescape_path_name(value)
    };
    parse_text_partition_value(text, field, time_zone)
}

fn parse_text_partition_value(
    decoded: Cow<'_, str>,
    field: &Field,
    time_zone: Option<&str>,
) -> Result<ScalarValue> {
    let ty = field.data_type();
    let value = decoded.as_ref();
    match ty {
        DataType::Float16 | DataType::Float32 | DataType::Float64 => {
            // Spark parses FloatType directory values as doubles before narrowing.
            let number = java_float::<f64>(value).ok_or_else(|| {
                plan_datafusion_err!("invalid floating-point partition value: {value}")
            })?;
            ScalarValue::Float64(Some(number)).cast_to(ty)
        }
        DataType::Timestamp(unit, zone) => {
            let parser = match zone {
                Some(zone) => TimestampParser::Ltz {
                    default_timezone: time_zone.unwrap_or(zone).to_owned(),
                },
                None => TimestampParser::Ntz,
            };
            let micros = parser.parse_unformatted(value)?;
            if *unit == TimeUnit::Nanosecond {
                let nanos = i128::from(micros) * 1_000 + i128::from(sub_microsecond_nanos(value));
                let nanos = i64::try_from(nanos).map_err(|_| {
                    plan_datafusion_err!(
                        "timestamp partition value out of nanosecond range: {value}"
                    )
                })?;
                Ok(ScalarValue::TimestampNanosecond(Some(nanos), zone.clone()))
            } else {
                ScalarValue::TimestampMicrosecond(Some(micros), zone.clone()).cast_to(ty)
            }
        }
        DataType::Date32 | DataType::Date64 => {
            let invalid = || plan_datafusion_err!("invalid date partition value: {value}");
            let mut date = parse_date(value).map_err(|_| invalid())?;
            // Validate the month and day within a Gregorian 400-year cycle to cover
            // the entire Date32 range, including years outside chrono's date range.
            let era = i64::from(date.year.div_euclid(400));
            date.year = date.year.rem_euclid(400);
            let day = NaiveDate::try_from(date).map_err(|_| invalid())?;
            let days = era * 146_097 + i64::from(Date32Type::from_naive_date(day));
            let days = i32::try_from(days).map_err(|_| invalid())?;
            ScalarValue::Date32(Some(days)).cast_to(ty)
        }
        DataType::Boolean => boolean_option("boolean partition value", Some(value), false)
            .map(|v| ScalarValue::Boolean(Some(v))),
        DataType::Time32(_) | DataType::Time64(_) => {
            let nanos = parse_time_nanoseconds(value)
                .ok_or_else(|| plan_datafusion_err!("invalid time partition value: {value}"))?;
            let nanos = truncate_time_nanos_for_field(nanos, field);
            ScalarValue::Time64Nanosecond(Some(nanos)).cast_to(ty)
        }
        ty if ty.is_string() => ScalarValue::Utf8(Some(decoded.into_owned())).cast_to(ty),
        DataType::Int8 | DataType::Int16 | DataType::Int32 => {
            // Released Spark versions parse an Int and narrow it for byte and short partitions.
            let integer = normalize_decimal_digits(value)
                .parse::<i32>()
                .map_err(|_| plan_datafusion_err!("invalid integer partition value: {value}"))?;
            Ok(match ty {
                DataType::Int8 => ScalarValue::Int8(Some(integer as i8)),
                DataType::Int16 => ScalarValue::Int16(Some(integer as i16)),
                _ => ScalarValue::Int32(Some(integer)),
            })
        }
        DataType::Int64 => normalize_decimal_digits(value)
            .parse::<i64>()
            .map(|v| ScalarValue::Int64(Some(v)))
            .map_err(|_| plan_datafusion_err!("invalid integer partition value: {value}")),
        DataType::Decimal32(_, s) | DataType::Decimal64(_, s) | DataType::Decimal128(_, s)
            if *s >= 0 =>
        {
            let literal = partition_decimal(&normalize_decimal_digits(value))
                .ok_or_else(|| plan_datafusion_err!("invalid decimal partition value: {value}"))?;
            // A representable literal that overflows the declared precision becomes null.
            literal.cast_to(ty).or_else(|_| ScalarValue::try_from(ty))
        }
        DataType::Interval(IntervalUnit::YearMonth) | DataType::Duration(TimeUnit::Microsecond) => {
            parse_interval_partition_value(value, interval_partition_qualifier(field)?)
        }
        DataType::Duration(_) | DataType::Interval(IntervalUnit::DayTime) => {
            let qualifier = spec::SparkIntervalMetadata::DayTime {
                start_field: spec::DayTimeIntervalField::Day,
                end_field: spec::DayTimeIntervalField::Second,
            };
            let nanos = canonical_day_time_nanos(value).or_else(|| {
                let IntervalValue::Microsecond { microseconds, .. } =
                    parse_interval_with_qualifier(value, qualifier).ok()?
                else {
                    return None;
                };
                let sub = i128::from(sub_microsecond_nanos(value));
                let sub = if is_negative_interval_literal(value) {
                    -sub
                } else {
                    sub
                };
                Some(i128::from(microseconds) * 1_000 + sub)
            });
            if let Some(nanos) = nanos {
                let out_of_range = |_| plan_datafusion_err!("interval outside {ty} range: {value}");
                return Ok(match ty {
                    DataType::Interval(IntervalUnit::DayTime) => {
                        let milliseconds = nanos / 1_000_000;
                        // Arrow stores days and milliseconds separately. At the day bounds
                        // the millisecond component can still hold the remaining whole days.
                        let days = (milliseconds / 86_400_000)
                            .clamp(i128::from(i32::MIN), i128::from(i32::MAX));
                        let remaining = milliseconds - days * 86_400_000;
                        ScalarValue::IntervalDayTime(Some(arrow::datatypes::IntervalDayTime::new(
                            days as i32,
                            remaining.try_into().map_err(out_of_range)?,
                        )))
                    }
                    DataType::Duration(TimeUnit::Second) => ScalarValue::DurationSecond(Some(
                        (nanos / 1_000_000_000).try_into().map_err(out_of_range)?,
                    )),
                    DataType::Duration(TimeUnit::Millisecond) => ScalarValue::DurationMillisecond(
                        Some((nanos / 1_000_000).try_into().map_err(out_of_range)?),
                    ),
                    DataType::Duration(TimeUnit::Nanosecond) => ScalarValue::DurationNanosecond(
                        Some(nanos.try_into().map_err(out_of_range)?),
                    ),
                    _ => return plan_err!("unexpected day-time partition type {ty}"),
                });
            }
            plan_err!("invalid day-time partition value: {value}")
        }
        DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64
        | DataType::Decimal32(_, _)
        | DataType::Decimal64(_, _)
        | DataType::Decimal128(_, _)
        | DataType::Decimal256(_, _)
        | DataType::Interval(IntervalUnit::MonthDayNano) => {
            ScalarValue::try_from_string(decoded.into_owned(), ty)
        }
        _ => plan_err!(
            "Unsupported partition type {ty} for {}: {value}",
            field.name()
        ),
    }
}

/// Partition values come from directories even when a file has a column with the same name.
/// A user schema may override the discovered type or omit the partition column altogether.
pub(super) fn split_discovered_partitions(
    schema: &Schema,
    partitions: Vec<FieldRef>,
    explicit_schema: bool,
    case_sensitive: bool,
    positional_schema: Option<&Schema>,
) -> (SchemaRef, Vec<FieldRef>, Option<Vec<String>>) {
    let partition_index = |name: &str| {
        partitions.iter().position(|field| {
            if explicit_schema {
                schema_names_match(name, field.name(), case_sensitive)
            } else {
                directory_names_match(name, field.name(), case_sensitive)
            }
        })
    };
    let mut file_fields = Vec::new();
    let mut output = Vec::new();
    for field in schema.fields() {
        if let Some(i) = partition_index(field.name()) {
            if !explicit_schema {
                // Keep an overlapping partition column at its inferred file position.
                output.push(partitions[i].name().clone());
            }
        } else {
            file_fields.push(Arc::clone(field));
            output.push(field.name().clone());
        }
    }
    for field in &partitions {
        if !output.contains(field.name()) {
            output.push(field.name().clone());
        }
    }

    // CSV and text readers need the physical width even for projected-away columns.
    // With an explicit schema CSV assigns the remaining data fields from the first slot.
    if let Some(physical) = positional_schema {
        let mut data = file_fields.into_iter();
        let mut physical_fields = Vec::new();
        for (i, field) in physical.fields().iter().enumerate() {
            if (explicit_schema || partition_index(field.name()).is_none())
                && let Some(field) = data.next()
            {
                physical_fields.push(field);
                continue;
            }
            let mut name = format!("__sail_file_field_{i}");
            while output.contains(&name) {
                name.push('_');
            }
            physical_fields.push(Arc::new(Field::new(name, DataType::Utf8, true)));
        }
        physical_fields.extend(data);
        file_fields = physical_fields;
    }
    let projection = file_fields
        .iter()
        .chain(&partitions)
        .map(|f| f.name())
        .ne(&output)
        .then_some(output);
    (
        Arc::new(Schema::new_with_metadata(
            file_fields,
            schema.metadata().clone(),
        )),
        partitions,
        projection,
    )
}

#[cfg(test)]
mod tests {
    use datafusion::prelude::SessionContext;

    use super::*;

    #[test]
    fn partition_discovery_keeps_object_stores_apart() -> Result<()> {
        let inputs = [
            vec![ListingTableUrl::parse("s3://bucket-a/table/")?.into()],
            vec![ListingTableUrl::parse("s3://bucket-b/table/")?.into()],
        ];
        let state = SessionContext::new().state();
        let options = resolve_base_path(&state, false, &[], &inputs, None)?;
        let mut discovery = PartitionDiscovery::default();
        let file = Path::from("table/p=1/part.parquet");
        for root in inputs.iter().flatten() {
            assert!(discovery.observe(&root.url, &file, Some(&options))?);
        }
        assert!(matches!(
            discovery.fields(Some(&options), None),
            Err(datafusion_common::DataFusionError::Plan(message))
                if message.contains("Conflicting partition directory structures")
        ));
        Ok(())
    }

    #[test]
    fn wide_day_time_partition_round_trip() -> Result<()> {
        use arrow::datatypes::IntervalDayTime;
        use sail_common_datafusion::formatter::{
            DurationMillisecondFormatter, DurationNanosecondFormatter, DurationSecondFormatter,
            IntervalDayTimeFormatter,
        };

        for bound in [i64::MIN, i64::MAX] {
            let interval = if bound < 0 {
                IntervalDayTime::new(i32::MIN, i32::MIN)
            } else {
                IntervalDayTime::new(i32::MAX, i32::MAX)
            };
            for (token, expected) in [
                (
                    IntervalDayTimeFormatter(interval).to_string(),
                    ScalarValue::IntervalDayTime(Some(interval)),
                ),
                (
                    DurationSecondFormatter(bound).to_string(),
                    ScalarValue::DurationSecond(Some(bound)),
                ),
                (
                    DurationMillisecondFormatter(bound).to_string(),
                    ScalarValue::DurationMillisecond(Some(bound)),
                ),
                (
                    DurationNanosecondFormatter(bound).to_string(),
                    ScalarValue::DurationNanosecond(Some(bound)),
                ),
            ] {
                let field = Field::new("k", expected.data_type(), true);
                assert_eq!(parse_partition_value(&token, &field, None)?, expected);
            }
        }
        Ok(())
    }

    #[test]
    fn timestamp_partition_at_nanosecond_bounds() -> Result<()> {
        let zone = Some(Arc::from("UTC"));
        let field = Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Nanosecond, zone.clone()),
            true,
        );
        for (value, expected) in [
            ("1677-09-21 00:12:43.145224192", i64::MIN),
            ("2262-04-11 23:47:16.854775807", i64::MAX),
        ] {
            assert_eq!(
                parse_partition_value(value, &field, None)?,
                ScalarValue::TimestampNanosecond(Some(expected), zone.clone())
            );
        }
        assert!(parse_partition_value("1677-09-21 00:12:43.145224191", &field, None).is_err());
        Ok(())
    }

    #[test]
    fn parse_encoded_partition_types() -> Result<()> {
        let dictionary = DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8));
        let ends = Arc::new(Field::new("run_ends", DataType::Int32, false));
        let values = Arc::new(Field::new("values", dictionary, true));
        let field = Field::new(
            "k",
            DataType::RunEndEncoded(ends.clone(), values.clone()),
            true,
        );
        let expected = ScalarValue::Dictionary(
            Box::new(DataType::Int32),
            Box::new(ScalarValue::from("a%2Fb")),
        );
        assert_eq!(
            parse_partition_value("a%252Fb", &field, None)?,
            ScalarValue::RunEndEncoded(ends, values, Box::new(expected))
        );
        Ok(())
    }

    #[test]
    fn cast_catalog_partition_timestamp_in_table_time_zone() -> Result<()> {
        let ty = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
        let value =
            cast_catalog_partition_value("1970-01-01 09:00:00".into(), &ty, true, "Asia/Tokyo")?;
        assert_eq!(
            value,
            ScalarValue::TimestampMicrosecond(Some(0), Some("UTC".into()))
        );
        Ok(())
    }

    #[test]
    fn decimal_partition_casts_preserve_width_and_validate_the_exponent() -> Result<()> {
        for expected in [
            ScalarValue::Decimal32(Some(1235), 8, 2),
            ScalarValue::Decimal64(Some(1235), 16, 2),
            ScalarValue::Decimal128(Some(1235), 38, 2),
            ScalarValue::Decimal256(Some(i256::from(1235)), 76, 2),
        ] {
            let ty = expected.data_type();
            assert_eq!(
                cast_catalog_partition_value("１２.３４５".into(), &ty, true, "UTC")?,
                expected
            );
            let invalid = "0e999999999999";
            assert!(cast_catalog_partition_value(invalid.into(), &ty, true, "UTC").is_err());
            assert_eq!(
                cast_catalog_partition_value(invalid.into(), &ty, false, "UTC")?,
                ScalarValue::try_from(&ty)?
            );
        }
        Ok(())
    }

    #[test]
    fn cast_catalog_partition_value_handles_binary_and_ansi_int_overflow() -> Result<()> {
        let binary = cast_catalog_partition_value("a b".into(), &DataType::Binary, true, "UTC")?;
        assert_eq!(binary, ScalarValue::Binary(Some(b"a b".to_vec())));

        let null_binary = cast_catalog_partition_value(
            DEFAULT_PARTITION_NAME.into(),
            &DataType::LargeBinary,
            true,
            "UTC",
        )?;
        assert_eq!(null_binary, ScalarValue::LargeBinary(None));

        let view = cast_catalog_partition_value("hello".into(), &DataType::Utf8View, true, "UTC")?;
        assert_eq!(view, ScalarValue::Utf8View(Some("hello".to_string())));

        assert!(cast_catalog_partition_value("200".into(), &DataType::Int8, true, "UTC").is_err());
        let non_ansi = cast_catalog_partition_value("200".into(), &DataType::Int8, false, "UTC")?;
        assert_eq!(non_ansi, ScalarValue::Int8(None));

        assert!(
            cast_catalog_partition_value("40000".into(), &DataType::Int16, true, "UTC").is_err()
        );
        assert!(
            cast_catalog_partition_value("3000000000".into(), &DataType::Int32, true, "UTC")
                .is_err()
        );
        Ok(())
    }
}
