// SPDX-License-Identifier: Apache-2.0
// SPDX-FileAttributionText: License: https://github.com/delta-io/delta-rs/blob/5575ad16bf641420404611d65f4ad7626e9acb16/LICENSE.txt
// SPDX-FileAttributionText: License: https://github.com/delta-io/delta-kernel-rs/blob/f105333a003232d7284f1a8f06cca3b6d6b232a9/LICENSE
// SPDX-FileCopyrightText: Copyright 2023-2024 The Delta Kernel Rust Authors
// SPDX-FileCopyrightText: Portions Copyright 2025-2026 LakeSail, Inc.
// SPDX-FileContributor: Ported and modified by LakeSail, Inc. in 2026

use std::collections::HashMap;
use std::io::Cursor;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use datafusion::arrow::array::{
    Array, ArrayRef, Date32Builder, Date64Builder, NullBufferBuilder, PrimitiveBuilder,
    StringArray, StructArray,
};
use datafusion::arrow::datatypes::{
    ArrowTimestampType, DataType as ArrowDataType, FieldRef, SchemaRef as ArrowSchemaRef,
    TimeUnit as ArrowTimeUnit, TimestampMicrosecondType, TimestampMillisecondType,
    TimestampNanosecondType, TimestampSecondType,
};
use datafusion::arrow::error::ArrowError;
use datafusion::arrow::json::ReaderBuilder as JsonReaderBuilder;
use datafusion::arrow::json::reader::{
    ArrayDecoder, DecoderContext, DecoderFactory, Tape, TapeElement,
};
use datafusion::arrow::record_batch::RecordBatch;
use sail_common::datetime::calendar::MILLIS_PER_DAY;
use sail_common::datetime::parse::{
    TimestampParseCache, TimestampParseOptions, parse_date_string,
    parse_iso_timestamp_ticks_with_cache, parse_timestamp_string,
};
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common::utils::string::spark_case_insensitive_name_eq;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

use crate::spec::error::DeltaError as DeltaTableError;
use crate::spec::fields::{
    STATS_FIELD_MAX_VALUES, STATS_FIELD_MIN_VALUES, STATS_FIELD_NULL_COUNT,
    STATS_FIELD_NUM_RECORDS, STATS_FIELD_TIGHT_BOUNDS,
};
use crate::spec::{
    ColumnMappingMode, ColumnName, DataSkippingNumIndexedCols, DataType, DeltaResult, Metadata,
    PrimitiveType, Schema, StructField, StructType, TableProperties,
};

/// Column statistics stored in `Stats`.
#[derive(Serialize, Deserialize, Debug, Clone)]
#[serde(untagged)]
pub enum StatValue {
    Null,
    Boolean(bool),
    Number(serde_json::Number),
    /// An exact JSON number that must not be rounded through a floating-point value.
    #[serde(skip_deserializing)]
    ExactNumber(Box<RawValue>),
    String(String),
}

impl PartialEq for StatValue {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Null, Self::Null) => true,
            (Self::Boolean(left), Self::Boolean(right)) => left == right,
            (Self::Number(left), Self::Number(right)) => left == right,
            (Self::ExactNumber(left), Self::ExactNumber(right)) => left.get() == right.get(),
            (Self::String(left), Self::String(right)) => left == right,
            _ => false,
        }
    }
}

impl Eq for StatValue {}

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/delta-io/delta-rs/blob/5575ad16bf641420404611d65f4ad7626e9acb16/crates/core/src/protocol/mod.rs#L23-L124
#[derive(Serialize, Debug, PartialEq, Eq)]
#[serde(untagged)]
pub enum ColumnValueStat {
    Column(HashMap<String, ColumnValueStat>),
    Value(StatValue),
}

// Untagged deserialization would round decimal bounds through f64 before we know the
// column type. Distinct bounds could then be mistaken for a constant column.
impl<'de> Deserialize<'de> for ColumnValueStat {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = Box::<RawValue>::deserialize(deserializer)?;
        Self::from_raw(&raw, 0).map_err(serde::de::Error::custom)
    }
}

impl ColumnValueStat {
    fn from_raw(raw: &RawValue, depth: usize) -> Result<Self, serde_json::Error> {
        // RawValue skips nested objects without applying serde_json's depth limit.
        if depth >= 128 {
            return Err(serde::de::Error::custom(
                "statistics nesting limit exceeded",
            ));
        }
        if raw.get().starts_with('{') {
            let children: HashMap<String, &RawValue> = serde_json::from_str(raw.get())?;
            let mut fields = HashMap::with_capacity(children.len());
            for (key, child) in children {
                fields.insert(key, Self::from_raw(child, depth + 1)?);
            }
            return Ok(Self::Column(fields));
        }
        Ok(Self::Value(match serde_json::from_str(raw.get())? {
            StatValue::Number(n) if n.is_f64() => StatValue::ExactNumber(raw.to_owned()),
            other => other,
        }))
    }

    pub fn as_column(&self) -> Option<&HashMap<String, ColumnValueStat>> {
        match self {
            ColumnValueStat::Column(m) => Some(m),
            _ => None,
        }
    }

    pub fn as_value(&self) -> Option<&StatValue> {
        match self {
            ColumnValueStat::Value(v) => Some(v),
            _ => None,
        }
    }

    pub fn get_path<'a>(&'a self, path: &[&str]) -> Option<&'a ColumnValueStat> {
        let mut current = self;
        for part in path {
            current = current.as_column()?.get(*part)?;
        }
        Some(current)
    }
}

/// Column null-count statistics stored in `Stats`.
#[derive(Serialize, Deserialize, Debug, PartialEq, Eq)]
#[serde(untagged)]
pub enum ColumnCountStat {
    Column(HashMap<String, ColumnCountStat>),
    Value(i64),
}

impl ColumnCountStat {
    pub fn as_column(&self) -> Option<&HashMap<String, ColumnCountStat>> {
        match self {
            ColumnCountStat::Column(m) => Some(m),
            _ => None,
        }
    }

    pub fn as_value(&self) -> Option<i64> {
        match self {
            ColumnCountStat::Value(v) => Some(*v),
            _ => None,
        }
    }

    pub fn get_path<'a>(&'a self, path: &[&str]) -> Option<&'a ColumnCountStat> {
        let mut current = self;
        for part in path {
            current = current.as_column()?.get(*part)?;
        }
        Some(current)
    }
}

/// Statistics associated with an Add action.
/// Name-based accessors use literal top-level physical names, including dots.
#[derive(Serialize, Deserialize, Debug, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct Stats {
    pub num_records: i64,
    pub min_values: HashMap<String, ColumnValueStat>,
    pub max_values: HashMap<String, ColumnValueStat>,
    pub null_count: HashMap<String, ColumnCountStat>,
    /// Whether `min_values`/`max_values` represent *exact* statistics (`true`, default)
    /// or merely *loose bounds* (`false`). When `false`, the recorded minimums may be
    /// lower than the actual minimum (i.e. they are lower bounds), and the maximums may be
    /// higher than the actual maximum (i.e. they are upper bounds).
    ///
    /// Serialised only when `false` to avoid bloating the log; `tightBounds` defaults to
    /// `true` per the Delta Protocol specification.
    #[serde(
        default = "default_tight_bounds",
        skip_serializing_if = "tight_bounds_is_true"
    )]
    pub tight_bounds: bool,
}

impl Stats {
    pub fn from_json_str(value: &str) -> Result<Self, serde_json::error::Error> {
        serde_json::from_str::<PartialStats>(value)?
            .into_stats()
            .ok_or_else(|| serde::de::Error::missing_field("numRecords"))
    }

    pub fn from_json_opt(value: Option<&str>) -> Result<Option<Self>, serde_json::error::Error> {
        // Incomplete optional statistics cannot supply an exact row count for a scan.
        value
            .map(serde_json::from_str::<PartialStats>)
            .transpose()
            .map(|stats| stats.and_then(PartialStats::into_stats))
    }

    pub fn to_json_string(&self) -> Result<String, serde_json::error::Error> {
        serde_json::to_string(self)
    }

    pub fn min_value(&self, name: &str) -> Option<&StatValue> {
        self.min_values.get(name)?.as_value()
    }

    pub fn max_value(&self, name: &str) -> Option<&StatValue> {
        self.max_values.get(name)?.as_value()
    }

    pub fn null_count_value(&self, name: &str) -> Option<i64> {
        let value = self.null_count.get(name)?.as_value()?;
        if self.tight_bounds || value == 0 || value == self.num_records {
            Some(value)
        } else {
            None
        }
    }

    /// Return the minimum statistic for a column, annotated with whether it is
    /// an *exact* value or merely a *lower bound* (when `tight_bounds = false`).
    pub fn get_min_stat(&self, name: &str) -> MinStat {
        match self.min_value(name).cloned() {
            Some(val) if self.tight_bounds => MinStat::Exact(val),
            Some(val) => MinStat::LowerBound(val),
            None => MinStat::Absent,
        }
    }

    /// Return the maximum statistic for a column, annotated with whether it is
    /// an *exact* value or merely an *upper bound* (when `tight_bounds = false`).
    pub fn get_max_stat(&self, name: &str) -> MaxStat {
        match self.max_value(name).cloned() {
            Some(val) if self.tight_bounds => MaxStat::Exact(val),
            Some(val) => MaxStat::UpperBound(val),
            None => MaxStat::Absent,
        }
    }
}

#[derive(Serialize, Deserialize, Debug, Default, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct PartialStats {
    pub num_records: Option<i64>,
    pub min_values: Option<HashMap<String, ColumnValueStat>>,
    pub max_values: Option<HashMap<String, ColumnValueStat>>,
    pub null_count: Option<HashMap<String, ColumnCountStat>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tight_bounds: Option<bool>,
}

impl PartialStats {
    fn into_stats(self) -> Option<Stats> {
        let PartialStats {
            num_records,
            min_values,
            max_values,
            null_count,
            tight_bounds,
        } = self;
        Some(Stats {
            num_records: num_records?,
            min_values: min_values.unwrap_or_default(),
            max_values: max_values.unwrap_or_default(),
            null_count: null_count.unwrap_or_default(),
            // Per Delta Protocol, tightBounds defaults to true when absent.
            tight_bounds: tight_bounds.unwrap_or(true),
        })
    }
}

fn default_tight_bounds() -> bool {
    true
}

fn tight_bounds_is_true(v: &bool) -> bool {
    *v
}

impl Default for Stats {
    fn default() -> Self {
        Self {
            num_records: 0,
            min_values: HashMap::default(),
            max_values: HashMap::default(),
            null_count: HashMap::default(),
            tight_bounds: true,
        }
    }
}
// SPDX-SnippetEnd

/// Type-safe representation of a per-column minimum statistic.
///
/// The variant is determined by the `tightBounds` field of the enclosing [`Stats`]:
/// - [`MinStat::Exact`] — `tightBounds = true` (default): the value is the precise minimum.
/// - [`MinStat::LowerBound`] — `tightBounds = false`: the value is only a lower bound; the
///   actual minimum may be equal to or greater than this value.  DataFusion pruning predicates
///   **must not** negate this value when filtering.
/// - [`MinStat::Absent`] — no minimum statistic was recorded for this column.
#[derive(Debug, Clone, PartialEq)]
pub enum MinStat {
    Exact(StatValue),
    LowerBound(StatValue),
    Absent,
}

impl MinStat {
    /// Return the inner value regardless of tightness, or `None` if absent.
    pub fn value(&self) -> Option<&StatValue> {
        match self {
            Self::Exact(v) | Self::LowerBound(v) => Some(v),
            Self::Absent => None,
        }
    }

    /// Returns `true` only when this is an exact (tight) minimum.
    pub fn is_exact(&self) -> bool {
        matches!(self, Self::Exact(_))
    }
}

/// Type-safe representation of a per-column maximum statistic.
///
/// Mirror of [`MinStat`]; see its documentation for the semantics of each variant.
#[derive(Debug, Clone, PartialEq)]
pub enum MaxStat {
    Exact(StatValue),
    UpperBound(StatValue),
    Absent,
}

impl MaxStat {
    /// Return the inner value regardless of tightness, or `None` if absent.
    pub fn value(&self) -> Option<&StatValue> {
        match self {
            Self::Exact(v) | Self::UpperBound(v) => Some(v),
            Self::Absent => None,
        }
    }

    /// Returns `true` only when this is an exact (tight) maximum.
    pub fn is_exact(&self) -> bool {
        matches!(self, Self::Exact(_))
    }
}

/// A physical column selected for Delta file statistics collection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SelectedStatsColumn {
    /// Physical column path segments matching Parquet column paths and `Add.stats` keys.
    pub physical_path: ColumnName,
    /// Whether `minValues` / `maxValues` should be collected for this column
    /// (determined by [`is_skipping_eligible_datatype`]).
    pub collect_min_max: bool,
    /// Whether this Delta leaf column is a repeated container (`Array` or `Map`) whose
    /// Parquet columns live beneath `physical_path`.
    pub is_repeated_container: bool,
}

/// Generates the expected physical schema for file statistics (`numRecords`, `tightBounds`,
/// `nullCount`, `minValues`, `maxValues`).
///
/// Field names beneath `nullCount`, `minValues`, and `maxValues` are already physical column
/// names resolved according to `column_mapping_mode`.
// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/delta-io/delta-kernel-rs/blob/f105333a003232d7284f1a8f06cca3b6d6b232a9/kernel/src/scan/data_skipping.rs#L79-L124
pub fn stats_schema(
    schema: &Schema,
    table_properties: &TableProperties,
    column_mapping_mode: ColumnMappingMode,
    required_physical_columns: &[ColumnName],
) -> DeltaResult<Schema> {
    build_stats_schema_from_base(base_stats_schema(
        schema,
        table_properties,
        column_mapping_mode,
        required_physical_columns,
    ))
}
// SPDX-SnippetEnd

/// Generates the physical file statistics schema for every column in `schema` without applying
/// `dataSkippingStatsColumns` or `dataSkippingNumIndexedCols` truncation.
///
/// Used when parsing `Add.stats` for predicate evaluation so predicate-referenced columns
/// always exist in `stats_parsed` (materializing as `NULL` when absent from a file's JSON).
pub fn all_columns_stats_schema(
    schema: &Schema,
    column_mapping_mode: ColumnMappingMode,
) -> DeltaResult<Schema> {
    let mut selector = BaseStatsSelector {
        column_names: None,
        n_columns: Some(DataSkippingNumIndexedCols::AllColumns),
        column_mapping_mode,
        required_physical_columns: &[],
        added_columns: 0,
        logical_path: Vec::new(),
        physical_path: Vec::new(),
    };
    let fields = selector.select_fields(schema);
    let base = (!fields.is_empty())
        .then(|| StructType::try_new(fields).ok())
        .flatten();
    build_stats_schema_from_base(base)
}

/// Computes the physical columns selected for Delta file statistics collection from a
/// non-partition Delta `schema`, `table_properties`, `column_mapping_mode`, and
/// `required_physical_columns` (e.g. effective clustering columns).
///
/// Shares the exact same field-level selection rules as [`stats_schema`]: `Array`, `Map`, and
/// `Variant` each count as a single Delta column (not by Parquet leaf count),
/// `dataSkippingStatsColumns` matches case-insensitive prefixes, and `required_physical_columns`
/// matches case-insensitive exact physical paths.
pub fn selected_stats_physical_paths(
    schema: &Schema,
    table_properties: &TableProperties,
    column_mapping_mode: ColumnMappingMode,
    required_physical_columns: &[ColumnName],
) -> Vec<SelectedStatsColumn> {
    let Some(base_schema) = base_stats_schema(
        schema,
        table_properties,
        column_mapping_mode,
        required_physical_columns,
    ) else {
        return Vec::new();
    };
    let mut selected = Vec::new();
    let mut prefix = Vec::new();
    collect_selected_stats_columns(&base_schema, &mut prefix, &mut selected);
    selected
}

fn collect_selected_stats_columns(
    schema: &StructType,
    prefix: &mut Vec<String>,
    out: &mut Vec<SelectedStatsColumn>,
) {
    for field in schema.fields() {
        prefix.push(field.name.clone());
        match field.data_type() {
            DataType::Struct(inner) => collect_selected_stats_columns(inner, prefix, out),
            data_type => {
                out.push(SelectedStatsColumn {
                    physical_path: ColumnName::new(prefix.iter().cloned()),
                    collect_min_max: is_skipping_eligible_datatype(data_type, false),
                    is_repeated_container: matches!(
                        data_type,
                        DataType::Array(_) | DataType::Map(_)
                    ),
                });
            }
        }
        prefix.pop();
    }
}

fn build_stats_schema_from_base(base_schema: Option<StructType>) -> DeltaResult<Schema> {
    let mut fields = Vec::with_capacity(5);
    fields.push(StructField::nullable(
        STATS_FIELD_NUM_RECORDS,
        DataType::LONG,
    ));
    fields.push(StructField::nullable(
        STATS_FIELD_TIGHT_BOUNDS,
        DataType::BOOLEAN,
    ));

    if let Some(base_schema) = base_schema {
        if let Some(null_count_schema) = null_count_stats_schema(&base_schema) {
            fields.push(StructField::nullable(
                STATS_FIELD_NULL_COUNT,
                null_count_schema,
            ));
        }
        if let Some(min_max_schema) = min_max_stats_schema(&base_schema) {
            fields.push(StructField::nullable(
                STATS_FIELD_MIN_VALUES,
                min_max_schema.clone(),
            ));
            fields.push(StructField::nullable(
                STATS_FIELD_MAX_VALUES,
                min_max_schema,
            ));
        }
    }
    StructType::try_new(fields)
}

fn null_count_stats_schema(schema: &StructType) -> Option<StructType> {
    let fields: Vec<StructField> = schema
        .fields()
        .filter_map(|field| {
            let data_type = match &field.data_type {
                DataType::Array(_) | DataType::Map(_) | DataType::Variant(_) => DataType::LONG,
                DataType::Struct(inner) => {
                    let inner_schema = null_count_stats_schema(inner)?;
                    DataType::from(inner_schema)
                }
                DataType::Primitive(_) => DataType::LONG,
            };
            Some(StructField {
                name: field.name.clone(),
                data_type,
                nullable: true,
                metadata: HashMap::new(),
            })
        })
        .collect();

    if fields.is_empty() {
        None
    } else {
        StructType::try_new(fields).ok()
    }
}

struct BaseStatsSelector<'a, 's> {
    column_names: Option<&'a [ColumnName]>,
    n_columns: Option<DataSkippingNumIndexedCols>,
    column_mapping_mode: ColumnMappingMode,
    required_physical_columns: &'a [ColumnName],
    added_columns: u64,
    logical_path: Vec<&'s str>,
    physical_path: Vec<&'s str>,
}

impl<'s> BaseStatsSelector<'_, 's> {
    fn limit_reached(&self) -> bool {
        matches!(
            self.n_columns,
            Some(DataSkippingNumIndexedCols::NumColumns(n_cols)) if self.added_columns >= n_cols
        )
    }

    fn select_fields(&mut self, schema: &'s StructType) -> Vec<StructField> {
        let mut result = Vec::new();
        let track_logical = self.column_names.is_some();
        let track_physical = !self.required_physical_columns.is_empty();
        for field in schema.fields() {
            if self.limit_reached() && !track_physical {
                break;
            }

            let physical_name = field.physical_name(self.column_mapping_mode);
            if track_logical {
                self.logical_path.push(field.name.as_str());
            }
            if track_physical {
                self.physical_path.push(physical_name);
            }

            let selected_field = match field.data_type() {
                DataType::Struct(inner) => {
                    let inner_fields = self.select_fields(inner);
                    if inner_fields.is_empty() {
                        None
                    } else {
                        Some(StructField {
                            name: physical_name.to_string(),
                            data_type: DataType::from(StructType::new_unchecked(inner_fields)),
                            nullable: true,
                            metadata: HashMap::new(),
                        })
                    }
                }
                data_type => {
                    let included_by_config = match self.column_names {
                        Some(ns) => should_include_column(self.logical_path.as_slice(), ns),
                        None => !self.limit_reached(),
                    };
                    if included_by_config {
                        self.added_columns = self.added_columns.saturating_add(1);
                    }
                    let included = included_by_config
                        || (track_physical
                            && self.required_physical_columns.iter().any(|req| {
                                physical_path_eq_ref(self.physical_path.as_slice(), req.path())
                            }));
                    included.then(|| StructField {
                        name: physical_name.to_string(),
                        data_type: data_type.clone(),
                        nullable: true,
                        metadata: HashMap::new(),
                    })
                }
            };

            if track_logical {
                self.logical_path.pop();
            }
            if track_physical {
                self.physical_path.pop();
            }

            if let Some(selected_field) = selected_field {
                result.push(selected_field);
            }
        }
        result
    }
}

// [CREDIT]: https://github.com/delta-io/delta/blob/v4.4.0/spark/src/main/scala/org/apache/spark/sql/delta/stats/StatisticsCollection.scala#L514-L623
pub(crate) fn validate_stats_columns(metadata: &Metadata) -> DeltaResult<()> {
    let Some(value) = metadata
        .configuration()
        .get("delta.dataSkippingStatsColumns")
    else {
        return Ok(());
    };
    let schema = DataType::from(metadata.parse_schema()?);
    let columns = ColumnName::parse_column_name_list(value)?;
    let mut visited = Vec::new();
    for column in &columns {
        if let [name] = column.path()
            && metadata
                .partition_columns()
                .iter()
                .any(|p| spark_case_insensitive_name_eq(p, name))
        {
            return Err(DeltaTableError::generic(format!(
                "[DELTA_COLUMN_DATA_SKIPPING_NOT_SUPPORTED_PARTITIONED_COLUMN] Data skipping is not supported for partition column '{name}'"
            )));
        }
        let mut ty = &schema;
        if column.is_empty() {
            return Err(DeltaTableError::generic(
                "Empty column in delta.dataSkippingStatsColumns",
            ));
        }
        // [CREDIT]: https://github.com/delta-io/delta/blob/v4.4.0/spark/src/main/scala/org/apache/spark/sql/delta/schema/SchemaUtils.scala#L840-L909
        // Only struct fields use the case-insensitive resolver. Collection
        // accessors are literal path components, even when backtick quoted.
        let mut after_collection = 0;
        let mut exact = true;
        for (index, part) in column.path().iter().enumerate() {
            ty = match ty {
                DataType::Struct(fields) => {
                    let Some(field) = fields
                        .fields()
                        .find(|f| spark_case_insensitive_name_eq(f.name(), part))
                    else {
                        return Err(DeltaTableError::generic(format!(
                            "[DELTA_COLUMN_NOT_FOUND_IN_SCHEMA] Couldn't find column '{}' in the table schema",
                            column.join(".")
                        )));
                    };
                    exact &= field.name() == part;
                    field.data_type()
                }
                DataType::Array(array) => {
                    if part != "element" {
                        return Err(DeltaTableError::generic(format!(
                            "[DELTA_INCORRECT_ARRAY_ACCESS_BY_NAME] Expected 'element' while resolving '{}'",
                            column.join(".")
                        )));
                    }
                    after_collection = index + 1;
                    array.element_type()
                }
                DataType::Map(map) => {
                    after_collection = index + 1;
                    match part.as_str() {
                        "key" => map.key_type(),
                        "value" => map.value_type(),
                        _ => {
                            return Err(DeltaTableError::generic(format!(
                                "[DELTA_FOUND_MAP_TYPE_COLUMN] Expected 'key' or 'value' while resolving '{}'",
                                column.join(".")
                            )));
                        }
                    }
                }
                _ => {
                    return Err(DeltaTableError::generic(format!(
                        "[DELTA_COLUMN_PATH_NOT_NESTED] Expected a nested field while resolving '{}'",
                        column.join(".")
                    )));
                }
            };
        }
        // [CREDIT]: https://github.com/delta-io/delta/blob/v4.4.0/spark/src/main/scala/org/apache/spark/sql/delta/schema/SchemaUtils.scala#L1273-L1311
        // After case-insensitive resolution, Delta's transformSchema visits
        // only exact struct field paths for both type and duplicate checks.
        if !exact || after_collection == column.len() {
            continue;
        }
        visited.push((after_collection, column));
        // Struct children can contribute null counts even when they have no min/max.
        if column.len() == 1
            && !matches!(ty, DataType::Struct(_))
            && !is_skipping_eligible_datatype(ty, true)
        {
            return Err(DeltaTableError::generic(format!(
                "[DELTA_COLUMN_DATA_SKIPPING_NOT_SUPPORTED_TYPE] Data skipping is not supported for column '{}' of type {ty}",
                column.join(".")
            )));
        }
    }
    // A selected struct includes its children up to each collection boundary.
    visited.sort_unstable();
    for [(parent_start, parent), (child_start, child)] in visited.array_windows() {
        if parent_start == child_start && child.starts_with(parent) {
            return Err(DeltaTableError::generic(format!(
                "[DELTA_DUPLICATE_DATA_SKIPPING_COLUMNS] Duplicate data skipping column '{}'",
                child.join(".")
            )));
        }
    }
    Ok(())
}

fn base_stats_schema(
    schema: &StructType,
    props: &TableProperties,
    column_mapping_mode: ColumnMappingMode,
    required_physical_columns: &[ColumnName],
) -> Option<StructType> {
    let column_names = props.data_skipping_stats_columns.as_deref();
    let n_columns = if column_names.is_some() {
        None
    } else {
        Some(props.data_skipping_num_indexed_cols())
    };

    let mut selector = BaseStatsSelector {
        column_names,
        n_columns,
        column_mapping_mode,
        required_physical_columns,
        added_columns: 0,
        logical_path: Vec::new(),
        physical_path: Vec::new(),
    };
    let fields = selector.select_fields(schema);

    if fields.is_empty() {
        None
    } else {
        StructType::try_new(fields).ok()
    }
}

fn min_max_stats_schema(schema: &StructType) -> Option<StructType> {
    let fields: Vec<StructField> = schema
        .fields()
        .filter_map(|field| {
            let data_type = match &field.data_type {
                DataType::Struct(inner) => {
                    let inner_schema = min_max_stats_schema(inner)?;
                    DataType::from(inner_schema)
                }
                other if is_skipping_eligible_datatype(other, false) => other.clone(),
                _ => return None,
            };
            Some(StructField {
                name: field.name.clone(),
                data_type,
                nullable: field.nullable,
                metadata: HashMap::new(),
            })
        })
        .collect();

    if fields.is_empty() {
        None
    } else {
        StructType::try_new(fields).ok()
    }
}

fn physical_path_eq_ref(left: &[&str], right: &[String]) -> bool {
    left.len() == right.len()
        && left
            .iter()
            .zip(right)
            .all(|(a, b)| spark_case_insensitive_name_eq(a, b))
}

// [CREDIT]: https://github.com/delta-io/delta/blob/v4.4.0/spark/src/main/scala/org/apache/spark/sql/delta/stats/StatisticsCollection.scala#L719-L761
fn should_include_column(column_path: &[&str], column_names: &[ColumnName]) -> bool {
    let Some(selected) = column_names
        .iter()
        .filter(|name| column_path_starts_with(column_path, name.path(), true))
        .max_by_key(|name| name.len())
    else {
        return false;
    };
    // A more specific request replaces the whole-field selection. Statistics
    // collection stops at arrays and maps, even for valid paths within them.
    !column_names.iter().any(|name| {
        name.len() > selected.len() && column_path_starts_with(name.path(), selected.path(), true)
    })
}

pub fn column_path_starts_with<A: AsRef<str>>(
    column_path: &[A],
    prefix: &[String],
    case_insensitive: bool,
) -> bool {
    !prefix.is_empty()
        && column_path.len() >= prefix.len()
        && column_path
            .iter()
            .zip(prefix)
            .all(|(column_part, prefix_part)| {
                if case_insensitive {
                    spark_case_insensitive_name_eq(column_part.as_ref(), prefix_part)
                } else {
                    column_part.as_ref() == prefix_part
                }
            })
}

/// Returns `true` if `data_type` is eligible for Delta `minValues`/`maxValues` data-skipping
/// statistics, matching Delta Spark's `SkippingEligibleDataType`.
///
/// Eligible types: Numeric (`Byte`, `Short`, `Integer`, `Long`, `Float`, `Double`, `Decimal`),
/// `Date`, `Timestamp`, `TimestampNtz`, `String`, and `Variant` when `include_variant` is `true`.
/// `Boolean`, `Binary`, `Array`, `Map`, and `Struct` are not eligible.
pub fn is_skipping_eligible_datatype(data_type: &DataType, include_variant: bool) -> bool {
    match data_type {
        DataType::Primitive(
            PrimitiveType::Byte
            | PrimitiveType::Short
            | PrimitiveType::Integer
            | PrimitiveType::Long
            | PrimitiveType::Float
            | PrimitiveType::Double
            | PrimitiveType::Decimal(_)
            | PrimitiveType::Date
            | PrimitiveType::Timestamp
            | PrimitiveType::TimestampNtz
            | PrimitiveType::String,
        ) => true,
        DataType::Variant(_) => include_variant,
        DataType::Primitive(PrimitiveType::Boolean | PrimitiveType::Binary)
        | DataType::Array(_)
        | DataType::Map(_)
        | DataType::Struct(_) => false,
    }
}

/// Returns `true` if a Parquet leaf column with `(physical_type, logical_type)` is eligible for
/// Delta `minValues`/`maxValues` statistics, matching Delta's `SkippingEligibleDataType`.
///
/// Includes numeric types (`INT32`/`INT64` integers and decimals, `FLOAT`/`DOUBLE`, `BYTE_ARRAY`
/// and `FIXED_LEN_BYTE_ARRAY` decimals), `Date`, `Timestamp`, and `String`. Excludes `Boolean`,
/// `Binary`, `Uuid`, `Time`, `Float16`, `INT96`, `Json`, `Bson`, and `Enum`.
pub fn is_skipping_eligible_parquet_column(
    physical_type: parquet::basic::Type,
    logical_type: Option<&parquet::basic::LogicalType>,
) -> bool {
    use parquet::basic::{LogicalType, Type};

    matches!(
        (physical_type, logical_type),
        (
            Type::INT32,
            None | Some(
                LogicalType::Integer { .. } | LogicalType::Decimal { .. } | LogicalType::Date,
            ),
        ) | (
            Type::INT64,
            None | Some(
                LogicalType::Integer { .. }
                    | LogicalType::Decimal { .. }
                    | LogicalType::Timestamp { .. },
            ),
        ) | (Type::FLOAT | Type::DOUBLE, None)
            | (
                Type::BYTE_ARRAY,
                Some(LogicalType::String | LogicalType::Decimal { .. }),
            )
            | (
                Type::FIXED_LEN_BYTE_ARRAY,
                Some(LogicalType::Decimal { .. })
            )
    )
}

#[derive(Debug)]
struct DeltaStatsTemporalDecoderFactory {
    session_tz: SparkTimeZone,
    saw_zoneless_ltz: Arc<AtomicBool>,
}

impl DecoderFactory for DeltaStatsTemporalDecoderFactory {
    fn make_default_decoder(
        &self,
        _ctx: &DecoderContext,
        field: &FieldRef,
        _is_nullable: bool,
    ) -> Result<Option<Box<dyn ArrayDecoder>>, ArrowError> {
        match field.data_type() {
            ArrowDataType::Date32 => Ok(Some(Box::new(DeltaStatsDate32Decoder))),
            ArrowDataType::Date64 => Ok(Some(Box::new(DeltaStatsDate64Decoder))),
            ArrowDataType::Timestamp(unit, tz) => {
                macro_rules! make_ts_decoder {
                    ($ty:ty) => {
                        Box::new(DeltaStatsTimestampDecoder::<$ty> {
                            timezone: tz.clone(),
                            session_tz: self.session_tz,
                            saw_zoneless_ltz: Arc::clone(&self.saw_zoneless_ltz),
                            _marker: std::marker::PhantomData,
                        }) as Box<dyn ArrayDecoder>
                    };
                }
                let decoder = match unit {
                    ArrowTimeUnit::Second => make_ts_decoder!(TimestampSecondType),
                    ArrowTimeUnit::Millisecond => make_ts_decoder!(TimestampMillisecondType),
                    ArrowTimeUnit::Microsecond => make_ts_decoder!(TimestampMicrosecondType),
                    ArrowTimeUnit::Nanosecond => make_ts_decoder!(TimestampNanosecondType),
                };
                Ok(Some(decoder))
            }
            _ => Ok(None),
        }
    }
}

struct DeltaStatsDate32Decoder;

impl ArrayDecoder for DeltaStatsDate32Decoder {
    fn decode(&mut self, tape: &Tape<'_>, pos: &[u32]) -> Result<ArrayRef, ArrowError> {
        let mut builder = Date32Builder::with_capacity(pos.len());
        for &p in pos {
            match tape.get(p) {
                TapeElement::Null => builder.append_null(),
                TapeElement::String(idx) => {
                    let s = tape.get_string(idx);
                    let days = parse_date_string(s).ok_or_else(|| {
                        ArrowError::JsonError(format!("failed to parse \"{s}\" as Date32"))
                    })?;
                    builder.append_value(days);
                }
                _ => {
                    return Err(ArrowError::JsonError(
                        "expected string or null for Date32 statistic".to_string(),
                    ));
                }
            }
        }
        Ok(Arc::new(builder.finish()))
    }
}

struct DeltaStatsDate64Decoder;

impl ArrayDecoder for DeltaStatsDate64Decoder {
    fn decode(&mut self, tape: &Tape<'_>, pos: &[u32]) -> Result<ArrayRef, ArrowError> {
        let mut builder = Date64Builder::with_capacity(pos.len());
        for &p in pos {
            match tape.get(p) {
                TapeElement::Null => builder.append_null(),
                TapeElement::String(idx) => {
                    let s = tape.get_string(idx);
                    let millis = parse_date_string(s)
                        .and_then(|d| i64::from(d).checked_mul(MILLIS_PER_DAY))
                        .ok_or_else(|| {
                            ArrowError::JsonError(format!("failed to parse \"{s}\" as Date64"))
                        })?;
                    builder.append_value(millis);
                }
                _ => {
                    return Err(ArrowError::JsonError(
                        "expected string or null for Date64 statistic".to_string(),
                    ));
                }
            }
        }
        Ok(Arc::new(builder.finish()))
    }
}

struct DeltaStatsTimestampDecoder<T: ArrowTimestampType + Send> {
    timezone: Option<Arc<str>>,
    session_tz: SparkTimeZone,
    saw_zoneless_ltz: Arc<AtomicBool>,
    _marker: std::marker::PhantomData<T>,
}

impl<T: ArrowTimestampType + Send> ArrayDecoder for DeltaStatsTimestampDecoder<T> {
    fn decode(&mut self, tape: &Tape<'_>, pos: &[u32]) -> Result<ArrayRef, ArrowError> {
        let is_ltz = self.timezone.is_some();
        let mut builder = PrimitiveBuilder::<T>::with_capacity(pos.len());
        let opts = TimestampParseOptions {
            allow_tz_for_ntz: true,
            allow_just_time: false,
            ..Default::default()
        };
        let mut cache = TimestampParseCache::default();
        let mut local_saw_zoneless = false;
        for &p in pos {
            match tape.get(p) {
                TapeElement::Null => builder.append_null(),
                TapeElement::String(idx) => {
                    let s = tape.get_string(idx);
                    if is_ltz
                        && !local_saw_zoneless
                        && !s
                            .trim_end_matches(|c: char| c <= ' ' || c == '\x7f')
                            .ends_with(['Z', 'z'])
                        && parse_timestamp_string(s).is_some_and(|parsed| parsed.timezone.is_none())
                    {
                        local_saw_zoneless = true;
                    }
                    let ticks = parse_iso_timestamp_ticks_with_cache(
                        s,
                        T::UNIT,
                        is_ltz,
                        &self.session_tz,
                        opts,
                        &mut cache,
                    )
                    .map_err(|_| {
                        ArrowError::JsonError(format!(
                            "failed to parse \"{s}\" as Timestamp({:?}, {:?})",
                            T::UNIT,
                            self.timezone
                        ))
                    })?;
                    builder.append_value(ticks);
                }
                _ => {
                    return Err(ArrowError::JsonError(
                        "expected string or null for Timestamp statistic".to_string(),
                    ));
                }
            }
        }
        if local_saw_zoneless {
            self.saw_zoneless_ltz.store(true, Ordering::Relaxed);
        }
        Ok(Arc::new(
            builder.finish().with_timezone_opt(self.timezone.clone()),
        ))
    }
}

/// Parse a column of `stats` JSON strings into a typed [`StructArray`] that mirrors
/// `target_schema`.
///
/// Empty strings and nulls produce a null struct row, preserving the distinction between
/// missing stats and stats with fields set to null.
pub(crate) fn parse_stats_json_array(
    json: &StringArray,
    target_schema: &ArrowSchemaRef,
) -> DeltaResult<StructArray> {
    parse_stats_json_array_in_tz(json, target_schema, &SparkTimeZone::UTC).map(|(parsed, _)| parsed)
}

pub(crate) fn parse_stats_json_array_in_tz(
    json: &StringArray,
    target_schema: &ArrowSchemaRef,
    session_tz: &SparkTimeZone,
) -> DeltaResult<(StructArray, bool)> {
    let num_rows = json.len();
    let estimated = json
        .iter()
        .map(|value| value.map_or(2, str::len) + 1)
        .sum::<usize>()
        .max(num_rows + 1);
    let mut json_lines = String::with_capacity(estimated);
    let mut validity = NullBufferBuilder::new(num_rows);
    for value in json.iter() {
        match value {
            Some(value) if !value.is_empty() => {
                json_lines.push_str(value);
                validity.append_non_null();
            }
            _ => {
                json_lines.push_str("{}");
                validity.append_null();
            }
        }
        json_lines.push('\n');
    }

    let saw_zoneless_ltz = Arc::new(AtomicBool::new(false));
    let mut reader = JsonReaderBuilder::new(Arc::clone(target_schema))
        .with_batch_size(num_rows.max(1))
        .with_decoder_factory(Arc::new(DeltaStatsTemporalDecoderFactory {
            session_tz: *session_tz,
            saw_zoneless_ltz: Arc::clone(&saw_zoneless_ltz),
        }))
        .build(Cursor::new(json_lines))
        .map_err(DeltaTableError::generic_err)?;
    let parsed = match reader.next() {
        Some(batch) => batch.map_err(DeltaTableError::generic_err)?,
        None => RecordBatch::new_empty(Arc::clone(target_schema)),
    };
    let parsed: StructArray = parsed.into();
    let array = StructArray::try_new(
        parsed.fields().clone(),
        parsed.columns().to_vec(),
        validity.finish(),
    )?;
    Ok((array, saw_zoneless_ltz.load(Ordering::Relaxed)))
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use datafusion::arrow::array::{Array, Int32Array, Int64Array, StringArray, StructArray};
    use datafusion::arrow::datatypes::{DataType as ArrowDataType, Field, Schema as ArrowSchema};

    use super::{ColumnCountStat, MaxStat, MinStat, StatValue, Stats, parse_stats_json_array};
    use crate::spec::fields::{
        STATS_FIELD_MAX_VALUES, STATS_FIELD_MIN_VALUES, STATS_FIELD_NULL_COUNT,
        STATS_FIELD_NUM_RECORDS,
    };

    #[test]
    #[expect(clippy::unwrap_used)]
    fn statistics_distinguish_dotted_names_from_nested_paths() {
        let nested_only = Stats::from_json_str(
            r#"{"numRecords":2,"minValues":{"a":{"b":7}},"maxValues":{"a":{"b":7}},"nullCount":{"a":{"b":0}}}"#,
        )
        .unwrap();
        assert_eq!(nested_only.min_value("a.b"), None);
        assert_eq!(nested_only.max_value("a.b"), None);
        assert_eq!(nested_only.null_count_value("a.b"), None);
        assert_eq!(nested_only.get_min_stat("a.b"), MinStat::Absent);
        assert_eq!(nested_only.get_max_stat("a.b"), MaxStat::Absent);
        assert_eq!(
            nested_only.min_values["a"]
                .get_path(&["b"])
                .unwrap()
                .as_value(),
            Some(&StatValue::Number(7.into()))
        );
        assert_eq!(
            nested_only.null_count["a"]
                .get_path(&["b"])
                .unwrap()
                .as_value(),
            Some(0)
        );

        let dotted = Stats::from_json_str(
            r#"{"numRecords":2,"minValues":{"a.b":1,"a":{"b":7}},"maxValues":{"a.b":2,"a":{"b":7}},"nullCount":{"a.b":1,"a":{"b":0}}}"#,
        )
        .unwrap();
        assert_eq!(dotted.min_value("a.b"), Some(&StatValue::Number(1.into())));
        assert_eq!(dotted.max_value("a.b"), Some(&StatValue::Number(2.into())));
        assert_eq!(dotted.null_count_value("a.b"), Some(1));
        assert_eq!(
            dotted.get_min_stat("a.b"),
            MinStat::Exact(StatValue::Number(1.into()))
        );
        assert_eq!(
            dotted.get_max_stat("a.b"),
            MaxStat::Exact(StatValue::Number(2.into()))
        );
    }

    #[test]
    #[expect(clippy::unwrap_used)]
    fn stats_default_tight_bounds_to_true_when_absent() {
        let stats = Stats::from_json_str(r#"{"numRecords":3,"minValues":{"value":1}}"#).unwrap();

        assert!(stats.tight_bounds);
    }

    #[test]
    fn optional_stats_keep_missing_row_counts_unknown() -> Result<(), serde_json::Error> {
        for json in [
            r#"{}"#,
            r#"{"numRecords":null}"#,
            r#"{"minValues":{"v":1}}"#,
        ] {
            assert_eq!(Stats::from_json_opt(Some(json))?, None);
            assert!(Stats::from_json_str(json).is_err());
        }
        assert_eq!(Stats::from_json_opt(None)?, None);
        assert_eq!(
            Stats::from_json_opt(Some(r#"{"numRecords":0}"#))?.map(|stats| stats.num_records),
            Some(0),
        );
        assert!(Stats::from_json_opt(Some("{")).is_err());
        assert!(Stats::from_json_opt(Some(r#"{"numRecords":"bad"}"#)).is_err());
        Ok(())
    }

    #[test]
    fn wide_bounds_only_expose_protocol_safe_null_counts() {
        let base = Stats {
            num_records: 10,
            min_values: HashMap::new(),
            max_values: HashMap::new(),
            null_count: HashMap::from([("value".to_string(), ColumnCountStat::Value(3))]),
            tight_bounds: false,
        };
        assert_eq!(base.null_count_value("value"), None);

        let zero_nulls = Stats {
            null_count: HashMap::from([("value".to_string(), ColumnCountStat::Value(0))]),
            ..base
        };
        assert_eq!(zero_nulls.null_count_value("value"), Some(0));

        let all_nulls = Stats {
            null_count: HashMap::from([("value".to_string(), ColumnCountStat::Value(10))]),
            ..zero_nulls
        };
        assert_eq!(all_nulls.null_count_value("value"), Some(10));
    }

    fn target_schema() -> Arc<ArrowSchema> {
        let min_max_fields = vec![
            Arc::new(Field::new("id", ArrowDataType::Int32, true)),
            Arc::new(Field::new("name", ArrowDataType::Utf8, true)),
        ];
        let nested_fields = vec![Arc::new(Field::new("code", ArrowDataType::Int32, true))];
        let min_max_struct = ArrowDataType::Struct(
            [
                min_max_fields.clone(),
                vec![Arc::new(Field::new(
                    "nested",
                    ArrowDataType::Struct(nested_fields.clone().into()),
                    true,
                ))],
            ]
            .concat()
            .into(),
        );
        let null_count_struct = ArrowDataType::Struct(
            vec![
                Arc::new(Field::new("id", ArrowDataType::Int64, true)),
                Arc::new(Field::new("name", ArrowDataType::Int64, true)),
                Arc::new(Field::new(
                    "nested",
                    ArrowDataType::Struct(
                        vec![Arc::new(Field::new("code", ArrowDataType::Int64, true))].into(),
                    ),
                    true,
                )),
            ]
            .into(),
        );
        Arc::new(ArrowSchema::new(vec![
            Field::new(STATS_FIELD_NUM_RECORDS, ArrowDataType::Int64, true),
            Field::new(STATS_FIELD_MIN_VALUES, min_max_struct.clone(), true),
            Field::new(STATS_FIELD_MAX_VALUES, min_max_struct, true),
            Field::new(STATS_FIELD_NULL_COUNT, null_count_struct, true),
        ]))
    }

    #[test]
    #[expect(clippy::unwrap_used)]
    fn parse_stats_json_array_handles_typed_numeric_string_nested_and_nulls() {
        let schema = target_schema();
        let json = StringArray::from(vec![
            Some(
                r#"{"numRecords":3,"minValues":{"id":1,"name":"alice","nested":{"code":10}},"maxValues":{"id":9,"name":"zoe","nested":{"code":99}},"nullCount":{"id":0,"name":0,"nested":{"code":0}}}"#,
            ),
            Some(r#"{"numRecords":0}"#),
            None,
            Some(""),
        ]);
        let parsed = parse_stats_json_array(&json, &schema).unwrap();

        assert_eq!(parsed.len(), 4);
        let num_records = parsed
            .column_by_name(STATS_FIELD_NUM_RECORDS)
            .and_then(|col| col.as_any().downcast_ref::<Int64Array>())
            .unwrap();
        assert_eq!(num_records.value(0), 3);
        assert_eq!(num_records.value(1), 0);
        assert!(parsed.is_null(2));
        assert!(parsed.is_null(3));
        assert!(num_records.is_null(2));
        assert!(num_records.is_null(3));

        let min_values = parsed
            .column_by_name(STATS_FIELD_MIN_VALUES)
            .and_then(|col| col.as_any().downcast_ref::<StructArray>())
            .unwrap();
        let id = min_values
            .column_by_name("id")
            .and_then(|col| col.as_any().downcast_ref::<Int32Array>())
            .unwrap();
        assert_eq!(id.value(0), 1);
        assert!(id.is_null(1));
        assert!(id.is_null(2));

        let name = min_values
            .column_by_name("name")
            .and_then(|col| col.as_any().downcast_ref::<StringArray>())
            .unwrap();
        assert_eq!(name.value(0), "alice");
        assert!(name.is_null(1));

        let nested = min_values
            .column_by_name("nested")
            .and_then(|col| col.as_any().downcast_ref::<StructArray>())
            .unwrap();
        let code = nested
            .column_by_name("code")
            .and_then(|col| col.as_any().downcast_ref::<Int32Array>())
            .unwrap();
        assert_eq!(code.value(0), 10);
        assert!(code.is_null(1));
    }

    #[test]
    #[expect(clippy::unwrap_used)]
    fn parse_stats_json_array_empty_input_returns_empty_struct() {
        let schema = target_schema();
        let json = StringArray::from(Vec::<Option<&str>>::new());
        let parsed = parse_stats_json_array(&json, &schema).unwrap();
        assert_eq!(parsed.len(), 0);
    }
}
