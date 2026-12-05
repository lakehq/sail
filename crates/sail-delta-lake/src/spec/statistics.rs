// SPDX-License-Identifier: Apache-2.0
// SPDX-FileAttributionText: License: https://github.com/delta-io/delta-rs/blob/5575ad16bf641420404611d65f4ad7626e9acb16/LICENSE.txt
// SPDX-FileAttributionText: License: https://github.com/delta-io/delta-kernel-rs/blob/f105333a003232d7284f1a8f06cca3b6d6b232a9/LICENSE
// SPDX-FileCopyrightText: Copyright 2023-2024 The Delta Kernel Rust Authors
// SPDX-FileCopyrightText: Portions Copyright 2025-2026 LakeSail, Inc.
// SPDX-FileContributor: Ported and modified by LakeSail, Inc. in 2026

use std::collections::HashMap;
use std::io::Cursor;
use std::sync::Arc;

use datafusion::arrow::array::{Array, NullBufferBuilder, StringArray, StructArray};
use datafusion::arrow::datatypes::SchemaRef as ArrowSchemaRef;
use datafusion::arrow::json::ReaderBuilder as JsonReaderBuilder;
use datafusion::arrow::record_batch::RecordBatch;
use sail_common::utils::string::spark_case_insensitive_name_eq;
use serde::{Deserialize, Serialize};

use crate::spec::error::DeltaError as DeltaTableError;
use crate::spec::fields::{
    STATS_FIELD_MAX_VALUES, STATS_FIELD_MIN_VALUES, STATS_FIELD_NULL_COUNT,
    STATS_FIELD_NUM_RECORDS, STATS_FIELD_TIGHT_BOUNDS,
};
use crate::spec::{
    ColumnMappingMode, ColumnName, DataSkippingNumIndexedCols, DataType, DeltaResult,
    PrimitiveType, Schema, StructField, StructType, TableProperties,
};

/// Column statistics stored in `Stats`.
#[derive(Serialize, Deserialize, Debug, Clone)]
#[serde(untagged)]
pub enum StatValue {
    Null,
    Boolean(bool),
    Number(serde_json::Number),
    /// A JSON number produced from exact typed statistics.
    #[serde(skip_deserializing)]
    ExactNumber(Box<serde_json::value::RawValue>),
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
#[derive(Serialize, Deserialize, Debug, PartialEq, Eq)]
#[serde(untagged)]
pub enum ColumnValueStat {
    Column(HashMap<String, ColumnValueStat>),
    Value(StatValue),
}

impl ColumnValueStat {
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

/// Generates the expected schema for file statistics.
// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/delta-io/delta-kernel-rs/blob/f105333a003232d7284f1a8f06cca3b6d6b232a9/kernel/src/scan/data_skipping.rs#L79-L124
pub(crate) fn stats_schema(
    schema: &Schema,
    table_properties: &TableProperties,
    column_mapping_mode: ColumnMappingMode,
    required_physical_columns: &[ColumnName],
) -> crate::spec::DeltaResult<Schema> {
    let mut fields = Vec::with_capacity(5);
    fields.push(StructField::nullable(
        STATS_FIELD_NUM_RECORDS,
        DataType::LONG,
    ));
    fields.push(StructField::nullable(
        STATS_FIELD_TIGHT_BOUNDS,
        DataType::BOOLEAN,
    ));

    if let Some(base_schema) = base_stats_schema(
        schema,
        table_properties,
        column_mapping_mode,
        required_physical_columns,
    ) {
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
// SPDX-SnippetEnd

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
                // Preserve mapping metadata so the selected logical stats schema can be renamed
                // to the physical paths stored in Add.stats.
                metadata: field.metadata.clone(),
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
        let required_case_insensitive = self.column_mapping_mode == ColumnMappingMode::None;
        for field in schema.fields() {
            if self.limit_reached() && !track_physical {
                break;
            }

            if track_logical {
                self.logical_path.push(field.name.as_str());
            }
            if track_physical {
                self.physical_path
                    .push(field.physical_name(self.column_mapping_mode));
            }

            let selected_field = match field.data_type() {
                DataType::Struct(inner) => {
                    let inner_fields = self.select_fields(inner);
                    if inner_fields.is_empty() {
                        None
                    } else {
                        Some(StructField {
                            name: field.name.clone(),
                            data_type: DataType::from(StructType::new_unchecked(inner_fields)),
                            nullable: true,
                            metadata: field.metadata.clone(),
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
                                physical_path_starts_with(
                                    self.physical_path.as_slice(),
                                    req.path(),
                                    required_case_insensitive,
                                )
                            }));
                    included.then(|| StructField {
                        name: field.name.clone(),
                        data_type: data_type.clone(),
                        nullable: true,
                        metadata: field.metadata.clone(),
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
        Some(
            props
                .data_skipping_num_indexed_cols
                .unwrap_or(DataSkippingNumIndexedCols::NumColumns(32)),
        )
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
                DataType::Array(_) | DataType::Map(_) | DataType::Variant(_) => return None,
                DataType::Struct(inner) => {
                    let inner_schema = min_max_stats_schema(inner)?;
                    DataType::from(inner_schema)
                }
                DataType::Primitive(p) => {
                    if is_skipping_eligible_datatype(p) {
                        field.data_type.clone()
                    } else {
                        return None;
                    }
                }
            };
            Some(StructField {
                name: field.name.clone(),
                data_type,
                nullable: field.nullable,
                metadata: field.metadata.clone(),
            })
        })
        .collect();

    if fields.is_empty() {
        None
    } else {
        StructType::try_new(fields).ok()
    }
}

fn should_include_column(column_path: &[&str], column_names: &[ColumnName]) -> bool {
    column_names
        .iter()
        .any(|name| physical_path_starts_with(column_path, name.path(), true))
}

pub(crate) fn physical_path_starts_with<A: AsRef<str>>(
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

/// Resolve configured logical data-skipping paths to the physical paths written to Parquet and
/// Add.stats. Unknown or non-struct paths are ignored, matching stats-schema selection.
pub(crate) fn physical_data_skipping_columns(
    schema: &StructType,
    columns: &[ColumnName],
    mode: ColumnMappingMode,
) -> Vec<ColumnName> {
    columns
        .iter()
        .filter_map(|column| {
            if column.path().is_empty() {
                return None;
            }
            let mut current = schema;
            let mut physical = Vec::with_capacity(column.path().len());
            for (index, segment) in column.path().iter().enumerate() {
                let field = current
                    .fields()
                    .find(|field| spark_case_insensitive_name_eq(field.name(), segment))?;
                physical.push(field.physical_name(mode).to_string());
                if index + 1 < column.path().len() {
                    let DataType::Struct(children) = field.data_type() else {
                        return None;
                    };
                    current = children;
                }
            }
            Some(ColumnName::new(physical))
        })
        .collect()
}

pub(crate) fn is_skipping_eligible_datatype(data_type: &PrimitiveType) -> bool {
    matches!(
        data_type,
        &PrimitiveType::Byte
            | &PrimitiveType::Short
            | &PrimitiveType::Integer
            | &PrimitiveType::Long
            | &PrimitiveType::Float
            | &PrimitiveType::Double
            | &PrimitiveType::Date
            | &PrimitiveType::Timestamp
            | &PrimitiveType::TimestampNtz
            | &PrimitiveType::String
            | PrimitiveType::Decimal(_)
    )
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

    let mut reader = JsonReaderBuilder::new(Arc::clone(target_schema))
        .with_batch_size(num_rows.max(1))
        .build(Cursor::new(json_lines))
        .map_err(DeltaTableError::generic_err)?;
    let parsed = match reader.next() {
        Some(batch) => batch.map_err(DeltaTableError::generic_err)?,
        None => RecordBatch::new_empty(Arc::clone(target_schema)),
    };
    let parsed: StructArray = parsed.into();
    Ok(StructArray::try_new(
        parsed.fields().clone(),
        parsed.columns().to_vec(),
        validity.finish(),
    )?)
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

    #[test]
    fn stats_schema_includes_required_clustering_columns_and_arrow_types() -> super::DeltaResult<()>
    {
        use datafusion::arrow::datatypes::TimeUnit as ArrowTimeUnit;

        use crate::spec::{
            ArrayType, ColumnMappingMode, ColumnMetadataKey, ColumnName,
            DataSkippingNumIndexedCols, DataType, MapType, MetadataValue, StructField, StructType,
            TableProperties,
        };

        // 35 columns with default numIndexedCols=32 and required c34.
        let wide_fields = (0..35)
            .map(|idx| StructField::nullable(format!("c{idx}"), DataType::LONG))
            .collect::<Vec<_>>();
        let wide_schema = StructType::try_new(wide_fields)?;
        let default_props = TableProperties::default();
        let stats = super::stats_schema(
            &wide_schema,
            &default_props,
            ColumnMappingMode::None,
            &[ColumnName::new(["c34"]), ColumnName::new(["missing"])],
        )?;
        let min_struct = match stats
            .field(STATS_FIELD_MIN_VALUES)
            .map(StructField::data_type)
        {
            Some(DataType::Struct(s)) => s,
            other => return Err(super::DeltaTableError::schema(format!("{other:?}"))),
        };
        let names = min_struct
            .fields()
            .map(|f| f.name().as_str())
            .collect::<Vec<_>>();
        assert_eq!(names.len(), 33);
        assert!(names.contains(&"c0"));
        assert!(names.contains(&"c31"));
        assert!(!names.contains(&"c32"));
        assert!(!names.contains(&"c33"));
        assert!(names.contains(&"c34"));

        // numIndexedCols=0 with required c34 still includes c34.
        let zero_props = TableProperties {
            data_skipping_num_indexed_cols: Some(DataSkippingNumIndexedCols::NumColumns(0)),
            ..Default::default()
        };
        let stats = super::stats_schema(
            &wide_schema,
            &zero_props,
            ColumnMappingMode::None,
            &[ColumnName::new(["c34"])],
        )?;
        let Some(DataType::Struct(min_struct)) = stats
            .field(STATS_FIELD_MIN_VALUES)
            .map(StructField::data_type)
        else {
            return Err(super::DeltaTableError::schema("missing minValues"));
        };
        let names = min_struct
            .fields()
            .map(|f| f.name().as_str())
            .collect::<Vec<_>>();
        assert_eq!(names, vec!["c34"]);

        // Unicode dataSkippingStatsColumns + empty prefix guard + column-mapped nested struct.
        assert!(!super::physical_path_starts_with(
            &["a".to_string()],
            &[],
            true
        ));
        assert!(super::physical_path_starts_with(
            &["café".to_string()],
            &["Café".to_string()],
            true
        ));
        assert!(!super::physical_path_starts_with(
            &["café".to_string()],
            &["Café".to_string()],
            false
        ));

        let mapped_nested = StructType::try_new([
            StructField::nullable("café", DataType::LONG).with_metadata([
                (
                    ColumnMetadataKey::ColumnMappingPhysicalName.as_ref(),
                    MetadataValue::String("col-cafe".to_string()),
                ),
                (
                    ColumnMetadataKey::ColumnMappingId.as_ref(),
                    MetadataValue::Number(1),
                ),
            ]),
            StructField::nullable(
                "s",
                DataType::from(StructType::try_new([
                    StructField::nullable("x", DataType::INTEGER).with_metadata([
                        (
                            ColumnMetadataKey::ColumnMappingPhysicalName.as_ref(),
                            MetadataValue::String("col-x".to_string()),
                        ),
                        (
                            ColumnMetadataKey::ColumnMappingId.as_ref(),
                            MetadataValue::Number(3),
                        ),
                    ]),
                    StructField::nullable("y", DataType::LONG).with_metadata([
                        (
                            ColumnMetadataKey::ColumnMappingPhysicalName.as_ref(),
                            MetadataValue::String("col-y".to_string()),
                        ),
                        (
                            ColumnMetadataKey::ColumnMappingId.as_ref(),
                            MetadataValue::Number(4),
                        ),
                    ]),
                ])?),
            )
            .with_metadata([
                (
                    ColumnMetadataKey::ColumnMappingPhysicalName.as_ref(),
                    MetadataValue::String("col-s".to_string()),
                ),
                (
                    ColumnMetadataKey::ColumnMappingId.as_ref(),
                    MetadataValue::Number(2),
                ),
            ]),
        ])?;
        assert_eq!(
            super::physical_data_skipping_columns(
                &mapped_nested,
                &[
                    ColumnName::new(["Café"]),
                    ColumnName::new(Vec::<String>::new())
                ],
                ColumnMappingMode::Name,
            ),
            vec![ColumnName::new(["col-cafe"])]
        );
        let stats_cols_props = TableProperties {
            data_skipping_stats_columns: Some(vec![
                ColumnName::new(["Café"]),
                ColumnName::new(Vec::<String>::new()),
            ]),
            ..Default::default()
        };
        for mode in [ColumnMappingMode::Name, ColumnMappingMode::Id] {
            let physical_stats = super::stats_schema(
                &mapped_nested,
                &stats_cols_props,
                mode,
                &[ColumnName::new(["col-s", "col-y"])],
            )?
            .make_physical(mode);
            let Some(DataType::Struct(min_struct)) = physical_stats
                .field(STATS_FIELD_MIN_VALUES)
                .map(StructField::data_type)
            else {
                return Err(super::DeltaTableError::schema("missing mapped minValues"));
            };
            let top_names = min_struct
                .fields()
                .map(|f| f.name().as_str())
                .collect::<Vec<_>>();
            assert_eq!(top_names, vec!["col-cafe", "col-s"]);
            let Some(DataType::Struct(nested_s)) =
                min_struct.field("col-s").map(StructField::data_type)
            else {
                return Err(super::DeltaTableError::schema("missing col-s struct"));
            };
            let nested_names = nested_s
                .fields()
                .map(|f| f.name().as_str())
                .collect::<Vec<_>>();
            assert_eq!(nested_names, vec!["col-y"]);
        }

        // A nested stats column path ("s.y") must not falsely match a non-struct column named "s".
        let flat_s_schema = StructType::try_new([StructField::nullable("s", DataType::LONG)])?;
        let nested_stats_props = TableProperties {
            data_skipping_stats_columns: Some(vec![ColumnName::new(["s", "y"])]),
            ..Default::default()
        };
        let flat_stats = super::stats_schema(
            &flat_s_schema,
            &nested_stats_props,
            ColumnMappingMode::None,
            &[],
        )?;
        assert!(flat_stats.field(STATS_FIELD_MIN_VALUES).is_none());
        assert!(flat_stats.field(STATS_FIELD_NULL_COUNT).is_none());

        // Non-eligible types get nullCount only, never empty minValues/maxValues structs.
        let non_eligible_schema = StructType::try_new([
            StructField::nullable("flag", DataType::BOOLEAN),
            StructField::nullable("payload", DataType::BINARY),
            StructField::nullable("arr", DataType::from(ArrayType::new(DataType::LONG, true))),
            StructField::nullable(
                "mp",
                DataType::from(MapType::new(DataType::STRING, DataType::LONG, true)),
            ),
            StructField::nullable("var", DataType::unshredded_variant()),
        ])?;
        let non_eligible_stats = super::stats_schema(
            &non_eligible_schema,
            &zero_props,
            ColumnMappingMode::None,
            &[
                ColumnName::new(["flag"]),
                ColumnName::new(["payload"]),
                ColumnName::new(["arr"]),
                ColumnName::new(["mp"]),
                ColumnName::new(["var"]),
            ],
        )?;
        assert!(non_eligible_stats.field(STATS_FIELD_MIN_VALUES).is_none());
        assert!(non_eligible_stats.field(STATS_FIELD_MAX_VALUES).is_none());
        let Some(DataType::Struct(null_struct)) = non_eligible_stats
            .field(STATS_FIELD_NULL_COUNT)
            .map(StructField::data_type)
        else {
            return Err(super::DeltaTableError::schema("missing nullCount"));
        };
        assert_eq!(null_struct.fields().count(), 5);

        // Arrow type conversion coverage across unsigned, wide string, fixed binary, decimal, and timestamps.
        let arrow_schema = ArrowSchema::new(vec![
            Field::new("u8", ArrowDataType::UInt8, true),
            Field::new("u16", ArrowDataType::UInt16, true),
            Field::new("u32", ArrowDataType::UInt32, true),
            Field::new("i8", ArrowDataType::Int8, true),
            Field::new("f32", ArrowDataType::Float32, true),
            Field::new("dec", ArrowDataType::Decimal128(10, 2), true),
            Field::new("large_utf8", ArrowDataType::LargeUtf8, true),
            Field::new("utf8_view", ArrowDataType::Utf8View, true),
            Field::new("date32", ArrowDataType::Date32, true),
            Field::new(
                "ts_utc",
                ArrowDataType::Timestamp(ArrowTimeUnit::Microsecond, Some("UTC".into())),
                true,
            ),
            Field::new(
                "ts_ntz",
                ArrowDataType::Timestamp(ArrowTimeUnit::Microsecond, None),
                true,
            ),
            Field::new("fixed_bin", ArrowDataType::FixedSizeBinary(4), true),
            Field::new("bool_col", ArrowDataType::Boolean, true),
        ]);
        let converted = StructType::try_from(&arrow_schema)?;
        let arrow_stats = super::stats_schema(
            &converted,
            &zero_props,
            ColumnMappingMode::None,
            &[
                ColumnName::new(["u8"]),
                ColumnName::new(["large_utf8"]),
                ColumnName::new(["utf8_view"]),
                ColumnName::new(["ts_ntz"]),
                ColumnName::new(["fixed_bin"]),
                ColumnName::new(["bool_col"]),
            ],
        )?;
        let Some(DataType::Struct(arrow_min)) = arrow_stats
            .field(STATS_FIELD_MIN_VALUES)
            .map(StructField::data_type)
        else {
            return Err(super::DeltaTableError::schema("missing arrow minValues"));
        };
        let min_names = arrow_min
            .fields()
            .map(|f| f.name().as_str())
            .collect::<Vec<_>>();
        assert_eq!(min_names, vec!["u8", "large_utf8", "utf8_view", "ts_ntz"]);
        let Some(DataType::Struct(arrow_null)) = arrow_stats
            .field(STATS_FIELD_NULL_COUNT)
            .map(StructField::data_type)
        else {
            return Err(super::DeltaTableError::schema("missing arrow nullCount"));
        };
        assert_eq!(arrow_null.fields().count(), 6);
        Ok(())
    }
}
