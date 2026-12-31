// SPDX-License-Identifier: Apache-2.0
// SPDX-FileComment: Credit: https://github.com/delta-io/delta-rs/blob/5575ad16bf641420404611d65f4ad7626e9acb16/crates/core/src/kernel/snapshot/log_data.rs
// SPDX-FileAttributionText: License: https://github.com/delta-io/delta-rs/blob/5575ad16bf641420404611d65f4ad7626e9acb16/LICENSE.txt
// SPDX-FileCopyrightText: Copyright (2020) QP Hou and a number of other contributors.
// SPDX-FileCopyrightText: Portions Copyright 2025-2026 LakeSail, Inc.
// SPDX-FileContributor: Modified by LakeSail, Inc. in 2026

use std::collections::HashSet;
use std::sync::Arc;

use ::datafusion::common::stats::{ColumnStatistics, Precision, Statistics};
use arrow_schema::DataType as ArrowDataType;
use datafusion::arrow::array::{
    Array, ArrayRef, BooleanArray, Int64Array, RecordBatch, StringArray, StructArray, UInt64Array,
};
use datafusion::common::Column;
use datafusion::common::scalar::ScalarValue;
use datafusion::physical_optimizer::pruning::PruningStatistics;
use datafusion::physical_plan::Accumulator;
use log::warn;
use sail_common_datafusion::min_max::common::{MaxAccumulator, MinAccumulator};
use sail_common_datafusion::min_max::min_max_agg::float_file_statistics_bounds;

use super::DeltaSnapshot;
use crate::datasource::pruning::{
    arrow_type_contains_timestamp, canonicalize_float_nan_array, canonicalize_float_scalar,
    canonicalize_float_stat_array, widen_timestamp_max_scalar, widen_timestamp_max_stat,
};
use crate::schema::arrow_field_physical_name;
use crate::spec::fields::{
    DV_FIELD_CARDINALITY, FIELD_NAME_DELETION_VECTOR, FIELD_NAME_PARTITION_VALUES_PARSED,
    FIELD_NAME_SIZE, FIELD_NAME_STATS_PARSED, STATS_FIELD_MAX_VALUES, STATS_FIELD_MIN_VALUES,
    STATS_FIELD_NULL_COUNT, STATS_FIELD_NUM_RECORDS, STATS_FIELD_TIGHT_BOUNDS,
};
use crate::spec::{DeltaError as DeltaTableError, DeltaResult};

#[derive(Debug, Clone)]
enum AccumulatorType {
    Min,
    Max,
}

#[derive(Debug, Clone, Copy)]
struct FileRowCounts {
    physical: usize,
    logical: usize,
    wide_bounds: bool,
}

impl FileRowCounts {
    // Round up so even a small live fraction contributes to the byte estimate.
    fn live_share(self, value: usize) -> usize {
        if self.logical == 0 {
            return 0;
        }
        if self.logical == self.physical {
            return value;
        }
        ((value as u128 * self.logical as u128).div_ceil(self.physical as u128)) as usize
    }
}

fn partition_ndv(values: &dyn Array, rows: &[FileRowCounts]) -> Option<usize> {
    if values.len() != rows.len() {
        return None;
    }
    let live = rows
        .iter()
        .enumerate()
        .filter_map(|(i, counts)| (counts.logical > 0 && values.is_valid(i)).then_some(i));
    // Each key represents at least one live non-null row. Bound planner memory for
    // high-cardinality partitions and avoid copying strings out of the snapshot.
    fn count<T: Eq + std::hash::Hash>(keys: impl Iterator<Item = Option<T>>) -> Option<usize> {
        const MAX_DISTINCT_PARTITIONS: usize = 65_536;
        let mut distinct = HashSet::new();
        for key in keys {
            distinct.insert(key?);
            if distinct.len() > MAX_DISTINCT_PARTITIONS {
                return None;
            }
        }
        Some(distinct.len())
    }
    if let Some(strings) = values.as_any().downcast_ref::<StringArray>() {
        count(live.map(|i| Some(strings.value(i))))
    } else {
        count(live.map(|i| {
            ScalarValue::try_from_array(values, i)
                .ok()
                .map(canonicalize_float_scalar)
        }))
    }
}

// TODO validate this works with "wide and narrow" builds / stats

fn partition_value_matches_scalar(partition_value: &str, value: &ScalarValue) -> bool {
    match value {
        ScalarValue::Utf8(Some(value))
        | ScalarValue::Utf8View(Some(value))
        | ScalarValue::LargeUtf8(Some(value)) => partition_value == value,
        ScalarValue::Dictionary(_, inner) => partition_value_matches_scalar(partition_value, inner),
        // FIXME: is this a good enough default or should we sync this with
        //  expr_applicable_for_cols and bail out with None
        _ => value.to_string() == partition_value,
    }
}

/// Pruning/statistics view over a materialized snapshot file batch.
#[derive(Clone)]
pub struct SnapshotPruningStats<'a> {
    data: &'a RecordBatch,
    snapshot: &'a DeltaSnapshot,
    sizes: &'a Int64Array,
    stats: &'a StructArray,
    file_row_counts: Option<Arc<[FileRowCounts]>>,
}

impl<'a> SnapshotPruningStats<'a> {
    pub(crate) fn try_new(data: &'a RecordBatch, snapshot: &'a DeltaSnapshot) -> DeltaResult<Self> {
        let sizes = batch_column::<Int64Array>(data, FIELD_NAME_SIZE)?;
        let stats = batch_column::<StructArray>(data, FIELD_NAME_STATS_PARSED)?;
        let file_row_counts = Self::build_file_row_counts(data, stats);
        Ok(Self {
            data,
            snapshot,
            sizes,
            stats,
            file_row_counts,
        })
    }

    /// The number of files in the log data.
    pub fn num_files(&self) -> usize {
        self.data.num_rows()
    }

    pub(crate) fn exact_num_records(&self) -> Option<usize> {
        match self.num_records() {
            Precision::Exact(value) => Some(value),
            Precision::Inexact(_) | Precision::Absent => None,
        }
    }

    fn resolve_logical_path(
        &self,
        logical_path: &[String],
    ) -> Option<(Vec<String>, ArrowDataType, bool)> {
        let (root, nested) = logical_path.split_first()?;
        let mut field = self
            .snapshot
            .schema()
            .fields()
            .iter()
            .find(|field| field.name() == root)
            .cloned()?;
        let mut physical_path = vec![
            arrow_field_physical_name(
                field.as_ref(),
                self.snapshot.effective_column_mapping_mode(),
            )
            .to_string(),
        ];
        for segment in nested {
            let ArrowDataType::Struct(fields) = field.data_type() else {
                return None;
            };
            field = fields
                .iter()
                .find(|field| field.name() == segment)
                .cloned()?;
            physical_path.push(
                arrow_field_physical_name(
                    field.as_ref(),
                    self.snapshot.effective_column_mapping_mode(),
                )
                .to_string(),
            );
        }
        let is_partition = nested.is_empty()
            && self
                .snapshot
                .metadata()
                .partition_columns()
                .iter()
                .any(|partition| partition == root);
        Some((physical_path, field.data_type().clone(), is_partition))
    }

    fn build_file_row_counts(
        data: &RecordBatch,
        stats: &StructArray,
    ) -> Option<Arc<[FileRowCounts]>> {
        // Delta numRecords remains the physical Parquet row count when a DV is present. Logical
        // output rows subtract the DV cardinality, while wide column stats still describe the
        // physical rows, so retain both counts.
        let physical_rows = stats
            .column_by_name(STATS_FIELD_NUM_RECORDS)?
            .as_any()
            .downcast_ref::<Int64Array>()?;
        if physical_rows.len() != data.num_rows() {
            return None;
        }

        let deletion_vectors = data
            .column_by_name(FIELD_NAME_DELETION_VECTOR)
            .and_then(|column| column.as_any().downcast_ref::<StructArray>());
        let cardinalities = deletion_vectors.and_then(|vectors| {
            vectors
                .column_by_name(DV_FIELD_CARDINALITY)
                .and_then(|column| column.as_any().downcast_ref::<Int64Array>())
        });
        let tight_bounds = stats
            .column_by_name(STATS_FIELD_TIGHT_BOUNDS)
            .and_then(|column| column.as_any().downcast_ref::<BooleanArray>());

        (0..physical_rows.len())
            .map(|row| {
                if physical_rows.is_null(row) {
                    return None;
                }
                let physical = usize::try_from(physical_rows.value(row)).ok()?;
                let has_deletion_vector = deletion_vectors
                    .is_some_and(|vectors| row < vectors.len() && !vectors.is_null(row));
                let deleted = if has_deletion_vector {
                    let cardinalities = cardinalities?;
                    if row >= cardinalities.len() || cardinalities.is_null(row) {
                        return None;
                    }
                    usize::try_from(cardinalities.value(row)).ok()?
                } else {
                    0
                };
                let logical = physical.checked_sub(deleted)?;
                let tight = tight_bounds
                    .filter(|bounds| row < bounds.len() && !bounds.is_null(row))
                    .is_none_or(|bounds| bounds.value(row));
                Some(FileRowCounts {
                    physical,
                    logical,
                    wide_bounds: !tight,
                })
            })
            .collect::<Option<Vec<_>>>()
            .map(Arc::from)
    }

    fn file_row_counts(&self) -> Option<&[FileRowCounts]> {
        self.file_row_counts.as_deref()
    }

    fn column_null_count(&self, physical_path: &[String]) -> Precision<usize> {
        let Some(file_rows) = self.file_row_counts() else {
            return Precision::Absent;
        };
        if file_rows.iter().all(|counts| counts.logical == 0) {
            return Precision::Exact(0);
        }
        let Some(null_counts) =
            nested_stats_column(self.stats, STATS_FIELD_NULL_COUNT, physical_path)
                .and_then(|column| column.as_any().downcast_ref::<Int64Array>())
        else {
            return Precision::Absent;
        };
        if null_counts.len() != file_rows.len() {
            return Precision::Absent;
        }

        let mut total = 0usize;
        for (row, counts) in file_rows.iter().copied().enumerate() {
            if counts.logical == 0 {
                continue;
            }
            if null_counts.is_null(row) {
                return Precision::Absent;
            }
            let Ok(physical_nulls) = usize::try_from(null_counts.value(row)) else {
                return Precision::Absent;
            };
            let maximum_nulls = if counts.wide_bounds {
                counts.physical
            } else {
                counts.logical
            };
            if physical_nulls > maximum_nulls {
                return Precision::Absent;
            }
            let logical_nulls = if !counts.wide_bounds {
                physical_nulls
            } else if physical_nulls == 0 {
                0
            } else if physical_nulls == counts.physical {
                counts.logical
            } else {
                // Delta gives mixed wide counts no meaning, even as physical counts.
                return Precision::Absent;
            };
            let Some(next) = total.checked_add(logical_nulls) else {
                return Precision::Absent;
            };
            total = next;
        }
        Precision::Exact(total)
    }

    fn column_bounds(
        &self,
        stats_field: &str,
        physical_path: &[String],
        fun_type: AccumulatorType,
    ) -> Precision<ScalarValue> {
        let Some(array) = nested_stats_column(self.stats, stats_field, physical_path) else {
            return Precision::Absent;
        };
        let array_ref = array.as_ref();

        if !array_ref.data_type().is_primitive() {
            // Independent child extrema cannot be combined into a lexicographically valid Struct
            // extremum. Nested leaves require a separate typed path consumer.
            return Precision::Absent;
        }

        let Some(file_rows) = self.file_row_counts() else {
            return Precision::Absent;
        };
        if array_ref.len() != file_rows.len() {
            return Precision::Absent;
        }
        let null_counts = nested_stats_column(self.stats, STATS_FIELD_NULL_COUNT, physical_path)
            .and_then(|column| column.as_any().downcast_ref::<Int64Array>());
        let mut contributing_files = Vec::with_capacity(file_rows.len());
        for (row, counts) in file_rows.iter().enumerate() {
            if counts.logical == 0 {
                contributing_files.push(false);
                continue;
            }
            if let Some(null_counts) =
                null_counts.filter(|values| row < values.len() && !values.is_null(row))
            {
                let Ok(nulls) = usize::try_from(null_counts.value(row)) else {
                    return Precision::Absent;
                };
                let maximum_nulls = if counts.wide_bounds {
                    counts.physical
                } else {
                    counts.logical
                };
                if nulls > maximum_nulls {
                    return Precision::Absent;
                }
                // All-null files carry no information in their bounds, even when populated.
                if nulls == maximum_nulls {
                    contributing_files.push(false);
                    continue;
                }
            }
            if array_ref.is_null(row) {
                return Precision::Absent;
            }
            contributing_files.push(true);
        }

        let canonical = canonicalize_float_nan_array(Arc::clone(array));
        exact_bounds_for_files(&canonical, BooleanArray::from(contributing_files), fun_type)
    }

    fn partition_null_count(&self, physical_name: &str) -> Precision<usize> {
        let Some(file_rows) = self.file_row_counts() else {
            return Precision::Absent;
        };
        let Ok(partition_values) =
            batch_column::<StructArray>(self.data, FIELD_NAME_PARTITION_VALUES_PARSED)
        else {
            return Precision::Absent;
        };
        let Some(values) = partition_values.column_by_name(physical_name) else {
            return Precision::Absent;
        };
        if values.len() != file_rows.len() {
            return Precision::Absent;
        }
        file_rows
            .iter()
            .enumerate()
            .try_fold(0usize, |total, (row, counts)| {
                let file_nulls = if counts.logical > 0 && values.is_null(row) {
                    counts.logical
                } else {
                    0
                };
                total.checked_add(file_nulls)
            })
            .map(Precision::Exact)
            .unwrap_or(Precision::Absent)
    }

    fn partition_bounds(
        &self,
        physical_name: &str,
        fun_type: AccumulatorType,
    ) -> Precision<ScalarValue> {
        let Some(file_rows) = self.file_row_counts() else {
            return Precision::Absent;
        };
        let Ok(partition_values) =
            batch_column::<StructArray>(self.data, FIELD_NAME_PARTITION_VALUES_PARSED)
        else {
            return Precision::Absent;
        };
        let Some(values) = partition_values.column_by_name(physical_name) else {
            return Precision::Absent;
        };
        if values.len() != file_rows.len() {
            return Precision::Absent;
        }
        let live_files =
            BooleanArray::from_iter(file_rows.iter().map(|counts| Some(counts.logical > 0)));
        let canonical = canonicalize_float_nan_array(Arc::clone(values));
        exact_bounds_for_files(&canonical, live_files, fun_type)
    }

    fn num_records(&self) -> Precision<usize> {
        let Some(file_rows) = self.file_row_counts() else {
            return Precision::Absent;
        };
        file_rows
            .iter()
            .try_fold(0usize, |total, counts| total.checked_add(counts.logical))
            .map(Precision::Exact)
            .unwrap_or(Precision::Absent)
    }

    fn total_size_files(&self) -> Precision<usize> {
        let rows = self.file_row_counts();
        self.sizes
            .iter()
            .enumerate()
            .try_fold(0usize, |total, (row, size)| {
                let bytes = usize::try_from(size?).ok()?;
                total.checked_add(rows.map_or(bytes, |rows| rows[row].live_share(bytes)))
            })
            .map(Precision::Inexact)
            .unwrap_or(Precision::Absent)
    }

    fn build_column_path_stats(
        &self,
        logical_path: &[String],
        for_planning: bool,
    ) -> Option<ColumnStatistics> {
        let (physical_path, data_type, is_partition) = self.resolve_logical_path(logical_path)?;
        let null_count = if is_partition {
            self.partition_null_count(physical_path.first()?)
        } else if matches!(
            &data_type,
            ArrowDataType::List(_)
                | ArrowDataType::ListView(_)
                | ArrowDataType::LargeList(_)
                | ArrowDataType::LargeListView(_)
                | ArrowDataType::FixedSizeList(_, _)
                | ArrowDataType::Map(_, _)
        ) {
            // Repeated-leaf null counts can include null elements, so an unversioned log value is
            // not safe as an exact aggregate input.
            Precision::Absent
        } else {
            self.column_null_count(&physical_path)
        };

        let min_value = if is_partition {
            self.partition_bounds(physical_path.first()?, AccumulatorType::Min)
        } else {
            self.column_bounds(STATS_FIELD_MIN_VALUES, &physical_path, AccumulatorType::Min)
        };
        let mut min_value = match &min_value {
            Precision::Exact(value) if value.is_null() => Precision::Absent,
            // TODO this is a hack, we should not be casting here but rather when we read the checkpoint data.
            // it seems sometimes the min/max values are stored as nanoseconds and sometimes as microseconds?
            Precision::Exact(ScalarValue::TimestampNanosecond(a, b)) => Precision::Exact(
                ScalarValue::TimestampMicrosecond(a.map(|v| v / 1000), b.clone()),
            ),
            _ => min_value,
        };

        let max_value = if is_partition {
            self.partition_bounds(physical_path.first()?, AccumulatorType::Max)
        } else {
            self.column_bounds(STATS_FIELD_MAX_VALUES, &physical_path, AccumulatorType::Max)
        };
        let mut max_value = match &max_value {
            Precision::Exact(value) if value.is_null() => Precision::Absent,
            Precision::Exact(ScalarValue::TimestampNanosecond(a, b)) => Precision::Exact(
                ScalarValue::TimestampMicrosecond(a.map(|v| v / 1000), b.clone()),
            ),
            _ => max_value,
        };

        let has_wide_bounds = self.file_row_counts().is_none_or(|rows| {
            rows.iter()
                .any(|counts| counts.logical > 0 && counts.wide_bounds)
        });
        if !is_partition && has_wide_bounds {
            min_value = min_value.to_inexact();
            max_value = max_value.to_inexact();
        }
        if !is_partition
            && matches!(
                &data_type,
                ArrowDataType::Decimal32(_, _)
                    | ArrowDataType::Decimal64(_, _)
                    | ArrowDataType::Decimal128(_, _)
                    | ArrowDataType::Decimal256(_, _)
            )
        {
            // Decimal bounds routed through binary floating point may be rounded. They remain
            // useful for pruning, but are not safe inputs for metadata-only extrema.
            min_value = min_value.to_inexact();
            max_value = max_value.to_inexact();
        }
        // TODO: Pruning still uses the float maximum, which leaves out NaN.
        if !is_partition && data_type.is_floating() {
            let non_null_count = match (self.num_records(), &null_count) {
                (Precision::Exact(rows), Precision::Exact(nulls)) => rows.checked_sub(*nulls),
                _ => None,
            };
            (min_value, max_value) =
                float_file_statistics_bounds(min_value, max_value, non_null_count);
        }
        let contains_timestamp = arrow_type_contains_timestamp(&data_type);
        if !is_partition && contains_timestamp {
            min_value = min_value.to_inexact();
            max_value = max_value.map(widen_timestamp_max_scalar).to_inexact();
        }

        // Only planning needs distinct counts. Exact metadata aggregates skip the hash set.
        let distinct_count = if for_planning {
            if is_partition {
                self.file_row_counts()
                    .and_then(|rows| {
                        let partitions = batch_column::<StructArray>(
                            self.data,
                            FIELD_NAME_PARTITION_VALUES_PARSED,
                        )
                        .ok()?;
                        let values = partitions.column_by_name(physical_path.first()?)?;
                        partition_ndv(values.as_ref(), rows)
                    })
                    .map(Precision::Inexact)
                    .unwrap_or(Precision::Absent)
            } else {
                self.non_partition_ndv(
                    &physical_path,
                    &data_type,
                    &min_value,
                    &max_value,
                    &null_count,
                    has_wide_bounds,
                )
            }
        } else {
            Precision::Absent
        };
        Some(ColumnStatistics {
            null_count,
            max_value,
            min_value,
            sum_value: Precision::Absent,
            distinct_count,
            byte_size: Precision::Absent,
        })
    }

    fn non_partition_ndv(
        &self,
        physical_path: &[String],
        data_type: &ArrowDataType,
        min_value: &Precision<ScalarValue>,
        max_value: &Precision<ScalarValue>,
        null_count: &Precision<usize>,
        has_wide_bounds: bool,
    ) -> Precision<usize> {
        let total_rows = self.exact_num_records();
        if total_rows == Some(0) {
            return Precision::Inexact(0);
        }
        let non_null_rows = match (total_rows, null_count) {
            (Some(rows), Precision::Exact(nulls)) => rows.checked_sub(*nulls),
            _ => None,
        };
        if non_null_rows == Some(0) {
            return Precision::Inexact(0);
        }
        let row_cap = non_null_rows.or(total_rows);

        // 1. Boolean columns: exact NDV (0 / 1 / 2) from min/max and null counts.
        if matches!(data_type, ArrowDataType::Boolean) {
            if let (
                Some(ScalarValue::Boolean(Some(min_b))),
                Some(ScalarValue::Boolean(Some(max_b))),
            ) = (min_value.get_value(), max_value.get_value())
            {
                let ndv = if min_b == max_b {
                    1
                } else {
                    row_cap.map_or(2, |cap| 2.min(cap))
                };
                return Precision::Inexact(ndv);
            }
            if let Some(non_null) = non_null_rows {
                return Precision::Inexact(non_null.min(2));
            }
            return Precision::Absent;
        }

        // 2. Single-value / constant files (min == max and non-truncated strings).
        let (constant_exact, constant_lower_bound) =
            self.constant_file_ndv(physical_path, data_type, has_wide_bounds);
        if let Some(exact_ndv) = constant_exact {
            let clamped = row_cap.map_or(exact_ndv, |cap| exact_ndv.min(cap));
            return Precision::Inexact(clamped);
        }

        // 3. Integer / Date columns: conservative domain width upper bound (max - min + 1),
        // clamped to non-null row count and floored by any constant-file lower bound.
        if let (Some(lo), Some(hi), Some(cap)) = (
            min_value.get_value().and_then(discrete_scalar_i128),
            max_value.get_value().and_then(discrete_scalar_i128),
            row_cap,
        ) && lo <= hi
        {
            let domain_width = hi
                .checked_sub(lo)
                .and_then(|diff| diff.checked_add(1))
                .and_then(|width| usize::try_from(width).ok())
                .map_or(cap, |width| width.min(cap));
            let ndv = match constant_lower_bound {
                Some(lb) => domain_width.max(lb).min(cap),
                None => domain_width,
            };
            return Precision::Inexact(ndv);
        }

        Precision::Absent
    }

    /// Inspects per-file `minValues` / `maxValues` for constant (single-value) files.
    /// Returns `(exact_ndv_if_all_constant, lower_bound_from_constant_files)`.
    fn constant_file_ndv(
        &self,
        physical_path: &[String],
        data_type: &ArrowDataType,
        has_wide_bounds: bool,
    ) -> (Option<usize>, Option<usize>) {
        // Timestamps are millisecond-truncated in JSON stats, and binary/nested types do not
        // support safe single-value equality checks.
        if arrow_type_contains_timestamp(data_type)
            || matches!(
                data_type,
                ArrowDataType::Binary
                    | ArrowDataType::LargeBinary
                    | ArrowDataType::BinaryView
                    | ArrowDataType::FixedSizeBinary(_)
            )
            || data_type.is_nested()
        {
            return (None, None);
        }
        let Some(file_rows) = self.file_row_counts() else {
            return (None, None);
        };
        let (Some(min_arr), Some(max_arr)) = (
            nested_stats_column(self.stats, STATS_FIELD_MIN_VALUES, physical_path),
            nested_stats_column(self.stats, STATS_FIELD_MAX_VALUES, physical_path),
        ) else {
            return (None, None);
        };
        if min_arr.len() != file_rows.len() || max_arr.len() != file_rows.len() {
            return (None, None);
        }
        let null_counts = nested_stats_column(self.stats, STATS_FIELD_NULL_COUNT, physical_path)
            .and_then(|c| c.as_any().downcast_ref::<Int64Array>());
        let prefix_len = self
            .snapshot
            .table_properties()
            .data_skipping_string_prefix_length
            .unwrap_or(crate::writer::stats::DEFAULT_STRING_PREFIX_LENGTH);

        const MAX_DISTINCT_SINGLETONS: usize = 65_536;
        let mut distinct: HashSet<ScalarValue> = HashSet::new();
        let mut all_constant = true;
        let mut overflowed = false;
        let mut live_non_null_files = 0usize;

        for (row, counts) in file_rows.iter().enumerate() {
            if counts.logical == 0 {
                continue;
            }
            if let Some(nc) = null_counts.filter(|arr| row < arr.len() && !arr.is_null(row)) {
                let Ok(nulls) = usize::try_from(nc.value(row)) else {
                    all_constant = false;
                    continue;
                };
                let max_nulls = if counts.wide_bounds {
                    counts.physical
                } else {
                    counts.logical
                };
                if nulls == max_nulls {
                    continue;
                }
            }
            live_non_null_files += 1;
            if min_arr.is_null(row) || max_arr.is_null(row) {
                all_constant = false;
                continue;
            }
            let (Ok(min_sv), Ok(max_sv)) = (
                ScalarValue::try_from_array(min_arr.as_ref(), row),
                ScalarValue::try_from_array(max_arr.as_ref(), row),
            ) else {
                all_constant = false;
                continue;
            };
            let min_sv = canonicalize_float_scalar(min_sv);
            let max_sv = canonicalize_float_scalar(max_sv);
            if min_sv.is_null() || max_sv.is_null() || min_sv != max_sv {
                all_constant = false;
                continue;
            }
            if let Some(s) = scalar_as_str(&min_sv)
                && s.len() >= prefix_len
            {
                // String stat may have been truncated at `prefix_len`.
                all_constant = false;
                continue;
            }
            distinct.insert(min_sv);
            if distinct.len() > MAX_DISTINCT_SINGLETONS {
                overflowed = true;
                break;
            }
        }

        if overflowed {
            return (None, None);
        }
        if live_non_null_files == 0 {
            return (Some(0), Some(0));
        }
        let lb = (!distinct.is_empty()).then_some(distinct.len());
        if all_constant && !has_wide_bounds {
            (Some(distinct.len()), lb)
        } else {
            (None, lb)
        }
    }

    pub(crate) fn statistics(&self) -> Option<Statistics> {
        let num_rows = self.num_records();
        let total_byte_size = self.total_size_files();
        let column_statistics = self
            .snapshot
            .schema()
            .fields()
            .iter()
            .map(|field| self.build_column_path_stats(std::slice::from_ref(field.name()), true))
            .collect::<Option<Vec<_>>>()?;
        Some(Statistics {
            num_rows,
            total_byte_size,
            column_statistics,
        })
    }

    fn pick_stats(&self, column: &Column, stats_field: &'static str) -> Option<ArrayRef> {
        let schema = self.snapshot.schema();
        let field = schema.field_with_name(&column.name).ok()?;
        let physical_name =
            arrow_field_physical_name(field, self.snapshot.effective_column_mapping_mode());
        // See issue #1214. Binary type does not support natural order which is required for Datafusion to prune
        if matches!(
            field.data_type(),
            ArrowDataType::Binary | ArrowDataType::LargeBinary | ArrowDataType::BinaryView
        ) {
            return None;
        }
        if self
            .snapshot
            .metadata()
            .partition_columns()
            .contains(&column.name)
        {
            let partition_values =
                match batch_column::<StructArray>(self.data, FIELD_NAME_PARTITION_VALUES_PARSED) {
                    Ok(values) => values,
                    Err(err) => {
                        warn!(
                            "Failed to access partitionValues_parsed for column {}: {err}",
                            column.name()
                        );
                        return None;
                    }
                };
            return partition_values
                .column_by_name(physical_name)
                .cloned()
                .map(canonicalize_float_stat_array);
        }

        let col =
            nested_stats_column(self.stats, stats_field, &[physical_name.to_string()]).cloned()?;
        if stats_field == STATS_FIELD_MIN_VALUES || stats_field == STATS_FIELD_MAX_VALUES {
            // Delta stores independent leaf bounds and may omit unindexed fields.
            // They cannot be cast to a bound for a whole struct comparison.
            if matches!(field.data_type(), ArrowDataType::Struct(_)) {
                return None;
            }
            Some(canonicalize_float_stat_array(col))
        } else {
            Some(col)
        }
    }

    pub(crate) fn pick_nested_stats(
        &self,
        logical_path: &[String],
        stats_field: &'static str,
    ) -> Option<ArrayRef> {
        let (physical_path, leaf_type, is_partition) = self.resolve_logical_path(logical_path)?;
        if is_partition {
            return self.pick_stats(&Column::from_name(logical_path[0].clone()), stats_field);
        }
        if matches!(
            leaf_type,
            ArrowDataType::Binary | ArrowDataType::LargeBinary | ArrowDataType::BinaryView
        ) {
            return None;
        }
        let col = nested_stats_column(self.stats, stats_field, &physical_path).cloned()?;
        if stats_field == STATS_FIELD_MIN_VALUES || stats_field == STATS_FIELD_MAX_VALUES {
            let col = canonicalize_float_stat_array(col);
            if stats_field == STATS_FIELD_MAX_VALUES {
                Some(widen_timestamp_max_stat(col))
            } else {
                Some(col)
            }
        } else {
            Some(col)
        }
    }

    pub(crate) fn nested_null_counts(&self, logical_path: &[String]) -> Option<ArrayRef> {
        let (physical_path, _, is_partition) = self.resolve_logical_path(logical_path)?;
        if is_partition {
            return self.null_counts(&Column::from_name(logical_path[0].clone()));
        }
        let counts = nested_stats_column(self.stats, STATS_FIELD_NULL_COUNT, &physical_path)?;
        let counts = counts.as_any().downcast_ref::<Int64Array>()?;
        let tight_bounds = self
            .stats
            .column_by_name(STATS_FIELD_TIGHT_BOUNDS)
            .and_then(|c| c.as_any().downcast_ref::<BooleanArray>());
        let num_records = self
            .stats
            .column_by_name(STATS_FIELD_NUM_RECORDS)
            .and_then(|c| c.as_any().downcast_ref::<Int64Array>());
        let values: Vec<Option<u64>> = (0..counts.len())
            .map(|row| {
                if counts.is_null(row) {
                    return None;
                }
                let count = counts.value(row);
                if count < 0 {
                    return None;
                }
                let is_tight = tight_bounds
                    .filter(|tb| row < tb.len() && !tb.is_null(row))
                    .is_none_or(|tb| tb.value(row));
                if is_tight || count == 0 {
                    return Some(count as u64);
                }
                let records = num_records
                    .filter(|nr| row < nr.len() && !nr.is_null(row))
                    .map(|nr| nr.value(row));
                if records == Some(count) {
                    Some(count as u64)
                } else {
                    None
                }
            })
            .collect();
        Some(Arc::new(UInt64Array::from(values)))
    }

    pub(crate) fn variant_stat_bounds(
        &self,
        logical_path: &[String],
        normalized_path: &str,
        target_type: &ArrowDataType,
        stats_field: &'static str,
    ) -> Option<ArrayRef> {
        let (physical_path, _, is_partition) = self.resolve_logical_path(logical_path)?;
        if is_partition {
            return None;
        }
        let col = nested_stats_column(self.stats, stats_field, &physical_path)?;
        let encoded = col.as_any().downcast_ref::<StringArray>()?;
        let null_scalar = ScalarValue::try_from(target_type).ok()?;
        let mut has_value = false;
        let scalars: Vec<ScalarValue> = (0..encoded.len())
            .map(|row| {
                if encoded.is_null(row) {
                    null_scalar.clone()
                } else if let Some(val) = crate::writer::stats::decode_variant_stats_bound(
                    encoded.value(row),
                    normalized_path,
                    target_type,
                ) {
                    has_value = true;
                    val
                } else {
                    null_scalar.clone()
                }
            })
            .collect();
        if !has_value {
            return None;
        }
        ScalarValue::iter_to_array(scalars).ok()
    }

    pub(crate) fn variant_all_null_counts(&self, logical_path: &[String]) -> Option<ArrayRef> {
        let (physical_path, _, is_partition) = self.resolve_logical_path(logical_path)?;
        if is_partition {
            return None;
        }
        let counts = nested_stats_column(self.stats, STATS_FIELD_NULL_COUNT, &physical_path)?
            .as_any()
            .downcast_ref::<Int64Array>()?;
        let num_records = self
            .stats
            .column_by_name(STATS_FIELD_NUM_RECORDS)?
            .as_any()
            .downcast_ref::<Int64Array>()?;
        let mut has_all_null = false;
        let values: Vec<Option<u64>> = (0..counts.len())
            .map(|row| {
                if counts.is_null(row) || num_records.is_null(row) {
                    return None;
                }
                let c = counts.value(row);
                let n = num_records.value(row);
                if c >= 0 && c == n {
                    has_all_null = true;
                    Some(c as u64)
                } else {
                    None
                }
            })
            .collect();
        has_all_null.then(|| Arc::new(UInt64Array::from(values)) as ArrayRef)
    }
}

fn discrete_scalar_i128(value: &ScalarValue) -> Option<i128> {
    match value {
        ScalarValue::Int8(Some(v)) => Some(i128::from(*v)),
        ScalarValue::Int16(Some(v)) => Some(i128::from(*v)),
        ScalarValue::Int32(Some(v)) => Some(i128::from(*v)),
        ScalarValue::Int64(Some(v)) => Some(i128::from(*v)),
        ScalarValue::UInt8(Some(v)) => Some(i128::from(*v)),
        ScalarValue::UInt16(Some(v)) => Some(i128::from(*v)),
        ScalarValue::UInt32(Some(v)) => Some(i128::from(*v)),
        ScalarValue::UInt64(Some(v)) => Some(i128::from(*v)),
        ScalarValue::Date32(Some(v)) => Some(i128::from(*v)),
        _ => None,
    }
}

fn scalar_as_str(value: &ScalarValue) -> Option<&str> {
    match value {
        ScalarValue::Utf8(Some(s))
        | ScalarValue::LargeUtf8(Some(s))
        | ScalarValue::Utf8View(Some(s)) => Some(s.as_str()),
        _ => None,
    }
}

fn exact_bounds_for_files(
    values: &ArrayRef,
    contributing_files: BooleanArray,
    accumulator_type: AccumulatorType,
) -> Precision<ScalarValue> {
    if contributing_files.true_count() == 0 {
        return Precision::Absent;
    }
    let Ok(values) = ::datafusion::arrow::compute::filter(values.as_ref(), &contributing_files)
    else {
        return Precision::Absent;
    };
    let accumulator: Option<Box<dyn Accumulator>> =
        match accumulator_type {
            AccumulatorType::Min => MinAccumulator::try_new(values.data_type())
                .map_or(None, |value| Some(Box::new(value))),
            AccumulatorType::Max => MaxAccumulator::try_new(values.data_type())
                .map_or(None, |value| Some(Box::new(value))),
        };
    let Some(mut accumulator) = accumulator else {
        return Precision::Absent;
    };
    accumulator
        .update_batch(std::slice::from_ref(&values))
        .ok()
        .and_then(|_| accumulator.evaluate().ok())
        .map(Precision::Exact)
        .unwrap_or(Precision::Absent)
}

fn batch_column<'a, T: Array + 'static>(batch: &'a RecordBatch, name: &str) -> DeltaResult<&'a T> {
    batch
        .column_by_name(name)
        .and_then(|col| col.as_any().downcast_ref::<T>())
        .ok_or_else(|| DeltaTableError::schema(format!("column {name} not found in log data")))
}

fn nested_stats_column<'a>(
    stats: &'a StructArray,
    stats_field: &str,
    physical_path: &[String],
) -> Option<&'a Arc<dyn Array>> {
    let root = stats
        .column_by_name(stats_field)?
        .as_any()
        .downcast_ref::<StructArray>()?;
    nested_struct_column_path(root, physical_path)
}

fn nested_struct_column_path<'a>(
    array: &'a StructArray,
    path: &[String],
) -> Option<&'a Arc<dyn Array>> {
    let (first, rest) = path.split_first()?;
    let mut current = array.column_by_name(first)?;
    for segment in rest {
        current = current
            .as_any()
            .downcast_ref::<StructArray>()?
            .column_by_name(segment)?;
    }
    Some(current)
}

impl PruningStatistics for SnapshotPruningStats<'_> {
    /// return the minimum values for the named column, if known.
    /// Note: the returned array must contain `num_containers()` rows
    fn min_values(&self, column: &Column) -> Option<ArrayRef> {
        self.pick_stats(column, STATS_FIELD_MIN_VALUES)
    }

    /// return the maximum values for the named column, if known.
    /// Note: the returned array must contain `num_containers()` rows.
    fn max_values(&self, column: &Column) -> Option<ArrayRef> {
        let values = self.pick_stats(column, STATS_FIELD_MAX_VALUES)?;
        if self
            .snapshot
            .metadata()
            .partition_columns()
            .contains(&column.name)
        {
            Some(values)
        } else {
            Some(widen_timestamp_max_stat(values))
        }
    }

    /// return the number of containers (e.g. row groups) being
    /// pruned with these statistics
    fn num_containers(&self) -> usize {
        self.data.num_rows()
    }

    /// return the number of null values for the named column as an
    /// `Option<UInt64Array>`.
    ///
    /// Note: the returned array must contain `num_containers()` rows.
    fn null_counts(&self, column: &Column) -> Option<ArrayRef> {
        if !self
            .snapshot
            .metadata()
            .partition_columns()
            .contains(&column.name)
        {
            let counts = self.pick_stats(column, STATS_FIELD_NULL_COUNT)?;
            let counts = counts.as_any().downcast_ref::<Int64Array>()?;
            let tight_bounds = self
                .stats
                .column_by_name(STATS_FIELD_TIGHT_BOUNDS)
                .and_then(|c| c.as_any().downcast_ref::<BooleanArray>());
            let num_records = self
                .stats
                .column_by_name(STATS_FIELD_NUM_RECORDS)
                .and_then(|c| c.as_any().downcast_ref::<Int64Array>());
            let values: Vec<Option<u64>> = (0..counts.len())
                .map(|row| {
                    if counts.is_null(row) {
                        return None;
                    }
                    let count = counts.value(row);
                    if count < 0 {
                        return None;
                    }
                    let is_tight = tight_bounds
                        .filter(|tb| row < tb.len() && !tb.is_null(row))
                        .is_none_or(|tb| tb.value(row));
                    if is_tight || count == 0 {
                        return Some(count as u64);
                    }
                    let records = num_records
                        .filter(|nr| row < nr.len() && !nr.is_null(row))
                        .map(|nr| nr.value(row));
                    if records == Some(count) {
                        Some(count as u64)
                    } else {
                        None
                    }
                })
                .collect();
            return Some(Arc::new(UInt64Array::from(values)));
        }
        let partition_values = self.pick_stats(column, "__dummy__")?;
        let row_counts = self.row_counts()?;
        let row_counts = row_counts.as_ref().as_any().downcast_ref::<UInt64Array>()?;
        let mut null_counts = Vec::with_capacity(partition_values.len());
        for i in 0..partition_values.len() {
            let null_count = if partition_values.is_null(i) {
                if row_counts.is_null(i) {
                    None
                } else {
                    Some(row_counts.value(i))
                }
            } else {
                Some(0)
            };
            null_counts.push(null_count);
        }
        Some(Arc::new(UInt64Array::from(null_counts)))
    }

    /// return the number of rows for the named column in each container
    /// as an `Option<UInt64Array>`.
    ///
    /// Note: the returned array must contain `num_containers()` rows
    fn row_counts(&self) -> Option<ArrayRef> {
        let row_counts = self
            .stats
            .column_by_name(STATS_FIELD_NUM_RECORDS)?
            .as_any()
            .downcast_ref::<Int64Array>()?;
        let values: Vec<Option<u64>> = (0..row_counts.len())
            .map(|row| {
                if row_counts.is_null(row) {
                    None
                } else {
                    u64::try_from(row_counts.value(row)).ok()
                }
            })
            .collect();
        Some(Arc::new(UInt64Array::from(values)))
    }

    // This function is optional but will optimize partition column pruning
    fn contained(&self, column: &Column, value: &HashSet<ScalarValue>) -> Option<BooleanArray> {
        if value.is_empty()
            || !self
                .snapshot
                .metadata()
                .partition_columns()
                .contains(&column.name)
        {
            return None;
        }

        // Retrieve the partition values for the column
        let partition_values = self.pick_stats(column, "__dummy__")?;

        let partition_values = partition_values
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or(DeltaTableError::generic(
                "failed to downcast string result to StringArray.",
            ))
            .ok()?;

        let mut contains = Vec::with_capacity(partition_values.len());

        for i in 0..partition_values.len() {
            if partition_values.is_null(i) {
                // For IS NULL predicates, we want to include NULL partitions
                let contains_null = value.iter().any(|scalar| scalar.is_null());
                contains.push(contains_null);
            } else {
                contains.push(value.iter().any(|scalar| {
                    partition_value_matches_scalar(partition_values.value(i), scalar)
                }));
            }
        }

        Some(BooleanArray::from(contains))
    }
}

impl sail_common_datafusion::metadata_aggregate::ExactAggregateStatistics
    for SnapshotPruningStats<'_>
{
    fn schema(&self) -> datafusion::arrow::datatypes::SchemaRef {
        Arc::new(self.snapshot.schema().clone())
    }

    fn row_count(&self) -> Option<usize> {
        self.exact_num_records()
    }

    fn column_statistics(&self, logical_path: &[String]) -> Option<ColumnStatistics> {
        self.build_column_path_stats(logical_path, false)
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{Float32Array, Float64Array};

    use super::*;

    #[test]
    fn partition_ndv_normalizes_floats_and_ignores_nulls_and_deleted_files() {
        let mut rows = [FileRowCounts {
            physical: 2,
            logical: 1,
            wide_bounds: true,
        }; 6];
        rows[5].logical = 0;
        let doubles = Float64Array::from(vec![
            Some(-0.0),
            Some(0.0),
            Some(f64::NAN),
            Some(f64::from_bits(0xfff8_0000_0000_0001)),
            None,
            Some(42.0),
        ]);
        let floats = Float32Array::from(vec![
            Some(-0.0),
            Some(0.0),
            Some(f32::NAN),
            Some(f32::from_bits(0xffc0_0001)),
            None,
            Some(42.0),
        ]);
        assert_eq!(partition_ndv(&floats, &rows), Some(2));
        assert_eq!(partition_ndv(&doubles, &rows), Some(2));
        assert_eq!(
            partition_ndv(&StringArray::from(vec![None::<&str>; 6]), &rows),
            Some(0)
        );
    }

    #[test]
    fn non_partition_ndv_derives_boolean_constant_and_integer_domain_bounds() -> DeltaResult<()> {
        use std::collections::HashMap;

        use crate::spec::{Add, Metadata, Protocol, StructField, StructType};

        let schema = StructType::try_new(vec![
            StructField::nullable("flag", crate::spec::DataType::BOOLEAN),
            StructField::nullable("code", crate::spec::DataType::INTEGER),
            StructField::nullable("status", crate::spec::DataType::STRING),
            StructField::nullable("long_str", crate::spec::DataType::STRING),
        ])?;
        let metadata = Metadata::try_new(None, None, schema, vec![], 0, HashMap::new())?;
        let protocol = Protocol::new(1, 2, None, None);

        let long_a = "a".repeat(32);
        let long_b = "a".repeat(32);
        let make_add = |path: &str, stats: &str| Add {
            path: path.to_string(),
            size: 100,
            partition_values: HashMap::new(),
            modification_time: 0,
            data_change: true,
            stats: Some(stats.to_string()),
            tags: None,
            deletion_vector: None,
            base_row_id: None,
            default_row_commit_version: None,
            clustering_provider: None,
            commit_version: None,
            commit_timestamp: None,
        };
        let adds = vec![
            make_add(
                "f0.parquet",
                &format!(
                    r#"{{"numRecords":10,"minValues":{{"code":1,"status":"open","long_str":"{long_a}"}},"maxValues":{{"code":5,"status":"open","long_str":"{long_b}"}},"nullCount":{{"flag":0,"code":0,"status":0,"long_str":0}}}}"#
                ),
            ),
            make_add(
                "f1.parquet",
                &format!(
                    r#"{{"numRecords":10,"minValues":{{"code":3,"status":"closed","long_str":"{long_a}"}},"maxValues":{{"code":8,"status":"closed","long_str":"{long_b}"}},"nullCount":{{"flag":0,"code":0,"status":0,"long_str":0}}}}"#
                ),
            ),
        ];
        let snap =
            crate::snapshot::tests::test_snapshot_with_adds(protocol, metadata, Vec::new(), adds);
        let stats = snap
            .pruning_stats()?
            .statistics()
            .ok_or_else(|| DeltaTableError::generic("expected snapshot statistics".to_string()))?;
        // flag (Boolean, non-null rows > 1, no min/max) -> Inexact(2)
        assert_eq!(
            stats.column_statistics[0].distinct_count,
            Precision::Inexact(2)
        );
        // code (Int32, min=1, max=8 -> domain width 8, <= 20 non-null rows) -> Inexact(8)
        assert_eq!(
            stats.column_statistics[1].distinct_count,
            Precision::Inexact(8)
        );
        // status (short constant strings "open" & "closed", tight bounds) -> Inexact(2)
        assert_eq!(
            stats.column_statistics[2].distinct_count,
            Precision::Inexact(2)
        );
        // long_str (32 chars == default prefix length -> possibly truncated) -> Absent
        assert_eq!(stats.column_statistics[3].distinct_count, Precision::Absent);
        Ok(())
    }
}
