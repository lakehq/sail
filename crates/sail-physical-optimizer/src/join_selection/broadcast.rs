// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow::datatypes::{DataType, Schema};
use datafusion::common::config::OptimizerOptions;
use datafusion::common::parquet_config::RowGroupRangeAssignment;
use datafusion::common::stats::Precision;
use datafusion::common::{JoinType, Result, Statistics};
use datafusion::datasource::physical_plan::ParquetSource;
use datafusion::physical_expr::expressions::{CastExpr, Column};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::{
    CrossJoinExec, HashJoinExec, JoinOnRef, NestedLoopJoinExec, SortMergeJoinExec,
};
use datafusion::physical_plan::limit::{GlobalLimitExec, LocalLimitExec};
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::statistics::StatisticsArgs;
use datafusion::physical_plan::union::{InterleaveExec, UnionExec};
use datafusion::physical_plan::windows::{BoundedWindowAggExec, WindowAggExec};
use datafusion_datasource::file_scan_config::FileScanConfig;
use datafusion_datasource::source::DataSourceExec;
use sail_common_datafusion::scan::ParquetScanMetadata;
use sail_data_source::formats::parquet::ParquetPayloadSizes;
use sail_physical_plan::coalesce::CoalesceExec;
use sail_physical_plan::range::RangeExec;
use sail_physical_plan::repartition::ExplicitRepartitionExec;
use sail_physical_plan::shared_cte::SharedCteScanExec;

use crate::scan_partitions::selected_row_groups;
use crate::select_semi_join_build_side::grouped_on_keys;
use crate::statistics::{
    estimate_join_byte_size, fixed_data_type_width, fixed_row_width, window_output_bytes,
};

/// A row count alone cannot bound the size of strings or nested values. Use the
/// row threshold only as an additional cap when byte statistics are missing.
pub(crate) fn can_collect(
    plan: &Arc<dyn ExecutionPlan>,
    stats: &Statistics,
    fallback_rows: Option<usize>,
    options: &OptimizerOptions,
    get_stats: impl Fn(&Arc<dyn ExecutionPlan>) -> Result<Arc<Statistics>>,
) -> bool {
    let max_bytes = options.hash_join_single_partition_threshold;
    if max_bytes == 0 {
        return false;
    }
    let width = fixed_row_width(&plan.schema());
    match stats.total_byte_size {
        Precision::Exact(bytes) | Precision::Inexact(bytes) => {
            if bytes > max_bytes {
                return false;
            }
            // An exact file size can still describe encoded Parquet bytes.
            // Check the decoded payload even through projections and wrappers.
            if width.is_none()
                && let Some(bytes) = parquet_build_bytes(plan)
            {
                return bytes <= max_bytes;
            }
        }
        Precision::Absent => {
            let Some(rows) = stats.num_rows.get_value().copied().or(fallback_rows) else {
                return false;
            };
            if rows >= options.hash_join_single_partition_threshold_rows {
                return false;
            }
            if width.is_none() {
                return parquet_build_bytes(plan).is_some_and(|bytes| bytes <= max_bytes);
            }
            if !fits(rows, width, max_bytes) {
                return false;
            }
        }
    }
    if let Precision::Exact(rows) = stats.num_rows
        && width.is_some()
    {
        return fits(rows, width, max_bytes);
    }

    reduction_bytes(plan, width, max_bytes, &get_stats, &mut HashMap::new()).is_some()
}

/// Filters and semi/anti joins emit a projected subset of a single input.
/// Matching rows on the other side decide membership, but can neither add
/// payload to the output nor repeat a retained row.
struct RowSelection<'a> {
    input: &'a Arc<dyn ExecutionPlan>,
    projection: Option<&'a [usize]>,
}

fn row_selection(node: &dyn ExecutionPlan) -> Option<RowSelection<'_>> {
    if let Some(filter) = node.downcast_ref::<FilterExec>() {
        return Some(RowSelection {
            input: filter.input(),
            projection: filter.projection().as_deref(),
        });
    }
    let (kind, projection) = join_projection(node)?;
    let side = match kind {
        JoinType::LeftSemi | JoinType::LeftAnti => 0,
        JoinType::RightSemi | JoinType::RightAnti => 1,
        _ => return None,
    };
    Some(RowSelection {
        input: *node.children().get(side)?,
        projection,
    })
}

fn join_projection(node: &dyn ExecutionPlan) -> Option<(JoinType, Option<&[usize]>)> {
    if let Some(join) = node.downcast_ref::<HashJoinExec>() {
        Some((*join.join_type(), join.projection.as_deref()))
    } else if let Some(join) = node.downcast_ref::<SortMergeJoinExec>() {
        Some((join.join_type(), join.projection.as_deref()))
    } else if node.is::<CrossJoinExec>() {
        // All pairs match and the output concatenates the two schemas.
        Some((JoinType::Inner, None))
    } else {
        let join = node.downcast_ref::<NestedLoopJoinExec>()?;
        Some((*join.join_type(), join.projection().as_deref()))
    }
}

/// Bound a variable-width build using Parquet footers before filtering.
/// Trace each retained payload separately so repeated aliases count and
/// unused columns (including filter-only columns) do not.
fn parquet_build_bytes(plan: &Arc<dyn ExecutionPlan>) -> Option<usize> {
    let mut width = 0usize;
    let mut payloads = Vec::new();
    for (index, field) in plan.schema().fields().iter().enumerate() {
        let size = match field.data_type() {
            DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
            | DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView => {
                payloads.push(index);
                // A 16-byte Arrow view also covers the offsets of a byte array.
                16
            }
            ty => fixed_data_type_width(ty)?,
        };
        width = width
            .checked_add(size)?
            .checked_add(usize::from(field.is_nullable()))?;
    }

    let bound = parquet_payload(plan, payloads, &mut HashMap::new())?;
    width.checked_mul(bound.rows)?.checked_add(bound.bytes)
}

#[derive(Clone, Copy, Default)]
struct PayloadBound {
    rows: usize,
    // Decoded payload only. The final projection determines the fixed bytes
    // per output row, including views and nullability.
    bytes: usize,
}

fn parquet_payload(
    mut plan: &Arc<dyn ExecutionPlan>,
    mut payloads: Vec<usize>,
    ctes: &mut HashMap<(usize, Vec<usize>), PayloadBound>,
) -> Option<PayloadBound> {
    let project = |indices: &mut [usize], expressions: &[ProjectionExpr], input: &Schema| {
        for index in indices {
            let mut expr = &expressions.get(*index)?.expr;
            // UNION can insert a cast to reconcile string representations
            // or nullability. Only a string-to-string cast preserves bytes.
            if let Some(cast) = expr.downcast_ref::<CastExpr>()
                && cast.cast_type().is_string()
                && cast.expr().data_type(input).ok()?.is_string()
            {
                expr = cast.expr();
            }
            *index = expr.downcast_ref::<Column>()?.index();
        }
        Some(())
    };
    loop {
        if let Some(projection) = plan.downcast_ref::<ProjectionExec>() {
            project(
                &mut payloads,
                projection.expr(),
                &projection.input().schema(),
            )?;
            plan = projection.input();
        } else if let Some(scan) = plan.downcast_ref::<SharedCteScanExec>() {
            if let Some(projection) = scan.projection() {
                for index in &mut payloads {
                    *index = *projection.get(*index)?;
                }
            }
            // A producer can be read many times with different projections.
            // Memoize the work, but charge each reference its own payload.
            let key = (scan.cte().id(), payloads);
            if let Some(bound) = ctes.get(&key) {
                return Some(*bound);
            }
            let bound = parquet_payload(scan.cte().plan()?, key.1.clone(), ctes)?;
            ctes.insert(key, bound);
            return Some(bound);
        } else if let Some(selection) = row_selection(plan.as_ref()) {
            if let Some(projection) = selection.projection {
                for index in &mut payloads {
                    *index = *projection.get(*index)?;
                }
            }
            plan = selection.input;
        } else if plan.is::<SortExec>()
            || plan.is::<SortPreservingMergeExec>()
            || plan.is::<ExplicitRepartitionExec>()
            || plan.is::<CoalesceExec>()
            || plan.is::<RepartitionExec>()
            || plan.is::<CoalescePartitionsExec>()
            || plan.is::<GlobalLimitExec>()
            || plan.is::<LocalLimitExec>()
        {
            // A sort or limit can keep the largest values. Use the entire input.
            plan = *plan.children().first()?;
        } else {
            break;
        }
    }
    if plan.is::<UnionExec>() || plan.is::<InterleaveExec>() {
        let mut total = PayloadBound::default();
        for input in plan.children() {
            let bound = parquet_payload(input, payloads.clone(), ctes)?;
            total.rows = total.rows.checked_add(bound.rows)?;
            total.bytes = total.bytes.checked_add(bound.bytes)?;
        }
        return Some(total);
    }
    if let Some((kind, projection)) = join_projection(plan.as_ref()) {
        let children = plan.children();
        let [left, right] = children.as_slice() else {
            return None;
        };
        let split = left.schema().fields().len();
        let mut left_columns = Vec::new();
        let mut right_columns = Vec::new();
        for index in payloads {
            let index = match projection {
                Some(indices) => *indices.get(index)?,
                None => index,
            };
            if index < split {
                left_columns.push(index);
            } else {
                right_columns.push(index - split);
            }
        }
        let left = parquet_payload(left, left_columns, ctes)?;
        let right = parquet_payload(right, right_columns, ctes)?;
        return joined_payload(kind, left, right);
    }
    let source = plan.downcast_ref::<DataSourceExec>()?;
    let scan = source.data_source().downcast_ref::<FileScanConfig>()?;
    if let Some(projection) = scan.file_source.projection() {
        project(
            &mut payloads,
            projection.as_ref(),
            scan.file_source.table_schema().table_schema(),
        )?;
    }
    // Scan partitioning uses the first page of each row group. Keep the
    // whole-file bound for readers with a different range assignment.
    let by_offset = scan
        .file_source
        .downcast_ref::<ParquetSource>()
        .is_some_and(|source| {
            source
                .table_parquet_options()
                .global
                .row_group_range_assignment
                == RowGroupRangeAssignment::StartOffset
        });
    let mut bound = PayloadBound::default();
    for file in scan.file_groups.iter().flat_map(|group| group.iter()) {
        let sizes = file.extensions.get::<ParquetPayloadSizes>();
        // A shared CTE may already have split a file into disjoint ranges.
        // Charge every range occurrence, but only its own row groups.
        let metadata = file.extensions.get::<ParquetScanMetadata>();
        let selected = match (metadata, &file.range) {
            (Some(metadata), Some(_)) if by_offset => {
                Some(selected_row_groups(file, &metadata.row_groups)?)
            }
            _ => None,
        };
        let rows = if let Some(sizes) = sizes
            && selected.is_none()
        {
            sizes.rows
        } else if let Some(metadata) = metadata {
            let range = selected.clone().unwrap_or(0..metadata.row_groups.len());
            metadata
                .row_groups
                .get(range)?
                .iter()
                .try_fold(0usize, |sum, group| {
                    sum.checked_add(usize::try_from(group.num_rows).ok()?)
                })?
        } else {
            // A key-only input can still repeat the other side's strings.
            let Precision::Exact(rows) = file.statistics.as_ref()?.num_rows else {
                return None;
            };
            rows
        };
        bound.rows = bound.rows.checked_add(rows)?;
        for &index in &payloads {
            let fields = scan.file_schema().fields();
            let bytes = if let Some(field) = fields.get(index) {
                let groups = sizes?.bytes.get(field.name())?;
                let range = selected.clone().unwrap_or(0..groups.len());
                groups
                    .get(range)?
                    .iter()
                    .copied()
                    .try_fold(0usize, usize::checked_add)?
            } else {
                // Partition values are stored once per file but emitted on every row.
                let value = file.partition_values.get(index - fields.len())?;
                value
                    .try_as_str()?
                    .unwrap_or_default()
                    .len()
                    .checked_mul(rows)?
            };
            bound.bytes = bound.bytes.checked_add(bytes)?;
        }
    }
    Some(bound)
}

/// Without a uniqueness guarantee, every pair can match. A preserved row
/// may instead appear once with nulls, even when the opposite side is empty.
fn joined_payload(kind: JoinType, left: PayloadBound, right: PayloadBound) -> Option<PayloadBound> {
    let pairs = left.rows.checked_mul(right.rows)?;
    let rows = match kind {
        JoinType::Inner => pairs,
        JoinType::Left => pairs.max(left.rows),
        JoinType::Right => pairs.max(right.rows),
        JoinType::Full => pairs.checked_add(left.rows)?.checked_add(right.rows)?,
        _ => return None,
    };
    let left_bytes = left.bytes.checked_mul(right.rows.max(1))?;
    let right_bytes = right.bytes.checked_mul(left.rows.max(1))?;
    Some(PayloadBound {
        rows,
        bytes: left_bytes.checked_add(right_bytes)?,
    })
}

#[derive(Clone, Default)]
struct Reduction {
    bytes: usize,
    // Replay only the affected paths up to a join. Summing or comparing the
    // input sizes alone misses the multiplicity of duplicate keys.
    unfiltered: Option<Arc<Statistics>>,
}

/// Check the inputs before each selectivity reduction using the projected
/// build width, or their byte statistics for variable-width output. Union
/// branches contribute together, even when they read the same shared CTE.
fn reduction_bytes(
    node: &Arc<dyn ExecutionPlan>,
    width: Option<usize>,
    max_bytes: usize,
    get_stats: &impl Fn(&Arc<dyn ExecutionPlan>) -> Result<Arc<Statistics>>,
    ctes: &mut HashMap<usize, Reduction>,
) -> Option<Reduction> {
    if let Some(scan) = node.downcast_ref::<SharedCteScanExec>() {
        let id = scan.cte().id();
        let mut result = match ctes.get(&id) {
            Some(result) => result.clone(),
            None => {
                let result =
                    reduction_bytes(scan.cte().plan()?, width, max_bytes, get_stats, ctes)?;
                ctes.insert(id, result.clone());
                result
            }
        };
        if let (Some(stats), Some(indices)) = (&result.unfiltered, scan.projection()) {
            if indices.iter().any(|&i| i >= stats.column_statistics.len()) {
                return None;
            }
            result.unfiltered = Some(Arc::new(stats.as_ref().clone().project(Some(&indices))));
        }
        return Some(result);
    }
    // ORDER BY ... LIMIT can be a global sort, or a merge of local TopKs
    // in an already optimized CTE. A local sort's fetch applies per partition.
    let global_fetch = node.is::<GlobalLimitExec>()
        || node.is::<SortPreservingMergeExec>()
        || node
            .downcast_ref::<SortExec>()
            .is_some_and(|sort| !sort.preserve_partitioning());
    // A fixed-width global fetch caps this subtree, but a parent join may
    // repeat the retained rows. Replay the fetch on pre-filter statistics
    // before applying the cap, even if its input exceeds the threshold.
    let fetch_bytes = node
        .fetch()
        .filter(|_| global_fetch)
        .zip(width)
        .and_then(|(rows, width)| rows.checked_mul(width))
        .filter(|&bytes| bytes <= max_bytes);
    let input_limit = if fetch_bytes.is_some() {
        usize::MAX
    } else {
        max_bytes
    };
    let union = node.is::<UnionExec>() || node.is::<InterleaveExec>();
    // A fetch scales bytes by the fraction of rows retained. With variable
    // widths the retained rows can carry the entire input payload.
    let variable_fetch =
        width.is_none() && (node.fetch().is_some() || node.is::<GlobalLimitExec>());
    let selection = row_selection(node.as_ref());
    // A join with unknown key statistics can amplify its inputs even if
    // neither input has a filter. Reuse their statistics for that check.
    let replay_inputs =
        selection.is_some() || node.is::<HashJoinExec>() || node.is::<SortMergeJoinExec>();
    let reduces = variable_fetch || replay_inputs || node.is::<NestedLoopJoinExec>();
    let mut result = Reduction::default();
    let mut inputs = Vec::new();
    let children = match &selection {
        Some(selection) => vec![selection.input],
        None => node.children(),
    };
    for input in children {
        let mut size = 0;
        let mut stats = None;
        if reduces || union {
            let before = get_stats(input).ok()?;
            size = match (before.num_rows.get_value(), width) {
                (Some(&rows), Some(width)) => rows.checked_mul(width)?,
                _ => *before.total_byte_size.get_value()?,
            };
            if size > input_limit {
                return None;
            }
            if replay_inputs {
                stats = Some(before);
            }
        }
        let child = reduction_bytes(input, width, input_limit, get_stats, ctes)?;
        size = size.max(child.bytes);
        result.bytes = if union {
            result.bytes.checked_add(size)?
        } else {
            result.bytes.max(size)
        };
        if result.bytes > input_limit {
            return None;
        }
        inputs.push(child.unfiltered.or(stats));
    }

    if let Some(selection) = selection {
        // A parent join can still multiply these rows. Replay its estimate
        // with the retained input's pre-selection row count and key domains.
        let stats = inputs.pop()??;
        result.unfiltered = Some(match selection.projection {
            Some(indices) => {
                // Statistics::project preserves total bytes even for duplicates.
                if indices.iter().any(|&i| i >= stats.column_statistics.len())
                    || (width.is_none()
                        && indices.iter().collect::<HashSet<_>>().len() != indices.len())
                {
                    return None;
                }
                Arc::new(stats.as_ref().clone().project(Some(&indices)))
            }
            None => stats,
        });
    } else if inputs.iter().any(Option::is_some) {
        let inputs = inputs
            .into_iter()
            .zip(node.children())
            .map(|(stats, input)| stats.or_else(|| get_stats(input).ok()))
            .collect::<Option<Vec<_>>>()?;
        let mut before = node
            .statistics_from_inputs(&inputs, &StatisticsArgs::new())
            .ok()?;
        let bytes = if width.is_none()
            && (node.is::<BoundedWindowAggExec>() || node.is::<WindowAggExec>())
        {
            // DataFusion drops window bytes during replay. Restore them before
            // a parent join can repeat the retained strings for every match.
            let rows = *before.num_rows.get_value()?;
            let bytes = window_output_bytes(node.as_ref(), inputs.first()?, rows)?;
            Arc::make_mut(&mut before).total_byte_size = Precision::Inexact(bytes);
            bytes
        } else {
            replayed_join_bytes(node, &inputs, width, &mut before)?
        };
        result.bytes = result.bytes.max(bytes);
        result.unfiltered = Some(before);
    }

    let mut propagate_bytes = variable_fetch;
    let (copies, added_width) = if width.is_some() {
        (1, 0)
    } else if let Some(source) = node.downcast_ref::<DataSourceExec>()
        && let Some(scan) = source.data_source().downcast_ref::<FileScanConfig>()
        && fixed_row_width(&node.schema()).is_none()
        && scan.file_source.file_type() == "parquet"
    {
        // A missing column or a non-Parquet UNION branch can prevent a
        // complete trace from the root. Encoded file bytes cannot bound
        // decoded strings, including partition values absent from the file.
        result.bytes = parquet_build_bytes(node)?;
        propagate_bytes = true;
        (1, 0)
    } else {
        projection_growth(node.as_ref())?
    };
    if copies > 1 || added_width > 0 {
        // A pushed projection has no separate input node. The scan's byte
        // estimate still describes the input, before computing new fields.
        let input = node
            .downcast_ref::<ProjectionExec>()
            .map(ProjectionExec::input);
        let stats = get_stats(input.unwrap_or(node)).ok()?;
        let bytes = result
            .bytes
            .max(*stats.total_byte_size.get_value()?)
            .checked_mul(copies)?;
        let added = if added_width == 0 {
            0
        } else {
            let rows = *stats.num_rows.get_value()?;
            let size = rows.checked_mul(added_width)?;
            // Apply the same pre-filter check to newly computed fixed-width fields.
            if let Some(input) = input {
                size.max(
                    reduction_bytes(
                        input,
                        Some(added_width),
                        max_bytes,
                        get_stats,
                        &mut HashMap::new(),
                    )?
                    .bytes,
                )
            } else {
                size
            }
        };
        result.bytes = bytes.checked_add(added)?;
        propagate_bytes = true;
    }
    // A parent join can repeat the retained payload many times. Keep the
    // operator's row count and key domains, but carry its wider byte estimate.
    if propagate_bytes {
        let mut stats = result.unfiltered.take().or_else(|| get_stats(node).ok())?;
        let bytes = stats.total_byte_size.get_value().copied().unwrap_or(0);
        Arc::make_mut(&mut stats).total_byte_size = Precision::Inexact(bytes.max(result.bytes));
        result.unfiltered = Some(stats);
    }
    if let Some(bytes) = fetch_bytes {
        result.bytes = bytes;
    }
    (result.bytes <= max_bytes).then_some(result)
}

/// Recompute the size of joins that can emit more rows than either input.
/// The statistics here are private to this walk. A later join needs the
/// adjusted size as well as the replayed row count and key domains.
fn replayed_join_bytes(
    node: &Arc<dyn ExecutionPlan>,
    inputs: &[Arc<Statistics>],
    width: Option<usize>,
    before: &mut Arc<Statistics>,
) -> Option<usize> {
    if node.is::<CrossJoinExec>() {
        // DataFusion already multiplies the replayed input row counts and
        // repeats each side's bytes once per row on the other side.
        return match width {
            Some(width) => before.num_rows.get_value()?.checked_mul(width),
            None => before.total_byte_size.get_value().copied(),
        };
    }
    let (join_type, projection, on) = if let Some(join) = node.downcast_ref::<HashJoinExec>() {
        (*join.join_type(), join.projection.as_deref(), join.on())
    } else if let Some(join) = node.downcast_ref::<SortMergeJoinExec>() {
        (join.join_type(), join.projection.as_deref(), join.on())
    } else {
        return Some(0);
    };
    if !matches!(
        join_type,
        JoinType::Inner | JoinType::Left | JoinType::Right | JoinType::Full
    ) {
        return Some(0);
    }
    let mut rows = *before.num_rows.get_value()?;
    let inputs: &[Arc<Statistics>; 2] = inputs.try_into().ok()?;
    let children = node.children();
    let [left, right] = children.as_slice() else {
        return None;
    };
    // An estimated zero does not prove an empty join. Disjoint non-null
    // ranges can still match repeated nulls on a null-safe composite key.
    if before.num_rows != Precision::Exact(0) {
        rows = rows.max(join_row_bound(
            join_type,
            on,
            [left, right],
            inputs,
            width.is_some(),
        )?);
        Arc::make_mut(before).num_rows = Precision::Inexact(rows);
    }
    if let Some(width) = width {
        return rows.checked_mul(width);
    }
    // A default width for an unknown payload is useful for costing, but
    // cannot bound the bytes repeated by a join.
    for (input, stats) in [left, right].into_iter().zip(inputs) {
        if stats.total_byte_size == Precision::Absent && fixed_row_width(&input.schema()).is_none()
        {
            return None;
        }
    }
    let size = estimate_join_byte_size(
        join_type,
        projection,
        [left.schema(), right.schema()],
        inputs,
        rows,
        &node.schema(),
    );
    let size = size.max(before.total_byte_size.get_value().copied().unwrap_or(0));
    Arc::make_mut(before).total_byte_size = Precision::Inexact(size);
    Some(size)
}

/// Follow aliases of a range ID. A computed expression or a subsequent
/// join can repeat a value even when its source was unique.
fn is_range_id(plan: &Arc<dyn ExecutionPlan>, index: usize) -> bool {
    if let Some(projection) = plan.downcast_ref::<ProjectionExec>() {
        return projection
            .expr()
            .get(index)
            .and_then(|expr| expr.expr.downcast_ref::<Column>())
            .is_some_and(|column| is_range_id(projection.input(), column.index()));
    }
    plan.is::<RangeExec>()
}

/// Missing key statistics can make DataFusion assume distinct keys. Even
/// a wide min/max range can contain just two values. For d distinct values
/// at least d - 1 rows must have a different key from the most frequent one.
fn max_key_frequency(
    plan: &Arc<dyn ExecutionPlan>,
    stats: &Statistics,
    rows: usize,
    keys: &[usize],
) -> usize {
    if keys.iter().any(|&index| is_range_id(plan, index)) || grouped_on_keys(plan, keys) {
        return 1;
    }
    if !matches!(stats.num_rows, Precision::Exact(_)) {
        return rows;
    }
    // A composite key cannot repeat more often than any of its components.
    let distinct = keys
        .iter()
        .filter_map(|&i| {
            let column = stats.column_statistics.get(i)?;
            match (&column.min_value, &column.max_value, column.distinct_count) {
                (_, _, Precision::Exact(n)) if n <= rows => Some(n),
                (Precision::Exact(min), Precision::Exact(max), _) if min != max => Some(2),
                _ => None,
            }
        })
        .max()
        .unwrap_or(1);
    rows.saturating_sub(distinct.saturating_sub(1))
}

fn join_row_bound(
    kind: JoinType,
    on: JoinOnRef<'_>,
    plans: [&Arc<dyn ExecutionPlan>; 2],
    inputs: &[Arc<Statistics>; 2],
    fixed_width: bool,
) -> Option<usize> {
    let left = *inputs[0].num_rows.get_value()?;
    let right = *inputs[1].num_rows.get_value()?;
    // With variable-width output all payload bytes can be concentrated in
    // the most frequent key. Keep the full product for the byte estimate.
    let mut frequency = [left, right];
    if fixed_width {
        for (side, count) in frequency.iter_mut().enumerate() {
            let keys = on
                .iter()
                .filter_map(|(l, r)| [l, r][side].downcast_ref::<Column>().map(Column::index))
                .collect::<Vec<_>>();
            *count = max_key_frequency(plans[side], &inputs[side], *count, &keys);
        }
    }
    // Each preserved input row may instead have a single unmatched output.
    let left_bound = left.checked_mul(frequency[1].max(1))?;
    let right_bound = right.checked_mul(frequency[0].max(1))?;
    match kind {
        JoinType::Inner => Some(left_bound.min(right_bound)),
        JoinType::Left => Some(left_bound.min(right_bound.checked_add(left)?)),
        JoinType::Right => Some(right_bound.min(left_bound.checked_add(right)?)),
        JoinType::Full => Some(
            left_bound
                .checked_add(right)?
                .min(right_bound.checked_add(left)?),
        ),
        _ => None,
    }
}

/// DataFusion carries input bytes through a mixed-width projection as Inexact.
/// A variable-width column may hold all of that payload. Count repeated aliases
/// and new fixed-width fields separately. Computed strings or lists have no bound.
fn projection_growth(node: &dyn ExecutionPlan) -> Option<(usize, usize)> {
    let (exprs, columns) = if let Some(p) = node.downcast_ref::<ProjectionExec>() {
        (p.expr(), p.input().schema().fields().len())
    } else if let Some(source) = node.downcast_ref::<DataSourceExec>()
        && let Some(scan) = source.data_source().downcast_ref::<FileScanConfig>()
        && let Some(projection) = scan.file_source.projection()
    {
        // A shared CTE's producer may already have pushed its projection
        // into the scan before the consuming join is optimized.
        let input = scan.file_source.table_schema().table_schema();
        (projection.as_ref(), input.fields().len())
    } else {
        return Some((1, 0));
    };
    let schema = node.schema();
    if fixed_row_width(&schema).is_some() {
        return Some((1, 0));
    }
    let mut uses = vec![0usize; columns];
    let mut copies = 1;
    let mut added_width = 0usize;
    for (expr, field) in exprs.iter().zip(schema.fields()) {
        let width = fixed_data_type_width(field.data_type());
        if let Some(column) = expr.expr.downcast_ref::<Column>() {
            let count = uses.get_mut(column.index())?;
            *count += 1;
            if width.is_none() {
                copies = copies.max(*count);
            }
            if *count == 1 || width.is_none() {
                continue;
            }
        }
        added_width = added_width.checked_add(width?)?;
    }
    Some((copies, added_width))
}

fn fits(rows: usize, width: Option<usize>, max_bytes: usize) -> bool {
    width
        .and_then(|w| rows.checked_mul(w))
        .is_some_and(|size| size <= max_bytes)
}
