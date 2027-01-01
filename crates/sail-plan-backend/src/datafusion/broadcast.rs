// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow_schema::{DataType, IntervalUnit, Schema, SchemaRef};
use datafusion::common::config::OptimizerOptions;
use datafusion::common::parquet_config::RowGroupRangeAssignment;
use datafusion::common::stats::Precision;
use datafusion::common::{JoinType, Result, Statistics};
use datafusion::datasource::physical_plan::{FileScanConfig, ParquetSource};
use datafusion::datasource::source::DataSourceExec;
use datafusion::physical_expr::expressions::{CastExpr, Column};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::buffer::BufferExec;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::coop::CooperativeExec;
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
use sail_common_datafusion::scan::ParquetScanMetadata;
use sail_data_source::formats::parquet::ParquetPayloadSizes;
use sail_physical_plan::coalesce::CoalesceExec;
use sail_physical_plan::range::RangeExec;
use sail_physical_plan::repartition::ExplicitRepartitionExec;
use sail_physical_plan::shared_cte::SharedCteScanExec;

use crate::kernel::scan::selected_row_groups;

const DEFAULT_VARIABLE_WIDTH_BYTES: usize = 32;

/// Returns whether `plan` fits within Spark's `autoBroadcastJoinThreshold`
/// (`options.hash_join_single_partition_threshold`). When the threshold is 0, automatic
/// broadcast is disabled completely.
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
        Some((JoinType::Inner, None))
    } else {
        let join = node.downcast_ref::<NestedLoopJoinExec>()?;
        Some((*join.join_type(), join.projection().as_deref()))
    }
}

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
            || plan.is::<CooperativeExec>()
            || plan.is::<BufferExec>()
        {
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
    unfiltered: Option<Arc<Statistics>>,
}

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
    let global_fetch = node.is::<GlobalLimitExec>()
        || node.is::<SortPreservingMergeExec>()
        || node
            .downcast_ref::<SortExec>()
            .is_some_and(|sort| !sort.preserve_partitioning());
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
    let variable_fetch =
        width.is_none() && (node.fetch().is_some() || node.is::<GlobalLimitExec>());
    let selection = row_selection(node.as_ref());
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
        let stats = inputs.pop()??;
        result.unfiltered = Some(match selection.projection {
            Some(indices) => {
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
        result.bytes = parquet_build_bytes(node)?;
        propagate_bytes = true;
        (1, 0)
    } else {
        projection_growth(node.as_ref())?
    };
    if copies > 1 || added_width > 0 {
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

fn replayed_join_bytes(
    node: &Arc<dyn ExecutionPlan>,
    inputs: &[Arc<Statistics>],
    width: Option<usize>,
    before: &mut Arc<Statistics>,
) -> Option<usize> {
    if node.is::<CrossJoinExec>() {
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

fn is_range_id(plan: &Arc<dyn ExecutionPlan>, index: usize) -> bool {
    if let Some(coop) = plan.downcast_ref::<CooperativeExec>() {
        return is_range_id(coop.input(), index);
    }
    if let Some(buf) = plan.downcast_ref::<BufferExec>() {
        return is_range_id(buf.input(), index);
    }
    if let Some(projection) = plan.downcast_ref::<ProjectionExec>() {
        return projection
            .expr()
            .get(index)
            .and_then(|expr| expr.expr.downcast_ref::<Column>())
            .is_some_and(|column| is_range_id(projection.input(), column.index()));
    }
    plan.is::<RangeExec>()
}

fn grouped_on_keys(plan: &Arc<dyn ExecutionPlan>, keys: &[usize]) -> bool {
    if let Some(aggregate) = plan.downcast_ref::<AggregateExec>() {
        let grouping = aggregate.group_expr();
        return matches!(
            aggregate.mode(),
            AggregateMode::Final
                | AggregateMode::FinalPartitioned
                | AggregateMode::Single
                | AggregateMode::SinglePartitioned
        ) && grouping.is_single()
            && !grouping.expr().is_empty()
            && keys.iter().all(|&key| key < grouping.expr().len())
            && (0..grouping.expr().len()).all(|key| keys.contains(&key));
    }
    if let Some(projection) = plan.downcast_ref::<ProjectionExec>() {
        let mapped = keys
            .iter()
            .map(|&key| {
                projection
                    .expr()
                    .get(key)?
                    .expr
                    .downcast_ref::<Column>()
                    .map(Column::index)
            })
            .collect::<Option<Vec<_>>>();
        return mapped.is_some_and(|keys| grouped_on_keys(projection.input(), &keys));
    }
    if let Some(filter) = plan.downcast_ref::<FilterExec>() {
        return match filter.projection() {
            Some(projection) => {
                let mapped = keys
                    .iter()
                    .map(|&key| projection.get(key).copied())
                    .collect::<Option<Vec<_>>>();
                mapped.is_some_and(|keys| grouped_on_keys(filter.input(), &keys))
            }
            None => grouped_on_keys(filter.input(), keys),
        };
    }
    let input = if let Some(window) = plan.downcast_ref::<BoundedWindowAggExec>() {
        window.input()
    } else if let Some(window) = plan.downcast_ref::<WindowAggExec>() {
        window.input()
    } else if let Some(sort) = plan.downcast_ref::<SortExec>() {
        sort.input()
    } else if let Some(sort) = plan.downcast_ref::<SortPreservingMergeExec>() {
        sort.input()
    } else if let Some(coop) = plan.downcast_ref::<CooperativeExec>() {
        coop.input()
    } else if let Some(buf) = plan.downcast_ref::<BufferExec>() {
        buf.input()
    } else {
        return false;
    };
    keys.iter().all(|&key| key < input.schema().fields().len()) && grouped_on_keys(input, keys)
}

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

fn projection_growth(node: &dyn ExecutionPlan) -> Option<(usize, usize)> {
    let (exprs, columns) = if let Some(p) = node.downcast_ref::<ProjectionExec>() {
        (p.expr(), p.input().schema().fields().len())
    } else if let Some(source) = node.downcast_ref::<DataSourceExec>()
        && let Some(scan) = source.data_source().downcast_ref::<FileScanConfig>()
        && let Some(projection) = scan.file_source.projection()
    {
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

fn fixed_row_width(schema: &SchemaRef) -> Option<usize> {
    schema.fields().iter().try_fold(0usize, |width, field| {
        width.checked_add(fixed_data_type_width(field.data_type())?)
    })
}

fn estimated_row_width(schema: &SchemaRef) -> usize {
    schema
        .fields()
        .iter()
        .map(|f| fixed_data_type_width(f.data_type()).unwrap_or(DEFAULT_VARIABLE_WIDTH_BYTES))
        .sum::<usize>()
        .max(1)
}

fn fixed_data_type_width(dt: &DataType) -> Option<usize> {
    match dt {
        DataType::Null | DataType::Boolean | DataType::Int8 | DataType::UInt8 => Some(1),
        DataType::Int16 | DataType::UInt16 | DataType::Float16 => Some(2),
        DataType::Int32
        | DataType::UInt32
        | DataType::Float32
        | DataType::Date32
        | DataType::Time32(_)
        | DataType::Interval(IntervalUnit::YearMonth) => Some(4),
        DataType::Int64
        | DataType::UInt64
        | DataType::Float64
        | DataType::Date64
        | DataType::Time64(_)
        | DataType::Timestamp(_, _)
        | DataType::Duration(_)
        | DataType::Interval(IntervalUnit::DayTime) => Some(8),
        DataType::Decimal128(_, _) | DataType::Interval(IntervalUnit::MonthDayNano) => Some(16),
        DataType::Decimal256(_, _) => Some(32),
        DataType::FixedSizeBinary(n) => Some((*n).max(1) as usize),
        _ => None,
    }
}

fn window_output_bytes(plan: &dyn ExecutionPlan, input: &Statistics, rows: usize) -> Option<usize> {
    let schema = plan.schema();
    if let Some(width) = fixed_row_width(&schema) {
        return rows.checked_mul(width);
    }
    let input_cols = plan.children().first()?.schema().fields().len();
    let extra_width = schema
        .fields()
        .iter()
        .skip(input_cols)
        .try_fold(0usize, |width, field| {
            width.checked_add(fixed_data_type_width(field.data_type())?)
        })?;
    input
        .total_byte_size
        .get_value()?
        .checked_add(rows.checked_mul(extra_width)?)
}

fn estimate_join_byte_size(
    join_type: JoinType,
    projection: Option<&[usize]>,
    [left_schema, right_schema]: [SchemaRef; 2],
    input_bases: &[Arc<Statistics>; 2],
    output_rows: usize,
    schema: &SchemaRef,
) -> usize {
    let schema_bytes = output_rows.saturating_mul(estimated_row_width(schema));
    if fixed_row_width(schema).is_some() {
        return schema_bytes;
    }
    let side_retained_width = |side_schema: &SchemaRef,
                               side_stats: &Statistics,
                               retained: &[usize]|
     -> usize {
        if retained.is_empty() {
            return 0;
        }
        let mut fixed_sum = 0usize;
        let mut uses = HashMap::new();
        for &idx in retained {
            if let Some(field) = side_schema.fields().get(idx) {
                if let Some(w) = fixed_data_type_width(field.data_type()) {
                    fixed_sum = fixed_sum.saturating_add(w);
                } else {
                    *uses.entry(idx).or_insert(0usize) += 1;
                }
            }
        }
        let Some(copies) = uses.into_values().max() else {
            return fixed_sum;
        };
        let fallback_width: usize = retained
            .iter()
            .filter_map(|&idx| side_schema.fields().get(idx))
            .map(|f| fixed_data_type_width(f.data_type()).unwrap_or(DEFAULT_VARIABLE_WIDTH_BYTES))
            .sum();
        let Some(&rows) = side_stats.num_rows.get_value() else {
            return fallback_width;
        };
        let Some(&bytes) = side_stats.total_byte_size.get_value() else {
            return fallback_width;
        };
        if rows == 0 {
            return fallback_width;
        }
        let side_avg_width = ((bytes as f64) / (rows as f64)).ceil().max(1.0) as usize;
        let total_fixed_width: usize = side_schema
            .fields()
            .iter()
            .filter_map(|f| fixed_data_type_width(f.data_type()))
            .sum();
        let var_bytes_per_row = side_avg_width.saturating_sub(total_fixed_width);
        fixed_sum
            .saturating_add(var_bytes_per_row.saturating_mul(copies))
            .max(fallback_width)
    };

    let left_len = left_schema.fields().len();
    let right_len = right_schema.fields().len();
    let row_width = match join_type {
        JoinType::LeftSemi | JoinType::LeftAnti | JoinType::LeftMark => {
            let retained: Vec<usize> = match projection {
                Some(proj) => proj.iter().copied().filter(|&i| i < left_len).collect(),
                None => (0..left_len).collect(),
            };
            side_retained_width(&left_schema, &input_bases[0], &retained)
        }
        JoinType::RightSemi | JoinType::RightAnti | JoinType::RightMark => {
            let retained: Vec<usize> = match projection {
                Some(proj) => proj.iter().copied().filter(|&i| i < right_len).collect(),
                None => (0..right_len).collect(),
            };
            side_retained_width(&right_schema, &input_bases[1], &retained)
        }
        JoinType::Inner | JoinType::Left | JoinType::Right | JoinType::Full => {
            let (left_ret, right_ret): (Vec<usize>, Vec<usize>) = match projection {
                Some(proj) => {
                    let mut l = Vec::new();
                    let mut r = Vec::new();
                    for &idx in proj.iter() {
                        if idx < left_len {
                            l.push(idx);
                        } else if idx - left_len < right_len {
                            r.push(idx - left_len);
                        }
                    }
                    (l, r)
                }
                None => ((0..left_len).collect(), (0..right_len).collect()),
            };
            side_retained_width(&left_schema, &input_bases[0], &left_ret).saturating_add(
                side_retained_width(&right_schema, &input_bases[1], &right_ret),
            )
        }
    };
    output_rows
        .saturating_mul(row_width.max(1))
        .max(schema_bytes)
}
