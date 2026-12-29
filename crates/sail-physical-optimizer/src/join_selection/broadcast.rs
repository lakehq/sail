// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow::datatypes::DataType;
use datafusion::common::config::OptimizerOptions;
use datafusion::common::stats::Precision;
use datafusion::common::{JoinType, Result, Statistics};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::{
    HashJoinExec, JoinOnRef, NestedLoopJoinExec, SortMergeJoinExec,
};
use datafusion::physical_plan::limit::GlobalLimitExec;
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::statistics::StatisticsArgs;
use datafusion::physical_plan::union::{InterleaveExec, UnionExec};
use datafusion_datasource::file_scan_config::FileScanConfig;
use datafusion_datasource::source::DataSourceExec;
use sail_data_source::formats::parquet::ParquetPayloadSizes;
use sail_physical_plan::shared_cte::SharedCteScanExec;

use crate::statistics::{
    column_domain_bound, estimate_join_byte_size, fixed_data_type_width, fixed_row_width,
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
        Precision::Exact(bytes) => return bytes <= max_bytes,
        Precision::Inexact(bytes) if bytes > max_bytes => return false,
        Precision::Inexact(_) => {
            // A semi/anti join can estimate output bytes even when the
            // retained scan only has per-column Parquet payload bounds.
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
    let (kind, left, right, projection) = if let Some(join) = node.downcast_ref::<HashJoinExec>() {
        (
            *join.join_type(),
            join.left(),
            join.right(),
            join.projection.as_deref(),
        )
    } else if let Some(join) = node.downcast_ref::<SortMergeJoinExec>() {
        (
            join.join_type(),
            join.left(),
            join.right(),
            join.projection.as_deref(),
        )
    } else {
        let join = node.downcast_ref::<NestedLoopJoinExec>()?;
        (
            *join.join_type(),
            join.left(),
            join.right(),
            join.projection().as_deref(),
        )
    };
    let input = match kind {
        JoinType::LeftSemi | JoinType::LeftAnti => left,
        JoinType::RightSemi | JoinType::RightAnti => right,
        _ => return None,
    };
    Some(RowSelection { input, projection })
}

/// Bound a variable-width build using the Parquet footer *before* filtering.
/// Only follow operators that cannot increase the row count. Trace each
/// retained payload separately so repeated aliases count and unused columns
/// (including filter-only columns) do not.
fn parquet_build_bytes(mut plan: &Arc<dyn ExecutionPlan>) -> Option<usize> {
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

    let project = |indices: &mut [usize], expressions: &[ProjectionExpr]| {
        for index in indices {
            let expr = &expressions.get(*index)?.expr;
            *index = expr.downcast_ref::<Column>()?.index();
        }
        Some(())
    };
    loop {
        if let Some(projection) = plan.downcast_ref::<ProjectionExec>() {
            project(&mut payloads, projection.expr())?;
            plan = projection.input();
        } else if let Some(selection) = row_selection(plan.as_ref()) {
            if let Some(projection) = selection.projection {
                for index in &mut payloads {
                    *index = *projection.get(*index)?;
                }
            }
            plan = selection.input;
        } else {
            break;
        }
    }
    let source = plan.downcast_ref::<DataSourceExec>()?;
    let scan = source.data_source().downcast_ref::<FileScanConfig>()?;
    if let Some(projection) = scan.file_source.projection() {
        project(&mut payloads, projection.as_ref())?;
    }
    let mut total = 0usize;
    for file in scan.file_groups.iter().flat_map(|group| group.iter()) {
        let sizes = file.extensions.get::<ParquetPayloadSizes>()?;
        total = total.checked_add(width.checked_mul(sizes.rows)?)?;
        for &index in &payloads {
            let field = scan.file_schema().fields().get(index)?;
            total = total.checked_add(*sizes.bytes.get(field.name())?)?;
        }
    }
    Some(total)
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
        let bytes = replayed_join_bytes(node, &inputs, width, &mut before)?;
        result.bytes = result.bytes.max(bytes);
        result.unfiltered = Some(before);
    }

    let mut propagate_bytes = variable_fetch;
    if width.is_none()
        && let Some(projection) = node.downcast_ref::<ProjectionExec>()
        && fixed_row_width(&node.schema()).is_none()
    {
        let input = projection.input();
        let (copies, added_width) = projection_growth(projection)?;
        if copies == 1 && added_width == 0 {
            return Some(result);
        }
        let stats = get_stats(input).ok()?;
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
    if rows > 0 && can_repeat_entire_input(on, inputs) {
        let pairs = inputs[0]
            .num_rows
            .get_value()?
            .checked_mul(*inputs[1].num_rows.get_value()?)?;
        rows = rows.max(pairs);
        Arc::make_mut(before).num_rows = Precision::Inexact(rows);
    }
    if let Some(width) = width {
        return rows.checked_mul(width);
    }
    let children = node.children();
    let [left, right] = children.as_slice() else {
        return None;
    };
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

/// Without key statistics DataFusion assumes distinct keys. If both domains
/// are unknown, or one is unknown and the other a singleton, all pairs may
/// match. A fetch can downgrade a singleton's exact bounds to inexact.
fn can_repeat_entire_input(on: JoinOnRef<'_>, inputs: &[Arc<Statistics>; 2]) -> bool {
    let [(left, right)] = on else {
        return false;
    };
    let (Some(left), Some(right)) = (
        left.downcast_ref::<Column>(),
        right.downcast_ref::<Column>(),
    ) else {
        return false;
    };
    let (Some(left), Some(right)) = (
        inputs[0].column_statistics.get(left.index()),
        inputs[1].column_statistics.get(right.index()),
    ) else {
        return false;
    };
    matches!(
        (column_domain_bound(left), column_domain_bound(right)),
        (None, None | Some(1)) | (Some(1), None)
    )
}

/// DataFusion carries input bytes through a mixed-width projection as Inexact.
/// A variable-width column may hold all of that payload. Count repeated aliases
/// and new fixed-width fields separately. Computed strings or lists have no bound.
fn projection_growth(projection: &ProjectionExec) -> Option<(usize, usize)> {
    let mut uses = vec![0usize; projection.input().schema().fields().len()];
    let mut copies = 1;
    let mut added_width = 0usize;
    for (expr, field) in projection.expr().iter().zip(projection.schema().fields()) {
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
