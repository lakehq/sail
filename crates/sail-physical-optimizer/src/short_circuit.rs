// SPDX-License-Identifier: Apache-2.0

//! Physical fallibility oracle integration and short-circuit predicate rewrite.
//!
//! Projections absorbed into `DataSourceExec` (`FileSource` projections) and connector scan
//! nodes during `ContextSafeProjectionPushdown` (and streamed-join metadata pushdown) are
//! rewritten at the source projection-pushdown boundary so scan-level projections always
//! retain strict short-circuit evaluation. The full physical plan rewrite runs in
//! `PostFilterPushdown` after static `FilterPushdown(Pre)` has pushed safe guard conjuncts to
//! scans and before `FilterPushdown(Post)` attaches dynamic filters, updating every
//! expression-bearing operator consistently so distribution and ordering requirements stay
//! aligned.

use std::sync::Arc;

use arrow::datatypes::{DataType, Schema, SchemaRef};
use datafusion::common::Result;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::config::ConfigOptions;
use datafusion::physical_expr::aggregate::{AggregateExprBuilder, AggregateFunctionExpr};
use datafusion::physical_expr::expressions::{BinaryExpr, CaseExpr, CastExpr, Column};
use datafusion::physical_expr::projection::ProjectionExprs;
use datafusion::physical_expr::utils::reassign_expr_columns;
use datafusion::physical_expr::window::{
    PlainAggregateWindowExpr, SlidingAggregateWindowExpr, StandardWindowExpr, WindowExpr,
};
use datafusion::physical_expr::{
    LexOrdering, Partitioning, PhysicalExpr, PhysicalSortExpr, RangePartitioning,
};
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::filter::{FilterExec, FilterExecBuilder};
use datafusion::physical_plan::joins::utils::JoinFilter;
use datafusion::physical_plan::joins::{
    HashJoinExec, NestedLoopJoinExec, NestedLoopJoinExecBuilder, PiecewiseMergeJoinExec,
    SortMergeJoinExec, SymmetricHashJoinExec,
};
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::partial_sort::PartialSortExec;
use datafusion::physical_plan::sorts::partitioned_topk::PartitionedTopKExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::windows::{
    BoundedWindowAggExec, WindowAggExec, WindowUDFExpr, create_udwf_window_expr,
};
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
use datafusion_datasource::file::FileSource;
use datafusion_datasource::file_scan_config::FileScanConfig;
use datafusion_datasource::source::DataSourceExec;
use datafusion_expr::Operator;
use sail_common_datafusion::data_type::{decimal_params, unwrap_dictionary_and_ree};
use sail_common_datafusion::fallibility::{
    ScalarUdfCall, physical_expr_can_fail_with, physical_expr_is_volatile_or_can_fail_with,
    physical_expr_node_can_fail_with,
};
use sail_common_datafusion::input_file::InputFileMetadataSource;
use sail_common_datafusion::short_circuit::{
    ShortCircuitBinaryExpr, ShortCircuitCaseExpr, as_case_expr,
};
use sail_delta_lake::physical_plan::DeltaScanByAddsExec;
use sail_function::window::{SparkTemporalRangeUdwf, udwf_rebuilds_losslessly};
use sail_iceberg::physical_plan::{IcebergDeleteApplyExec, IcebergScanByDataFilesExec};
use sail_physical_plan::key_distribution::KeyDistributionExec;
use sail_physical_plan::range_repartition::RangeRepartitionExec;
use sail_physical_plan::repartition::ExplicitRepartitionExec;
use sail_physical_plan::seeded_random::{SeededRandomExec, SeededRandomExprColumn};
use sail_physical_plan::streaming::filter::StreamFilterExec;
use sail_python_udf::udf::is_python_scalar_udf;

fn scalar_udf_can_fail_override(call: &ScalarUdfCall<'_>) -> Option<bool> {
    if is_python_scalar_udf(call.udf) {
        return Some(true);
    }
    sail_function::scalar::scalar_udf_can_fail_override(call)
}

/// Returns `true` when evaluating physical `expr` is volatile or can raise a runtime error
/// under `ansi_mode`.
pub(crate) fn physical_expr_is_volatile_or_can_fail(
    expr: &Arc<dyn PhysicalExpr>,
    schema: &Schema,
    ansi_mode: bool,
) -> bool {
    physical_expr_is_volatile_or_can_fail_with(
        expr,
        schema,
        ansi_mode,
        scalar_udf_can_fail_override,
    )
}

/// Returns `true` when `expr` contains a [`ShortCircuitBinaryExpr`] or a boolean `AND`/`OR`
/// whose right-hand side is volatile or can fail under `ansi_mode`, so pushing it into a scan
/// would bypass [`ShortCircuitBinaryExpr`].
pub(crate) fn physical_expr_needs_short_circuit(
    expr: &Arc<dyn PhysicalExpr>,
    schema: &Schema,
    ansi_mode: bool,
) -> bool {
    expr.exists(|node| {
        if node.downcast_ref::<ShortCircuitBinaryExpr>().is_some() {
            return Ok(true);
        }
        if let Some(binary) = node.downcast_ref::<BinaryExpr>()
            && matches!(binary.op(), Operator::And | Operator::Or)
        {
            return Ok(physical_expr_is_volatile_or_can_fail(
                binary.right(),
                schema,
                ansi_mode,
            ));
        }
        Ok(false)
    })
    .unwrap_or(true)
}

/// Returns `true` when `plan` is either a row-preserving 1-to-1 passthrough or an unfiltered
/// `DataSourceExec` leaf, so pushing an unguarded fallible parent filter into it cannot evaluate
/// the predicate on rows that an intermediate filter, join, or limit would have discarded.
pub(crate) fn can_receive_fallible_parent_filter(plan: &dyn ExecutionPlan) -> bool {
    if let Some(ds) = plan.downcast_ref::<DataSourceExec>() {
        return ds
            .data_source()
            .downcast_ref::<FileScanConfig>()
            .is_some_and(|cfg| cfg.file_source().filter().is_none());
    }
    plan.downcast_ref::<ProjectionExec>().is_some()
        || plan.downcast_ref::<RepartitionExec>().is_some()
        || plan.downcast_ref::<CoalescePartitionsExec>().is_some()
        || plan
            .downcast_ref::<SortExec>()
            .is_some_and(|sort| sort.fetch().is_none())
}

/// Returns `true` when `expr` may be pushed down in physical `FilterPushdown`.
///
/// Volatile expressions and boolean `AND`/`OR` predicates requiring [`ShortCircuitBinaryExpr`]
/// are never pushed. Fallible expressions are allowed only when `allow_fallible` is `true`
/// (the unguarded first conjunct of a `FilterExec` flowing through row-preserving passthroughs
/// into an unfiltered leaf scan).
pub(crate) fn allow_pushdown_for_expr(
    expr: &Arc<dyn PhysicalExpr>,
    schema: &Schema,
    ansi_mode: bool,
    allow_fallible: bool,
) -> bool {
    if !allow_fallible {
        return !physical_expr_is_volatile_or_can_fail(expr, schema, ansi_mode);
    }
    !expr
        .exists(|node| Ok(node.is_volatile_node()))
        .unwrap_or(true)
        && !physical_expr_needs_short_circuit(expr, schema, ansi_mode)
}

/// Returns `true` when `expr` may be pushed into `target` in physical `FilterPushdown`.
///
/// When `target` is a `DataSourceExec` whose `FileSource` carries computed projection expressions
/// (absorbed by `ContextSafeProjectionPushdown`), `FileScanConfig::try_pushdown_filters` will
/// unproject `expr` back onto `table_schema`; this guard validates the unprojected expression
/// so dynamic or static filters referencing a fallible/short-circuit projected column cannot
/// bypass short-circuit evaluation or reorder ahead of an existing scan filter.
pub(crate) fn allow_pushdown_for_target(
    target: &dyn ExecutionPlan,
    expr: &Arc<dyn PhysicalExpr>,
    schema: &Schema,
    ansi_mode: bool,
    allow_fallible: bool,
) -> bool {
    if !allow_pushdown_for_expr(expr, schema, ansi_mode, allow_fallible) {
        return false;
    }
    let Some(ds) = target.downcast_ref::<DataSourceExec>() else {
        return true;
    };
    let Some(cfg) = ds.data_source().downcast_ref::<FileScanConfig>() else {
        return true;
    };
    let Some(projection) = cfg.file_source().projection() else {
        return true;
    };
    if !projection.iter().any(|p| !p.expr.is::<Column>()) {
        return true;
    }
    let table_schema = cfg.file_source().table_schema().table_schema();
    let Ok(unprojected) = projection
        .unproject_expr(expr)
        .and_then(|e| reassign_expr_columns(e, table_schema))
    else {
        return false;
    };
    allow_pushdown_for_expr(
        &unprojected,
        table_schema.as_ref(),
        ansi_mode,
        allow_fallible && cfg.file_source().filter().is_none(),
    )
}

/// Returns `true` when `plan` is a file or connector scan node that can absorb computed
/// projections during `ProjectionPushdown`.
pub(crate) fn is_projection_pushdown_source(plan: &dyn ExecutionPlan) -> bool {
    plan.downcast_ref::<DataSourceExec>()
        .is_some_and(|scan| scan.data_source().is::<FileScanConfig>())
        || plan.is::<DeltaScanByAddsExec>()
        || plan.is::<IcebergScanByDataFilesExec>()
        || plan.is::<IcebergDeleteApplyExec>()
}

fn case_when_contains_short_circuit_binary(case: &CaseExpr) -> Result<bool> {
    if case.expr().is_some() {
        return Ok(false);
    }
    for (when, _) in case.when_then_expr() {
        if when.exists(|node| Ok(node.is::<ShortCircuitBinaryExpr>()))? {
            return Ok(true);
        }
    }
    Ok(false)
}

fn projection_exprs_has_unrewritten_short_circuit_or_case(
    projection: &ProjectionExprs,
    schema: &Schema,
    ansi_mode: bool,
) -> bool {
    projection.iter().any(|proj| {
        proj.expr
            .exists(|node| {
                if let Some(binary) = node.downcast_ref::<BinaryExpr>()
                    && matches!(binary.op(), Operator::And | Operator::Or)
                {
                    return Ok(physical_expr_is_volatile_or_can_fail(
                        binary.right(),
                        schema,
                        ansi_mode,
                    ));
                }
                if let Some(case) = node.downcast_ref::<CaseExpr>() {
                    return case_when_contains_short_circuit_binary(case);
                }
                Ok(false)
            })
            .unwrap_or(true)
    })
}

fn rewrite_projection_exprs_for_schema(
    projection: &ProjectionExprs,
    schema: &Schema,
    ansi_mode: bool,
) -> Result<Option<ProjectionExprs>> {
    let mut changed = false;
    let expressions = projection
        .iter()
        .map(|value| {
            let rewritten = rewrite_expr(Arc::clone(&value.expr), schema, ansi_mode, false)?;
            changed |= rewritten.transformed;
            Ok(ProjectionExpr::new(rewritten.data, value.alias.clone()))
        })
        .collect::<Result<Vec<_>>>()?;
    if !changed {
        return Ok(None);
    }
    Ok(Some(ProjectionExprs::new(expressions)))
}

fn rewrite_projection_exprs(
    projection: &ProjectionExec,
    ansi_mode: bool,
) -> Result<Option<ProjectionExec>> {
    let schema = projection.input().schema();
    let Some(rewritten) = rewrite_projection_exprs_for_schema(
        projection.projection_expr(),
        schema.as_ref(),
        ansi_mode,
    )?
    else {
        return Ok(None);
    };
    Ok(Some(ProjectionExec::try_new_with_schema_metadata(
        rewritten.iter().cloned(),
        Arc::clone(projection.input()),
        &projection.schema(),
    )?))
}

/// Rewrites merged source-level projections on `InputFileMetadataSource` and connector scans
/// (`DeltaScanByAddsExec`, `IcebergScanByDataFilesExec`, `IcebergDeleteApplyExec`) so stacked
/// merges always retain [`ShortCircuitBinaryExpr`] and [`ShortCircuitCaseExpr`].
fn rewrite_source_projection_short_circuit(
    plan: Arc<dyn ExecutionPlan>,
    ansi_mode: bool,
) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
    if let Some(ds) = plan.downcast_ref::<DataSourceExec>()
        && let Some(cfg) = ds.data_source().downcast_ref::<FileScanConfig>()
        && let Some(ims) = cfg.file_source().downcast_ref::<InputFileMetadataSource>()
    {
        let Some(rewritten) = rewrite_projection_exprs_for_schema(
            ims.metadata_projection(),
            ims.table_schema().table_schema().as_ref(),
            ansi_mode,
        )?
        else {
            return Ok(Transformed::no(plan));
        };
        let new_ims = Arc::new(InputFileMetadataSource::try_new_with_projection(
            Arc::clone(ims.file_source()),
            rewritten,
        )?);
        let mut new_cfg = cfg.clone();
        new_cfg.file_source = new_ims;
        return Ok(Transformed::yes(Arc::new(
            ds.clone().with_data_source(Arc::new(new_cfg)),
        )));
    }
    if let Some(scan) = plan.downcast_ref::<DeltaScanByAddsExec>()
        && let Some(projection) = scan.input_file_projection()
    {
        let Some(rewritten) = rewrite_projection_exprs_for_schema(
            projection,
            scan.scan_output_schema().as_ref(),
            ansi_mode,
        )?
        else {
            return Ok(Transformed::no(plan));
        };
        return Ok(Transformed::yes(Arc::new(
            scan.clone().with_input_file_projection(Some(rewritten))?,
        )));
    }
    if let Some(scan) = plan.downcast_ref::<IcebergScanByDataFilesExec>()
        && let Some(projection) = scan.input_file_projection()
    {
        let Some(rewritten) = rewrite_projection_exprs_for_schema(
            projection,
            scan.scan_output_schema().as_ref(),
            ansi_mode,
        )?
        else {
            return Ok(Transformed::no(plan));
        };
        return Ok(Transformed::yes(Arc::new(
            scan.clone().with_input_file_projection(Some(rewritten))?,
        )));
    }
    if let Some(scan) = plan.downcast_ref::<IcebergDeleteApplyExec>()
        && let Some(projection) = scan.input_file_projection()
    {
        let Some(rewritten) = rewrite_projection_exprs_for_schema(
            projection,
            scan.input().schema().as_ref(),
            ansi_mode,
        )?
        else {
            return Ok(Transformed::no(plan));
        };
        return Ok(Transformed::yes(Arc::new(
            scan.clone().with_input_file_projection(Some(rewritten))?,
        )));
    }
    Ok(Transformed::no(plan))
}

/// Rewrites short-circuit predicates inside `projection` before pushing it into a file or
/// connector `source`, and rewrites merged projections absorbed into `InputFileMetadataSource`
/// or connector scans. Plain `FileSource` implementations (e.g. upstream `ParquetSource`) do not
/// expose a projection setter once merged, so stacked merges that would synthesize an unrewritten
/// short-circuit `AND`/`OR` or unwrapped `CASE` remain in `ProjectionExec` above the scan.
pub(crate) fn try_push_projection_into_source(
    source: &dyn ExecutionPlan,
    projection: &ProjectionExec,
    ansi_mode: bool,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let rewritten_owned = rewrite_projection_exprs(projection, ansi_mode)?;
    let effective = rewritten_owned.as_ref().unwrap_or(projection);

    if let Some(ds) = source.downcast_ref::<DataSourceExec>()
        && let Some(cfg) = ds.data_source().downcast_ref::<FileScanConfig>()
        && !cfg.file_source().is::<InputFileMetadataSource>()
        && let Some(existing) = cfg.file_source().projection()
        && existing.iter().any(|p| !p.expr.is::<Column>())
    {
        let table_schema = cfg.file_source().table_schema().table_schema();
        let merged = existing.try_merge(effective.projection_expr())?;
        if projection_exprs_has_unrewritten_short_circuit_or_case(
            &merged,
            table_schema.as_ref(),
            ansi_mode,
        ) {
            return Ok(None);
        }
    }

    let Some(swapped) = source.try_swapping_with_projection(effective)? else {
        return Ok(None);
    };
    Ok(Some(
        rewrite_source_projection_short_circuit(swapped, ansi_mode)?.data,
    ))
}

/// Rewrites `BinaryExpr(And | Or)` with fallible or volatile right-hand sides across `plan`
/// into [`ShortCircuitBinaryExpr`].
pub(crate) fn rewrite_short_circuit_predicates(
    plan: Arc<dyn ExecutionPlan>,
    config: &ConfigOptions,
) -> Result<Arc<dyn ExecutionPlan>> {
    let ansi_mode = config.execution.enable_ansi_mode;
    plan.transform_up(|node| rewrite_plan_node(node, ansi_mode))
        .map(|transformed| transformed.data)
}

fn rewrite_plan_node(
    plan: Arc<dyn ExecutionPlan>,
    ansi_mode: bool,
) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
    if is_projection_pushdown_source(plan.as_ref()) {
        return rewrite_source_projection_short_circuit(plan, ansi_mode);
    }
    if plan.is::<FilterExec>() || plan.is::<StreamFilterExec>() || plan.is::<ProjectionExec>() {
        return rewrite_filter_or_projection(plan, ansi_mode);
    }
    if plan.is::<HashJoinExec>()
        || plan.is::<NestedLoopJoinExec>()
        || plan.is::<SortMergeJoinExec>()
        || plan.is::<PiecewiseMergeJoinExec>()
        || plan.is::<SymmetricHashJoinExec>()
    {
        return rewrite_join(plan, ansi_mode);
    }
    if plan.is::<AggregateExec>() {
        return rewrite_aggregate_exec(plan, ansi_mode);
    }
    if plan.is::<WindowAggExec>() || plan.is::<BoundedWindowAggExec>() {
        return rewrite_window_exec(plan, ansi_mode);
    }
    if plan.is::<RepartitionExec>()
        || plan.is::<ExplicitRepartitionExec>()
        || plan.is::<KeyDistributionExec>()
        || plan.is::<RangeRepartitionExec>()
        || plan.is::<SortExec>()
        || plan.is::<PartialSortExec>()
        || plan.is::<SortPreservingMergeExec>()
        || plan.is::<PartitionedTopKExec>()
    {
        return rewrite_partition_or_sort_exec(plan, ansi_mode);
    }
    if let Some(seeded) = plan.downcast_ref::<SeededRandomExec>() {
        let schema = seeded.input().schema();
        let mut changed = false;
        let columns = seeded
            .columns()
            .iter()
            .map(|col| {
                let rewritten =
                    rewrite_expr(Arc::clone(&col.expr), schema.as_ref(), ansi_mode, false)?;
                changed |= rewritten.transformed;
                Ok(SeededRandomExprColumn {
                    name: col.name.clone(),
                    expr: rewritten.data,
                    seed: col.seed,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        if !changed {
            return Ok(Transformed::no(plan));
        }
        return Ok(Transformed::yes(Arc::new(SeededRandomExec::try_new(
            Arc::clone(seeded.input()),
            columns,
            seeded.schema(),
        )?)));
    }
    Ok(Transformed::no(plan))
}

fn rewrite_filter_or_projection(
    plan: Arc<dyn ExecutionPlan>,
    ansi_mode: bool,
) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
    if let Some(filter) = plan.downcast_ref::<FilterExec>() {
        let rewritten = rewrite_expr(
            Arc::clone(filter.predicate()),
            filter.input().schema().as_ref(),
            ansi_mode,
            true,
        )?;
        if !rewritten.transformed {
            return Ok(Transformed::no(plan));
        }
        return Ok(Transformed::yes(Arc::new(
            FilterExecBuilder::from(filter)
                .with_predicate(rewritten.data)
                .build()?,
        )));
    }

    if let Some(filter) = plan.downcast_ref::<StreamFilterExec>() {
        let rewritten = rewrite_expr(
            Arc::clone(filter.predicate()),
            filter.input().schema().as_ref(),
            ansi_mode,
            true,
        )?;
        if !rewritten.transformed {
            return Ok(Transformed::no(plan));
        }
        return Ok(Transformed::yes(Arc::new(StreamFilterExec::try_new(
            Arc::clone(filter.input()),
            rewritten.data,
        )?)));
    }

    if let Some(projection) = plan.downcast_ref::<ProjectionExec>() {
        return match rewrite_projection_exprs(projection, ansi_mode)? {
            Some(rebuilt) => Ok(Transformed::yes(Arc::new(rebuilt))),
            None => Ok(Transformed::no(plan)),
        };
    }

    Ok(Transformed::no(plan))
}

fn rewrite_join(
    plan: Arc<dyn ExecutionPlan>,
    ansi_mode: bool,
) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
    if let Some(join) = plan.downcast_ref::<HashJoinExec>() {
        let (new_filter, filter_changed) = rewrite_join_filter(join.filter(), ansi_mode)?;
        let (new_on, on_changed) = rewrite_join_on(
            join.on(),
            join.left().schema().as_ref(),
            join.right().schema().as_ref(),
            ansi_mode,
        )?;
        if !filter_changed && !on_changed {
            return Ok(Transformed::no(plan));
        }
        let mut builder = join.builder();
        if filter_changed {
            builder = builder.with_filter(new_filter);
        }
        if on_changed {
            builder = builder.with_on(new_on);
        }
        return Ok(Transformed::yes(Arc::new(builder.build()?)));
    }

    if let Some(join) = plan.downcast_ref::<NestedLoopJoinExec>() {
        let (new_filter, filter_changed) = rewrite_join_filter(join.filter(), ansi_mode)?;
        if !filter_changed {
            return Ok(Transformed::no(plan));
        }
        let rebuilt = NestedLoopJoinExecBuilder::new(
            Arc::clone(join.left()),
            Arc::clone(join.right()),
            *join.join_type(),
        )
        .with_filter(new_filter)
        .with_projection_ref(join.projection().clone())
        .build()?;
        return Ok(Transformed::yes(Arc::new(rebuilt)));
    }

    if let Some(join) = plan.downcast_ref::<SortMergeJoinExec>() {
        let (new_filter, filter_changed) = rewrite_join_filter(join.filter().as_ref(), ansi_mode)?;
        let (new_on, on_changed) = rewrite_join_on(
            join.on(),
            join.left().schema().as_ref(),
            join.right().schema().as_ref(),
            ansi_mode,
        )?;
        if !filter_changed && !on_changed {
            return Ok(Transformed::no(plan));
        }
        let rebuilt = SortMergeJoinExec::try_new(
            Arc::clone(join.left()),
            Arc::clone(join.right()),
            new_on,
            new_filter,
            join.join_type(),
            join.sort_options().to_vec(),
            join.null_equality(),
        )?;
        let rebuilt = if join.projection.is_some() {
            rebuilt.with_projection(join.projection.clone())?
        } else {
            rebuilt
        };
        return Ok(Transformed::yes(Arc::new(rebuilt)));
    }

    if let Some(join) = plan.downcast_ref::<PiecewiseMergeJoinExec>() {
        let new_buffered = rewrite_expr(
            Arc::clone(&join.on.0),
            join.buffered().schema().as_ref(),
            ansi_mode,
            false,
        )?;
        let new_streamed = rewrite_expr(
            Arc::clone(&join.on.1),
            join.streamed().schema().as_ref(),
            ansi_mode,
            false,
        )?;
        if !new_buffered.transformed && !new_streamed.transformed {
            return Ok(Transformed::no(plan));
        }
        let rebuilt = PiecewiseMergeJoinExec::try_new(
            Arc::clone(join.buffered()),
            Arc::clone(join.streamed()),
            (new_buffered.data, new_streamed.data),
            join.operator,
            join.join_type(),
            join.streamed().output_partitioning().partition_count(),
        )?;
        return Ok(Transformed::yes(Arc::new(rebuilt)));
    }

    if let Some(join) = plan.downcast_ref::<SymmetricHashJoinExec>() {
        let left_schema = join.left().schema();
        let right_schema = join.right().schema();
        let (new_filter, filter_changed) = rewrite_join_filter(join.filter(), ansi_mode)?;
        let (new_on, on_changed) = rewrite_join_on(
            join.on(),
            left_schema.as_ref(),
            right_schema.as_ref(),
            ansi_mode,
        )?;
        let (new_left_sort, left_sort_changed) =
            rewrite_optional_lex_ordering(join.left_sort_exprs(), left_schema.as_ref(), ansi_mode)?;
        let (new_right_sort, right_sort_changed) = rewrite_optional_lex_ordering(
            join.right_sort_exprs(),
            right_schema.as_ref(),
            ansi_mode,
        )?;
        if !filter_changed && !on_changed && !left_sort_changed && !right_sort_changed {
            return Ok(Transformed::no(plan));
        }
        let rebuilt = SymmetricHashJoinExec::try_new(
            Arc::clone(join.left()),
            Arc::clone(join.right()),
            new_on,
            new_filter,
            join.join_type(),
            join.null_equality(),
            new_left_sort,
            new_right_sort,
            join.partition_mode(),
        )?;
        return Ok(Transformed::yes(Arc::new(rebuilt)));
    }

    Ok(Transformed::no(plan))
}

fn rewrite_aggregate_exec(
    plan: Arc<dyn ExecutionPlan>,
    ansi_mode: bool,
) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
    let Some(aggregate) = plan.downcast_ref::<AggregateExec>() else {
        return Ok(Transformed::no(plan));
    };
    if !matches!(
        aggregate.mode(),
        AggregateMode::Partial | AggregateMode::Single | AggregateMode::SinglePartitioned
    ) {
        return Ok(Transformed::no(plan));
    }
    let schema = aggregate.input().schema();

    let mut group_changed = false;
    let group_exprs = aggregate
        .group_expr()
        .expr()
        .iter()
        .map(|(expr, name)| {
            let rewritten = rewrite_expr(Arc::clone(expr), schema.as_ref(), ansi_mode, false)?;
            group_changed |= rewritten.transformed;
            Ok((rewritten.data, name.clone()))
        })
        .collect::<Result<Vec<_>>>()?;

    let mut aggr_changed = false;
    let aggr_exprs = aggregate
        .aggr_expr()
        .iter()
        .map(|value| {
            let (rebuilt_opt, changed) =
                rewrite_aggregate_expr(value.as_ref(), &schema, ansi_mode)?;
            if !changed {
                return Ok(Arc::clone(value));
            }
            let Some(rebuilt) = rebuilt_opt else {
                return Ok(Arc::clone(value));
            };
            aggr_changed = true;
            Ok(Arc::new(rebuilt))
        })
        .collect::<Result<Vec<_>>>()?;

    let mut filter_changed = false;
    let filter_exprs = aggregate
        .filter_expr()
        .iter()
        .map(|filter_opt| match filter_opt {
            Some(filter) => {
                let rewritten = rewrite_expr(Arc::clone(filter), schema.as_ref(), ansi_mode, true)?;
                filter_changed |= rewritten.transformed;
                Ok(Some(rewritten.data))
            }
            None => Ok(None),
        })
        .collect::<Result<Vec<_>>>()?;

    if !group_changed && !aggr_changed && !filter_changed {
        return Ok(Transformed::no(plan));
    }

    if !group_changed && !filter_changed {
        return Ok(Transformed::yes(Arc::new(
            aggregate.with_new_aggr_exprs(aggr_exprs),
        )));
    }

    let group_by = if group_changed {
        let old = aggregate.group_expr();
        PhysicalGroupBy::new(
            group_exprs,
            old.null_expr().to_vec(),
            old.groups().to_vec(),
            old.has_grouping_set(),
        )
    } else {
        aggregate.group_expr().clone()
    };
    let rebuilt = AggregateExec::try_new(
        *aggregate.mode(),
        group_by,
        aggr_exprs,
        filter_exprs,
        Arc::clone(aggregate.input()),
        aggregate.input_schema(),
    )?;
    #[expect(deprecated)]
    let rebuilt = rebuilt.with_limit_options(aggregate.limit_options());
    Ok(Transformed::yes(Arc::new(rebuilt)))
}

fn rewrite_window_exec(
    plan: Arc<dyn ExecutionPlan>,
    ansi_mode: bool,
) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
    if let Some(window) = plan.downcast_ref::<WindowAggExec>() {
        if window.window_expr().is_empty() {
            return Ok(Transformed::no(plan));
        }
        let schema = window.input().schema();
        let (new_window_exprs, changed) =
            rewrite_window_exprs(window.window_expr(), &schema, ansi_mode)?;
        if !changed {
            return Ok(Transformed::no(plan));
        }
        let rebuilt = WindowAggExec::try_new(
            new_window_exprs,
            Arc::clone(window.input()),
            !window.partition_keys().is_empty(),
        )?;
        return Ok(Transformed::yes(Arc::new(rebuilt)));
    }

    if let Some(window) = plan.downcast_ref::<BoundedWindowAggExec>() {
        if window.window_expr().is_empty() {
            return Ok(Transformed::no(plan));
        }
        let schema = window.input().schema();
        let (new_window_exprs, changed) =
            rewrite_window_exprs(window.window_expr(), &schema, ansi_mode)?;
        if !changed {
            return Ok(Transformed::no(plan));
        }
        let rebuilt = BoundedWindowAggExec::try_new(
            new_window_exprs,
            Arc::clone(window.input()),
            window.input_order_mode.clone(),
            !window.partition_keys().is_empty(),
        )?
        .with_state_observer(window.state_observer().cloned())?;
        return Ok(Transformed::yes(Arc::new(rebuilt)));
    }

    Ok(Transformed::no(plan))
}

fn rewrite_partitioning(
    partitioning: &Partitioning,
    schema: &Schema,
    ansi_mode: bool,
) -> Result<Option<Partitioning>> {
    match partitioning {
        Partitioning::Hash(exprs, n) => {
            let (new_exprs, changed) = rewrite_expr_list(exprs, schema, ansi_mode)?;
            if !changed {
                return Ok(None);
            }
            Ok(Some(Partitioning::Hash(new_exprs, *n)))
        }
        Partitioning::Range(range) => {
            let (new_exprs, changed) = rewrite_sort_exprs(range.ordering(), schema, ansi_mode)?;
            if !changed {
                return Ok(None);
            }
            let Some(new_ordering) =
                LexOrdering::new(new_exprs).filter(|o| o.len() == range.ordering().len())
            else {
                return Ok(None);
            };
            Ok(Some(Partitioning::Range(
                RangePartitioning::try_new_with_samples(
                    new_ordering,
                    range.samples().to_vec(),
                    range.partition_count(),
                )?,
            )))
        }
        _ => Ok(None),
    }
}

fn rewrite_partition_or_sort_exec(
    plan: Arc<dyn ExecutionPlan>,
    ansi_mode: bool,
) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
    if let Some(repartition) = plan.downcast_ref::<RepartitionExec>() {
        let schema = repartition.input().schema();
        let Some(new_partitioning) =
            rewrite_partitioning(repartition.partitioning(), schema.as_ref(), ansi_mode)?
        else {
            return Ok(Transformed::no(plan));
        };
        let mut rebuilt =
            RepartitionExec::try_new(Arc::clone(repartition.input()), new_partitioning)?;
        if repartition.preserve_order() {
            rebuilt = rebuilt.with_preserve_order();
        }
        return Ok(Transformed::yes(Arc::new(rebuilt)));
    }

    if let Some(repartition) = plan.downcast_ref::<ExplicitRepartitionExec>() {
        let schema = repartition.input().schema();
        let Some(new_partitioning) = rewrite_partitioning(
            repartition.properties().output_partitioning(),
            schema.as_ref(),
            ansi_mode,
        )?
        else {
            return Ok(Transformed::no(plan));
        };
        return Ok(Transformed::yes(Arc::new(ExplicitRepartitionExec::new(
            Arc::clone(repartition.input()),
            new_partitioning,
        ))));
    }

    if let Some(distribution) = plan.downcast_ref::<KeyDistributionExec>() {
        let schema = distribution.input().schema();
        let (new_keys, changed) =
            rewrite_expr_list(distribution.keys(), schema.as_ref(), ansi_mode)?;
        if !changed {
            return Ok(Transformed::no(plan));
        }
        return Ok(Transformed::yes(Arc::new(KeyDistributionExec::new(
            Arc::clone(distribution.input()),
            new_keys,
            distribution
                .properties()
                .output_partitioning()
                .partition_count(),
        ))));
    }

    if let Some(range) = plan.downcast_ref::<RangeRepartitionExec>() {
        let schema = range.input().schema();
        let (new_exprs, changed) =
            rewrite_sort_exprs(range.ordering(), schema.as_ref(), ansi_mode)?;
        if !changed {
            return Ok(Transformed::no(plan));
        }
        let Some(new_ordering) =
            LexOrdering::new(new_exprs).filter(|o| o.len() == range.ordering().len())
        else {
            return Ok(Transformed::no(plan));
        };
        return Ok(Transformed::yes(Arc::new(
            range.with_ordering(new_ordering)?,
        )));
    }

    if let Some(topk) = plan.downcast_ref::<PartitionedTopKExec>() {
        let schema = topk.input().schema();
        let (new_exprs, changed) = rewrite_sort_exprs(topk.expr(), schema.as_ref(), ansi_mode)?;
        if !changed {
            return Ok(Transformed::no(plan));
        }
        let Some(new_ordering) =
            LexOrdering::new(new_exprs).filter(|o| o.len() == topk.expr().len())
        else {
            return Ok(Transformed::no(plan));
        };
        let mut rebuilt = PartitionedTopKExec::try_new(
            Arc::clone(topk.input()),
            new_ordering,
            topk.partition_prefix_len(),
            topk.fetch(),
            topk.fn_kind(),
        )?;
        if let Some(field) = topk.ranking_field() {
            rebuilt = rebuilt.with_ranking_field(Arc::clone(field))?;
        }
        return Ok(Transformed::yes(Arc::new(rebuilt)));
    }

    if let Some(sort) = plan.downcast_ref::<SortExec>() {
        let schema = sort.input().schema();
        let (new_exprs, changed) = rewrite_sort_exprs(sort.expr(), schema.as_ref(), ansi_mode)?;
        if !changed {
            return Ok(Transformed::no(plan));
        }
        let Some(new_ordering) = LexOrdering::new(new_exprs) else {
            return Ok(Transformed::no(plan));
        };
        let rebuilt = SortExec::new(new_ordering, Arc::clone(sort.input()))
            .with_fetch(sort.fetch())
            .with_preserve_partitioning(sort.preserve_partitioning());
        return Ok(Transformed::yes(Arc::new(rebuilt)));
    }

    if let Some(partial_sort) = plan.downcast_ref::<PartialSortExec>() {
        let schema = partial_sort.input().schema();
        let (new_exprs, changed) =
            rewrite_sort_exprs(partial_sort.expr(), schema.as_ref(), ansi_mode)?;
        if !changed {
            return Ok(Transformed::no(plan));
        }
        let Some(new_ordering) =
            LexOrdering::new(new_exprs).filter(|o| o.len() >= partial_sort.common_prefix_length())
        else {
            return Ok(Transformed::no(plan));
        };
        let rebuilt = PartialSortExec::new(
            new_ordering,
            Arc::clone(partial_sort.input()),
            partial_sort.common_prefix_length(),
        )
        .with_fetch(partial_sort.fetch())
        .with_preserve_partitioning(partial_sort.preserve_partitioning());
        return Ok(Transformed::yes(Arc::new(rebuilt)));
    }

    if let Some(merge) = plan.downcast_ref::<SortPreservingMergeExec>() {
        let schema = merge.input().schema();
        let (new_exprs, changed) = rewrite_sort_exprs(merge.expr(), schema.as_ref(), ansi_mode)?;
        if !changed {
            return Ok(Transformed::no(plan));
        }
        let Some(new_ordering) = LexOrdering::new(new_exprs) else {
            return Ok(Transformed::no(plan));
        };
        let rebuilt = SortPreservingMergeExec::new(new_ordering, Arc::clone(merge.input()))
            .with_fetch(merge.fetch());
        return Ok(Transformed::yes(Arc::new(rebuilt)));
    }

    Ok(Transformed::no(plan))
}

fn rewrite_expr_list(
    exprs: &[Arc<dyn PhysicalExpr>],
    schema: &Schema,
    ansi_mode: bool,
) -> Result<(Vec<Arc<dyn PhysicalExpr>>, bool)> {
    let mut changed = false;
    let rewritten = exprs
        .iter()
        .map(|expr| {
            let next = rewrite_expr(Arc::clone(expr), schema, ansi_mode, false)?;
            changed |= next.transformed;
            Ok(next.data)
        })
        .collect::<Result<Vec<_>>>()?;
    Ok((rewritten, changed))
}

fn rewrite_sort_exprs(
    sort_exprs: &[PhysicalSortExpr],
    schema: &Schema,
    ansi_mode: bool,
) -> Result<(Vec<PhysicalSortExpr>, bool)> {
    let mut changed = false;
    let rewritten = sort_exprs
        .iter()
        .map(|sort| {
            let next = rewrite_expr(Arc::clone(&sort.expr), schema, ansi_mode, false)?;
            changed |= next.transformed;
            Ok(PhysicalSortExpr::new(next.data, sort.options))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok((rewritten, changed))
}

fn rewrite_optional_lex_ordering(
    ordering: Option<&LexOrdering>,
    schema: &Schema,
    ansi_mode: bool,
) -> Result<(Option<LexOrdering>, bool)> {
    let Some(ordering) = ordering else {
        return Ok((None, false));
    };
    let (new_exprs, changed) = rewrite_sort_exprs(ordering, schema, ansi_mode)?;
    if !changed {
        return Ok((Some(ordering.clone()), false));
    }
    match LexOrdering::new(new_exprs) {
        Some(new_ordering) => Ok((Some(new_ordering), true)),
        None => Ok((Some(ordering.clone()), false)),
    }
}

fn rebuild_aggregate_expr(
    value: &AggregateFunctionExpr,
    arguments: Vec<Arc<dyn PhysicalExpr>>,
    ordering: Vec<Arc<dyn PhysicalExpr>>,
    schema: &SchemaRef,
) -> Result<Option<AggregateFunctionExpr>> {
    if !value.is_reversed() {
        return Ok(value.with_new_expressions(arguments, ordering));
    }
    if arguments.len() != value.expressions().len() || ordering.len() != value.order_bys().len() {
        return Ok(None);
    }
    let new_order_bys = value
        .order_bys()
        .iter()
        .zip(ordering)
        .map(|(req, new_expr)| PhysicalSortExpr::new(new_expr, req.options))
        .collect();
    let mut builder = AggregateExprBuilder::new(Arc::new(value.fun().clone()), arguments)
        .order_by(new_order_bys)
        .schema(Arc::clone(schema))
        .alias(value.name().to_string())
        .with_ignore_nulls(value.ignore_nulls())
        .with_distinct(value.is_distinct())
        .with_reversed(true);
    if let Some(human_display) = value.human_display() {
        builder = builder.human_display(human_display);
        if let Some(alias) = value.human_display_alias() {
            builder = builder.human_display_alias(alias);
        }
    }
    builder.build().map(Some)
}

fn rewrite_aggregate_expr(
    value: &AggregateFunctionExpr,
    schema: &SchemaRef,
    ansi_mode: bool,
) -> Result<(Option<AggregateFunctionExpr>, bool)> {
    let (arguments, args_changed) =
        rewrite_expr_list(&value.expressions(), schema.as_ref(), ansi_mode)?;
    let (new_order_bys, order_changed) =
        rewrite_sort_exprs(value.order_bys(), schema.as_ref(), ansi_mode)?;
    if !args_changed && !order_changed {
        return Ok((None, false));
    }
    let ordering = new_order_bys.into_iter().map(|s| s.expr).collect();
    Ok((
        rebuild_aggregate_expr(value, arguments, ordering, schema)?,
        true,
    ))
}

fn rewrite_window_exprs(
    window_exprs: &[Arc<dyn WindowExpr>],
    schema: &SchemaRef,
    ansi_mode: bool,
) -> Result<(Vec<Arc<dyn WindowExpr>>, bool)> {
    let mut any_changed = false;
    let rewritten = window_exprs
        .iter()
        .map(|expr| {
            let (next, changed) = rewrite_window_expr(expr, schema, ansi_mode)?;
            any_changed |= changed;
            Ok(next)
        })
        .collect::<Result<Vec<_>>>()?;
    Ok((rewritten, any_changed))
}

fn rewrite_window_expr(
    window_expr: &Arc<dyn WindowExpr>,
    schema: &SchemaRef,
    ansi_mode: bool,
) -> Result<(Arc<dyn WindowExpr>, bool)> {
    let any = window_expr.as_any();

    if let Some(plain) = any.downcast_ref::<PlainAggregateWindowExpr>() {
        let agg = plain.get_aggregate_expr();
        let (new_agg_opt, agg_changed) = rewrite_aggregate_expr(agg, schema, ansi_mode)?;
        let (new_part, part_changed) =
            rewrite_expr_list(plain.partition_by(), schema.as_ref(), ansi_mode)?;
        let (new_order, order_changed) =
            rewrite_sort_exprs(plain.order_by(), schema.as_ref(), ansi_mode)?;
        if !agg_changed && !part_changed && !order_changed {
            return Ok((Arc::clone(window_expr), false));
        }
        let new_agg = match new_agg_opt {
            Some(rebuilt) => Arc::new(rebuilt),
            None => Arc::new(agg.clone()),
        };
        // Upstream DataFusion 56.0.0 keeps `AggregateWindowExpr` in private module
        // `datafusion_physical_expr::window::window_expr`, so `filter_expr()` is not publicly
        // readable outside `datafusion-physical-expr` (even DataFusion's own window proto codec
        // cannot access it). Sail's window resolver always constructs `filter: None`.
        return Ok((
            Arc::new(PlainAggregateWindowExpr::new(
                new_agg,
                &new_part,
                &new_order,
                Arc::clone(plain.get_window_frame()),
                None,
            )),
            true,
        ));
    }

    if let Some(sliding) = any.downcast_ref::<SlidingAggregateWindowExpr>() {
        let agg = sliding.get_aggregate_expr();
        let (new_agg_opt, agg_changed) = rewrite_aggregate_expr(agg, schema, ansi_mode)?;
        let (new_part, part_changed) =
            rewrite_expr_list(sliding.partition_by(), schema.as_ref(), ansi_mode)?;
        let (new_order, order_changed) =
            rewrite_sort_exprs(sliding.order_by(), schema.as_ref(), ansi_mode)?;
        if !agg_changed && !part_changed && !order_changed {
            return Ok((Arc::clone(window_expr), false));
        }
        // Prefer `with_new_expressions` when supported because it preserves private `self.filter`
        // inside `datafusion-physical-expr`.
        if !agg.is_reversed() && agg.order_bys().is_empty() {
            let new_args = match &new_agg_opt {
                Some(rebuilt) => rebuilt.expressions(),
                None => agg.expressions(),
            };
            let new_order_exprs = new_order.iter().map(|s| Arc::clone(&s.expr)).collect();
            if let Some(rebuilt) = sliding.with_new_expressions(new_args, new_part, new_order_exprs)
            {
                return Ok((rebuilt, true));
            }
            return Ok((Arc::clone(window_expr), false));
        }
        let new_agg = match new_agg_opt {
            Some(rebuilt) => Arc::new(rebuilt),
            None => Arc::new(agg.clone()),
        };
        // Upstream DataFusion 56.0.0 keeps `AggregateWindowExpr::filter_expr()` in a private
        // module; Sail's window resolver always constructs `filter: None`.
        return Ok((
            Arc::new(SlidingAggregateWindowExpr::new(
                new_agg,
                &new_part,
                &new_order,
                Arc::clone(sliding.get_window_frame()),
                None,
            )),
            true,
        ));
    }

    if let Some(standard) = any.downcast_ref::<StandardWindowExpr>() {
        let (new_part, part_changed) =
            rewrite_expr_list(standard.partition_by(), schema.as_ref(), ansi_mode)?;
        let (new_order, order_changed) =
            rewrite_sort_exprs(standard.order_by(), schema.as_ref(), ansi_mode)?;

        // Only rebuild `WindowUDFExpr` directly when the UDWF does not store `ignore_nulls` or
        // `is_reversed` in DataFusion's private `WindowUDFExpr` fields; opaque UDWFs such as
        // `nth_value`/`lead`/`lag` have their short-circuit args materialized in a pre-projection.
        let mut func_changed = false;
        let new_func = if let Some(window_udf) = standard
            .get_standard_func_expr()
            .as_any()
            .downcast_ref::<WindowUDFExpr>()
            && udwf_rebuilds_losslessly(window_udf.fun())
        {
            let filter_idx = window_udf
                .fun()
                .inner()
                .downcast_ref::<SparkTemporalRangeUdwf>()
                .and_then(|u| {
                    u.config()
                        .has_filter
                        .then(|| window_udf.args().len().saturating_sub(1))
                });
            let mut args_changed = false;
            let new_args = window_udf
                .args()
                .iter()
                .enumerate()
                .map(|(idx, arg)| {
                    let rewritten = rewrite_expr(
                        Arc::clone(arg),
                        schema.as_ref(),
                        ansi_mode,
                        filter_idx == Some(idx),
                    )?;
                    args_changed |= rewritten.transformed;
                    Ok(rewritten.data)
                })
                .collect::<Result<Vec<_>>>()?;
            if args_changed {
                func_changed = true;
                create_udwf_window_expr(
                    window_udf.fun(),
                    &new_args,
                    schema.as_ref(),
                    standard.name().to_string(),
                    false,
                )?
            } else {
                Arc::clone(standard.get_standard_func_expr())
            }
        } else {
            Arc::clone(standard.get_standard_func_expr())
        };

        if !func_changed && !part_changed && !order_changed {
            return Ok((Arc::clone(window_expr), false));
        }
        return Ok((
            Arc::new(StandardWindowExpr::new(
                new_func,
                &new_part,
                &new_order,
                Arc::clone(standard.get_window_frame()),
            )),
            true,
        ));
    }

    Ok((Arc::clone(window_expr), false))
}

fn rewrite_join_filter(
    filter: Option<&JoinFilter>,
    ansi_mode: bool,
) -> Result<(Option<JoinFilter>, bool)> {
    let Some(jf) = filter else {
        return Ok((None, false));
    };
    let rewritten = rewrite_expr(
        Arc::clone(jf.expression()),
        jf.schema().as_ref(),
        ansi_mode,
        true,
    )?;
    if !rewritten.transformed {
        return Ok((Some(jf.clone()), false));
    }
    Ok((
        Some(JoinFilter::new(
            rewritten.data,
            jf.column_indices().to_vec(),
            Arc::clone(jf.schema()),
        )),
        true,
    ))
}

type JoinOnPair = (Arc<dyn PhysicalExpr>, Arc<dyn PhysicalExpr>);

fn rewrite_join_on(
    on: &[JoinOnPair],
    left_schema: &Schema,
    right_schema: &Schema,
    ansi_mode: bool,
) -> Result<(Vec<JoinOnPair>, bool)> {
    let mut changed = false;
    let new_on = on
        .iter()
        .map(|(left, right)| {
            let new_left = rewrite_expr(Arc::clone(left), left_schema, ansi_mode, false)?;
            let new_right = rewrite_expr(Arc::clone(right), right_schema, ansi_mode, false)?;
            changed |= new_left.transformed || new_right.transformed;
            Ok((new_left.data, new_right.data))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok((new_on, changed))
}

fn rewrite_expr(
    expr: Arc<dyn PhysicalExpr>,
    schema: &Schema,
    ansi_mode: bool,
    top_level_and_spine: bool,
) -> Result<Transformed<Arc<dyn PhysicalExpr>>> {
    let needs_visit = expr.exists(|node| {
        Ok(node
            .downcast_ref::<BinaryExpr>()
            .is_some_and(|b| matches!(b.op(), Operator::And | Operator::Or))
            || node.is::<ShortCircuitBinaryExpr>())
    })?;
    if !needs_visit {
        return Ok(Transformed::no(expr));
    }
    Ok(rewrite_expr_inner(expr, schema, ansi_mode, top_level_and_spine)?.0)
}

#[derive(Clone, Copy, Debug, Default)]
struct SubtreeFlags {
    can_fail: bool,
    is_volatile: bool,
}

impl SubtreeFlags {
    #[inline]
    fn merge(self, other: Self) -> Self {
        Self {
            can_fail: self.can_fail || other.can_fail,
            is_volatile: self.is_volatile || other.is_volatile,
        }
    }

    #[inline]
    fn needs_short_circuit(self) -> bool {
        self.can_fail || self.is_volatile
    }
}

/// Bottom-up rewrite returning `(rewritten_expr, subtree_flags)`.
///
/// Runs in single-pass $O(N)$ over boolean `AND`/`OR` spines without re-traversing right-hand
/// sides; only `CaseExpr` (and guarded `Float64 -> Decimal` casts or wrapped-literal divisors)
/// consult [`physical_expr_can_fail_with`] once on themselves so `CaseGuard` can refine
/// fallibility before propagating upward.
fn rewrite_expr_inner(
    expr: Arc<dyn PhysicalExpr>,
    schema: &Schema,
    ansi_mode: bool,
    top_level_and_spine: bool,
) -> Result<(Transformed<Arc<dyn PhysicalExpr>>, SubtreeFlags)> {
    if let Some(binary) = expr.downcast_ref::<BinaryExpr>()
        && matches!(binary.op(), Operator::And | Operator::Or)
    {
        let op = *binary.op();
        let child_top_level_and = top_level_and_spine && op == Operator::And;
        let (new_left, left_flags) = rewrite_expr_inner(
            Arc::clone(binary.left()),
            schema,
            ansi_mode,
            child_top_level_and,
        )?;
        let (new_right, right_flags) = rewrite_expr_inner(
            Arc::clone(binary.right()),
            schema,
            ansi_mode,
            child_top_level_and,
        )?;
        let subtree_flags = left_flags.merge(right_flags);
        if right_flags.needs_short_circuit() {
            let short_circuit = ShortCircuitBinaryExpr::try_new(
                new_left.data,
                op,
                new_right.data,
                child_top_level_and,
            )?;
            return Ok((Transformed::yes(Arc::new(short_circuit)), subtree_flags));
        }
        if new_left.transformed || new_right.transformed {
            return Ok((
                Transformed::yes(Arc::new(BinaryExpr::new(new_left.data, op, new_right.data))),
                subtree_flags,
            ));
        }
        return Ok((Transformed::no(expr), subtree_flags));
    }

    if let Some(sc) = expr.downcast_ref::<ShortCircuitBinaryExpr>() {
        let op = sc.op();
        let null_as_false = sc.null_as_false();
        let child_top_level_and = top_level_and_spine && null_as_false;
        let (new_left, left_flags) = rewrite_expr_inner(
            Arc::clone(sc.left()),
            schema,
            ansi_mode,
            child_top_level_and,
        )?;
        let (new_right, right_flags) = rewrite_expr_inner(
            Arc::clone(sc.right()),
            schema,
            ansi_mode,
            child_top_level_and,
        )?;
        let subtree_flags = left_flags.merge(right_flags);
        if new_left.transformed || new_right.transformed {
            let rebuilt =
                ShortCircuitBinaryExpr::try_new(new_left.data, op, new_right.data, null_as_false)?;
            return Ok((Transformed::yes(Arc::new(rebuilt)), subtree_flags));
        }
        return Ok((Transformed::no(expr), subtree_flags));
    }

    let is_case = as_case_expr(expr.as_ref()).is_some();
    let is_float_to_decimal_cast = expr.downcast_ref::<CastExpr>().is_some_and(|c| {
        decimal_params(c.cast_type()).is_some()
            && c.expr()
                .data_type(schema)
                .ok()
                .is_some_and(|dt| matches!(unwrap_dictionary_and_ree(&dt), DataType::Float64))
    });
    let is_div_or_mod = expr
        .downcast_ref::<BinaryExpr>()
        .is_some_and(|b| matches!(b.op(), Operator::Divide | Operator::Modulo));
    let self_can_fail = physical_expr_node_can_fail_with(
        expr.as_ref(),
        schema,
        ansi_mode,
        scalar_udf_can_fail_override,
    );
    let self_is_volatile = expr.is_volatile_node();
    let mut child_flags = SubtreeFlags::default();
    let mut transformed = expr.map_children(|child| {
        let (new_child, flags) = rewrite_expr_inner(child, schema, ansi_mode, false)?;
        child_flags = child_flags.merge(flags);
        Ok(new_child)
    })?;
    if let Some(case) = transformed.data.downcast_ref::<CaseExpr>()
        && case_when_contains_short_circuit_binary(case)?
    {
        transformed = Transformed::yes(Arc::new(ShortCircuitCaseExpr::try_new(
            case.expr().cloned(),
            case.when_then_expr().to_vec(),
            case.else_expr().cloned(),
        )?));
    }
    let mut can_fail = self_can_fail || child_flags.can_fail;
    if (is_case && child_flags.can_fail)
        || ((is_float_to_decimal_cast || is_div_or_mod) && self_can_fail && !child_flags.can_fail)
    {
        can_fail = physical_expr_can_fail_with(
            &transformed.data,
            schema,
            ansi_mode,
            scalar_udf_can_fail_override,
        );
    }
    let flags = SubtreeFlags {
        can_fail,
        is_volatile: self_is_volatile || child_flags.is_volatile,
    };
    Ok((transformed, flags))
}
