// SPDX-License-Identifier: Apache-2.0

//! Physical fallibility oracle integration and post-pushdown short-circuit predicate rewrite.
//!
//! Runs after physical `FilterPushdown(Pre)` so safe guard conjuncts are pushed down into
//! Parquet/Delta/Iceberg scans first, and remaining fallible `AND`/`OR` predicates are lowered
//! into [`ShortCircuitBinaryExpr`] without duplicating RHS subexpressions.

use std::sync::Arc;

use arrow::datatypes::Schema;
use datafusion::common::Result;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::config::ConfigOptions;
use datafusion::physical_expr::expressions::BinaryExpr;
use datafusion::physical_expr::{LexOrdering, PhysicalExpr, PhysicalSortExpr};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::filter::{FilterExec, FilterExecBuilder};
use datafusion::physical_plan::joins::utils::JoinFilter;
use datafusion::physical_plan::joins::{
    HashJoinExec, NestedLoopJoinExec, NestedLoopJoinExecBuilder, SortMergeJoinExec,
};
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion_datasource::file_scan_config::FileScanConfig;
use datafusion_datasource::source::DataSourceExec;
use datafusion_expr::Operator;
use sail_common_datafusion::fallibility::{
    physical_expr_can_fail_with, physical_expr_is_volatile_or_can_fail_with,
    physical_expr_node_can_fail_with,
};
use sail_common_datafusion::short_circuit::ShortCircuitBinaryExpr;
use sail_function::scalar::scalar_udf_can_fail_override;
use sail_physical_plan::streaming::filter::StreamFilterExec;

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

/// Returns `true` when `expr` contains a boolean `AND`/`OR` whose right-hand side is volatile or
/// can fail under `ansi_mode`, so pushing it into a scan would bypass [`ShortCircuitBinaryExpr`].
fn physical_expr_needs_short_circuit(
    expr: &Arc<dyn PhysicalExpr>,
    schema: &Schema,
    ansi_mode: bool,
) -> bool {
    expr.exists(|node| {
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

/// Rewrites `BinaryExpr(And | Or)` with fallible right-hand sides across `plan` into
/// [`ShortCircuitBinaryExpr`].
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
        let schema = projection.input().schema();
        let mut changed = false;
        let expressions = projection
            .expr()
            .iter()
            .map(|value| {
                let rewritten =
                    rewrite_expr(Arc::clone(&value.expr), schema.as_ref(), ansi_mode, false)?;
                changed |= rewritten.transformed;
                Ok(ProjectionExpr::new(rewritten.data, value.alias.clone()))
            })
            .collect::<Result<Vec<_>>>()?;
        if !changed {
            return Ok(Transformed::no(plan));
        }
        return Ok(Transformed::yes(Arc::new(
            ProjectionExec::try_new_with_schema_metadata(
                expressions,
                Arc::clone(projection.input()),
                &projection.schema(),
            )?,
        )));
    }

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
        return Ok(Transformed::yes(Arc::new(rebuilt)));
    }

    if let Some(aggregate) = plan.downcast_ref::<AggregateExec>() {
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
                if value.is_reversed() {
                    return Ok(Arc::clone(value));
                }
                let mut expr_changed = false;
                let arguments = value
                    .expressions()
                    .into_iter()
                    .map(|argument| {
                        let rewritten = rewrite_expr(argument, schema.as_ref(), ansi_mode, false)?;
                        expr_changed |= rewritten.transformed;
                        Ok(rewritten.data)
                    })
                    .collect::<Result<Vec<_>>>()?;
                let ordering = value
                    .order_bys()
                    .iter()
                    .map(|sort| {
                        let rewritten = rewrite_expr(
                            Arc::clone(&sort.expr),
                            schema.as_ref(),
                            ansi_mode,
                            false,
                        )?;
                        expr_changed |= rewritten.transformed;
                        Ok(rewritten.data)
                    })
                    .collect::<Result<Vec<_>>>()?;
                if !expr_changed {
                    return Ok(Arc::clone(value));
                }
                let Some(rebuilt) = value.with_new_expressions(arguments, ordering) else {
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
                    let rewritten =
                        rewrite_expr(Arc::clone(filter), schema.as_ref(), ansi_mode, true)?;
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
        return Ok(Transformed::yes(Arc::new(rebuilt)));
    }

    if let Some(sort) = plan.downcast_ref::<SortExec>() {
        let schema = sort.input().schema();
        let mut changed = false;
        let new_exprs = sort
            .expr()
            .iter()
            .map(|sort_expr| {
                let rewritten = rewrite_expr(
                    Arc::clone(&sort_expr.expr),
                    schema.as_ref(),
                    ansi_mode,
                    false,
                )?;
                changed |= rewritten.transformed;
                Ok(PhysicalSortExpr::new(rewritten.data, sort_expr.options))
            })
            .collect::<Result<Vec<_>>>()?;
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

    Ok(Transformed::no(plan))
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
    let has_bool_binary = expr.exists(|node| {
        Ok(node
            .downcast_ref::<BinaryExpr>()
            .is_some_and(|b| matches!(b.op(), Operator::And | Operator::Or)))
    })?;
    if !has_bool_binary {
        return Ok(Transformed::no(expr));
    }
    Ok(rewrite_expr_inner(expr, schema, ansi_mode, top_level_and_spine)?.0)
}

/// Single-pass $O(N)$ bottom-up rewrite returning `(rewritten_expr, subtree_can_fail)`.
fn rewrite_expr_inner(
    expr: Arc<dyn PhysicalExpr>,
    schema: &Schema,
    ansi_mode: bool,
    top_level_and_spine: bool,
) -> Result<(Transformed<Arc<dyn PhysicalExpr>>, bool)> {
    if let Some(binary) = expr.downcast_ref::<BinaryExpr>()
        && matches!(binary.op(), Operator::And | Operator::Or)
    {
        let op = *binary.op();
        let child_top_level_and = top_level_and_spine && op == Operator::And;
        let (new_left, left_can_fail) = rewrite_expr_inner(
            Arc::clone(binary.left()),
            schema,
            ansi_mode,
            child_top_level_and,
        )?;
        let (new_right, right_can_fail) = rewrite_expr_inner(
            Arc::clone(binary.right()),
            schema,
            ansi_mode,
            child_top_level_and,
        )?;
        let effective_right_can_fail = right_can_fail
            && physical_expr_can_fail_with(
                &new_right.data,
                schema,
                ansi_mode,
                scalar_udf_can_fail_override,
            );
        let subtree_can_fail = left_can_fail || effective_right_can_fail;
        if effective_right_can_fail {
            let short_circuit = ShortCircuitBinaryExpr::try_new(
                new_left.data,
                op,
                new_right.data,
                child_top_level_and,
            )?;
            return Ok((Transformed::yes(Arc::new(short_circuit)), subtree_can_fail));
        }
        if new_left.transformed || new_right.transformed {
            return Ok((
                Transformed::yes(Arc::new(BinaryExpr::new(new_left.data, op, new_right.data))),
                subtree_can_fail,
            ));
        }
        return Ok((Transformed::no(expr), subtree_can_fail));
    }

    if let Some(sc) = expr.downcast_ref::<ShortCircuitBinaryExpr>() {
        let op = sc.op();
        let null_as_false = sc.null_as_false();
        let child_top_level_and = top_level_and_spine && null_as_false;
        let (new_left, left_can_fail) = rewrite_expr_inner(
            Arc::clone(sc.left()),
            schema,
            ansi_mode,
            child_top_level_and,
        )?;
        let (new_right, right_can_fail) = rewrite_expr_inner(
            Arc::clone(sc.right()),
            schema,
            ansi_mode,
            child_top_level_and,
        )?;
        let subtree_can_fail = left_can_fail || right_can_fail;
        if new_left.transformed || new_right.transformed {
            let rebuilt =
                ShortCircuitBinaryExpr::try_new(new_left.data, op, new_right.data, null_as_false)?;
            return Ok((Transformed::yes(Arc::new(rebuilt)), subtree_can_fail));
        }
        return Ok((Transformed::no(expr), subtree_can_fail));
    }

    let self_can_fail = physical_expr_node_can_fail_with(
        expr.as_ref(),
        schema,
        ansi_mode,
        scalar_udf_can_fail_override,
    );
    let mut any_child_can_fail = false;
    let transformed = expr.map_children(|child| {
        let (new_child, child_can_fail) = rewrite_expr_inner(child, schema, ansi_mode, false)?;
        any_child_can_fail |= child_can_fail;
        Ok(new_child)
    })?;
    Ok((transformed, self_can_fail || any_child_can_fail))
}
