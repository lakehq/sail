// SPDX-License-Identifier: Apache-2.0

//! Redundant semijoin reductions for selective dimension joins.

mod benefit;

use std::sync::Arc;

use datafusion::common::NullEquality;
use datafusion::common::tree_node::TreeNode;
use datafusion::datasource::physical_plan::FileScanConfig;
use datafusion::datasource::source::DataSourceExec;
use datafusion::error::Result;
use datafusion::execution::SessionState;
use datafusion::logical_expr::{JoinType, Operator};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{BinaryExpr, Column, InListExpr};
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::execution_plan::reset_plan_states;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{
    ExecutionPlan, ExecutionPlanProperties, replace_children_if_necessary,
};
use sail_physical_plan::scalar_subquery::reads_scalar_subquery;
use sail_physical_plan::shared_cte::{
    SharedCte, SharedCteRestriction, SharedCteScanExec, shared_cte_restrictions,
};

const MAX_REDUCTIONS: usize = 64;

#[derive(Clone, Copy)]
pub(super) struct EarlyFilterWeights {
    pub build_side_weight: f64,
    pub probe_side_weight: f64,
    pub output_weight: f64,
}

impl Default for EarlyFilterWeights {
    fn default() -> Self {
        Self {
            build_side_weight: 1.0,
            probe_side_weight: 0.1,
            output_weight: 1.0,
        }
    }
}

struct Context<'a> {
    remaining: usize,
    weights: EarlyFilterWeights,
    state: &'a SessionState,
}

pub(super) struct Restriction {
    pub keys: Arc<dyn ExecutionPlan>,
    pub rows: usize,
    pub scan_rows: usize,
    pub null_equality: NullEquality,
}

/// Propagates selective dimension join keys as deduplicated `RightSemi` reductions below
/// aggregates and into shared CTE bodies when beneficial (skipping CTEs that `must_share`).
pub(crate) fn propagate_with_shared_ctes(
    root_plan: Arc<dyn ExecutionPlan>,
    ctes: &mut [(Arc<SharedCte>, Arc<dyn ExecutionPlan>, bool)],
    state: &SessionState,
) -> Result<Arc<dyn ExecutionPlan>> {
    let mut context = Context {
        remaining: MAX_REDUCTIONS,
        weights: EarlyFilterWeights::default(),
        state,
    };
    let root_plan = visit(root_plan, &mut context)?;

    if !ctes.is_empty() {
        // Propagate restrictions from the root plan and outer CTEs into inner CTE bodies.
        for idx in (0..ctes.len()).rev() {
            let must_share = ctes[idx].2;
            let cte_id = ctes[idx].0.id();
            if !must_share {
                let all_restrictions = shared_cte_restrictions(
                    std::iter::once(&root_plan).chain(ctes[idx + 1..].iter().map(|(_, p, _)| p)),
                );
                if let Some(ref_restrictions) = all_restrictions.get(&cte_id)
                    && let Some((columns, restriction)) =
                        union_restrictions(ref_restrictions, state)?
                {
                    let body = Arc::clone(&ctes[idx].1);
                    let restricted = push(body, &columns, &restriction, 0.0, &mut context)?;
                    ctes[idx].1 = restricted;
                }
            }
            let body = Arc::clone(&ctes[idx].1);
            ctes[idx].1 = visit(body, &mut context)?;
        }
    }

    Ok(root_plan)
}

fn union_restrictions(
    references: &[Vec<SharedCteRestriction>],
    state: &SessionState,
) -> Result<Option<(Vec<usize>, Restriction)>> {
    let Some((first, others)) = references.split_first() else {
        return Ok(None);
    };
    let types = |keys: &Arc<dyn ExecutionPlan>| {
        let schema = keys.schema();
        schema
            .fields()
            .iter()
            .map(|x| x.data_type().clone())
            .collect::<Vec<_>>()
    };
    let max_rows = state
        .config_options()
        .optimizer
        .hash_join_single_partition_threshold_rows;
    'candidates: for candidate in first {
        let sources = others
            .iter()
            .map(|reference| {
                reference.iter().find(|x| {
                    x.columns == candidate.columns
                        && x.null_equality == candidate.null_equality
                        && types(&x.keys) == types(&candidate.keys)
                })
            })
            .collect::<Option<Vec<_>>>();
        let Some(sources) = sources else {
            continue;
        };
        let (mut keys, mut rows, mut scan_rows) = (Vec::new(), 0usize, 0usize);
        for source in std::iter::once(candidate).chain(sources) {
            let (Some(source_scan_rows), Some(source_rows)) = (
                filtered_scan_rows(&source.keys, false)?,
                row_count(&source.keys, state)?,
            ) else {
                continue 'candidates;
            };
            keys.push(Arc::clone(&source.keys));
            rows = rows.saturating_add(source_rows);
            scan_rows = scan_rows.saturating_add(source_scan_rows);
        }
        let keys = UnionExec::try_new(keys)?;
        if rows > max_rows || !can_collect(&keys, rows, state)? {
            continue;
        }
        let restriction = Restriction {
            keys,
            rows,
            scan_rows,
            null_equality: candidate.null_equality,
        };
        return Ok(Some((candidate.columns.clone(), restriction)));
    }
    Ok(None)
}

fn can_collect(keys: &Arc<dyn ExecutionPlan>, rows: usize, state: &SessionState) -> Result<bool> {
    let stats_ctx = state
        .statistics_registry()
        .cloned()
        .map(StatisticsContext::new_with_registry)
        .unwrap_or_default();
    let get_stats =
        |p: &Arc<dyn ExecutionPlan>| stats_ctx.compute(p.as_ref(), &StatisticsArgs::new());
    let key_stats = get_stats(keys)?;
    Ok(crate::datafusion::broadcast::can_collect(
        keys,
        &key_stats,
        Some(rows),
        &state.config_options().optimizer,
        get_stats,
    ))
}

fn visit(
    plan: Arc<dyn ExecutionPlan>,
    context: &mut Context<'_>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let children = plan
        .children()
        .into_iter()
        .map(|child| visit(Arc::clone(child), context))
        .collect::<Result<Vec<_>>>()?;
    let plan = replace_children_if_necessary(plan, children)?;
    let Some(join) = plan.downcast_ref::<HashJoinExec>() else {
        return Ok(plan);
    };
    if !matches!(
        join.join_type(),
        JoinType::Inner | JoinType::LeftSemi | JoinType::RightSemi
    ) || context.remaining == 0
    {
        return Ok(plan);
    }

    let max_rows = context
        .state
        .config_options()
        .optimizer
        .hash_join_single_partition_threshold_rows;
    let mut children = vec![Arc::clone(join.left()), Arc::clone(join.right())];
    for source_side in 0..2 {
        let source = &children[source_side];
        let Some(scan_rows) = filtered_scan_rows(source, false)? else {
            continue;
        };
        if scan_rows > max_rows {
            continue;
        }
        let Some(rows) = row_count(source, context.state)? else {
            continue;
        };
        if rows > max_rows {
            continue;
        }
        let mut source_keys = Vec::new();
        let mut target_keys = Vec::new();
        for (left, right) in join.on() {
            let (src_expr, tgt_expr) = if source_side == 0 {
                (left, right)
            } else {
                (right, left)
            };
            let (Some(src_col), Some(tgt_col)) = (
                src_expr.downcast_ref::<Column>(),
                tgt_expr.downcast_ref::<Column>(),
            ) else {
                continue;
            };
            source_keys.push(src_col.index());
            target_keys.push(tgt_col.index());
        }
        if source_keys.is_empty() {
            continue;
        }
        let expr: Vec<_> = source_keys
            .iter()
            .enumerate()
            .map(|(i, &index)| ProjectionExpr {
                expr: column(source, index),
                alias: format!("__early_join_key_{i}"),
            })
            .collect();
        let keys: Arc<dyn ExecutionPlan> =
            Arc::new(ProjectionExec::try_new(expr, Arc::clone(source))?);
        if !can_collect(&keys, rows, context.state)? {
            continue;
        }
        let restriction = Restriction {
            keys,
            rows,
            scan_rows,
            null_equality: join.null_equality(),
        };
        children[1 - source_side] = push(
            Arc::clone(&children[1 - source_side]),
            &target_keys,
            &restriction,
            0.0,
            context,
        )?;
    }
    replace_children_if_necessary(plan, children)
}

fn filtered_scan_rows(plan: &Arc<dyn ExecutionPlan>, filtered: bool) -> Result<Option<usize>> {
    if plan.fetch().is_some() {
        return Ok(None);
    }
    if let Some(projection) = plan.downcast_ref::<ProjectionExec>() {
        for expr in projection.expr() {
            if volatile(&expr.expr)? {
                return Ok(None);
            }
        }
        return filtered_scan_rows(projection.input(), filtered);
    }
    if let Some(filter) = plan.downcast_ref::<FilterExec>() {
        if volatile(filter.predicate())? {
            return Ok(None);
        }
        let selective = filter.predicate().exists(|expr| {
            Ok(expr.is::<InListExpr>()
                || expr.downcast_ref::<BinaryExpr>().is_some_and(|binary| {
                    matches!(
                        binary.op(),
                        Operator::Eq
                            | Operator::Lt
                            | Operator::LtEq
                            | Operator::Gt
                            | Operator::GtEq
                    )
                }))
        })?;
        return filtered_scan_rows(filter.input(), filtered || selective);
    }
    if plan.is::<RepartitionExec>()
        || plan.is::<CoalescePartitionsExec>()
        || plan.is::<CooperativeExec>()
    {
        if let [child] = plan.children().as_slice() {
            return filtered_scan_rows(child, filtered);
        }
        return Ok(None);
    }
    if !filtered {
        return Ok(None);
    }
    let Some(scan) = plan.downcast_ref::<DataSourceExec>() else {
        return Ok(None);
    };
    let Some(config) = scan.data_source().downcast_ref::<FileScanConfig>() else {
        return Ok(None);
    };
    Ok(config.statistics().num_rows.get_value().copied())
}

fn push(
    plan: Arc<dyn ExecutionPlan>,
    keys: &[usize],
    restriction: &Restriction,
    downstream_work: f64,
    context: &mut Context<'_>,
) -> Result<Arc<dyn ExecutionPlan>> {
    if context.remaining == 0 || plan.fetch().is_some() {
        return Ok(plan);
    }
    if let Some(projection) = plan.downcast_ref::<ProjectionExec>() {
        for expr in projection.expr() {
            if volatile(&expr.expr)? {
                return Ok(plan);
            }
        }
        let mapped = keys
            .iter()
            .map(|&i| {
                projection
                    .expr()
                    .get(i)?
                    .expr
                    .downcast_ref::<Column>()
                    .map(Column::index)
            })
            .collect::<Option<Vec<_>>>();
        if let Some(mapped) = mapped {
            let child = push(
                Arc::clone(projection.input()),
                &mapped,
                restriction,
                downstream_work,
                context,
            )?;
            return replace_children_if_necessary(plan, vec![child]);
        }
    } else if plan.is::<RepartitionExec>()
        || plan.is::<CoalescePartitionsExec>()
        || plan.is::<CooperativeExec>()
    {
        if let [child] = plan.children().as_slice() {
            let pushed = push(
                Arc::clone(child),
                keys,
                restriction,
                downstream_work,
                context,
            )?;
            return replace_children_if_necessary(plan, vec![pushed]);
        }
    } else if let Some(filter) = plan.downcast_ref::<FilterExec>() {
        if !volatile(filter.predicate())? {
            if is_scan_pipeline(filter.input(), true)? {
                return insert(plan, keys, restriction, downstream_work, context);
            }
            let mapped = keys
                .iter()
                .map(|&i| filter.projection().as_ref().map_or(i, |p| p[i]))
                .collect::<Vec<_>>();
            let child = push(
                Arc::clone(filter.input()),
                &mapped,
                restriction,
                downstream_work,
                context,
            )?;
            return replace_children_if_necessary(plan, vec![child]);
        }
    } else if let Some(aggregate) = plan.downcast_ref::<AggregateExec>() {
        for (expr, _) in aggregate.group_expr().expr() {
            if volatile(expr)? {
                return Ok(plan);
            }
        }
        if !aggregate.group_expr().has_grouping_set() {
            let mapped = keys
                .iter()
                .map(|&i| {
                    aggregate
                        .group_expr()
                        .expr()
                        .get(i)?
                        .0
                        .downcast_ref::<Column>()
                        .map(Column::index)
                })
                .collect::<Option<Vec<_>>>();
            if let Some(mapped) = mapped {
                let work = if matches!(
                    aggregate.mode(),
                    AggregateMode::Final | AggregateMode::FinalPartitioned
                ) {
                    downstream_work
                        .max(context.weights.build_side_weight + context.weights.output_weight)
                } else {
                    context.weights.build_side_weight + context.weights.output_weight
                };
                let child = push(
                    Arc::clone(aggregate.input()),
                    &mapped,
                    restriction,
                    work,
                    context,
                )?;
                return replace_children_if_necessary(plan, vec![child]);
            }
        }
    } else if let Some(join) = plan.downcast_ref::<HashJoinExec>() {
        if matches!(
            join.join_type(),
            JoinType::Inner | JoinType::LeftSemi | JoinType::RightSemi
        ) {
            let mapped = join_input_keys(join, keys);
            let credited = downstream_work > 0.0 || reorder_boundary(join)?;
            let mut children = vec![Arc::clone(join.left()), Arc::clone(join.right())];
            for (side, side_keys) in mapped.into_iter().enumerate() {
                if let Some(side_keys) = side_keys {
                    let next_work = if credited {
                        context.weights.output_weight
                            + if side == 0 {
                                context.weights.build_side_weight
                            } else {
                                context.weights.probe_side_weight
                            }
                    } else {
                        0.0
                    };
                    children[side] = push(
                        Arc::clone(&children[side]),
                        &side_keys,
                        restriction,
                        next_work,
                        context,
                    )?;
                }
            }
            return replace_children_if_necessary(plan, children);
        }
    } else if plan.is::<DataSourceExec>() {
        return insert(plan, keys, restriction, downstream_work, context);
    } else if let Some(scan) = plan.downcast_ref::<SharedCteScanExec>()
        && !restriction.keys.exists(reads_scalar_subquery)?
    {
        let columns = keys
            .iter()
            .map(|&i| scan.projection().map_or(i, |projection| projection[i]))
            .collect();
        return Ok(Arc::new(scan.with_restriction(SharedCteRestriction {
            keys: Arc::clone(&restriction.keys),
            columns,
            null_equality: restriction.null_equality,
        })));
    }
    Ok(plan)
}

fn insert(
    plan: Arc<dyn ExecutionPlan>,
    keys: &[usize],
    restriction: &Restriction,
    downstream_work: f64,
    context: &mut Context<'_>,
) -> Result<Arc<dyn ExecutionPlan>> {
    if downstream_work <= 0.0
        || !benefit::worthwhile(
            &plan,
            keys,
            restriction,
            downstream_work,
            &context.weights,
            context.state,
        )?
    {
        return Ok(plan);
    }
    let on: Vec<_> = keys
        .iter()
        .enumerate()
        .map(|(i, &key)| (column(&restriction.keys, i), column(&plan, key)))
        .collect();
    context.remaining -= 1;
    let mut keys_input = reset_plan_states(Arc::clone(&restriction.keys))?;
    if keys_input.output_partitioning().partition_count() > 1 {
        keys_input = Arc::new(CoalescePartitionsExec::new(keys_input));
    }
    let distinct_keys = Arc::new(AggregateExec::try_new(
        AggregateMode::Single,
        PhysicalGroupBy::new_single(
            (0..keys.len())
                .map(|i| {
                    (
                        column(&restriction.keys, i),
                        format!("__early_join_key_{i}"),
                    )
                })
                .collect(),
        ),
        vec![],
        vec![],
        keys_input,
        restriction.keys.schema(),
    )?);
    Ok(Arc::new(HashJoinExec::try_new(
        distinct_keys,
        plan,
        on,
        None,
        &JoinType::RightSemi,
        None,
        PartitionMode::CollectLeft,
        restriction.null_equality,
        false,
    )?))
}

fn reorder_boundary(join: &HashJoinExec) -> Result<bool> {
    Ok(match join.join_type() {
        JoinType::LeftSemi => !is_scan_pipeline(join.right(), false)?,
        JoinType::RightSemi => !is_scan_pipeline(join.left(), false)?,
        _ => false,
    })
}

fn is_scan_pipeline(plan: &Arc<dyn ExecutionPlan>, column_only: bool) -> Result<bool> {
    if plan.fetch().is_some() {
        return Ok(false);
    }
    if let Some(projection) = plan.downcast_ref::<ProjectionExec>() {
        let mut supported = true;
        for p in projection.expr() {
            supported &= p.expr.is::<Column>() || (!column_only && !volatile(&p.expr)?);
        }
        if supported {
            return is_scan_pipeline(projection.input(), column_only);
        }
    } else if let Some(filter) = plan.downcast_ref::<FilterExec>()
        && !volatile(filter.predicate())?
    {
        return is_scan_pipeline(filter.input(), column_only);
    } else if plan.is::<CooperativeExec>()
        && let [child] = plan.children().as_slice()
    {
        return is_scan_pipeline(child, column_only);
    }
    Ok(plan.is::<DataSourceExec>())
}

fn join_input_keys(join: &HashJoinExec, keys: &[usize]) -> [Option<Vec<usize>>; 2] {
    let left_len = join.left().schema().fields().len();
    let output = keys
        .iter()
        .map(|&i| {
            let i = join.projection.as_ref().map_or(i, |p| p[i]);
            match join.join_type() {
                JoinType::LeftSemi => (0, i),
                JoinType::RightSemi => (1, i),
                _ if i < left_len => (0, i),
                _ => (1, i - left_len),
            }
        })
        .collect::<Vec<_>>();
    [0, 1].map(|side| {
        output
            .iter()
            .map(|&(origin, index)| {
                if origin == side {
                    return Some(index);
                }
                join.on().iter().find_map(|(left, right)| {
                    let (from, to) = if origin == 0 {
                        (left, right)
                    } else {
                        (right, left)
                    };
                    let from = from.downcast_ref::<Column>()?;
                    let to = to.downcast_ref::<Column>()?;
                    (from.index() == index).then_some(to.index())
                })
            })
            .collect()
    })
}

fn column(plan: &Arc<dyn ExecutionPlan>, index: usize) -> Arc<dyn PhysicalExpr> {
    Arc::new(Column::new(plan.schema().field(index).name(), index))
}

fn volatile(expr: &Arc<dyn PhysicalExpr>) -> Result<bool> {
    expr.exists(|expr| Ok(expr.is_volatile_node()))
}

fn row_count(plan: &Arc<dyn ExecutionPlan>, state: &SessionState) -> Result<Option<usize>> {
    let stats_ctx = state
        .statistics_registry()
        .cloned()
        .map(StatisticsContext::new_with_registry)
        .unwrap_or_default();
    let stats = stats_ctx.compute(plan.as_ref(), &StatisticsArgs::new())?;
    Ok(stats.num_rows.get_value().copied())
}
