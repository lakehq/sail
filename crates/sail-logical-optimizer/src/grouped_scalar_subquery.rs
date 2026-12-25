// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::sync::Arc;

use arrow::datatypes::DataType;
use datafusion::optimizer::OptimizerConfig;
use datafusion::optimizer::decorrelate::PullUpCorrelatedExpr;
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{Column, DFSchema, Result, ScalarValue};
use datafusion_expr::expr::GroupingSet;
use datafusion_expr::logical_plan::{Aggregate, Union, Unnest};
use datafusion_expr::utils::{conjunction, grouping_set_to_exprlist, powerset};
use datafusion_expr::{Expr, LogicalPlan, LogicalPlanBuilder, Operator, lit, when};
use sail_data_source::reuse::is_reusable_source;
use sail_logical_plan::join_hint::{JoinHintNode, JoinStrategy};

/// Only rewrite deterministic unary plans with a scalar aggregate above the grouping sets.
fn grouped_pipeline(plan: &LogicalPlan) -> Result<bool> {
    let mut terminal = false;
    let mut grouped = false;
    let mut correlated = false;
    let mut eligible = true;
    plan.apply(|node| {
        for expr in node.expressions() {
            eligible &= !expr.is_volatile()
                && !expr.exists(|expr| {
                    Ok(matches!(
                        expr,
                        Expr::ScalarSubquery(_) | Expr::InSubquery(_) | Expr::Exists(_)
                    ))
                })?;
            if expr.contains_outer() {
                correlated = true;
                eligible &= terminal && matches!(node, LogicalPlan::Filter(_));
            }
        }
        match node {
            LogicalPlan::Projection(_) | LogicalPlan::SubqueryAlias(_) => {}
            LogicalPlan::Extension(_) if JoinHintNode::from_plan(node).is_some() => {}
            LogicalPlan::Filter(_) => eligible &= terminal,
            LogicalPlan::Aggregate(aggregate) => {
                eligible &= aggregate.aggr_expr.iter().all(|expr| {
                    matches!(expr.clone().unalias(),
                    Expr::AggregateFunction(function) if function.params.order_by.is_empty() &&
                        matches!(function.func.name(), "count" | "sum" | "max" | "min" | "avg"))
                });
                if !terminal {
                    eligible &= aggregate.group_expr.is_empty();
                    terminal = true;
                } else {
                    eligible &= !aggregate.group_expr.is_empty();
                    grouped |= aggregate
                        .group_expr
                        .iter()
                        .any(|expr| matches!(expr, Expr::GroupingSet(_)));
                }
            }
            LogicalPlan::Unnest(unnest) => {
                eligible &= terminal
                    && unnest.exec_columns.len() == 1
                    && unnest.list_type_columns.len() == 1
                    && unnest.struct_type_columns.is_empty();
            }
            LogicalPlan::TableScan(scan) => {
                eligible &= terminal && scan.fetch.is_none() && is_reusable_source(&scan.source)
            }
            LogicalPlan::Values(_) | LogicalPlan::EmptyRelation(_) => eligible &= terminal,
            _ => eligible = false,
        }
        Ok(if eligible {
            TreeNodeRecursion::Continue
        } else {
            TreeNodeRecursion::Stop
        })
    })?;
    Ok(eligible && terminal && grouped && correlated)
}

struct GroupingBranch {
    active: Vec<usize>,
    id: Option<ScalarValue>,
}

/// Each occurrence gets its own UNION ALL branch. Only the user-visible grouping bits
/// are needed above that branch, even if the native ID would contain a duplicate ordinal.
fn grouping_id(active: &[bool], data_type: &DataType) -> Result<ScalarValue> {
    let mask = active
        .iter()
        .fold(0u64, |bits, included| (bits << 1) | u64::from(!included));
    ScalarValue::UInt64(Some(mask)).cast_to(data_type)
}

/// Check expansion cardinality without constructing prefixes or a powerset.
/// A ROLLUP must also fit the 64-bit grouping ID.
fn grouping_set_count(grouping: &GroupingSet) -> Option<usize> {
    match grouping {
        GroupingSet::GroupingSets(sets) if !sets.is_empty() && sets.len() <= 4096 => {
            Some(sets.len())
        }
        GroupingSet::Rollup(keys) if keys.len() <= 64 => Some(keys.len() + 1),
        GroupingSet::Cube(keys) if keys.len() <= 12 => Some(1 << keys.len()),
        _ => None,
    }
}

fn grouping_branches(aggregate: &Aggregate) -> Result<Option<Vec<GroupingBranch>>> {
    let keys = grouping_set_to_exprlist(&aggregate.group_expr)?;
    let [Expr::GroupingSet(grouping)] = aggregate.group_expr.as_slice() else {
        return Ok(Some(vec![GroupingBranch {
            active: (0..keys.len()).collect(),
            id: None,
        }]));
    };
    let Some(count) = grouping_set_count(grouping).filter(|_| keys.len() <= 64) else {
        return Ok(None);
    };
    let sets: Vec<Vec<&Expr>> = match grouping {
        GroupingSet::GroupingSets(sets) => sets.iter().map(|set| set.iter().collect()).collect(),
        GroupingSet::Rollup(keys) => (0..=keys.len())
            .map(|end| keys[..end].iter().collect())
            .collect(),
        GroupingSet::Cube(keys) => powerset(keys)?,
    };
    let mut branches = Vec::with_capacity(count);
    for set in sets {
        let active: Vec<_> = keys.iter().map(|key| set.contains(key)).collect();
        let id = grouping_id(&active, aggregate.schema.field(keys.len()).data_type())?;
        branches.push(GroupingBranch {
            active: active
                .iter()
                .enumerate()
                .filter_map(|(i, active)| active.then_some(i))
                .collect(),
            id: Some(id),
        });
    }
    Ok(Some(branches))
}

struct DomainBinding {
    reference: Expr,
    outer: Column,
    key: Column,
}

// Each grouping-set branch repeats its input. An empty set also reads the binding domain.
// Bound nested expansions before constructing any branches.
const MAX_GROUPED_DOMAIN_WORK: usize = 16_384;

fn plan_size(plan: &LogicalPlan) -> Result<usize> {
    let mut size = 0;
    plan.apply_with_subqueries(|node| {
        size += 1 + node.schema().fields().len();
        node.apply_expressions(|expr| {
            expr.apply(|_| {
                size += 1;
                Ok(TreeNodeRecursion::Continue)
            })
        })?;
        Ok(if size > MAX_GROUPED_DOMAIN_WORK {
            TreeNodeRecursion::Stop
        } else {
            TreeNodeRecursion::Continue
        })
    })?;
    Ok(size)
}

fn within_expansion_budget(plan: &LogicalPlan, outer: &LogicalPlan) -> Result<bool> {
    let size = plan_size(plan)?.saturating_add(plan_size(outer)?);
    let mut copies = 1usize;
    plan.apply(|node| {
        if let LogicalPlan::Aggregate(aggregate) = node
            && let [Expr::GroupingSet(grouping)] = aggregate.group_expr.as_slice()
        {
            if grouping_set_to_exprlist(&aggregate.group_expr)?.len() > 64 {
                copies = usize::MAX;
                return Ok(TreeNodeRecursion::Stop);
            }
            let branches = grouping_set_count(grouping).unwrap_or(usize::MAX);
            let empty_sets = match grouping {
                GroupingSet::GroupingSets(sets) => sets.iter().filter(|set| set.is_empty()).count(),
                GroupingSet::Cube(_) | GroupingSet::Rollup(_) => 1,
            };
            copies = copies.saturating_mul(branches.saturating_add(empty_sets));
        }
        Ok(if size.saturating_mul(copies) > MAX_GROUPED_DOMAIN_WORK {
            TreeNodeRecursion::Stop
        } else {
            TreeNodeRecursion::Continue
        })
    })?;
    Ok(size.saturating_mul(copies) <= MAX_GROUPED_DOMAIN_WORK)
}

pub(crate) fn grouped_domain(
    plan: &LogicalPlan,
    outer: &Arc<LogicalPlan>,
    config: &dyn OptimizerConfig,
) -> Result<Option<LogicalPlan>> {
    if !grouped_pipeline(plan)?
        || outer.exists(|node| {
            Ok(node
                .expressions()
                .iter()
                .any(|expr| expr.is_volatile() || expr.contains_outer())
                || matches!(node, LogicalPlan::TableScan(scan) if !is_reusable_source(&scan.source))
                || matches!(
                    node,
                    LogicalPlan::Subquery(_) | LogicalPlan::RecursiveQuery(_)
                )
                || matches!(
                    node,
                    LogicalPlan::Extension(_) if JoinHintNode::from_plan(node).is_none()
                ))
        })?
    {
        return Ok(None);
    }
    // Prefer native decorrelation when it can lift the predicates. A correlated
    // HAVING on the grouping ID must see only user-visible bits, even when the
    // native rule can lift it and would compare the duplicate ordinal as well.
    let grouped_having = plan.exists(|node| match node {
        LogicalPlan::Filter(filter) if filter.predicate.contains_outer() => filter
            .predicate
            .exists(|expr| Ok(crate::scalar_subquery_keys::is_grouping_id(expr))),
        _ => Ok(false),
    })?;
    if !grouped_having {
        let mut pull_up = PullUpCorrelatedExpr::new().with_need_handle_count_bug(true);
        if plan.clone().rewrite(&mut pull_up).is_ok() && pull_up.can_pull_up {
            return Ok(None);
        }
    }
    let references = plan.all_out_ref_exprs();
    if !within_expansion_budget(plan, outer)? {
        return Ok(None);
    }
    let mut reserved = HashSet::new();
    for root in [plan, outer.as_ref()] {
        root.apply(|node| {
            reserved.extend(
                node.schema()
                    .fields()
                    .iter()
                    .map(|field| field.name().clone()),
            );
            Ok(TreeNodeRecursion::Continue)
        })?;
    }
    let mut bindings = Vec::new();
    for reference in references {
        let Expr::OuterReferenceColumn(field, column) = &reference else {
            return Ok(None);
        };
        if !outer.schema().has_column(column)
            || outer
                .schema()
                .field(outer.schema().index_of_column(column)?)
                .data_type()
                != field.data_type()
            || !(field.data_type().is_integer()
                || matches!(
                    field.data_type(),
                    DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
                )
                // Floating comparison keys below grouping use the existing cast-key
                // normalization. A grouping ID in HAVING is already integral.
                || (grouped_having && field.data_type().is_floating()))
        {
            return Ok(None);
        }
        let key = loop {
            let name = config.alias_generator().next("__sail_group_domain");
            if reserved.insert(name.clone()) {
                break Column::new_unqualified(name);
            }
        };
        bindings.push(DomainBinding {
            outer: column.clone(),
            reference,
            key,
        });
    }
    if bindings.is_empty() {
        return Ok(None);
    }
    let domain_outer = JoinHintNode::strip_all(outer.as_ref().clone())?;
    let domain = LogicalPlanBuilder::from(domain_outer)
        .project(
            bindings
                .iter()
                .map(|binding| Expr::Column(binding.outer.clone()).alias(&binding.key.name)),
        )?
        .distinct()?
        .build()?;
    let hint = JoinHintNode::output_strategy(plan);
    let rewritten = bind_grouped_plan(plan, &domain, &bindings, hint)?;
    Ok(Some(
        LogicalPlanBuilder::from(rewritten)
            .project(plan.schema().columns().into_iter().map(Expr::Column))?
            .build()?,
    ))
}

fn binding_exprs(bindings: &[DomainBinding]) -> Vec<Expr> {
    bindings
        .iter()
        .map(|binding| Expr::Column(binding.key.clone()))
        .collect()
}

/// Restore public column identity by position and private binding identity by
/// lineage. In particular aliases must not capture the private key qualifier.
fn restore_bound_output(
    plan: LogicalPlan,
    original: &DFSchema,
    bindings: &[DomainBinding],
) -> Result<LogicalPlan> {
    let columns = plan.schema().columns();
    let mut exprs: Vec<_> = original
        .iter()
        .enumerate()
        .map(|(index, (qualifier, field))| {
            Expr::Column(columns[index].clone()).alias_qualified(qualifier.cloned(), field.name())
        })
        .collect();
    exprs.extend(
        columns[original.fields().len()..]
            .iter()
            .zip(bindings)
            .map(|(column, binding)| Expr::Column(column.clone()).alias(&binding.key.name)),
    );
    LogicalPlanBuilder::from(plan).project(exprs)?.build()
}

fn bind_grouped_plan(
    plan: &LogicalPlan,
    domain: &LogicalPlan,
    bindings: &[DomainBinding],
    hint: Option<JoinStrategy>,
) -> Result<LogicalPlan> {
    let keys = || binding_exprs(bindings);
    let result = match plan {
        LogicalPlan::Projection(projection) => {
            let input = bind_grouped_plan(&projection.input, domain, bindings, hint)?;
            let mut exprs = projection.expr.clone();
            exprs.extend(keys());
            LogicalPlanBuilder::from(input).project(exprs)?.build()?
        }
        LogicalPlan::Filter(filter) => {
            let input = bind_grouped_plan(&filter.input, domain, bindings, hint)?;
            let predicate = filter
                .predicate
                .clone()
                .transform_up(|expr| {
                    if let Some(binding) = bindings.iter().find(|binding| binding.reference == expr)
                    {
                        Ok(Transformed::yes(Expr::Column(binding.key.clone())))
                    } else {
                        Ok(Transformed::no(expr))
                    }
                })?
                .data;
            LogicalPlanBuilder::from(input).filter(predicate)?.build()?
        }
        LogicalPlan::SubqueryAlias(alias) => {
            let input = bind_grouped_plan(&alias.input, domain, bindings, hint)?;
            let aliased = LogicalPlanBuilder::from(input)
                .alias(alias.alias.clone())?
                .build()?;
            restore_bound_output(aliased, plan.schema(), bindings)?
        }
        LogicalPlan::Unnest(unnest) => {
            let input = bind_grouped_plan(&unnest.input, domain, bindings, hint)?;
            LogicalPlan::Unnest(Unnest::try_new(
                Arc::new(input),
                unnest.exec_columns.clone(),
                unnest.options.clone(),
            )?)
        }
        LogicalPlan::Aggregate(aggregate) => {
            let input = bind_grouped_plan(&aggregate.input, domain, bindings, None)?;
            lower_bound_aggregate(aggregate, input, domain, bindings, hint)?
        }
        LogicalPlan::TableScan(_) | LogicalPlan::Values(_) | LogicalPlan::EmptyRelation(_) => {
            LogicalPlanBuilder::from(plan.clone())
                .cross_join(domain.clone())?
                .build()?
        }
        plan if let Some(hint_node) = JoinHintNode::from_plan(plan) => {
            bind_grouped_plan(&hint_node.input, domain, bindings, hint)?
        }
        _ => return datafusion_common::internal_err!("ineligible grouping domain node"),
    };
    Ok(result)
}

fn lower_bound_aggregate(
    aggregate: &Aggregate,
    input: LogicalPlan,
    domain: &LogicalPlan,
    bindings: &[DomainBinding],
    hint: Option<JoinStrategy>,
) -> Result<LogicalPlan> {
    let keys = grouping_set_to_exprlist(&aggregate.group_expr)?;
    let branches = grouping_branches(aggregate)?.ok_or_else(|| {
        datafusion_common::internal_datafusion_err!("ineligible grouping branches")
    })?;
    let mut outputs = Vec::new();
    for branch in branches {
        let mut group_expr = binding_exprs(bindings);
        group_expr.extend(branch.active.iter().map(|&index| keys[index].clone()));
        let mut actual = if branch.active.is_empty() {
            // Adding binding keys makes a formerly global group disappear on empty input.
            aggregate_with_empty_bindings(&input, domain, bindings, &aggregate.aggr_expr)?
        } else {
            LogicalPlanBuilder::from(input.clone())
                .aggregate(group_expr, aggregate.aggr_expr.clone())?
                .build()?
        };
        if aggregate.group_expr.is_empty() {
            if let Some(strategy) = hint {
                actual = actual
                    .map_children(|child| {
                        Ok(Transformed::yes(JoinHintNode::wrap(child, strategy)))
                    })?
                    .data;
            }
            // Keep the correlation directly above the terminal aggregate. This lets the
            // scalar-subquery rule prove that each outer row matches at most one result.
            let correlation = conjunction(bindings.iter().map(|binding| {
                datafusion_expr::binary_expr(
                    Expr::Column(binding.key.clone()),
                    Operator::IsNotDistinctFrom,
                    binding.reference.clone(),
                )
            }))
            .ok_or_else(|| datafusion_common::internal_datafusion_err!("empty grouping domain"))?;
            actual = LogicalPlanBuilder::from(actual)
                .filter(correlation)?
                .build()?;
        }
        let columns = actual.schema().columns();
        let mut exprs = Vec::new();
        for (index, _) in keys.iter().enumerate() {
            exprs.push(
                match branch.active.iter().position(|&active| active == index) {
                    Some(position) => Expr::Column(columns[bindings.len() + position].clone()),
                    None => datafusion_expr::lit(ScalarValue::try_from(
                        aggregate.schema.field(index).data_type(),
                    )?),
                },
            );
        }
        if let Some(id) = &branch.id {
            exprs.push(datafusion_expr::lit(id.clone()));
        }
        exprs.extend(
            columns[bindings.len() + branch.active.len()..]
                .iter()
                .cloned()
                .map(Expr::Column),
        );
        let mut named = name_original_outputs(exprs, &aggregate.schema);
        named.extend(binding_exprs(bindings));
        outputs.push(Arc::new(
            LogicalPlanBuilder::from(actual).project(named)?.build()?,
        ));
    }
    if outputs.len() == 1 {
        return Ok(Arc::unwrap_or_clone(outputs.remove(0)));
    }
    let union = LogicalPlan::Union(Union::try_new(outputs)?);
    restore_bound_output(union, &aggregate.schema, bindings)
}

/// Add one padding row per binding so an empty group still reaches the aggregate.
/// Evaluate arguments and filters on real rows, then exclude padding from every accumulator.
fn aggregate_with_empty_bindings(
    input: &LogicalPlan,
    domain: &LogicalPlan,
    bindings: &[DomainBinding],
    aggregates: &[Expr],
) -> Result<LogicalPlan> {
    let mut columns = binding_exprs(bindings);
    let present = "__sail_group_present";
    let mut aggr_expr = Vec::with_capacity(aggregates.len());
    for (i, expr) in aggregates.iter().enumerate() {
        let Expr::AggregateFunction(mut function) = expr.clone().unalias() else {
            return datafusion_common::internal_err!("expected a grouping aggregate");
        };
        let mut project = |expr: Expr| {
            let name = format!("__sail_aggregate_input_{}", columns.len());
            columns.push(expr.alias(&name));
            datafusion_expr::ident(name)
        };
        // An aggregate FILTER runs before its arguments. Guard the projected
        // expressions too, since evaluating them on rejected rows can raise errors.
        function.params.args = function
            .params
            .args
            .into_iter()
            .map(|arg| {
                let arg = match &function.params.filter {
                    Some(filter) => when(*filter.clone(), arg).end()?,
                    None => arg,
                };
                Ok(project(arg))
            })
            .collect::<Result<_>>()?;
        let marker = datafusion_expr::ident(present);
        let filter = match function.params.filter {
            Some(filter) => marker.and(project(*filter)),
            None => marker,
        };
        function.params.filter = Some(Box::new(filter));
        aggr_expr.push(Expr::AggregateFunction(function).alias(format!("__sail_aggregate_{i}")));
    }
    columns.push(lit(true).alias(present));
    let real = LogicalPlanBuilder::from(input.clone())
        .project(columns)?
        .build()?;
    let mut padding = binding_exprs(bindings);
    for field in &real.schema().fields()[bindings.len()..real.schema().fields().len() - 1] {
        padding.push(lit(ScalarValue::try_from(field.data_type())?).alias(field.name()));
    }
    padding.push(lit(false).alias(present));
    let padding = LogicalPlanBuilder::from(domain.clone())
        .project(padding)?
        .build()?;
    LogicalPlanBuilder::from(real)
        .union(padding)?
        .aggregate(binding_exprs(bindings), aggr_expr)?
        .build()
}

fn name_original_outputs(exprs: Vec<Expr>, schema: &DFSchema) -> Vec<Expr> {
    exprs
        .into_iter()
        .zip(schema.iter())
        .map(|(expr, (qualifier, field))| expr.alias_qualified(qualifier.cloned(), field.name()))
        .collect()
}
