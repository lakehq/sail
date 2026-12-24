// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::Schema;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::common::{JoinType, Result};
use datafusion::config::ConfigOptions;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::projection::{ProjectionMapping, ProjectionTargets};
use datafusion::physical_expr::scalar_subquery::ScalarSubqueryExpr;
use datafusion::physical_expr::{
    Distribution, EquivalenceProperties, LexOrdering, OrderingRequirements, Partitioning,
    PhysicalExpr, PhysicalSortExpr,
};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_optimizer::output_requirements::OutputRequirementExec;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::buffer::BufferExec;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::{
    CrossJoinExec, HashJoinExec, NestedLoopJoinExec, PartitionMode, PiecewiseMergeJoinExec,
};
use datafusion::physical_plan::limit::{GlobalLimitExec, LocalLimitExec};
use datafusion::physical_plan::materialized_cte::MaterializedCteExec;
use datafusion::physical_plan::placeholder_row::PlaceholderRowExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::scalar_subquery::ScalarSubqueryExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{
    ExecutionPlan, ExecutionPlanProperties, replace_children_if_necessary,
};
use sail_physical_plan::barrier::BarrierExec;
use sail_physical_plan::coalesce::CoalesceExec;
use sail_physical_plan::identity_generate::IdentityGenerateExec;
use sail_physical_plan::repartition::ExplicitRepartitionExec;
use sail_physical_plan::shared_cte::SharedCteScanExec;
use sail_physical_plan::writer_input::{
    QuerySort, WriterInputExec, WriterInputMode, is_partition_sensitive,
};

/// Resolves [`WriterInputExec`] nodes after join selection and filter pushdown,
/// and immediately before `EnsureRequirements`.
#[derive(Debug, Default)]
pub struct ResolveWriterInputs;

impl PhysicalOptimizerRule for ResolveWriterInputs {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|plan| {
            let Some(writer_input) = plan.downcast_ref::<WriterInputExec>() else {
                return Ok(Transformed::no(plan));
            };
            let WriterInputMode::Unresolved {
                explicit_ordering, ..
            } = writer_input.mode()
            else {
                return Ok(Transformed::no(plan));
            };
            if *explicit_ordering {
                return Ok(Transformed::yes(writer_input.resolve()?));
            }
            let (analyzed_input, query_sort) =
                analyze_query_sort(Arc::clone(writer_input.input()), false, true)?;
            Ok(Transformed::yes(
                writer_input.resolve_with_sort(analyzed_input, query_sort)?,
            ))
        })
        .data()
    }

    fn name(&self) -> &str {
        "ResolveWriterInputs"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// Analyzes whether `plan` carries an explicit query sort (`SortExec` or
/// `SortPreservingMergeExec`) after join selection, projecting surviving sort
/// prefixes across order-preserving unary and multi-child operators and wrapping
/// upstream sorts in [`OutputRequirementExec`] when `allow_guard` is set and an
/// operator above hides part or all of the sort from `EquivalenceProperties`.
fn analyze_query_sort(
    plan: Arc<dyn ExecutionPlan>,
    force_guard: bool,
    allow_guard: bool,
) -> Result<(Arc<dyn ExecutionPlan>, Option<QuerySort>)> {
    let force_guard = force_guard && allow_guard;

    if let Some(out_req) = plan.downcast_ref::<OutputRequirementExec>() {
        let (child, mut sort) = analyze_query_sort(out_req.input(), false, allow_guard)?;
        if let Some(s) = &mut sort {
            s.guarded = true;
        }
        let plan = replace_children_if_necessary(plan, vec![child])?;
        return Ok((plan, sort));
    }

    if let Some(sort) = plan.downcast_ref::<SortExec>() {
        let ord = sort.expr().clone();
        let (surviving, all_safe) = filter_stage_safe_ordering(ord.clone());
        let is_guarded = force_guard || (allow_guard && !all_safe);
        let guarded: Arc<dyn ExecutionPlan> = if is_guarded {
            let dist = sort
                .input_distribution_requirements()
                .into_per_child()
                .into_iter()
                .next()
                .unwrap_or(Distribution::UnspecifiedDistribution);
            let reqs = OrderingRequirements::from(ord);
            let fetch = sort.fetch();
            Arc::new(OutputRequirementExec::new(plan, Some(reqs), dist, fetch))
        } else {
            plan
        };
        return Ok((
            guarded,
            Some(QuerySort {
                in_eq_props: surviving.is_some(),
                surviving,
                full_survived: all_safe,
                guarded: is_guarded,
            }),
        ));
    }

    if let Some(spm) = plan.downcast_ref::<SortPreservingMergeExec>() {
        let ord = spm.expr().clone();
        let (surviving, all_safe) = filter_stage_safe_ordering(ord.clone());
        let is_guarded = force_guard || (allow_guard && !all_safe);
        let guarded: Arc<dyn ExecutionPlan> = if is_guarded {
            let reqs = OrderingRequirements::from(ord);
            let fetch = spm.fetch();
            Arc::new(OutputRequirementExec::new(
                plan,
                Some(reqs),
                Distribution::SinglePartition,
                fetch,
            ))
        } else {
            plan
        };
        return Ok((
            guarded,
            Some(QuerySort {
                in_eq_props: surviving.is_some(),
                surviving,
                full_survived: all_safe,
                guarded: is_guarded,
            }),
        ));
    }

    if let Some(scan) = plan.downcast_ref::<SharedCteScanExec>() {
        let Some(cte_plan) = scan.cte().plan() else {
            return Ok((plan, None));
        };
        let (_, Some(cte_sort)) = analyze_query_sort(Arc::clone(cte_plan), false, false)? else {
            return Ok((plan, None));
        };
        let cte_schema = cte_plan.schema();
        let scan_schema = scan.schema();
        let out_to_src: Vec<(usize, usize)> = match scan.projection() {
            Some(proj) => proj.iter().copied().enumerate().collect(),
            None => (0..cte_schema.fields().len()).map(|i| (i, i)).collect(),
        };
        let mapping = column_index_mapping(&cte_schema, &scan_schema, out_to_src);
        let mut mapped = project_query_sort(
            cte_sort,
            cte_plan.equivalence_properties(),
            &mapping,
            plan.equivalence_properties(),
        )?;
        mapped.in_eq_props = false;
        mapped.guarded = true;
        return Ok((plan, Some(mapped)));
    }

    if let Some(union) = plan.downcast_ref::<UnionExec>() {
        if union.inputs().is_empty() {
            return Ok((plan, None));
        }
        let mut child_sorts = Vec::with_capacity(union.inputs().len());
        for input in union.inputs() {
            let (_, sort) = analyze_query_sort(Arc::clone(input), false, false)?;
            let Some(sort) = sort else {
                return Ok((plan, None));
            };
            child_sorts.push(sort);
        }
        let maintains = plan.maintains_input_order();
        let union_ord = plan.output_ordering().cloned();
        let all_visible = union_ord.is_some()
            && child_sorts
                .iter()
                .enumerate()
                .all(|(i, s)| s.full_survived && s.in_eq_props && maintains.get(i) == Some(&true));
        let guard_children = if all_visible {
            force_guard
        } else {
            allow_guard
        };
        let plan = if guard_children {
            let guarded_inputs = union
                .inputs()
                .iter()
                .map(|input| Ok(analyze_query_sort(Arc::clone(input), true, allow_guard)?.0))
                .collect::<Result<Vec<_>>>()?;
            replace_children_if_necessary(plan, guarded_inputs)?
        } else {
            plan
        };
        let guarded = guard_children || child_sorts.iter().any(|s| s.guarded);
        return Ok((
            plan,
            Some(QuerySort {
                surviving: union_ord.and_then(|ord| filter_stage_safe_ordering(ord).0),
                full_survived: all_visible,
                in_eq_props: all_visible,
                guarded,
            }),
        ));
    }

    if let Some(join) = plan.downcast_ref::<HashJoinExec>() {
        if *join.partition_mode() != PartitionMode::CollectLeft
            || plan.maintains_input_order().as_slice() != [false, true]
        {
            return Ok((plan, None));
        }
        let right_offset = match join.join_type() {
            JoinType::RightSemi | JoinType::RightAnti | JoinType::RightMark => 0,
            _ => join.left().schema().fields().len(),
        };
        let right_len = join.right().schema().fields().len();
        let mut out_to_src: Vec<(usize, usize)> = match &join.projection {
            Some(proj) => proj
                .iter()
                .copied()
                .enumerate()
                .filter(|&(_, idx)| idx >= right_offset && idx < right_offset + right_len)
                .map(|(out_idx, idx)| (out_idx, idx - right_offset))
                .collect(),
            None => (0..right_len)
                .map(|r_idx| (right_offset + r_idx, r_idx))
                .collect(),
        };
        if *join.join_type() == JoinType::Inner
            && let Some(proj) = &join.projection
        {
            for (left_key, right_key) in join.on() {
                if let (Some(l_col), Some(r_col)) = (
                    left_key.downcast_ref::<Column>(),
                    right_key.downcast_ref::<Column>(),
                ) && let Some(out_idx) = proj.iter().position(|&idx| idx == l_col.index())
                {
                    out_to_src.push((out_idx, r_col.index()));
                }
            }
        }
        let mapping = column_index_mapping(&join.right().schema(), &plan.schema(), out_to_src);
        return analyze_mapped_child(plan, 1, &mapping, force_guard, allow_guard);
    }

    if let Some(join) = plan.downcast_ref::<PiecewiseMergeJoinExec>() {
        if !matches!(
            join.join_type(),
            JoinType::RightSemi | JoinType::RightAnti | JoinType::RightMark
        ) || plan.maintains_input_order().get(1) != Some(&true)
        {
            return Ok((plan, None));
        }
        let right = &plan.children()[1];
        let right_len = right.schema().fields().len();
        let mapping = column_index_mapping(
            &right.schema(),
            &plan.schema(),
            (0..right_len).map(|i| (i, i)),
        );
        return analyze_mapped_child(plan, 1, &mapping, force_guard, allow_guard);
    }

    if let Some(cross) = plan.downcast_ref::<CrossJoinExec>() {
        if !produces_at_most_one_row(cross.left()) {
            return Ok((plan, None));
        }
        let left_len = cross.left().schema().fields().len();
        let right_len = cross.right().schema().fields().len();
        let mapping = column_index_mapping(
            &cross.right().schema(),
            &plan.schema(),
            (0..right_len).map(|r_idx| (left_len + r_idx, r_idx)),
        );
        return analyze_mapped_child(plan, 1, &mapping, true, allow_guard);
    }

    if let Some(nlj) = plan.downcast_ref::<NestedLoopJoinExec>() {
        let streams_right_in_order = matches!(
            nlj.join_type(),
            JoinType::Inner | JoinType::RightSemi | JoinType::RightAnti | JoinType::RightMark
        ) && produces_at_most_one_row(nlj.left());
        if !streams_right_in_order {
            return Ok((plan, None));
        }
        let right_offset = match nlj.join_type() {
            JoinType::RightSemi | JoinType::RightAnti | JoinType::RightMark => 0,
            _ => nlj.left().schema().fields().len(),
        };
        let right_len = nlj.right().schema().fields().len();
        let out_to_src: Vec<(usize, usize)> = match nlj.projection() {
            Some(proj) => proj
                .iter()
                .copied()
                .enumerate()
                .filter(|&(_, idx)| idx >= right_offset && idx < right_offset + right_len)
                .map(|(out_idx, idx)| (out_idx, idx - right_offset))
                .collect(),
            None => (0..right_len)
                .map(|r_idx| (right_offset + r_idx, r_idx))
                .collect(),
        };
        let mapping = column_index_mapping(&nlj.right().schema(), &plan.schema(), out_to_src);
        return analyze_mapped_child(plan, 1, &mapping, true, allow_guard);
    }

    if let Some(proj) = plan.downcast_ref::<ProjectionExec>() {
        let mapping = proj
            .projection_expr()
            .projection_mapping(&proj.input().schema())?;
        return analyze_mapped_child(plan, 0, &mapping, force_guard, allow_guard);
    }

    if let Some(rep) = plan.downcast_ref::<ExplicitRepartitionExec>() {
        let input_partitions = rep.input().output_partitioning().partition_count();
        match plan.output_partitioning() {
            Partitioning::UnknownPartitioning(n)
                if *n >= input_partitions || input_partitions <= 1 =>
            {
                let mapping = identity_mapping(&rep.input().schema(), &plan.schema());
                let must_guard = force_guard || input_partitions > 1;
                return analyze_mapped_child(plan, 0, &mapping, must_guard, allow_guard);
            }
            Partitioning::UnknownPartitioning(n) if *n >= 1 && *n < input_partitions => {
                if allow_guard {
                    let (child, _) = analyze_query_sort(Arc::clone(rep.input()), true, true)?;
                    let plan = replace_children_if_necessary(plan, vec![child])?;
                    return Ok((plan, None));
                }
                return Ok((plan, None));
            }
            Partitioning::RoundRobinBatch(1) if input_partitions <= 1 => {
                let mapping = identity_mapping(&rep.input().schema(), &plan.schema());
                return analyze_mapped_child(plan, 0, &mapping, force_guard, allow_guard);
            }
            _ => return Ok((plan, None)),
        }
    }

    if plan.is::<CoalesceExec>() {
        return Ok((plan, None));
    }

    if let Some(limit) = plan.downcast_ref::<GlobalLimitExec>() {
        if limit.input().output_partitioning().partition_count() <= 1 {
            let mapping = identity_mapping(&limit.input().schema(), &plan.schema());
            return analyze_mapped_child(plan, 0, &mapping, force_guard, allow_guard);
        }
        if allow_guard {
            let (child, _) = analyze_query_sort(Arc::clone(limit.input()), true, true)?;
            let plan = replace_children_if_necessary(plan, vec![child])?;
            return Ok((plan, None));
        }
        return Ok((plan, None));
    }

    if plan.is::<BarrierExec>() {
        let Some(last_idx) = plan.children().len().checked_sub(1) else {
            return Ok((plan, None));
        };
        let child = plan.children()[last_idx];
        let mapping = identity_mapping(&child.schema(), &plan.schema());
        return analyze_mapped_child(plan, last_idx, &mapping, true, allow_guard);
    }

    if plan.is::<MaterializedCteExec>() {
        if plan.maintains_input_order().get(1) != Some(&true) {
            return Ok((plan, None));
        }
        let child = plan.children()[1];
        let mapping = identity_mapping(&child.schema(), &plan.schema());
        return analyze_mapped_child(plan, 1, &mapping, force_guard, allow_guard);
    }

    if plan.is::<ScalarSubqueryExec>() {
        let child = plan.children()[0];
        let mapping = identity_mapping(&child.schema(), &plan.schema());
        let must_guard = force_guard || plan.maintains_input_order().first().copied() != Some(true);
        return analyze_mapped_child(plan, 0, &mapping, must_guard, allow_guard);
    }

    if is_partition_sensitive(&plan) || plan.is::<IdentityGenerateExec>() {
        let child = plan.children()[0];
        let mapping = identity_mapping(&child.schema(), &plan.schema());
        return analyze_mapped_child(plan, 0, &mapping, true, allow_guard);
    }

    if plan.children().len() == 1 {
        let child = plan.children()[0];
        let maintains = plan.maintains_input_order().first().copied() == Some(true);
        let no_hard_ordering_req = plan
            .required_input_ordering()
            .first()
            .and_then(Option::as_ref)
            .is_none_or(|o| matches!(o, OrderingRequirements::Soft(_)));
        let dist_reqs = plan.input_distribution_requirements();
        let no_multi_partition_coalesce = !matches!(
            dist_reqs.child_distribution(0),
            Some(Distribution::SinglePartition)
        ) || child.output_partitioning().partition_count() <= 1;
        if maintains && no_hard_ordering_req && no_multi_partition_coalesce {
            let mapping = identity_mapping(&child.schema(), &plan.schema());
            return analyze_mapped_child(plan, 0, &mapping, force_guard, allow_guard);
        }
    }

    Ok((plan, None))
}

fn analyze_mapped_child(
    plan: Arc<dyn ExecutionPlan>,
    child_idx: usize,
    mapping: &ProjectionMapping,
    force_guard: bool,
    allow_guard: bool,
) -> Result<(Arc<dyn ExecutionPlan>, Option<QuerySort>)> {
    let mut children: Vec<Arc<dyn ExecutionPlan>> = plan.children().into_iter().cloned().collect();
    let Some(orig_child) = children.get(child_idx).cloned() else {
        return Ok((plan, None));
    };
    let (mut new_child, Some(child_sort)) =
        analyze_query_sort(Arc::clone(&orig_child), force_guard, allow_guard)?
    else {
        return Ok((plan, None));
    };
    let mapped = project_query_sort(
        child_sort,
        new_child.equivalence_properties(),
        mapping,
        plan.equivalence_properties(),
    )?;
    let re_guarded = allow_guard && !force_guard && (!mapped.full_survived || !mapped.in_eq_props);
    if re_guarded {
        let (guarded_child, _) = analyze_query_sort(orig_child, true, true)?;
        new_child = guarded_child;
    }
    children[child_idx] = new_child;
    let plan = replace_children_if_necessary(plan, children)?;
    let in_eq_props = mapped.in_eq_props
        && mapped.surviving.as_ref().is_some_and(|ord| {
            plan.equivalence_properties()
                .ordering_satisfy(ord.iter().cloned())
                .unwrap_or(false)
        });
    Ok((
        plan,
        Some(QuerySort {
            in_eq_props,
            guarded: mapped.guarded || force_guard || re_guarded,
            ..mapped
        }),
    ))
}

fn project_query_sort(
    child_sort: QuerySort,
    child_eq: &EquivalenceProperties,
    mapping: &ProjectionMapping,
    parent_eq: &EquivalenceProperties,
) -> Result<QuerySort> {
    let Some(child_ord) = child_sort.surviving else {
        return Ok(QuerySort {
            surviving: None,
            full_survived: child_sort.full_survived,
            in_eq_props: false,
            guarded: child_sort.guarded,
        });
    };
    let mut projected_prefix = Vec::with_capacity(child_ord.len());
    let mut all_mapped = true;
    for sort_expr in child_ord {
        if child_eq.is_expr_constant(&sort_expr.expr).is_some() {
            continue;
        }
        if let Some(expr) = child_eq.project_expr(&sort_expr.expr, mapping)
            && !uses_scalar_subquery(&expr)
        {
            projected_prefix.push(PhysicalSortExpr::new(expr, sort_expr.options));
        } else {
            all_mapped = false;
            break;
        }
    }
    let surviving = LexOrdering::new(projected_prefix);
    let full_survived = child_sort.full_survived && all_mapped;
    let in_eq_props = child_sort.in_eq_props
        && match &surviving {
            Some(ord) => parent_eq.ordering_satisfy(ord.iter().cloned())?,
            None => false,
        };
    Ok(QuerySort {
        surviving,
        full_survived,
        in_eq_props,
        guarded: child_sort.guarded,
    })
}

fn filter_stage_safe_ordering(ord: LexOrdering) -> (Option<LexOrdering>, bool) {
    let mut prefix = Vec::with_capacity(ord.len());
    let mut all_safe = true;
    for sort_expr in ord {
        if uses_scalar_subquery(&sort_expr.expr) {
            all_safe = false;
            break;
        }
        prefix.push(sort_expr);
    }
    (LexOrdering::new(prefix), all_safe)
}

fn uses_scalar_subquery(expr: &Arc<dyn PhysicalExpr>) -> bool {
    expr.exists(|part| Ok(part.is::<ScalarSubqueryExpr>()))
        .unwrap_or(true)
}

fn identity_mapping(source_schema: &Schema, target_schema: &Schema) -> ProjectionMapping {
    let pairs = source_schema
        .fields()
        .iter()
        .enumerate()
        .filter_map(|(idx, src_field)| {
            let dst_field = target_schema.fields().get(idx)?;
            (src_field.name() == dst_field.name() && src_field.data_type() == dst_field.data_type())
                .then_some((idx, idx))
        });
    column_index_mapping(source_schema, target_schema, pairs)
}

fn column_index_mapping(
    source_schema: &Schema,
    target_schema: &Schema,
    out_to_source: impl IntoIterator<Item = (usize, usize)>,
) -> ProjectionMapping {
    let mut map: Vec<(Arc<dyn PhysicalExpr>, ProjectionTargets)> = Vec::new();
    for (out_idx, src_idx) in out_to_source {
        let (Some(src_field), Some(dst_field)) = (
            source_schema.fields().get(src_idx),
            target_schema.fields().get(out_idx),
        ) else {
            continue;
        };
        let src_expr: Arc<dyn PhysicalExpr> = Arc::new(Column::new(src_field.name(), src_idx));
        let dst_expr: Arc<dyn PhysicalExpr> = Arc::new(Column::new(dst_field.name(), out_idx));
        if let Some((_, targets)) = map.iter_mut().find(|(s, _)| s.eq(&src_expr)) {
            targets.push((dst_expr, out_idx));
        } else {
            map.push((src_expr, ProjectionTargets::from(vec![(dst_expr, out_idx)])));
        }
    }
    map.into_iter().collect()
}

/// Returns whether `plan` is statically guaranteed to emit at most 1 row across all partitions.
fn produces_at_most_one_row(plan: &Arc<dyn ExecutionPlan>) -> bool {
    if plan.is::<EmptyExec>() {
        return true;
    }
    if plan.is::<PlaceholderRowExec>() {
        return plan.output_partitioning().partition_count() <= 1;
    }
    if let Some(agg) = plan.downcast_ref::<AggregateExec>() {
        return agg.group_expr().is_true_no_grouping()
            && matches!(agg.mode(), AggregateMode::Final | AggregateMode::Single);
    }
    if let Some(limit) = plan.downcast_ref::<GlobalLimitExec>() {
        return limit.fetch().is_some_and(|f| f <= 1);
    }
    if let Some(limit) = plan.downcast_ref::<LocalLimitExec>() {
        return limit.fetch() <= 1
            && (plan.output_partitioning().partition_count() <= 1
                || produces_at_most_one_row(limit.input()));
    }
    if let Some(spm) = plan.downcast_ref::<SortPreservingMergeExec>() {
        return spm.fetch().is_some_and(|f| f <= 1) || produces_at_most_one_row(spm.input());
    }
    if let Some(sort) = plan.downcast_ref::<SortExec>() {
        return ((!sort.preserve_partitioning()
            || plan.output_partitioning().partition_count() <= 1)
            && sort.fetch().is_some_and(|f| f <= 1))
            || produces_at_most_one_row(sort.input());
    }
    if let Some(scan) = plan.downcast_ref::<SharedCteScanExec>() {
        return scan.cte().plan().is_some_and(produces_at_most_one_row);
    }
    if plan.is::<ProjectionExec>()
        || plan.is::<FilterExec>()
        || plan.is::<CoalescePartitionsExec>()
        || plan.is::<CooperativeExec>()
        || plan.is::<BufferExec>()
        || plan.is::<OutputRequirementExec>()
        || plan.is::<ScalarSubqueryExec>()
    {
        return plan
            .children()
            .first()
            .is_some_and(|child| produces_at_most_one_row(child));
    }
    false
}
