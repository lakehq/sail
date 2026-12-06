// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::Schema;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{JoinType, Result};
use datafusion::config::ConfigOptions;
use datafusion::datasource::sink::DataSinkExec;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::projection::{ProjectionMapping, ProjectionTargets};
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
use datafusion::physical_plan::unnest::UnnestExec;
use datafusion::physical_plan::{
    ExecutionPlan, ExecutionPlanProperties, replace_children_if_necessary,
};
use sail_physical_plan::barrier::BarrierExec;
use sail_physical_plan::coalesce::CoalesceExec;
use sail_physical_plan::map_partitions::MapPartitionsExec;
use sail_physical_plan::partition_layout::is_partition_sensitive;
use sail_physical_plan::repartition::ExplicitRepartitionExec;
use sail_physical_plan::scalar_subquery::expr_uses_scalar_subquery;
use sail_physical_plan::shared_cte::SharedCteScanExec;
use sail_physical_plan::tail::TailExec;
use sail_physical_plan::writer_input::{QuerySort, WriterInputExec, WriterInputMode};

/// Preserves explicit query sorts across post-`JoinSelection` operators (`SELECT`/`collect()`,
/// `LIMIT`/`OFFSET`, `TailExec`, `UnnestExec`, `MapPartitionsExec`, partition-sensitive
/// operators, `DeltaWriterExec`, `IcebergWriterExec`, `DataSinkExec`) and resolves
/// [`WriterInputExec`] nodes immediately before `EnsureRequirements`.
#[derive(Debug, Default)]
pub struct PreserveQueryOrder;

impl PhysicalOptimizerRule for PreserveQueryOrder {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let plan = plan
            .transform_up(|node| {
                if let Some(writer_input) = node.downcast_ref::<WriterInputExec>() {
                    if !matches!(writer_input.mode(), WriterInputMode::Unresolved { .. }) {
                        return Ok(Transformed::no(node));
                    }
                    if writer_input.explicit_ordering() {
                        return Ok(Transformed::yes(writer_input.resolve()?));
                    }
                    let (analyzed_input, query_sort) =
                        analyze_query_sort(Arc::clone(writer_input.input()), false, true)?;
                    return Ok(Transformed::yes(
                        writer_input.resolve_with_sort(analyzed_input, query_sort)?,
                    ));
                }

                if node.name() == "DeltaWriterExec"
                    && let [child] = node.children().as_slice()
                    && node
                        .required_input_ordering()
                        .first()
                        .and_then(Option::as_ref)
                        .is_some()
                    && let Some(sort) = child.downcast_ref::<SortExec>()
                {
                    let (guarded_input, sort_info) =
                        analyze_query_sort(Arc::clone(sort.input()), true, true)?;
                    if sort_info.is_some() && !Arc::ptr_eq(&guarded_input, sort.input()) {
                        let updated_sort =
                            replace_children_if_necessary(Arc::clone(child), vec![guarded_input])?;
                        return Ok(Transformed::yes(replace_children_if_necessary(
                            node,
                            vec![updated_sort],
                        )?));
                    }
                    return Ok(Transformed::no(node));
                }

                if needs_child_sort_guard(&node)
                    && let [child] = node.children().as_slice()
                {
                    let (guarded, sort) = analyze_query_sort(Arc::clone(child), true, true)?;
                    if sort.is_some() && !Arc::ptr_eq(&guarded, child) {
                        return Ok(Transformed::yes(replace_children_if_necessary(
                            node,
                            vec![guarded],
                        )?));
                    }
                }

                Ok(Transformed::no(node))
            })?
            .data;

        let (root, root_sort) = analyze_query_sort(Arc::clone(&plan), false, true)?;
        if let Some(sort) = root_sort
            && !sort.guarded
        {
            return Ok(analyze_query_sort(plan, true, true)?.0);
        }
        Ok(root)
    }

    fn name(&self) -> &str {
        "PreserveQueryOrder"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

fn needs_child_sort_guard(node: &Arc<dyn ExecutionPlan>) -> bool {
    if node.is::<GlobalLimitExec>()
        || node.is::<TailExec>()
        || node.is::<UnnestExec>()
        || node.is::<MapPartitionsExec>()
        || is_partition_sensitive(node)
    {
        return true;
    }
    let is_external_sink =
        node.is::<DataSinkExec>() || matches!(node.name(), "DeltaWriterExec" | "IcebergWriterExec");
    is_external_sink
        && node
            .required_input_ordering()
            .first()
            .and_then(Option::as_ref)
            .is_none()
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
        let has_ordering_req = out_req
            .required_input_ordering()
            .first()
            .and_then(Option::as_ref)
            .is_some();
        let child_is_sort =
            out_req.input().is::<SortExec>() || out_req.input().is::<SortPreservingMergeExec>();
        let (child, mut sort) = analyze_query_sort(
            out_req.input(),
            force_guard && !has_ordering_req,
            allow_guard && !(has_ordering_req && child_is_sort),
        )?;
        if has_ordering_req && let Some(s) = &mut sort {
            s.guarded = true;
        }
        let plan = replace_children_if_necessary(plan, vec![child])?;
        return Ok((plan, sort));
    }

    let sort_node = if let Some(sort) = plan.downcast_ref::<SortExec>() {
        Some((sort.expr().clone(), sort.fetch(), false))
    } else {
        plan.downcast_ref::<SortPreservingMergeExec>()
            .map(|spm| (spm.expr().clone(), spm.fetch(), true))
    };
    if let Some((ord, fetch, is_spm)) = sort_node {
        let (surviving, all_safe) = filter_stage_safe_ordering(ord.clone());
        let is_guarded = force_guard || (allow_guard && !all_safe);
        let guarded: Arc<dyn ExecutionPlan> = if is_guarded {
            let dist = if is_spm {
                Distribution::SinglePartition
            } else {
                plan.input_distribution_requirements()
                    .into_per_child()
                    .into_iter()
                    .next()
                    .unwrap_or(Distribution::UnspecifiedDistribution)
            };
            let reqs = OrderingRequirements::from(ord);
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
        let mut out_to_src = right_join_output_pairs(
            *join.join_type(),
            join.left().schema().fields().len(),
            join.right().schema().fields().len(),
            join.projection.as_deref(),
        );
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
        if matches!(
            nlj.join_type(),
            JoinType::LeftSemi | JoinType::LeftAnti | JoinType::LeftMark
        ) {
            if nlj.left().output_partitioning().partition_count() <= 1
                && nlj.right().output_partitioning().partition_count() <= 1
            {
                let left_len = nlj.left().schema().fields().len();
                let out_to_src: Vec<(usize, usize)> = match nlj.projection() {
                    Some(proj) => proj
                        .iter()
                        .copied()
                        .enumerate()
                        .filter(|&(_, idx)| idx < left_len)
                        .collect(),
                    None => (0..left_len).map(|i| (i, i)).collect(),
                };
                let mapping =
                    column_index_mapping(&nlj.left().schema(), &plan.schema(), out_to_src);
                return analyze_mapped_child(plan, 0, &mapping, true, allow_guard);
            }
            if allow_guard {
                let (guarded_left, left_sort) =
                    analyze_query_sort(Arc::clone(nlj.left()), true, true)?;
                if left_sort.is_some() && !Arc::ptr_eq(&guarded_left, nlj.left()) {
                    let right = Arc::clone(nlj.right());
                    let plan = replace_children_if_necessary(plan, vec![guarded_left, right])?;
                    return Ok((plan, None));
                }
            }
            return Ok((plan, None));
        }

        let streams_right_in_order = matches!(
            nlj.join_type(),
            JoinType::RightSemi | JoinType::RightAnti | JoinType::RightMark
        ) || (*nlj.join_type() == JoinType::Inner
            && produces_at_most_one_row(nlj.left()));
        if !streams_right_in_order {
            return Ok((plan, None));
        }
        let out_to_src = right_join_output_pairs(
            *nlj.join_type(),
            nlj.left().schema().fields().len(),
            nlj.right().schema().fields().len(),
            nlj.projection().as_deref(),
        );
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

    if let Some(barrier) = plan.downcast_ref::<BarrierExec>() {
        let last_idx = barrier.preconditions().len();
        let mapping = identity_mapping(&barrier.plan().schema(), &plan.schema());
        return analyze_mapped_child(plan, last_idx, &mapping, force_guard, allow_guard);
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
            let must_guard = force_guard || is_partition_sensitive(&plan);
            return analyze_mapped_child(plan, 0, &mapping, must_guard, allow_guard);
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
            && !expr_uses_scalar_subquery(&expr)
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
        if expr_uses_scalar_subquery(&sort_expr.expr) {
            all_safe = false;
            break;
        }
        prefix.push(sort_expr);
    }
    (LexOrdering::new(prefix), all_safe)
}

fn right_join_output_pairs(
    join_type: JoinType,
    left_len: usize,
    right_len: usize,
    projection: Option<&[usize]>,
) -> Vec<(usize, usize)> {
    let right_offset = match join_type {
        JoinType::RightSemi | JoinType::RightAnti | JoinType::RightMark => 0,
        _ => left_len,
    };
    match projection {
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
    }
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

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{ArrayRef, Int64Array};
    use datafusion::arrow::datatypes::{DataType, Field, SchemaRef};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::common::tree_node::TreeNodeRecursion;
    use datafusion::common::{NullEquality, UnnestOptions, internal_datafusion_err, internal_err};
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::execution::{SendableRecordBatchStream, TaskContext};
    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::expressions::{BinaryExpr, lit};
    use datafusion::physical_optimizer::sanity_checker::check_plan_tree_sanity;
    use datafusion::physical_plan::projection::ProjectionExpr;
    use datafusion::physical_plan::unnest::ListUnnest;
    use datafusion::physical_plan::{DisplayAs, DisplayFormatType, PlanProperties, displayable};

    use super::*;
    use crate::{PhysicalOptimizerOptions, get_physical_optimizers};

    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("a", DataType::Int64, false),
        ]))
    }

    fn source(partitions: usize, rows_per_part: i64) -> Result<Arc<dyn ExecutionPlan>> {
        let ids: ArrayRef = Arc::new(Int64Array::from_iter_values(0..rows_per_part));
        let a: ArrayRef = Arc::new(Int64Array::from_iter_values((0..rows_per_part).rev()));
        let batch = RecordBatch::try_new(schema(), vec![ids, a])?;
        let data = vec![vec![batch]; partitions];
        Ok(MemorySourceConfig::try_new_exec(&data, schema(), None)?)
    }

    fn run_all_rules(mut plan: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
        let mut cfg = ConfigOptions::default();
        cfg.execution.target_partitions = 8;
        for rule in get_physical_optimizers(PhysicalOptimizerOptions::default()) {
            plan = rule.optimize(plan, &cfg)?;
        }
        check_plan_tree_sanity(&plan, &cfg.optimizer)?;
        Ok(plan)
    }

    #[test]
    fn test_preserve_sort_and_strip_round_robin_on_select_and_limit() -> Result<()> {
        let ord_a =
            LexOrdering::new([PhysicalSortExpr::new_default(Arc::new(Column::new("a", 1)))])
                .ok_or_else(|| internal_datafusion_err!("expected non-empty ordering"))?;

        // 1-partition `sortWithinPartitions("a").limit(15000).select("id")`
        let pre_proj: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(
            vec![
                ProjectionExpr::new(Arc::new(Column::new("id", 0)), "id".to_string()),
                ProjectionExpr::new(
                    Arc::new(BinaryExpr::new(
                        Arc::new(Column::new("a", 1)),
                        Operator::Plus,
                        lit(1_i64),
                    )),
                    "a".to_string(),
                ),
            ],
            source(1, 20_000)?,
        )?);
        let swp: Arc<dyn ExecutionPlan> =
            Arc::new(SortExec::new(ord_a.clone(), pre_proj).with_preserve_partitioning(true));
        let limited: Arc<dyn ExecutionPlan> = Arc::new(GlobalLimitExec::new(swp, 0, Some(15_000)));
        let local_sort_limit: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(
            vec![ProjectionExpr::new(
                Arc::new(Column::new("id", 0)),
                "id".to_string(),
            )],
            limited,
        )?);

        let opt_local = run_all_rules(local_sort_limit)?;
        let text_local = displayable(opt_local.as_ref()).indent(true).to_string();
        assert_eq!(
            opt_local.output_partitioning().partition_count(),
            1,
            "{text_local}"
        );
        assert!(text_local.contains("SortExec"), "{text_local}");
        // Any `RoundRobinBatch` must stay below `SortPreservingMergeExec` (parallel TopK),
        // never above the sort/merge scrambling the output projection.
        assert!(
            opt_local.children()[0].is::<SortPreservingMergeExec>()
                || opt_local.children()[0].is::<SortExec>()
                || !text_local.contains("RoundRobinBatch"),
            "{text_local}"
        );

        // 4-partition `orderBy("a").selectExpr("id * 2 AS id2").limit(15000)`
        let global_sort: Arc<dyn ExecutionPlan> =
            Arc::new(SortExec::new(ord_a, source(4, 10_000)?));
        let hidden_proj: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(
            vec![ProjectionExpr::new(
                Arc::new(BinaryExpr::new(
                    Arc::new(Column::new("id", 0)),
                    Operator::Multiply,
                    lit(2_i64),
                )),
                "id2".to_string(),
            )],
            global_sort,
        )?);
        let global_sort_limit: Arc<dyn ExecutionPlan> =
            Arc::new(GlobalLimitExec::new(hidden_proj, 0, Some(15_000)));

        let opt_global = run_all_rules(global_sort_limit)?;
        let text_global = displayable(opt_global.as_ref()).indent(true).to_string();
        assert_eq!(
            opt_global.output_partitioning().partition_count(),
            1,
            "{text_global}"
        );
        assert!(
            text_global.contains("SortPreservingMergeExec"),
            "{text_global}"
        );
        assert!(!text_global.contains("RoundRobinBatch"), "{text_global}");

        Ok(())
    }

    #[test]
    fn test_preserves_root_sort_across_union_and_semi_anti_joins() -> Result<()> {
        let ord_a =
            LexOrdering::new([PhysicalSortExpr::new_default(Arc::new(Column::new("a", 1)))])
                .ok_or_else(|| internal_datafusion_err!("expected non-empty ordering"))?;

        // 1. UnionExec over sorted legs with hidden sort key at plan root.
        let drop_a = |plan: Arc<dyn ExecutionPlan>| -> Result<Arc<dyn ExecutionPlan>> {
            Ok(Arc::new(ProjectionExec::try_new(
                vec![ProjectionExpr::new(
                    Arc::new(Column::new("id", 0)),
                    "id".to_string(),
                )],
                plan,
            )?))
        };
        let leg1: Arc<dyn ExecutionPlan> = Arc::new(
            SortExec::new(ord_a.clone(), source(2, 5_000)?).with_preserve_partitioning(true),
        );
        let leg2: Arc<dyn ExecutionPlan> = Arc::new(
            SortExec::new(ord_a.clone(), source(2, 5_000)?).with_preserve_partitioning(true),
        );
        let union = drop_a(UnionExec::try_new(vec![leg1, leg2])?)?;
        let opt_union = run_all_rules(union)?;
        let text_union = displayable(opt_union.as_ref()).indent(true).to_string();
        assert_eq!(text_union.matches("SortExec").count(), 2, "{text_union}");
        assert!(!text_union.contains("RoundRobinBatch"), "{text_union}");

        // 2. Broadcast LeftAnti (`NOT IN`) and NestedLoop LeftSemi (`EXISTS`) over sorted outer input.
        let sorted_outer: Arc<dyn ExecutionPlan> =
            Arc::new(SortExec::new(ord_a, source(4, 10_000)?));
        let small = source(1, 5)?;
        let hash_anti: Arc<dyn ExecutionPlan> = Arc::new(HashJoinExec::try_new(
            Arc::clone(&sorted_outer),
            Arc::clone(&small),
            vec![(
                Arc::new(Column::new("id", 0)),
                Arc::new(Column::new("id", 0)),
            )],
            None,
            &JoinType::LeftAnti,
            None,
            PartitionMode::Auto,
            NullEquality::NullEqualsNothing,
            true,
        )?);
        let opt_anti = run_all_rules(drop_a(hash_anti)?)?;
        let text_anti = displayable(opt_anti.as_ref()).indent(true).to_string();
        assert!(text_anti.contains("SortPreservingMergeExec"), "{text_anti}");
        assert!(!text_anti.contains("RoundRobinBatch"), "{text_anti}");

        let nlj_semi: Arc<dyn ExecutionPlan> = Arc::new(NestedLoopJoinExec::try_new(
            sorted_outer,
            small,
            None,
            &JoinType::LeftSemi,
            None,
        )?);
        let opt_nlj = run_all_rules(drop_a(nlj_semi)?)?;
        let text_nlj = displayable(opt_nlj.as_ref()).indent(true).to_string();
        assert!(text_nlj.contains("SortPreservingMergeExec"), "{text_nlj}");
        assert!(
            text_nlj.contains("join_type=RightSemi"),
            "NLJ LeftSemi should swap to RightSemi:\n{text_nlj}"
        );
        assert!(!text_nlj.contains("RoundRobinBatch"), "{text_nlj}");

        Ok(())
    }

    #[test]
    fn test_preserves_sort_below_unnest() -> Result<()> {
        let list_field = Arc::new(Field::new_list_field(DataType::Int64, true));
        let unnest_in_schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("arr", DataType::List(Arc::clone(&list_field)), true),
        ]));
        let input: Arc<dyn ExecutionPlan> =
            Arc::new(PlaceholderRowExec::new(Arc::clone(&unnest_in_schema)));
        let ord_a =
            LexOrdering::new([PhysicalSortExpr::new_default(Arc::new(Column::new("a", 0)))])
                .ok_or_else(|| internal_datafusion_err!("expected non-empty ordering"))?;
        let sorted: Arc<dyn ExecutionPlan> = Arc::new(SortExec::new(ord_a, input));
        let unnest_out_schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("__unnest_arr", DataType::Int64, true),
        ]));
        let unnest: Arc<dyn ExecutionPlan> = Arc::new(UnnestExec::new(
            sorted,
            vec![ListUnnest {
                index_in_input_schema: 1,
                depth: 1,
            }],
            vec![],
            unnest_out_schema,
            UnnestOptions::default(),
        )?);
        let dropped_a: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(
            vec![ProjectionExpr::new(
                Arc::new(Column::new("__unnest_arr", 1)),
                "x".to_string(),
            )],
            unnest,
        )?);

        let opt = run_all_rules(dropped_a)?;
        let text = displayable(opt.as_ref()).indent(true).to_string();
        assert!(text.contains("SortExec"), "{text}");
        Ok(())
    }

    #[test]
    fn test_preserves_hidden_sort_below_partitioned_delta_writer() -> Result<()> {
        #[derive(Debug)]
        struct MockDeltaWriterExec {
            input: Arc<dyn ExecutionPlan>,
            req: OrderingRequirements,
            props: Arc<PlanProperties>,
        }
        impl DisplayAs for MockDeltaWriterExec {
            fn fmt_as(
                &self,
                _t: DisplayFormatType,
                f: &mut std::fmt::Formatter,
            ) -> std::fmt::Result {
                write!(f, "DeltaWriterExec")
            }
        }
        impl ExecutionPlan for MockDeltaWriterExec {
            fn name(&self) -> &'static str {
                "DeltaWriterExec"
            }
            fn properties(&self) -> &Arc<PlanProperties> {
                &self.props
            }
            fn required_input_ordering(&self) -> Vec<Option<OrderingRequirements>> {
                vec![Some(self.req.clone())]
            }
            fn maintains_input_order(&self) -> Vec<bool> {
                vec![true]
            }
            fn benefits_from_input_partitioning(&self) -> Vec<bool> {
                vec![false]
            }
            fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
                vec![&self.input]
            }
            fn apply_expressions(
                &self,
                _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
            ) -> Result<TreeNodeRecursion> {
                Ok(TreeNodeRecursion::Continue)
            }
            #[expect(deprecated)]
            fn replace_children(
                self: Arc<Self>,
                children: Vec<Arc<dyn ExecutionPlan>>,
                _options: datafusion::physical_plan::ReplaceChildrenOptions,
            ) -> Result<Arc<dyn ExecutionPlan>> {
                self.with_new_children(children)
            }
            fn with_new_children(
                self: Arc<Self>,
                mut children: Vec<Arc<dyn ExecutionPlan>>,
            ) -> Result<Arc<dyn ExecutionPlan>> {
                if children.len() != 1 {
                    return internal_err!("expected 1 child");
                }
                let input = children.remove(0);
                let props = Arc::clone(input.properties());
                Ok(Arc::new(Self {
                    input,
                    req: self.req.clone(),
                    props,
                }))
            }
            fn execute(
                &self,
                partition: usize,
                context: Arc<TaskContext>,
            ) -> Result<SendableRecordBatchStream> {
                self.input.execute(partition, context)
            }
        }

        // 1. Constant partition key `p = 0`: `EnsureRequirements` removes the redundant outer
        //    `SortExec([p])`, while `PreserveQueryOrder` preserves the hidden user `SortExec([a])`.
        let ord_a =
            LexOrdering::new([PhysicalSortExpr::new_default(Arc::new(Column::new("a", 1)))])
                .ok_or_else(|| internal_datafusion_err!("expected non-empty ordering"))?;
        let user_sort: Arc<dyn ExecutionPlan> = Arc::new(
            SortExec::new(ord_a.clone(), source(2, 200)?).with_preserve_partitioning(true),
        );
        let drop_a_const: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(
            vec![
                ProjectionExpr::new(Arc::new(Column::new("id", 0)), "x".to_string()),
                ProjectionExpr::new(lit(0_i64), "p".to_string()),
            ],
            user_sort,
        )?);
        let ord_p =
            LexOrdering::new([PhysicalSortExpr::new_default(Arc::new(Column::new("p", 1)))])
                .ok_or_else(|| internal_datafusion_err!("expected non-empty ordering"))?;
        let part_sort_const: Arc<dyn ExecutionPlan> =
            Arc::new(SortExec::new(ord_p.clone(), drop_a_const).with_preserve_partitioning(true));
        let props_const = Arc::clone(part_sort_const.properties());
        let writer_const: Arc<dyn ExecutionPlan> = Arc::new(MockDeltaWriterExec {
            input: part_sort_const,
            req: ord_p.clone().into(),
            props: props_const,
        });
        let opt_const = run_all_rules(writer_const)?;
        let text_const = displayable(opt_const.as_ref()).indent(true).to_string();
        assert!(
            text_const.contains("SortExec: expr=[a@1 ASC]"),
            "{text_const}"
        );

        // 2. Non-constant partition key `p = id % 2`: both outer `SortExec([p])` and hidden
        //    inner `SortExec([a])` survive optimization.
        let user_sort_nonconst: Arc<dyn ExecutionPlan> =
            Arc::new(SortExec::new(ord_a, source(2, 200)?).with_preserve_partitioning(true));
        let drop_a_nonconst: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(
            vec![
                ProjectionExpr::new(Arc::new(Column::new("id", 0)), "x".to_string()),
                ProjectionExpr::new(
                    Arc::new(BinaryExpr::new(
                        Arc::new(Column::new("id", 0)),
                        Operator::Modulo,
                        lit(2_i64),
                    )),
                    "p".to_string(),
                ),
            ],
            user_sort_nonconst,
        )?);
        let part_sort_nonconst: Arc<dyn ExecutionPlan> = Arc::new(
            SortExec::new(ord_p.clone(), drop_a_nonconst).with_preserve_partitioning(true),
        );
        let props_nonconst = Arc::clone(part_sort_nonconst.properties());
        let writer_nonconst: Arc<dyn ExecutionPlan> = Arc::new(MockDeltaWriterExec {
            input: part_sort_nonconst,
            req: ord_p.into(),
            props: props_nonconst,
        });
        let opt_nonconst = run_all_rules(writer_nonconst)?;
        let text_nonconst = displayable(opt_nonconst.as_ref()).indent(true).to_string();
        assert_eq!(
            text_nonconst.matches("SortExec").count(),
            2,
            "{text_nonconst}"
        );
        Ok(())
    }
}
