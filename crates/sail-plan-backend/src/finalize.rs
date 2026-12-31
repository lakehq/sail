// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::Schema;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion::common::{JoinType, Result};
use datafusion::config::ConfigOptions;
use datafusion::execution::{SessionState, SessionStateBuilder};
use datafusion::logical_expr::physical_planning_context::ScalarSubqueryResults;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::projection::{ProjectionMapping, ProjectionTargets};
use datafusion::physical_expr::scalar_subquery::ScalarSubqueryExpr;
use datafusion::physical_expr::{
    Distribution, EquivalenceProperties, LexOrdering, OrderingRequirements, Partitioning,
    PhysicalExpr, PhysicalSortExpr,
};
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
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::scalar_subquery::{ScalarSubqueryExec, ScalarSubqueryLink};
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{
    ExecutionPlan, ExecutionPlanProperties, replace_children_if_necessary,
};
use sail_common_datafusion::session::job::AccessCleanupExec;
use sail_physical_plan::barrier::BarrierExec;
use sail_physical_plan::coalesce::CoalesceExec;
use sail_physical_plan::identity_generate::IdentityGenerateExec;
use sail_physical_plan::key_distribution::KeyDistributionExec;
use sail_physical_plan::range_repartition::apply_with_samples;
use sail_physical_plan::repartition::ExplicitRepartitionExec;
use sail_physical_plan::shared_cte::SharedCteScanExec;
use sail_physical_plan::writer_input::{
    QuerySort, WriterInputExec, WriterInputMode, is_partition_sensitive,
};

use crate::error::PlanBackendResult;

/// Returns a copy of `state` with DataFusion logical and physical optimizer rules disabled so
/// provider-built execution plans never invoke legacy DataFusion or Sail DataFusion-interface
/// optimizer rules.
pub fn without_datafusion_optimizers(state: &SessionState) -> SessionState {
    SessionStateBuilder::new_from_existing(state.clone())
        .with_optimizer_rules(vec![])
        .with_physical_optimizer_rules(vec![])
        .build()
}

/// Self-contained execution plan finalizer for opaque DataFusion `ExecutionPlan` trees built by
/// external format writers, catalog procedures, and maintenance commands (such as Delta/Iceberg
/// sinks, `BarrierExec`, `WriterInputExec`, and `KeyDistributionExec`).
///
/// This helper enforces local execution invariants directly without invoking DataFusion
/// `PhysicalOptimizerRule` or `sail-physical-optimizer`.
pub fn finalize_provider_execution_plan(
    plan: Arc<dyn ExecutionPlan>,
    config: &ConfigOptions,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    if plan.is::<sail_physical_plan::lake_procedure::LakeProcedureExec>() {
        return Ok(plan);
    }

    let target_partitions = config.execution.target_partitions.max(1);

    // 0a. Cap file-group parallelism of unordered `DataSourceExec(FileScanConfig)` leaves to
    //     `target_partitions` so providers cannot exceed the configured partition budget (for
    //     example `SET datafusion.execution.target_partitions=1` with multi-file Delta scans).
    let plan = plan
        .transform_up(|node| {
            use datafusion::datasource::physical_plan::{
                FileGroup, FileScanConfig, FileScanConfigBuilder,
            };
            use datafusion::datasource::source::DataSourceExec;

            let Some(scan) = node.downcast_ref::<DataSourceExec>() else {
                return Ok(Transformed::no(node));
            };
            let Some(file_scan) = scan.data_source().downcast_ref::<FileScanConfig>() else {
                return Ok(Transformed::no(node));
            };
            if file_scan.file_groups.len() <= target_partitions
                || file_scan.output_partitioning.is_some()
                || !file_scan.output_ordering.is_empty()
                || file_scan.preserve_order
            {
                return Ok(Transformed::no(node));
            }
            let mut packed: Vec<Vec<datafusion::datasource::listing::PartitionedFile>> =
                (0..target_partitions).map(|_| Vec::new()).collect();
            let mut idx = 0usize;
            for group in &file_scan.file_groups {
                for file in group.files() {
                    packed[idx % target_partitions].push(file.clone());
                    idx += 1;
                }
            }
            let groups: Vec<FileGroup> = packed
                .into_iter()
                .filter(|files| !files.is_empty())
                .map(FileGroup::new)
                .collect();
            if groups.is_empty() {
                return Ok(Transformed::no(node));
            }
            let rebuilt = FileScanConfigBuilder::from(file_scan.clone())
                .with_file_groups(groups)
                .build();
            Ok(Transformed::yes(DataSourceExec::from_data_source(rebuilt)))
        })
        .data()?;

    // 0b. Resolve any unresolved `HashJoinExec` in `PartitionMode::Auto` before enforcing
    //    distribution requirements (needed when provider plans are constructed without DataFusion
    //    physical optimizers).
    let plan = plan
        .transform_up(|node| {
            let Some(join) = node.downcast_ref::<HashJoinExec>() else {
                return Ok(Transformed::no(node));
            };
            if join.mode != PartitionMode::Auto {
                return Ok(Transformed::no(node));
            }
            let resolved_mode = if join.left.output_partitioning().partition_count() <= 1
                && (target_partitions > 1
                    || join.right.output_partitioning().partition_count() <= 1)
            {
                PartitionMode::CollectLeft
            } else {
                PartitionMode::Partitioned
            };
            let rebuilt = HashJoinExec::try_new(
                Arc::clone(&join.left),
                Arc::clone(&join.right),
                join.on.clone(),
                join.filter.clone(),
                &join.join_type,
                join.projection.as_deref().map(|p| p.to_vec()),
                resolved_mode,
                join.null_equality,
                join.null_aware,
            )?;
            let rebuilt = if let Some(fetch) = join.fetch() {
                rebuilt.builder().with_fetch(Some(fetch)).build()?
            } else {
                rebuilt
            };
            Ok(Transformed::yes(Arc::new(rebuilt) as Arc<dyn ExecutionPlan>))
        })
        .data()?;

    // 1. Resolve `WriterInputMode::Unresolved` nodes (inserting `KeyDistributionExec`, dictionary
    //    stripping, and query-sort preservation) before enforcing distribution and ordering.
    let plan = plan
        .transform_up(|node| {
            let Some(writer) = node.downcast_ref::<WriterInputExec>() else {
                return Ok(Transformed::no(node));
            };
            let WriterInputMode::Unresolved {
                explicit_ordering, ..
            } = writer.mode()
            else {
                return Ok(Transformed::no(node));
            };
            let had_dict = writer
                .input()
                .schema()
                .fields()
                .iter()
                .any(|f| sail_common_datafusion::data_type::contains_dictionary(f.data_type()));
            let resolved: Arc<dyn ExecutionPlan> = if *explicit_ordering {
                writer.resolve()?
            } else {
                let (analyzed_input, query_sort) =
                    analyze_query_sort(Arc::clone(writer.input()), false, true)?;
                writer.resolve_with_sort(analyzed_input, query_sort)?
            };
            let stripped_dict =
                had_dict
                    && !resolved.schema().fields().iter().any(|f| {
                        sail_common_datafusion::data_type::contains_dictionary(f.data_type())
                    });
            if stripped_dict {
                let pushed = strip_dictionaries_before_sorts(resolved)?;
                return Ok(Transformed::yes(pushed));
            }
            Ok(Transformed::yes(resolved))
        })
        .data()?;

    // 2. Enforce required input distribution and ordering bottom-up.
    let plan = enforce_distribution_and_ordering(plan, target_partitions)?;

    // 3. Remove satisfied `KeyDistributionExec` nodes.
    let plan = plan
        .transform_up(|node| {
            let Some(dist) = node.downcast_ref::<KeyDistributionExec>() else {
                return Ok(Transformed::no(node));
            };
            let input = dist.input();
            let partitioning = input.output_partitioning();
            let required = Distribution::KeyPartitioned(dist.keys().to_vec());
            if partitioning.partition_count() <= 1
                || partitioning
                    .satisfaction(&required, input.equivalence_properties(), false)
                    .is_satisfied()
            {
                Ok(Transformed::yes(Arc::clone(input)))
            } else {
                Ok(Transformed::no(node))
            }
        })
        .data()?;

    // 4. Unwrap resolved `WriterInputExec` and `OutputRequirementExec` wrappers.
    let plan = plan
        .transform_up(|node| {
            if let Some(writer) = node.downcast_ref::<WriterInputExec>() {
                let input = Arc::clone(writer.input());
                return match writer.mode() {
                    WriterInputMode::SinglePartition => {
                        if input.output_partitioning().partition_count() > 1 {
                            if let Some(ord) = input.output_ordering().cloned() {
                                Ok(Transformed::yes(Arc::new(SortPreservingMergeExec::new(
                                    ord, input,
                                ))
                                    as Arc<dyn ExecutionPlan>))
                            } else {
                                Ok(Transformed::yes(
                                    Arc::new(CoalescePartitionsExec::new(input))
                                        as Arc<dyn ExecutionPlan>,
                                ))
                            }
                        } else {
                            Ok(Transformed::yes(input))
                        }
                    }
                    WriterInputMode::QueryPartitions
                    | WriterInputMode::Unresolved { .. }
                    | WriterInputMode::Passthrough => Ok(Transformed::yes(input)),
                };
            }
            if let Some(req) = node.downcast_ref::<OutputRequirementExec>() {
                return Ok(Transformed::yes(req.input()));
            }
            Ok(Transformed::no(node))
        })
        .data()?;

    // 5. Lower `ExplicitRepartitionExec` to executable operators.
    let plan = plan
        .transform_up(|node| {
            let Some(explicit) = node.downcast_ref::<ExplicitRepartitionExec>() else {
                return Ok(Transformed::no(node));
            };
            let partitioning = explicit.properties().output_partitioning().clone();
            let input = Arc::clone(explicit.input());
            let input_parts = input.output_partitioning().partition_count();
            match partitioning {
                Partitioning::RoundRobinBatch(_) => Ok(Transformed::no(node)),
                Partitioning::Hash(_, _) | Partitioning::Range(_) => Ok(Transformed::yes(
                    Arc::new(RepartitionExec::try_new(input, partitioning)?)
                        as Arc<dyn ExecutionPlan>,
                )),
                Partitioning::UnknownPartitioning(n) if n >= input_parts => {
                    Ok(Transformed::yes(input))
                }
                Partitioning::UnknownPartitioning(1) => Ok(Transformed::yes(Arc::new(
                    CoalescePartitionsExec::new(input),
                )
                    as Arc<dyn ExecutionPlan>)),
                Partitioning::UnknownPartitioning(n) => Ok(Transformed::yes(Arc::new(
                    CoalesceExec::new(input, n),
                )
                    as Arc<dyn ExecutionPlan>)),
            }
        })
        .data()?;

    // 6. Ensure every `CollectLeft` `HashJoinExec` has a single-partition left child.
    let plan = plan
        .transform_up(|node| {
            let Some(join) = node.downcast_ref::<HashJoinExec>() else {
                return Ok(Transformed::no(node));
            };
            if join.mode != PartitionMode::CollectLeft
                || join.left.output_partitioning().partition_count() <= 1
            {
                return Ok(Transformed::no(node));
            }
            let coalesced: Arc<dyn ExecutionPlan> =
                Arc::new(CoalescePartitionsExec::new(Arc::clone(&join.left)));
            let right = Arc::clone(&join.right);
            let rebuilt = replace_children_if_necessary(node, vec![coalesced, right])?;
            Ok(Transformed::yes(rebuilt))
        })
        .data()?;

    // 7. Enforce `BarrierExec` precondition partitioning and push down scalar subqueries.
    let plan = enforce_barrier_partitioning(plan)?;

    Ok(plan)
}

fn references_scalar_scope(
    plan: &Arc<dyn ExecutionPlan>,
    results: &ScalarSubqueryResults,
) -> Result<bool> {
    let mut found = false;
    apply_with_samples(plan, &mut |node| {
        if found {
            return Ok(());
        }
        node.apply_expressions(&mut |expr| {
            let matches = expr.exists(|e| {
                Ok(e.downcast_ref::<ScalarSubqueryExpr>()
                    .is_some_and(|sq| ScalarSubqueryResults::ptr_eq(sq.results(), results)))
            })?;
            if matches {
                found = true;
                Ok(TreeNodeRecursion::Stop)
            } else {
                Ok(TreeNodeRecursion::Continue)
            }
        })?;
        Ok(())
    })?;
    Ok(found)
}

fn push_down_scalar_subqueries(plan: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
    if let Some(scalar) = plan.downcast_ref::<ScalarSubqueryExec>() {
        let subqueries = scalar
            .subqueries()
            .iter()
            .map(|link| {
                Ok(ScalarSubqueryLink {
                    plan: push_down_scalar_subqueries(Arc::clone(&link.plan))?,
                    index: link.index,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        return push_scalar_scope_into(
            Arc::clone(scalar.input()),
            subqueries,
            scalar.results().clone(),
        );
    }
    let children = plan
        .children()
        .into_iter()
        .map(|child| push_down_scalar_subqueries(Arc::clone(child)))
        .collect::<Result<Vec<_>>>()?;
    replace_children_if_necessary(plan, children)
}

fn push_scalar_scope_into(
    input: Arc<dyn ExecutionPlan>,
    subqueries: Vec<ScalarSubqueryLink>,
    results: ScalarSubqueryResults,
) -> Result<Arc<dyn ExecutionPlan>> {
    let passthrough_child = if let Some(coop) = input.downcast_ref::<CooperativeExec>() {
        Some(Arc::clone(coop.input()))
    } else {
        input
            .downcast_ref::<AccessCleanupExec>()
            .map(|cleanup| Arc::clone(cleanup.input()))
    };
    if let Some(child) = passthrough_child
        && child.exists(|node| Ok(node.is::<BarrierExec>()))?
    {
        let pushed = push_scalar_scope_into(child, subqueries, results)?;
        return replace_children_if_necessary(input, vec![pushed]);
    }

    if let Some(barrier) = input.downcast_ref::<BarrierExec>() {
        let preconditions_len = barrier.preconditions().len();
        let children: Vec<Arc<dyn ExecutionPlan>> =
            barrier.children().into_iter().cloned().collect();
        let mut referencing = Vec::new();
        for (idx, child) in children.iter().enumerate() {
            if references_scalar_scope(child, &results)? {
                referencing.push(idx);
            }
        }
        let target_idx = match referencing.as_slice() {
            [] => Some(preconditions_len),
            [only] => Some(*only),
            _ => None,
        };
        if let Some(target_idx) = target_idx {
            let mut scope = Some((subqueries, results));
            let mut new_children = Vec::with_capacity(children.len());
            for (idx, child) in children.into_iter().enumerate() {
                if idx == target_idx
                    && let Some((subqueries, results)) = scope.take()
                {
                    new_children.push(push_scalar_scope_into(child, subqueries, results)?);
                } else {
                    new_children.push(push_down_scalar_subqueries(child)?);
                }
            }
            return replace_children_if_necessary(input, new_children);
        }
    }

    let optimized_input = push_down_scalar_subqueries(input)?;
    Ok(Arc::new(ScalarSubqueryExec::new(
        optimized_input,
        subqueries,
        results,
    )))
}

fn enforce_barrier_partitioning(
    mut plan: Arc<dyn ExecutionPlan>,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    if !plan.exists(|node| Ok(node.is::<BarrierExec>()))? {
        return Ok(plan);
    }
    if plan.exists(|node| Ok(node.is::<ScalarSubqueryExec>()))? {
        plan = push_down_scalar_subqueries(plan)?;
    }

    let result = plan.transform_up(|node: Arc<dyn ExecutionPlan>| {
        let Some(barrier) = node.downcast_ref::<BarrierExec>() else {
            return Ok(Transformed::no(node));
        };

        let target_partitions = barrier.plan().output_partitioning().partition_count();
        let preconditions: Vec<Arc<dyn ExecutionPlan>> = barrier
            .preconditions()
            .iter()
            .map(|precondition| {
                let precondition_partitions = precondition.output_partitioning().partition_count();
                if precondition_partitions == 1 && target_partitions == 1 {
                    return Ok(Arc::clone(precondition));
                }
                if target_partitions == 1 {
                    Ok(
                        Arc::new(CoalescePartitionsExec::new(Arc::clone(precondition)))
                            as Arc<dyn ExecutionPlan>,
                    )
                } else if precondition.downcast_ref::<RepartitionExec>().is_some_and(
                    |repartition| {
                        !repartition.preserve_order()
                            && matches!(
                                repartition.partitioning(),
                                Partitioning::RoundRobinBatch(n) if *n == target_partitions
                            )
                    },
                ) {
                    Ok(Arc::clone(precondition))
                } else {
                    Ok(Arc::new(RepartitionExec::try_new(
                        Arc::clone(precondition),
                        Partitioning::RoundRobinBatch(target_partitions),
                    )?) as Arc<dyn ExecutionPlan>)
                }
            })
            .collect::<Result<Vec<_>>>()?;

        Ok(Transformed::yes(
            Arc::new(BarrierExec::new(preconditions, Arc::clone(barrier.plan())))
                as Arc<dyn ExecutionPlan>,
        ))
    })?;

    Ok(result.data)
}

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

fn enforce_distribution_and_ordering(
    plan: Arc<dyn ExecutionPlan>,
    target_partitions: usize,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    let children = plan.children();
    if children.is_empty() {
        return Ok(plan);
    }

    let req_dists = plan.input_distribution_requirements().into_per_child();
    let req_orders = plan.required_input_ordering();
    let benefits = plan.benefits_from_input_partitioning();

    let mut new_children = Vec::with_capacity(children.len());
    for (idx, child) in children.into_iter().enumerate() {
        let mut child = enforce_distribution_and_ordering(Arc::clone(child), target_partitions)?;

        // Strip redundant repartitions feeding operators that do not benefit from input
        // partitioning (matching DataFusion EnforceDistribution).
        if benefits.get(idx) == Some(&false)
            && matches!(
                req_dists.get(idx),
                Some(Distribution::UnspecifiedDistribution | Distribution::SinglePartition) | None
            )
            && let Some(repart) = child.downcast_ref::<RepartitionExec>()
            && matches!(
                repart.partitioning(),
                Partitioning::RoundRobinBatch(_) | Partitioning::Hash(_, _)
            )
        {
            child = Arc::clone(repart.input());
        }

        // Satisfy required distribution first.
        if let Some(dist) = req_dists.get(idx) {
            let satisfied = child
                .output_partitioning()
                .satisfaction(dist, child.equivalence_properties(), false)
                .is_satisfied();
            if !satisfied {
                match dist {
                    Distribution::SinglePartition => {
                        if child.output_partitioning().partition_count() > 1 {
                            if let Some(ord) = child.output_ordering().cloned() {
                                child = Arc::new(SortPreservingMergeExec::new(ord, child));
                            } else {
                                child = Arc::new(CoalescePartitionsExec::new(child));
                            }
                        }
                    }
                    Distribution::KeyPartitioned(exprs) => {
                        child = Arc::new(RepartitionExec::try_new(
                            child,
                            Partitioning::Hash(exprs.clone(), target_partitions),
                        )?);
                    }
                    Distribution::UnspecifiedDistribution => {}
                    #[expect(deprecated)]
                    Distribution::HashPartitioned(exprs) => {
                        child = Arc::new(RepartitionExec::try_new(
                            child,
                            Partitioning::Hash(exprs.clone(), target_partitions),
                        )?);
                    }
                }
            }
        }

        // Satisfy required ordering next (enforce both Hard and Soft requirements).
        if let Some(Some(OrderingRequirements::Hard(alts) | OrderingRequirements::Soft(alts))) =
            req_orders.get(idx)
            && let Some(first_req) = alts.first()
        {
            let satisfied = alts.iter().any(|alt| {
                child
                    .equivalence_properties()
                    .ordering_satisfy_requirement(alt.clone())
                    .unwrap_or(false)
            });
            if !satisfied {
                let lex: LexOrdering = first_req.clone().into();
                let preserve = child.output_partitioning().partition_count() > 1;
                child = Arc::new(SortExec::new(lex, child).with_preserve_partitioning(preserve));
            }
        }

        new_children.push(child);
    }

    #[expect(deprecated)]
    let all_key_partitioned = req_dists.len() >= 2
        && new_children.len() == req_dists.len()
        && req_dists.iter().all(|d| {
            matches!(
                d,
                Distribution::KeyPartitioned(_) | Distribution::HashPartitioned(_)
            )
        });
    if all_key_partitioned {
        let first_count = new_children[0].output_partitioning().partition_count();
        let any_mismatch = new_children
            .iter()
            .skip(1)
            .any(|c| c.output_partitioning().partition_count() != first_count);
        if any_mismatch {
            let align_target = new_children
                .iter()
                .map(|c| c.output_partitioning().partition_count())
                .max()
                .unwrap_or(target_partitions)
                .max(target_partitions);
            for (i, dist) in req_dists.iter().enumerate() {
                if new_children[i].output_partitioning().partition_count() != align_target {
                    #[expect(deprecated)]
                    let keys = match dist {
                        Distribution::KeyPartitioned(exprs)
                        | Distribution::HashPartitioned(exprs) => exprs.clone(),
                        _ => continue,
                    };
                    let child = Arc::clone(&new_children[i]);
                    new_children[i] = Arc::new(RepartitionExec::try_new(
                        child,
                        Partitioning::Hash(keys, align_target),
                    )?);
                }
            }
        }
    }

    Ok(replace_children_if_necessary(plan, new_children)?)
}

fn strip_dictionaries_before_sorts(plan: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
    use datafusion::arrow::compute::can_cast_types;
    use datafusion::physical_expr::expressions::cast as cast_expr;
    use datafusion::physical_plan::projection::ProjectionExpr;
    use sail_common_datafusion::data_type::{contains_dictionary, without_dictionaries};

    plan.transform_up(|node| {
        if let Some(proj) = node.downcast_ref::<ProjectionExec>() {
            let input_has_dict = proj
                .input()
                .schema()
                .fields()
                .iter()
                .any(|f| contains_dictionary(f.data_type()));
            let proj_has_dict = proj
                .schema()
                .fields()
                .iter()
                .any(|f| contains_dictionary(f.data_type()));
            if proj_has_dict && !input_has_dict {
                let rebuilt =
                    ProjectionExec::try_new(proj.expr().to_vec(), Arc::clone(proj.input()))?;
                return Ok(Transformed::yes(Arc::new(rebuilt) as Arc<dyn ExecutionPlan>));
            }
            return Ok(Transformed::no(node));
        }
        let Some(sort) = node.downcast_ref::<SortExec>() else {
            return Ok(Transformed::no(node));
        };
        let input = Arc::clone(sort.input());
        let schema = input.schema();
        let mut changed = false;
        let mut exprs = Vec::with_capacity(schema.fields().len());
        for (i, field) in schema.fields().iter().enumerate() {
            let col: Arc<dyn PhysicalExpr> = Arc::new(Column::new(field.name(), i));
            let dt = field.data_type();
            if contains_dictionary(dt) {
                let plain = without_dictionaries(dt);
                if can_cast_types(dt, &plain) {
                    let casted = cast_expr(col, schema.as_ref(), plain)?;
                    exprs.push(ProjectionExpr::new(casted, field.name().clone()));
                    changed = true;
                    continue;
                }
            }
            exprs.push(ProjectionExpr::new(col, field.name().clone()));
        }
        if !changed {
            return Ok(Transformed::no(node));
        }
        let projected: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(exprs, input)?);
        let rebuilt = SortExec::new(sort.expr().clone(), projected)
            .with_preserve_partitioning(sort.preserve_partitioning())
            .with_fetch(sort.fetch());
        Ok(Transformed::yes(Arc::new(rebuilt) as Arc<dyn ExecutionPlan>))
    })
    .data()
}
