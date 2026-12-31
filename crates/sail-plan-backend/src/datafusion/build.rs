// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use arrow_schema::Schema;
use datafusion::common::Statistics;
use datafusion::execution::SessionState;
use datafusion::physical_plan::buffer::BufferExec;
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::execution_plan::reset_plan_states;
use datafusion::physical_plan::limit::LocalLimitExec;
use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
use sail_physical_plan::shared_cte::{SharedCte, SharedCteScanExec, share_ctes};
use sail_plan_core::boundary::check_dispatch_constraints;
use sail_plan_core::graph::{
    AggregateMode, CommandKind, CteId, Deferred, PlanGraph, PlanRoot, RelationId, RelationKind,
    RepartitionKind,
};
use sail_plan_engine::schedule::PhysicalPlan;

use crate::arrow::relation_schema_to_internal_arrow;
use crate::command::build_command_execution_plan;
use crate::datafusion::join::reselect_hash_join_modes;
use crate::datafusion::schema::{
    compute_plan_output_schema, compute_root_output_schema, finalize_execution_plan_output,
    restore_user_facing_schema,
};
use crate::error::{PlanBackendError, PlanBackendResult};
use crate::kernel::{
    PartialAggregateBuildMeta, build_aggregate_execution_plan, build_distinct_execution_plan,
    build_empty_execution_plan, build_filter_execution_plan, build_generate_execution_plan,
    build_join_execution_plan, build_limit_execution_plan, build_local_relation_execution_plan,
    build_monotonic_id_execution_plan, build_partitioned_topk_execution_plan,
    build_project_execution_plan, build_range_execution_plan, build_repartition_execution_plan,
    build_sample_execution_plan, build_scan_execution_plan, build_schema_pivot_execution_plan,
    build_seeded_random_execution_plan, build_set_op_execution_plan, build_sort_execution_plan,
    build_spark_partition_id_execution_plan, build_tail_execution_plan,
    build_values_execution_plan, build_window_execution_plan, project_to_schema,
    try_build_metadata_aggregate_relation, try_build_metadata_empty_limit,
    try_build_metadata_empty_limit_bounds,
};
use crate::registry::{ExecutionLease, FunctionKernels};

/// Assembles a DataFusion `ExecutionPlan` bottom-up from an opaque `PhysicalPlan`, its
/// `ExecutionLease`, and `FunctionKernels`, checking exact resource and kernel availability during
/// construction.
pub async fn build_execution_plan(
    physical: &PhysicalPlan,
    lease: &ExecutionLease,
    kernels: &dyn FunctionKernels,
    state: &SessionState,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    let expected_output_schema = compute_plan_output_schema(physical, lease)?;
    let (plan, exit_schema) =
        build_execution_plan_for_optimization(physical, lease, kernels, state).await?;
    finalize_execution_plan_output(
        physical,
        expected_output_schema.as_ref(),
        plan,
        exit_schema.as_deref(),
    )
}

/// Assembles a DataFusion `ExecutionPlan` bottom-up keeping internal `#<attribute_id>` column names
/// on `PlanRoot::Relation`. Call [`finalize_execution_plan_output`] to restore user-facing column
/// names and validate the root schema.
pub async fn build_execution_plan_for_optimization(
    physical: &PhysicalPlan,
    lease: &ExecutionLease,
    kernels: &dyn FunctionKernels,
    state: &SessionState,
) -> PlanBackendResult<(Arc<dyn ExecutionPlan>, Option<Arc<Schema>>)> {
    let graph = physical.graph();
    lease.validate_provenance(graph)?;
    if !graph.is_valid_storage() {
        return Err(PlanBackendError::Admission(
            "graph storage invariants failed at backend construction".to_string(),
        ));
    }
    check_dispatch_constraints(graph)?;
    build_execution_plan_for_root(graph, graph.root(), lease, kernels, state).await
}

/// Assembles the non-executing DataFusion `ExecutionPlan` for the target of a compiled
/// `CommandKind::Explain` without re-running analysis, optimization, or executing any effects.
pub async fn build_explain_target_execution_plan(
    physical: &PhysicalPlan,
    lease: &ExecutionLease,
    kernels: &dyn FunctionKernels,
    state: &SessionState,
) -> PlanBackendResult<(Arc<dyn ExecutionPlan>, Option<Arc<Schema>>, Arc<Schema>)> {
    let graph = physical.graph();
    lease.validate_provenance(graph)?;
    if !graph.is_valid_storage() {
        return Err(PlanBackendError::Admission(
            "graph storage invariants failed at backend construction".to_string(),
        ));
    }
    check_dispatch_constraints(graph)?;
    let PlanRoot::Command(command_id) = graph.root() else {
        return Err(PlanBackendError::Admission(
            "expected Explain command root".to_string(),
        ));
    };
    let command = graph.command(command_id).ok_or_else(|| {
        PlanBackendError::Admission(format!("invalid root command {}", command_id.0))
    })?;
    let CommandKind::Explain(explain) = command.kind else {
        return Err(PlanBackendError::Admission(
            "expected Explain command root".to_string(),
        ));
    };
    let target = explain.target;
    let target_output_schema = compute_root_output_schema(graph, target, lease)?;
    let (plan, exit_schema) =
        build_execution_plan_for_root(graph, target, lease, kernels, state).await?;
    Ok((plan, exit_schema, target_output_schema))
}

async fn build_execution_plan_for_root(
    graph: &PlanGraph,
    root: PlanRoot,
    lease: &ExecutionLease,
    kernels: &dyn FunctionKernels,
    state: &SessionState,
) -> PlanBackendResult<(Arc<dyn ExecutionPlan>, Option<Arc<Schema>>)> {
    let no_opt_state = crate::finalize::without_datafusion_optimizers(state);
    let output_schema = compute_root_output_schema(graph, root, lease)?;
    let relation_count = graph.relations().len();
    let mut reachable_relations = if let PlanRoot::Command(command_id) = root
        && let Some(command) = graph.command(command_id)
    {
        let mut mask = vec![false; relation_count];
        let mut stack = Vec::new();
        command.push_executable_relations(&mut stack);
        while let Some(rel_id) = stack.pop() {
            let idx = rel_id.0 as usize;
            if idx < mask.len() && !mask[idx] {
                mask[idx] = true;
                if let Some(rel) = graph.relation(rel_id) {
                    rel.kind.push_inputs(&mut stack);
                }
            }
        }
        mask
    } else {
        graph.reachable_relations()
    };

    // Pre-pass: attempt format-owned metadata rewrites (Delta/Iceberg metadata aggregates,
    // metadata grouping, and empty-projection limits) BEFORE building underlying `Scan` nodes so
    // eliminated scans never open or stat data files on object storage.
    let mut metadata_overrides: HashMap<RelationId, Arc<dyn ExecutionPlan>> = HashMap::new();
    for (i, &is_reachable) in reachable_relations.iter().enumerate() {
        if !is_reachable {
            continue;
        }
        let relation_id = RelationId(i as u32);
        let Some(relation) = graph.relation(relation_id) else {
            continue;
        };
        let Deferred::Ready(relation_schema) = &relation.schema else {
            continue;
        };
        match &relation.kind {
            RelationKind::Limit(limit) if relation_schema.attributes.is_empty() => {
                let expected_schema = Arc::new(relation_schema_to_internal_arrow(
                    graph.symbols(),
                    graph.data_types(),
                    relation_schema,
                )?);
                if let Some(exec) = try_build_metadata_empty_limit(
                    graph,
                    limit,
                    expected_schema.as_ref(),
                    lease,
                    kernels,
                    state,
                )
                .await?
                {
                    metadata_overrides.insert(relation_id, exec);
                }
            }
            RelationKind::Repartition(rep)
                if relation_schema.attributes.is_empty()
                    && let RepartitionKind::Single { fetch: Some(fetch) } = rep.kind =>
            {
                let expected_schema = Arc::new(relation_schema_to_internal_arrow(
                    graph.symbols(),
                    graph.data_types(),
                    relation_schema,
                )?);
                if let Some(exec) = try_build_metadata_empty_limit_bounds(
                    graph,
                    rep.input,
                    None,
                    fetch,
                    expected_schema.as_ref(),
                    lease,
                    kernels,
                    state,
                )
                .await?
                {
                    metadata_overrides.insert(relation_id, exec);
                }
            }
            RelationKind::Aggregate(agg)
                if agg.limit.is_none() && agg.mode != AggregateMode::Partial =>
            {
                let expected_schema = Arc::new(relation_schema_to_internal_arrow(
                    graph.symbols(),
                    graph.data_types(),
                    relation_schema,
                )?);
                if let Some(exec) = try_build_metadata_aggregate_relation(
                    graph,
                    agg,
                    expected_schema.as_ref(),
                    lease,
                    kernels,
                    state,
                )
                .await?
                {
                    metadata_overrides.insert(relation_id, exec);
                }
            }
            _ => {}
        }
    }
    if !metadata_overrides.is_empty() {
        let mut pruned_mask = vec![false; relation_count];
        let mut stack = Vec::new();
        match root {
            PlanRoot::Relation(rel_id) => stack.push(rel_id),
            PlanRoot::Command(command_id) => {
                if let Some(command) = graph.command(command_id) {
                    command.push_executable_relations(&mut stack);
                }
            }
        }
        let mut reachable_expr = vec![false; graph.expressions().len()];
        let mut expr_stack = Vec::new();
        while !stack.is_empty() || !expr_stack.is_empty() {
            while let Some(rel_id) = stack.pop() {
                let idx = rel_id.0 as usize;
                if idx < pruned_mask.len() && !pruned_mask[idx] {
                    pruned_mask[idx] = true;
                    if !metadata_overrides.contains_key(&rel_id)
                        && let Some(rel) = graph.relation(rel_id)
                    {
                        rel.kind.push_inputs(&mut stack);
                        rel.kind.push_root_expressions(&mut expr_stack);
                    }
                }
            }
            while let Some(expr_id) = expr_stack.pop() {
                let idx = expr_id.0 as usize;
                if idx < reachable_expr.len() && !reachable_expr[idx] {
                    reachable_expr[idx] = true;
                    if let Some(expr) = graph.expression(expr_id) {
                        expr.push_children(&mut expr_stack);
                        expr.push_subquery_relations(&mut stack);
                    }
                }
            }
        }
        reachable_relations = pruned_mask;
    }

    let mut built: Vec<Option<Arc<dyn ExecutionPlan>>> = vec![None; relation_count];
    let consumed_once: Vec<AtomicBool> = (0..relation_count)
        .map(|_| AtomicBool::new(false))
        .collect();
    let mut partial_agg_meta: HashMap<RelationId, PartialAggregateBuildMeta> = HashMap::new();
    type SharedCteEntry = (Arc<SharedCte>, Arc<dyn ExecutionPlan>, Arc<Statistics>);
    let mut shared_ctes: HashMap<CteId, SharedCteEntry> = HashMap::new();
    let mut shared_cte_order: Vec<CteId> = Vec::new();

    for (i, &is_reachable) in reachable_relations.iter().enumerate() {
        if !is_reachable {
            continue;
        }
        let relation_id = RelationId(i as u32);
        if let Some(override_plan) = metadata_overrides.remove(&relation_id) {
            built[i] = Some(override_plan);
            continue;
        }
        let relation = graph
            .relation(relation_id)
            .ok_or_else(|| PlanBackendError::Admission(format!("invalid relation id {i}")))?;
        let Deferred::Ready(relation_schema) = &relation.schema else {
            return Err(PlanBackendError::Admission(format!(
                "relation {i} schema is not ready"
            )));
        };
        let expected_schema = Arc::new(relation_schema_to_internal_arrow(
            graph.symbols(),
            graph.data_types(),
            relation_schema,
        )?);

        let get_child = |id: RelationId, op: &str| -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
            let idx = id.0 as usize;
            let plan = built
                .get(idx)
                .and_then(|plan| plan.clone())
                .ok_or_else(|| {
                    PlanBackendError::Admission(format!(
                        "missing built input relation {} for {op}",
                        id.0
                    ))
                })?;
            let already_consumed = consumed_once[idx].swap(true, Ordering::Relaxed);
            if already_consumed {
                Ok(reset_plan_states(plan)?)
            } else {
                Ok(plan)
            }
        };

        let plan: Arc<dyn ExecutionPlan> = match &relation.kind {
            RelationKind::Scan(scan) => {
                let scan_plan =
                    build_scan_execution_plan(graph, scan, lease, kernels, state).await?;
                project_to_schema(scan_plan, expected_schema.as_ref())?
            }
            RelationKind::Filter(filter) => {
                let input = get_child(filter.input, "filter")?;
                build_filter_execution_plan(
                    graph,
                    filter,
                    input,
                    kernels,
                    lease,
                    state.config_options().as_ref(),
                )?
            }
            RelationKind::Project(project) => {
                let input = get_child(project.input, "project")?;
                build_project_execution_plan(
                    graph,
                    project,
                    expected_schema.as_ref(),
                    input,
                    kernels,
                    lease,
                )?
            }
            RelationKind::Join(join) => {
                let left = get_child(join.left, "join left")?;
                let right = get_child(join.right, "join right")?;
                build_join_execution_plan(
                    graph,
                    join,
                    expected_schema.as_ref(),
                    left,
                    right,
                    kernels,
                    lease,
                )?
            }
            RelationKind::Aggregate(agg) => {
                let input = get_child(agg.input, "aggregate")?;
                build_aggregate_execution_plan(
                    graph,
                    relation_id,
                    agg,
                    expected_schema.as_ref(),
                    input,
                    kernels,
                    lease,
                    &mut partial_agg_meta,
                )?
            }
            RelationKind::Window(window) => {
                let input = get_child(window.input, "window")?;
                build_window_execution_plan(
                    graph,
                    window,
                    expected_schema.as_ref(),
                    input,
                    kernels,
                    lease,
                )?
            }
            RelationKind::PartitionedTopK(top_k) => {
                let input = get_child(top_k.input, "partitioned_top_k")?;
                build_partitioned_topk_execution_plan(
                    graph,
                    top_k,
                    expected_schema.as_ref(),
                    input,
                    kernels,
                    lease,
                )?
            }
            RelationKind::Sort(sort) => {
                let input = get_child(sort.input, "sort")?;
                build_sort_execution_plan(graph, sort, input, kernels, lease)?
            }
            RelationKind::Limit(limit) => {
                let input = get_child(limit.input, "limit")?;
                build_limit_execution_plan(limit, input)?
            }
            RelationKind::LocalLimit(limit) => {
                let input = get_child(limit.input, "local_limit")?;
                Arc::new(LocalLimitExec::new(input, limit.fetch as usize))
            }
            RelationKind::Buffer(buffer) => {
                let input = get_child(buffer.input, "buffer")?;
                Arc::new(BufferExec::new(input, buffer.capacity as usize))
            }
            RelationKind::Cooperative(coop) => {
                let input = get_child(coop.input, "cooperative")?;
                Arc::new(CooperativeExec::new(input))
            }
            RelationKind::OutputRequirement(_) => {
                return Err(PlanBackendError::Admission(
                    "temporary OutputRequirement must be removed before execution".to_string(),
                ));
            }
            RelationKind::Distinct(distinct) => {
                let input = get_child(distinct.input, "distinct")?;
                build_distinct_execution_plan(
                    graph,
                    distinct,
                    expected_schema.as_ref(),
                    input,
                    kernels,
                    lease,
                )?
            }
            RelationKind::SetOperation(op) => {
                let left = get_child(op.left, "set_op left")?;
                let right = get_child(op.right, "set_op right")?;
                build_set_op_execution_plan(op, expected_schema.as_ref(), left, right)?
            }
            RelationKind::Values(values) => build_values_execution_plan(
                graph,
                values,
                Arc::clone(&expected_schema),
                kernels,
                lease,
            )?,
            RelationKind::Range(range) => {
                build_range_execution_plan(range, Arc::clone(&expected_schema))?
            }
            RelationKind::LocalRelation(local) => {
                let local_plan = build_local_relation_execution_plan(graph, local, lease)?;
                project_to_schema(local_plan, expected_schema.as_ref())?
            }
            RelationKind::Empty(empty) => {
                build_empty_execution_plan(empty, Arc::clone(&expected_schema))?
            }
            RelationKind::Generate(generate) => {
                let input = get_child(generate.input, "generate")?;
                build_generate_execution_plan(
                    graph,
                    generate,
                    Arc::clone(&expected_schema),
                    input,
                    kernels,
                    lease,
                )?
            }
            RelationKind::Repartition(rep) => {
                let input = get_child(rep.input, "repartition")?;
                build_repartition_execution_plan(
                    graph,
                    rep,
                    input,
                    kernels,
                    lease,
                    state.config_options().as_ref(),
                )?
            }
            RelationKind::Sample(sample) => {
                let input = get_child(sample.input, "sample")?;
                build_sample_execution_plan(sample, input)?
            }
            RelationKind::Tail(tail) => {
                let input = get_child(tail.input, "tail")?;
                build_tail_execution_plan(tail, input)?
            }
            RelationKind::MonotonicId(node) => {
                let input = get_child(node.input, "monotonic_id")?;
                build_monotonic_id_execution_plan(graph, node, Arc::clone(&expected_schema), input)?
            }
            RelationKind::SparkPartitionId(node) => {
                let input = get_child(node.input, "spark_partition_id")?;
                build_spark_partition_id_execution_plan(
                    graph,
                    node,
                    Arc::clone(&expected_schema),
                    input,
                )?
            }
            RelationKind::SeededRandom(node) => {
                let input = get_child(node.input, "seeded_random")?;
                build_seeded_random_execution_plan(
                    graph,
                    node,
                    Arc::clone(&expected_schema),
                    input,
                    kernels,
                    lease,
                )?
            }
            RelationKind::SchemaPivot(node) => {
                let input = get_child(node.input, "schema_pivot")?;
                build_schema_pivot_execution_plan(graph, node, Arc::clone(&expected_schema), input)?
            }
            RelationKind::Extension(ext) => {
                let inputs = ext
                    .inputs
                    .iter()
                    .map(|&id| {
                        let child = get_child(id, "extension")?;
                        restore_user_facing_schema(graph, id, child)
                    })
                    .collect::<PlanBackendResult<Vec<_>>>()?;
                let builder = lease.site_builder(ext.site.0).ok_or_else(|| {
                    PlanBackendError::MissingBinding(format!(
                        "missing pinned builder for extension site {}",
                        ext.site.0
                    ))
                })?;
                let ext_plan = builder.build(inputs, &no_opt_state).await?;
                project_to_schema(ext_plan, expected_schema.as_ref())?
            }
            RelationKind::SharedCteRef(cte) => {
                if let Entry::Vacant(entry) = shared_ctes.entry(cte.id) {
                    let raw_body_exec = get_child(cte.body, "shared_cte")?;
                    let has_query_partitions =
                        sail_physical_plan::writer_input::has_query_partitions(&raw_body_exec);
                    let body_exec = crate::finalize::finalize_provider_execution_plan(
                        raw_body_exec,
                        state.config_options().as_ref(),
                    )?;
                    let stats_ctx = state
                        .statistics_registry()
                        .cloned()
                        .map(StatisticsContext::new_with_registry)
                        .unwrap_or_default();
                    let stats = stats_ctx.compute(body_exec.as_ref(), &StatisticsArgs::new())?;
                    let cte_name = graph.symbols().get(cte.name).unwrap_or("cte").to_string();
                    let shared = Arc::new(
                        SharedCte::new(
                            shared_cte_order.len(),
                            cte_name,
                            body_exec.output_partitioning().clone(),
                        )
                        .with_plan(Arc::clone(&body_exec))
                        .with_query_partitions(has_query_partitions),
                    );
                    entry.insert((shared, body_exec, stats));
                    shared_cte_order.push(cte.id);
                }
                let (shared, body_exec, stats) = shared_ctes.get(&cte.id).ok_or_else(|| {
                    PlanBackendError::Admission(format!("missing shared CTE {}", cte.id.0))
                })?;
                let scan: Arc<dyn ExecutionPlan> = Arc::new(SharedCteScanExec::new(
                    Arc::clone(shared),
                    body_exec.schema(),
                    stats,
                    None,
                ));
                project_to_schema(scan, expected_schema.as_ref())?
            }
            RelationKind::LateralJoin(_)
            | RelationKind::SubqueryAlias(_)
            | RelationKind::WithCtes(_)
            | RelationKind::WithRelations(_)
            | RelationKind::WithParameters(_)
            | RelationKind::NamedWindows(_)
            | RelationKind::PlanIdScope(_)
            | RelationKind::Hint(_)
            | RelationKind::SurfaceOp(_) => {
                return Err(PlanBackendError::Admission(
                    "surface syntax or lateral join must be removed before physical execution"
                        .to_string(),
                ));
            }
            RelationKind::ExchangeWrite(_)
            | RelationKind::ExchangeRead(_)
            | RelationKind::FragmentInput(_) => {
                return Err(PlanBackendError::Unsupported(
                    "distributed exchange fragment execution is not yet supported".to_string(),
                ));
            }
        };

        built[i] = Some(plan);
    }

    let (root_plan, exit_schema) = match root {
        PlanRoot::Relation(root_id) => {
            let plan = built
                .get(root_id.0 as usize)
                .and_then(|plan| plan.clone())
                .ok_or_else(|| {
                    PlanBackendError::Admission(format!(
                        "missing built root relation {}",
                        root_id.0
                    ))
                })?;
            (plan, Some(output_schema))
        }
        PlanRoot::Command(command_id) => {
            let command = graph.command(command_id).ok_or_else(|| {
                PlanBackendError::Admission(format!("invalid root command {}", command_id.0))
            })?;
            let mut exec_inputs = Vec::new();
            command.push_executable_relations(&mut exec_inputs);
            let child_plans = exec_inputs
                .iter()
                .map(|id| {
                    let child = built
                        .get(id.0 as usize)
                        .and_then(|p| p.clone())
                        .ok_or_else(|| {
                            PlanBackendError::Admission(format!(
                                "missing executable input {} for command {}",
                                id.0, command_id.0
                            ))
                        })?;
                    restore_user_facing_schema(graph, *id, child)
                })
                .collect::<PlanBackendResult<Vec<_>>>()?;
            let plan = build_command_execution_plan(
                command_id,
                command,
                child_plans,
                output_schema,
                lease,
                &no_opt_state,
            )
            .await?;
            (plan, None)
        }
    };

    let mut ctes = Vec::with_capacity(shared_cte_order.len());
    for cte_id in shared_cte_order {
        if let Some((shared, body_exec, _)) = shared_ctes.remove(&cte_id) {
            ctes.push((shared, body_exec));
        }
    }
    let root_plan =
        reselect_hash_join_modes(root_plan, state, graph.context().planning.enable_join_swap)?;
    let root_plan = if graph.context().planning.enable_join_reorder {
        crate::early_filter::propagate_with_shared_ctes(root_plan, &mut ctes, state)?
    } else {
        root_plan
    };
    let root_plan = if !ctes.is_empty() {
        share_ctes(root_plan, ctes)?
    } else {
        root_plan
    };
    let root_plan = crate::dynamic_filter::push_down_dynamic_filters(
        root_plan,
        state.config_options().as_ref(),
    )?;
    let root_plan =
        crate::mixed_numeric::specialize_mixed_numeric(root_plan, state.config_options().as_ref())?;

    Ok((root_plan, exit_schema))
}
