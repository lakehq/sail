// SPDX-License-Identifier: Apache-2.0

use std::collections::hash_map::Entry;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use arrow_schema::Schema;
use datafusion::common::Statistics;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::execution::SessionState;
use datafusion::execution::memory_pool::MemoryLimit;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_plan::buffer::BufferExec;
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::execution_plan::reset_plan_states;
use datafusion::physical_plan::limit::LocalLimitExec;
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::session::shared_cte::{SharedCteConfig, SharedCteExecution};
use sail_physical_plan::range_repartition::{apply_with_samples, transform_up_with_samples};
use sail_physical_plan::shared_cte::blocking::{ctes_read_without_holding, holds_output};
use sail_physical_plan::shared_cte::{SharedCte, SharedCteScanExec, ctes_read_again, share_ctes};
use sail_plan_core::boundary::check_dispatch_constraints;
use sail_plan_core::graph::{
    AggregateMode, CommandKind, CteId, Deferred, ExpressionId, PlanGraph, PlanRoot, RelationId,
    RelationKind, RepartitionKind,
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
    type SharedCteEntry = (
        Arc<SharedCte>,
        Arc<dyn ExecutionPlan>,
        Arc<Statistics>,
        bool,
        bool,
    );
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
                    let is_volatile = cte_body_must_share(graph, cte.body);
                    let must_share = cte.nested || is_volatile;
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
                    entry.insert((shared, body_exec, stats, must_share, is_volatile));
                    shared_cte_order.push(cte.id);
                }
                let (shared, body_exec, stats, _, _) =
                    shared_ctes.get(&cte.id).ok_or_else(|| {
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
        if let Some((shared, body_exec, _, must_share, is_volatile)) = shared_ctes.remove(&cte_id) {
            ctes.push((shared, body_exec, must_share, is_volatile));
        }
    }
    let (root_plan, ctes) = if !ctes.is_empty() {
        let root_plan = fold_shared_cte_scan_projections(root_plan)?;
        let mut ctes = ctes;
        for (_, body, _, _) in &mut ctes {
            *body = fold_shared_cte_scan_projections(Arc::clone(body))?;
        }
        decline_physical_shared_ctes(
            root_plan,
            ctes,
            state,
            graph.context().planning.share_deterministic_ctes,
        )?
    } else {
        (root_plan, ctes)
    };
    let mut ctes: Vec<_> = ctes
        .into_iter()
        .map(|(s, p, _must_share, is_volatile)| (s, p, is_volatile))
        .collect();
    let root_plan = if graph.context().planning.enable_join_reorder {
        crate::early_filter::propagate_with_shared_ctes(root_plan, &mut ctes, state)?
    } else {
        root_plan
    };
    let root_plan = if !ctes.is_empty() {
        let kept_ctes: Vec<_> = ctes.into_iter().map(|(s, p, _)| (s, p)).collect();
        share_ctes(root_plan, kept_ctes)?
    } else {
        root_plan
    };
    let root_plan =
        reselect_hash_join_modes(root_plan, state, graph.context().planning.enable_join_swap)?;
    let root_plan = if graph.context().planning.enable_topk_aggregation {
        use datafusion::physical_optimizer::PhysicalOptimizerRule;
        datafusion::physical_optimizer::topk_aggregation::TopKAggregation::new()
            .optimize(root_plan, state.config_options().as_ref())?
    } else {
        root_plan
    };
    let root_plan = crate::parquet_page_index::project_array_fields_plan(
        root_plan,
        state.config_options().as_ref(),
    )?;
    let root_plan = crate::dynamic_filter::push_down_dynamic_filters(
        root_plan,
        state.config_options().as_ref(),
    )?;
    let root_plan = crate::parquet_page_index::configure_plan(root_plan)?;
    let root_plan =
        crate::mixed_numeric::specialize_mixed_numeric(root_plan, state.config_options().as_ref())?;

    Ok((root_plan, exit_schema))
}

fn expr_contains_volatile_in_graph(graph: &PlanGraph, expr_id: ExpressionId) -> bool {
    let mut stack = vec![expr_id];
    let mut steps = 0usize;
    let limit = graph
        .expressions()
        .len()
        .saturating_mul(2)
        .saturating_add(64);
    while let Some(id) = stack.pop() {
        steps += 1;
        if steps > limit {
            return true;
        }
        let Some(expr) = graph.expression(id) else {
            continue;
        };
        if let Deferred::Ready(props) = &expr.properties
            && props.volatile
        {
            return true;
        }
        expr.push_children(&mut stack);
    }
    false
}

/// Returns whether a shared CTE body must remain shared (volatile or referencing a volatile
/// nested CTE) so it is evaluated once and never restricted by early-filter pushdown.
fn cte_body_must_share(graph: &PlanGraph, body: RelationId) -> bool {
    let mut stack = vec![body];
    let mut visited = vec![false; graph.relations().len()];
    while let Some(rel_id) = stack.pop() {
        let idx = rel_id.0 as usize;
        if idx >= visited.len() || visited[idx] {
            continue;
        }
        visited[idx] = true;
        let Some(rel) = graph.relation(rel_id) else {
            continue;
        };
        match &rel.kind {
            RelationKind::SeededRandom(_)
            | RelationKind::MonotonicId(_)
            | RelationKind::SparkPartitionId(_)
            | RelationKind::Sample(_) => return true,
            RelationKind::Extension(ext) if ext.volatile => return true,
            _ => {}
        }
        let mut exprs = Vec::new();
        rel.kind.push_root_expressions(&mut exprs);
        if exprs
            .into_iter()
            .any(|e| expr_contains_volatile_in_graph(graph, e))
        {
            return true;
        }
        rel.kind.push_inputs(&mut stack);
    }
    false
}

/// Folds column-only `ProjectionExec` nodes directly above `SharedCteScanExec` into the scan
/// own projection so broadcast sizing and readers see narrowed CTE columns while preserving
/// producer field names on `SharedCteScanExec` (required by `share_ctes` and cluster stages).
fn fold_shared_cte_scan_projections(
    plan: Arc<dyn ExecutionPlan>,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    Ok(plan
        .transform_up(|node| {
            let Some(proj) = node.downcast_ref::<ProjectionExec>() else {
                return Ok(Transformed::no(node));
            };
            // Collapse column-only ProjectionExec -> column-only ProjectionExec -> SharedCteScanExec
            // or direct column-only ProjectionExec -> SharedCteScanExec.
            let (scan, indices): (&SharedCteScanExec, Vec<usize>) =
                if let Some(scan) = proj.input().downcast_ref::<SharedCteScanExec>() {
                    let mut indices = Vec::with_capacity(proj.expr().len());
                    for expr in proj.expr() {
                        let Some(col) = expr.expr.downcast_ref::<Column>() else {
                            return Ok(Transformed::no(node));
                        };
                        indices.push(col.index());
                    }
                    (scan, indices)
                } else if let Some(inner_proj) = proj.input().downcast_ref::<ProjectionExec>()
                    && let Some(scan) = inner_proj.input().downcast_ref::<SharedCteScanExec>()
                {
                    let mut indices = Vec::with_capacity(proj.expr().len());
                    for expr in proj.expr() {
                        let Some(col) = expr.expr.downcast_ref::<Column>() else {
                            return Ok(Transformed::no(node));
                        };
                        let Some(inner_col) = inner_proj
                            .expr()
                            .get(col.index())
                            .and_then(|e| e.expr.downcast_ref::<Column>())
                        else {
                            return Ok(Transformed::no(node));
                        };
                        indices.push(inner_col.index());
                    }
                    (scan, indices)
                } else {
                    return Ok(Transformed::no(node));
                };

            let composed_indices: Vec<usize> = match scan.projection() {
                Some(existing) => indices
                    .iter()
                    .map(|&idx| existing.get(idx).copied())
                    .collect::<Option<Vec<_>>>()
                    .unwrap_or_default(),
                None => indices,
            };
            if composed_indices.len() != proj.expr().len() {
                return Ok(Transformed::no(node));
            }
            let Some(full_plan) = scan.cte().plan() else {
                return Ok(Transformed::no(node));
            };
            let full_schema = full_plan.schema();
            let narrows =
                scan.projection().is_none() && composed_indices.len() < full_schema.fields().len();
            let already_narrower = scan
                .projection()
                .is_some_and(|existing| composed_indices.len() < existing.len());
            let all_names_match = proj.expr().iter().enumerate().all(|(i, expr)| {
                full_schema
                    .fields()
                    .get(composed_indices[i])
                    .is_some_and(|f| f.name() == &expr.alias)
            });
            if !narrows && !already_narrower && !all_names_match {
                return Ok(Transformed::no(node));
            }
            let projected_body_schema = Arc::new(full_schema.project(&composed_indices)?);
            let full_stats =
                StatisticsContext::new().compute(full_plan.as_ref(), &StatisticsArgs::new())?;
            let projected_scan: Arc<dyn ExecutionPlan> = Arc::new(SharedCteScanExec::new(
                Arc::clone(scan.cte()),
                Arc::clone(&projected_body_schema),
                &full_stats,
                Some(composed_indices),
            ));
            if all_names_match && projected_scan.schema() == node.schema() {
                return Ok(Transformed::yes(projected_scan));
            }
            let rename_exprs: Vec<ProjectionExpr> = proj
                .expr()
                .iter()
                .enumerate()
                .map(|(i, expr)| {
                    let body_name = projected_body_schema.field(i).name();
                    ProjectionExpr::new(Arc::new(Column::new(body_name, i)), expr.alias.clone())
                })
                .collect();
            let renamed: Arc<dyn ExecutionPlan> =
                Arc::new(ProjectionExec::try_new_with_schema_metadata(
                    rename_exprs,
                    projected_scan,
                    node.schema().as_ref(),
                )?);
            if renamed.schema() == node.schema() {
                Ok(Transformed::yes(renamed))
            } else {
                Ok(Transformed::no(node))
            }
        })
        .data()?)
}

type PhysicalCteEntry = (Arc<SharedCte>, Arc<dyn ExecutionPlan>, bool, bool);

/// Replicates legacy `decline_shared_ctes` on the actual lowered physical plan (using
/// `holds_output`, `ctes_read_without_holding`, and `ctes_read_again`). Declined CTEs are
/// inlined directly at their `SharedCteScanExec` sites.
fn decline_physical_shared_ctes(
    mut root_plan: Arc<dyn ExecutionPlan>,
    mut ctes: Vec<PhysicalCteEntry>,
    state: &SessionState,
    share_deterministic_ctes: bool,
) -> PlanBackendResult<(Arc<dyn ExecutionPlan>, Vec<PhysicalCteEntry>)> {
    let runtime = state.runtime_env();
    let execution = state
        .extension::<SharedCteConfig>()
        .map(|config| config.execution())
        .unwrap_or_default();
    let limited = !matches!(execution, SharedCteExecution::Workers)
        && matches!(runtime.memory_pool.memory_limit(), MemoryLimit::Finite(_));
    let spills =
        matches!(execution, SharedCteExecution::Local) && runtime.disk_manager.tmp_files_enabled();
    let retains_within_limit = share_deterministic_ctes && (!limited || spills);

    loop {
        let read_again: HashSet<usize> = if limited && spills {
            std::iter::once(&root_plan)
                .chain(ctes.iter().map(|(_, p, _, _)| p))
                .flat_map(ctes_read_again)
                .collect()
        } else {
            HashSet::new()
        };
        let streamed: HashSet<usize> = std::iter::once(&root_plan)
            .chain(ctes.iter().map(|(_, p, _, _)| p))
            .flat_map(ctes_read_without_holding)
            .collect();

        // Inline declined CTEs in topological order (earlier CTEs first) so that a declined
        // outer CTE never embeds a dangling `SharedCteScanExec` to a declined inner CTE.
        let mut declined_ids: Vec<usize> = Vec::new();
        let mut declined_bodies: HashMap<usize, Arc<dyn ExecutionPlan>> = HashMap::new();
        for (shared, body, must_share, _is_volatile) in &ctes {
            let id = shared.id();
            let covered = holds_output(body) || !streamed.contains(&id);
            let keep =
                *must_share || (retains_within_limit && covered && !read_again.contains(&id));
            if !keep {
                let resolved_body = if declined_bodies.is_empty() {
                    Arc::clone(body)
                } else {
                    inline_declined_cte_scans(Arc::clone(body), &declined_bodies)?
                };
                declined_ids.push(id);
                declined_bodies.insert(id, resolved_body);
            }
        }
        if declined_ids.is_empty() {
            break;
        }

        // Handle any non-topological reference order among declined CTEs by running a quick
        // fixed-point pass over `declined_bodies`.
        for _ in 0..declined_ids.len() {
            let mut any_remaining = false;
            for &id in &declined_ids {
                if let Some(body) = declined_bodies.get(&id).cloned() {
                    let mut has_declined_scan = false;
                    apply_with_samples(&body, &mut |node| {
                        if let Some(scan) = node.downcast_ref::<SharedCteScanExec>()
                            && declined_bodies.contains_key(&scan.cte().id())
                        {
                            has_declined_scan = true;
                        }
                        Ok(())
                    })?;
                    if has_declined_scan {
                        let resolved = inline_declined_cte_scans(body, &declined_bodies)?;
                        declined_bodies.insert(id, resolved);
                        any_remaining = true;
                    }
                }
            }
            if !any_remaining {
                break;
            }
        }

        root_plan = inline_declined_cte_scans(root_plan, &declined_bodies)?;
        for (_, body, _, _) in &mut ctes {
            *body = inline_declined_cte_scans(Arc::clone(body), &declined_bodies)?;
        }
        ctes.retain(|(shared, _, _, _)| !declined_bodies.contains_key(&shared.id()));
    }

    Ok((root_plan, ctes))
}

fn inline_declined_cte_scans(
    plan: Arc<dyn ExecutionPlan>,
    declined: &HashMap<usize, Arc<dyn ExecutionPlan>>,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    Ok(transform_up_with_samples(plan, &mut |node| {
        let Some(scan) = node.downcast_ref::<SharedCteScanExec>() else {
            return Ok(Transformed::no(node));
        };
        let Some(body) = declined.get(&scan.cte().id()) else {
            return Ok(Transformed::no(node));
        };
        let mut inlined = reset_plan_states(Arc::clone(body))?;
        if let Some(indices) = scan.projection() {
            let body_schema = inlined.schema();
            let exprs: Vec<ProjectionExpr> = indices
                .iter()
                .map(|&idx| {
                    let name = body_schema.field(idx).name().clone();
                    ProjectionExpr::new(Arc::new(Column::new(&name, idx)), name)
                })
                .collect();
            inlined = Arc::new(ProjectionExec::try_new(exprs, inlined)?);
        }
        Ok(Transformed::yes(inlined))
    })?)
}
