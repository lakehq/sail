// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow_schema::Schema;
use datafusion::execution::SessionState;
use datafusion::physical_plan::ExecutionPlan;
use sail_plan_core::boundary::check_dispatch_constraints;
use sail_plan_core::graph::{CommandKind, Deferred, PlanGraph, PlanRoot, RelationId, RelationKind};
use sail_plan_engine::schedule::PhysicalPlan;

use crate::arrow::relation_schema_to_internal_arrow;
use crate::command::build_command_execution_plan;
use crate::datafusion::join::eliminate_cross_joins_in_plan;
use crate::datafusion::schema::{
    compute_plan_output_schema, compute_root_output_schema, finalize_execution_plan_output,
    restore_user_facing_schema,
};
use crate::error::{PlanBackendError, PlanBackendResult};
use crate::kernel::{
    build_aggregate_execution_plan, build_distinct_execution_plan, build_empty_execution_plan,
    build_filter_execution_plan, build_generate_execution_plan, build_join_execution_plan,
    build_limit_execution_plan, build_local_relation_execution_plan,
    build_monotonic_id_execution_plan, build_project_execution_plan, build_range_execution_plan,
    build_repartition_execution_plan, build_sample_execution_plan, build_scan_execution_plan,
    build_schema_pivot_execution_plan, build_seeded_random_execution_plan,
    build_set_op_execution_plan, build_sort_execution_plan,
    build_spark_partition_id_execution_plan, build_tail_execution_plan,
    build_values_execution_plan, build_window_execution_plan, project_to_schema,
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
/// on `PlanRoot::Relation` so physical optimizers operate on unique field names and do not collapse
/// the exit projection into leaf scans. Call [`finalize_execution_plan_output`] after physical
/// optimization to restore user-facing column names and validate the root schema.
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
    let output_schema = compute_root_output_schema(graph, root, lease)?;
    let relation_count = graph.relations().len();
    let reachable_relations = if let PlanRoot::Command(command_id) = root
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
    let mut built: Vec<Option<Arc<dyn ExecutionPlan>>> = vec![None; relation_count];

    for (i, &is_reachable) in reachable_relations.iter().enumerate() {
        if !is_reachable {
            continue;
        }
        let relation_id = RelationId(i as u32);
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
            built
                .get(id.0 as usize)
                .and_then(|plan| plan.clone())
                .ok_or_else(|| {
                    PlanBackendError::Admission(format!(
                        "missing built input relation {} for {op}",
                        id.0
                    ))
                })
        };

        let plan: Arc<dyn ExecutionPlan> = match &relation.kind {
            RelationKind::Scan(scan) => {
                let scan_plan =
                    build_scan_execution_plan(graph, scan, lease, kernels, state).await?;
                project_to_schema(scan_plan, expected_schema.as_ref())?
            }
            RelationKind::Filter(filter) => {
                let input = get_child(filter.input, "filter")?;
                build_filter_execution_plan(graph, filter, input, kernels, lease)?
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
                    agg,
                    expected_schema.as_ref(),
                    input,
                    kernels,
                    lease,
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
            RelationKind::Sort(sort) => {
                let input = get_child(sort.input, "sort")?;
                build_sort_execution_plan(graph, sort, input, kernels, lease)?
            }
            RelationKind::Limit(limit) => {
                let input = get_child(limit.input, "limit")?;
                build_limit_execution_plan(limit, input)?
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
                    state.config_options().execution.target_partitions,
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
                let ext_plan = builder.build(inputs, state).await?;
                project_to_schema(ext_plan, expected_schema.as_ref())?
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
                state,
            )
            .await?;
            (plan, None)
        }
    };

    let root_plan = eliminate_cross_joins_in_plan(root_plan)?;
    Ok((root_plan, exit_schema))
}
