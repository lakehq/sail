// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::execution::SessionState;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::empty::EmptyExec;
use sail_plan_core::graph::{CommandKind, Deferred, PlanRoot, RelationId, RelationKind};

use crate::admission::AdmittedPlan;
use crate::arrow::{
    relabel_schema_timestamps, relation_schema_to_arrow, relation_schema_to_internal_arrow,
    validate_arrow_schema_match,
};
use crate::error::{PlanBackendError, PlanBackendResult};
use crate::kernel::{
    build_aggregate_execution_plan, build_distinct_execution_plan, build_empty_execution_plan,
    build_filter_execution_plan, build_generate_execution_plan, build_join_execution_plan,
    build_limit_execution_plan, build_local_relation_execution_plan,
    build_monotonic_id_execution_plan, build_project_execution_plan, build_range_execution_plan,
    build_repartition_execution_plan, build_sample_execution_plan, build_scan_execution_plan,
    build_schema_pivot_execution_plan, build_seeded_random_execution_plan,
    build_set_op_execution_plan, build_show_string_execution_plan, build_sort_execution_plan,
    build_spark_partition_id_execution_plan, build_tail_execution_plan,
    build_values_execution_plan, build_window_execution_plan, project_to_schema,
};

/// Assembles a DataFusion `ExecutionPlan` bottom-up from an admitted `AdmittedPlan` and validates
/// that the resulting plan output schema matches the admitted contract.
pub async fn build_execution_plan(
    admitted: &AdmittedPlan,
    state: &SessionState,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    let (plan, exit_schema) = build_execution_plan_for_optimization(admitted, state).await?;
    finalize_execution_plan_output(admitted, plan, exit_schema.as_deref())
}

/// Assembles a DataFusion `ExecutionPlan` bottom-up keeping internal `#<attribute_id>` column names
/// on `PlanRoot::Relation` so physical optimizers operate on unique field names and do not collapse
/// the exit projection into leaf scans. Call [`finalize_execution_plan_output`] after physical
/// optimization to restore user-facing column names and validate the root schema.
pub async fn build_execution_plan_for_optimization(
    admitted: &AdmittedPlan,
    state: &SessionState,
) -> PlanBackendResult<(Arc<dyn ExecutionPlan>, Option<Arc<arrow_schema::Schema>>)> {
    let graph = admitted.graph();
    let relation_count = graph.relations().len();
    let reachable_relations = graph.reachable_relations();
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
                let scan_plan = build_scan_execution_plan(
                    graph,
                    scan,
                    admitted.lease(),
                    admitted.kernels(),
                    state,
                )
                .await?;
                project_to_schema(scan_plan, expected_schema.as_ref())?
            }
            RelationKind::Filter(filter) => {
                let input = get_child(filter.input, "filter")?;
                build_filter_execution_plan(graph, filter, input, admitted.kernels())?
            }
            RelationKind::Project(project) => {
                let input = get_child(project.input, "project")?;
                build_project_execution_plan(
                    graph,
                    project,
                    expected_schema.as_ref(),
                    input,
                    admitted.kernels(),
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
                    admitted.kernels(),
                )?
            }
            RelationKind::Aggregate(agg) => {
                let input = get_child(agg.input, "aggregate")?;
                build_aggregate_execution_plan(
                    graph,
                    agg,
                    expected_schema.as_ref(),
                    input,
                    admitted.kernels(),
                )?
            }
            RelationKind::Window(window) => {
                let input = get_child(window.input, "window")?;
                build_window_execution_plan(
                    graph,
                    window,
                    expected_schema.as_ref(),
                    input,
                    admitted.kernels(),
                )?
            }
            RelationKind::Sort(sort) => {
                let input = get_child(sort.input, "sort")?;
                build_sort_execution_plan(graph, sort, input, admitted.kernels())?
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
                    admitted.kernels(),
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
                admitted.kernels(),
            )?,
            RelationKind::Range(range) => {
                build_range_execution_plan(range, Arc::clone(&expected_schema))?
            }
            RelationKind::LocalRelation(local) => {
                let local_plan =
                    build_local_relation_execution_plan(graph, local, admitted.lease())?;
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
                    admitted.kernels(),
                )?
            }
            RelationKind::Repartition(rep) => {
                let input = get_child(rep.input, "repartition")?;
                build_repartition_execution_plan(
                    graph,
                    rep,
                    input,
                    admitted.kernels(),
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
                let builder = admitted.lease().site_builder(ext.site.0).ok_or_else(|| {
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

    let (root_plan, exit_schema) = match graph.root() {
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
            (plan, Some(Arc::clone(admitted.output_schema())))
        }
        PlanRoot::Command(command_id) => {
            let command = graph.command(command_id).ok_or_else(|| {
                PlanBackendError::Admission(format!("invalid root command {}", command_id.0))
            })?;
            let plan = match &command.kind {
                CommandKind::Noop => {
                    Arc::new(EmptyExec::new(Arc::new(arrow_schema::Schema::empty())))
                }
                CommandKind::ShowString {
                    input,
                    num_rows,
                    truncate,
                    vertical,
                } => {
                    let child = built
                        .get(input.0 as usize)
                        .and_then(|p| p.clone())
                        .ok_or_else(|| {
                            PlanBackendError::Admission(format!(
                                "missing input {} for ShowString",
                                input.0
                            ))
                        })?;
                    let child = restore_user_facing_schema(graph, *input, child)?;
                    build_show_string_execution_plan(child, *num_rows, *truncate, *vertical, false)?
                }
                CommandKind::HtmlString {
                    input,
                    num_rows,
                    truncate,
                } => {
                    let child = built
                        .get(input.0 as usize)
                        .and_then(|p| p.clone())
                        .ok_or_else(|| {
                            PlanBackendError::Admission(format!(
                                "missing input {} for HtmlString",
                                input.0
                            ))
                        })?;
                    let child = restore_user_facing_schema(graph, *input, child)?;
                    build_show_string_execution_plan(child, *num_rows, *truncate, false, true)?
                }
                CommandKind::Action { site, inputs, .. } => {
                    let child_plans = inputs
                        .iter()
                        .map(|id| {
                            let child = built
                                .get(id.0 as usize)
                                .and_then(|p| p.clone())
                                .ok_or_else(|| {
                                    PlanBackendError::Admission(format!(
                                        "missing input {} for command action",
                                        id.0
                                    ))
                                })?;
                            restore_user_facing_schema(graph, *id, child)
                        })
                        .collect::<PlanBackendResult<Vec<_>>>()?;
                    let builder = admitted.lease().site_builder(site.0).ok_or_else(|| {
                        PlanBackendError::MissingBinding(format!(
                            "missing pinned builder for command site {}",
                            site.0
                        ))
                    })?;
                    builder.build(child_plans, state).await?
                }
                CommandKind::Explain { .. } => {
                    return Err(PlanBackendError::Unsupported(
                        "Explain command should be handled by sail-plan-service".to_string(),
                    ));
                }
            };
            (plan, None)
        }
    };

    Ok((root_plan, exit_schema))
}

/// Applies the exit-boundary projection (when `exit_schema` is `Some`) after physical optimization
/// and validates the output schema against `admitted`.
pub fn finalize_execution_plan_output(
    admitted: &AdmittedPlan,
    root_plan: Arc<dyn ExecutionPlan>,
    exit_schema: Option<&arrow_schema::Schema>,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    let graph = admitted.graph();
    let root_plan = match exit_schema {
        Some(target) => project_to_schema(root_plan, target)?,
        None => root_plan,
    };

    // Check output schema compatibility against the admitted root schema.
    let actual_schema = root_plan.schema();
    let expected = admitted.output_schema();
    if !(matches!(graph.root(), PlanRoot::Command(_)) && expected.fields().is_empty())
        && let Err(error) = validate_arrow_schema_match(actual_schema.as_ref(), expected.as_ref())
    {
        if actual_schema.fields().len() != expected.fields().len() {
            return Err(error);
        }
        for (actual_field, expected_field) in
            actual_schema.fields().iter().zip(expected.fields().iter())
        {
            if actual_field.name() != expected_field.name()
                || actual_field.data_type() != expected_field.data_type()
            {
                return Err(error);
            }
        }
    }

    Ok(root_plan)
}

fn restore_user_facing_schema(
    graph: &sail_plan_core::graph::PlanGraph,
    relation_id: RelationId,
    plan: Arc<dyn ExecutionPlan>,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    let relation = graph.relation(relation_id).ok_or_else(|| {
        PlanBackendError::Admission(format!("invalid relation id {}", relation_id.0))
    })?;
    let Deferred::Ready(relation_schema) = &relation.schema else {
        return Err(PlanBackendError::Admission(format!(
            "relation {} schema is not ready",
            relation_id.0
        )));
    };
    let user_schema = relabel_schema_timestamps(
        &relation_schema_to_arrow(graph.symbols(), graph.data_types(), relation_schema)?,
        &graph.context().semantic.session_timezone,
    );
    project_to_schema(plan, &user_schema)
}
