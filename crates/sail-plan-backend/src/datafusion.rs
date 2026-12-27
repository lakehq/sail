// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::execution::SessionState;
use datafusion::physical_expr::expressions::{BinaryExpr, Column};
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::joins::utils::{ColumnIndex, JoinFilter};
use datafusion::physical_plan::joins::{CrossJoinExec, HashJoinExec, PartitionMode};
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::physical_plan::{ChildrenPropertiesMode, ExecutionPlan, ReplaceChildrenOptions};
use datafusion_common::{JoinSide, JoinType, NullEquality};
use datafusion_expr::Operator;
use datafusion_physical_expr::PhysicalExpr;
use sail_plan_core::boundary::check_dispatch_constraints;
use sail_plan_core::graph::{
    CommandKind, Deferred, DmlCommand, PlanGraph, PlanRoot, RelationId, RelationKind,
};
use sail_plan_engine::schedule::PhysicalPlan;

use crate::arrow::{
    relabel_schema_timestamps, relation_schema_to_arrow, relation_schema_to_internal_arrow,
    schema_to_arrow, validate_arrow_schema_match,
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
use crate::registry::{ExecutionLease, FunctionKernels};

/// Computes the user-facing Arrow output schema for `plan` and verifies command site
/// availability in `lease`.
pub fn compute_plan_output_schema(
    plan: &PhysicalPlan,
    lease: &ExecutionLease,
) -> PlanBackendResult<Arc<arrow_schema::Schema>> {
    let graph = plan.graph();
    lease.validate_provenance(graph)?;
    compute_root_output_schema(graph, graph.root(), lease)
}

fn compute_root_output_schema(
    graph: &PlanGraph,
    root: PlanRoot,
    lease: &ExecutionLease,
) -> PlanBackendResult<Arc<arrow_schema::Schema>> {
    match root {
        PlanRoot::Relation(relation_id) => {
            let relation = graph.relation(relation_id).ok_or_else(|| {
                PlanBackendError::Admission(format!("invalid root relation {}", relation_id.0))
            })?;
            let Deferred::Ready(relation_schema) = &relation.schema else {
                return Err(PlanBackendError::Admission(
                    "root relation schema is not ready".to_string(),
                ));
            };
            let raw_schema =
                relation_schema_to_arrow(graph.symbols(), graph.data_types(), relation_schema)?;
            Ok(Arc::new(relabel_schema_timestamps(
                &raw_schema,
                &graph.context().semantic.session_timezone,
            )))
        }
        PlanRoot::Command(command_id) => {
            let command = graph.command(command_id).ok_or_else(|| {
                PlanBackendError::Admission(format!("invalid root command {}", command_id.0))
            })?;
            match &command.kind {
                CommandKind::ShowString { .. } => Ok(Arc::new(arrow_schema::Schema::new(vec![
                    arrow_schema::Field::new("show_string", arrow_schema::DataType::Utf8, false),
                ]))),
                CommandKind::HtmlString { .. } => Ok(Arc::new(arrow_schema::Schema::new(vec![
                    arrow_schema::Field::new("html_string", arrow_schema::DataType::Utf8, false),
                ]))),
                CommandKind::Explain { .. } => Ok(Arc::new(arrow_schema::Schema::new(vec![
                    arrow_schema::Field::new("plan", arrow_schema::DataType::Utf8, false),
                ]))),
                CommandKind::Noop => match &command.schema {
                    Deferred::Ready(schema) => Ok(Arc::new(schema_to_arrow(
                        graph.symbols(),
                        graph.data_types(),
                        schema,
                    )?)),
                    Deferred::Pending(_) => Ok(Arc::new(arrow_schema::Schema::empty())),
                },
                CommandKind::Dml(_)
                | CommandKind::Session(_)
                | CommandKind::Catalog(_)
                | CommandKind::Write(_)
                | CommandKind::Procedure(_)
                | CommandKind::Maintenance(_) => {
                    if let Some(site) = command.site()
                        && lease.site_builder(site.0).is_none()
                    {
                        return Err(PlanBackendError::MissingBinding(format!(
                            "command site builder {} missing from execution lease",
                            site.0
                        )));
                    }
                    match &command.schema {
                        Deferred::Ready(schema) => Ok(Arc::new(schema_to_arrow(
                            graph.symbols(),
                            graph.data_types(),
                            schema,
                        )?)),
                        Deferred::Pending(_) => Ok(Arc::new(arrow_schema::Schema::empty())),
                    }
                }
            }
        }
    }
}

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
) -> PlanBackendResult<(Arc<dyn ExecutionPlan>, Option<Arc<arrow_schema::Schema>>)> {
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
) -> PlanBackendResult<(
    Arc<dyn ExecutionPlan>,
    Option<Arc<arrow_schema::Schema>>,
    Arc<arrow_schema::Schema>,
)> {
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
    let CommandKind::Explain { target, .. } = command.kind else {
        return Err(PlanBackendError::Admission(
            "expected Explain command root".to_string(),
        ));
    };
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
) -> PlanBackendResult<(Arc<dyn ExecutionPlan>, Option<Arc<arrow_schema::Schema>>)> {
    let output_schema = compute_root_output_schema(graph, root, lease)?;
    let relation_count = graph.relations().len();
    let reachable_relations = if let PlanRoot::Command(command_id) = root
        && let Some(command) = graph.command(command_id)
    {
        match &command.kind {
            CommandKind::Dml(dml) => match dml {
                DmlCommand::Delete { .. } | DmlCommand::Update { .. } => {
                    vec![false; relation_count]
                }
                DmlCommand::Merge { source, .. } => {
                    let mut mask = vec![false; relation_count];
                    let mut stack = vec![*source];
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
                }
                DmlCommand::ScopedExpressions { .. } => graph.reachable_relations(),
            },
            CommandKind::Catalog(
                sail_plan_core::graph::CatalogCommand::CreateView { .. }
                | sail_plan_core::graph::CatalogCommand::CreateTemporaryView { .. }
                | sail_plan_core::graph::CatalogCommand::DescribeQuery { .. },
            ) => vec![false; relation_count],
            _ => graph.reachable_relations(),
        }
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
                CommandKind::Session(_)
                | CommandKind::Catalog(_)
                | CommandKind::Write(_)
                | CommandKind::Procedure(_)
                | CommandKind::Maintenance(_) => {
                    let site = command.site().ok_or_else(|| {
                        PlanBackendError::Admission(format!(
                            "missing site for native command {}",
                            command_id.0
                        ))
                    })?;
                    let skip_inputs = matches!(
                        &command.kind,
                        CommandKind::Catalog(
                            sail_plan_core::graph::CatalogCommand::CreateView { .. }
                                | sail_plan_core::graph::CatalogCommand::CreateTemporaryView { .. }
                                | sail_plan_core::graph::CatalogCommand::DescribeQuery { .. },
                        )
                    );
                    let child_plans = if skip_inputs {
                        Vec::new()
                    } else {
                        let mut inputs = Vec::new();
                        command.push_input_relations(&mut inputs);
                        inputs
                            .iter()
                            .map(|id| {
                                let child = built
                                    .get(id.0 as usize)
                                    .and_then(|p| p.clone())
                                    .ok_or_else(|| {
                                        PlanBackendError::Admission(format!(
                                            "missing input {} for command {}",
                                            id.0, command_id.0
                                        ))
                                    })?;
                                restore_user_facing_schema(graph, *id, child)
                            })
                            .collect::<PlanBackendResult<Vec<_>>>()?
                    };
                    let builder = lease.site_builder(site.0).ok_or_else(|| {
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
                CommandKind::Dml(dml) => match dml {
                    DmlCommand::Delete { site, .. } | DmlCommand::Update { site, .. } => {
                        let builder = lease.site_builder(site.0).ok_or_else(|| {
                            PlanBackendError::MissingBinding(format!(
                                "missing pinned builder for DML command site {}",
                                site.0
                            ))
                        })?;
                        builder.build(Vec::new(), state).await?
                    }
                    DmlCommand::Merge { site, source, .. } => {
                        let source_plan = built
                            .get(source.0 as usize)
                            .and_then(|p| p.clone())
                            .ok_or_else(|| {
                                PlanBackendError::Admission(format!(
                                    "missing source relation {} for MERGE command",
                                    source.0
                                ))
                            })?;
                        let source_plan = restore_user_facing_schema(graph, *source, source_plan)?;
                        let builder = lease.site_builder(site.0).ok_or_else(|| {
                            PlanBackendError::MissingBinding(format!(
                                "missing pinned builder for DML command site {}",
                                site.0
                            ))
                        })?;
                        builder.build(vec![source_plan], state).await?
                    }
                    DmlCommand::ScopedExpressions { .. } => {
                        return Err(PlanBackendError::Unsupported(
                            "ScopedExpressions cannot be executed directly".to_string(),
                        ));
                    }
                },
            };
            (plan, None)
        }
    };

    let root_plan = eliminate_cross_joins_in_plan(root_plan)?;
    Ok((root_plan, exit_schema))
}

/// Eliminates avoidable `CrossJoinExec` nodes inside inner join trees (for example comma-joined
/// `FROM a, b, c, d WHERE ...` queries like TPC-DS Q18 and Q64) before physical optimization so
/// `JoinReorder` sees a connected tree of `HashJoinExec` nodes instead of opaque Cartesian leaves.
fn eliminate_cross_joins_in_plan(
    plan: Arc<dyn ExecutionPlan>,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    // Flatten maximal inner/cross join trees TOP-DOWN first so predicates on outer joins
    // (such as `c_first_sales_date_sk = d2.d_date_sk` in TPC-DS Q64) pull inner cross-joined
    // leaves into hash joins before recursing into subtrees.
    let plan = if plan.is::<HashJoinExec>() && subtree_has_inner_cross_join(plan.as_ref()) {
        if let Some(rebuilt) = try_reorder_inner_cross_join_tree(&plan)? {
            rebuilt
        } else {
            plan
        }
    } else {
        plan
    };

    let children = plan.children();
    if children.is_empty() {
        return Ok(plan);
    }
    let new_children: Vec<Arc<dyn ExecutionPlan>> = children
        .into_iter()
        .map(|child| eliminate_cross_joins_in_plan(Arc::clone(child)))
        .collect::<PlanBackendResult<Vec<_>>>()?;
    Ok(plan.replace_children(
        new_children,
        ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
    )?)
}

fn is_column_passthrough_projection(proj: &ProjectionExec) -> bool {
    proj.expr().iter().all(|pe| {
        pe.expr
            .downcast_ref::<Column>()
            .is_some_and(|col| col.name() == pe.alias)
    })
}

fn subtree_has_inner_cross_join(plan: &dyn ExecutionPlan) -> bool {
    if plan.is::<CrossJoinExec>() {
        return true;
    }
    if let Some(proj) = plan.downcast_ref::<ProjectionExec>()
        && is_column_passthrough_projection(proj)
    {
        return subtree_has_inner_cross_join(proj.input().as_ref());
    }
    if let Some(hj) = plan.downcast_ref::<HashJoinExec>()
        && hj.join_type() == &JoinType::Inner
        && hj.projection.is_none()
    {
        return subtree_has_inner_cross_join(hj.left().as_ref())
            || subtree_has_inner_cross_join(hj.right().as_ref());
    }
    false
}

struct FlattenedInnerJoinTree {
    leaves: Vec<Arc<dyn ExecutionPlan>>,
    equi_edges: Vec<(String, String)>,
    extra_filters: Vec<Arc<dyn PhysicalExpr>>,
    valid: bool,
}

fn flatten_inner_join_tree(plan: &Arc<dyn ExecutionPlan>, out: &mut FlattenedInnerJoinTree) {
    if !out.valid {
        return;
    }
    if let Some(proj) = plan.downcast_ref::<ProjectionExec>()
        && is_column_passthrough_projection(proj)
    {
        flatten_inner_join_tree(proj.input(), out);
        return;
    }
    if let Some(cj) = plan.downcast_ref::<CrossJoinExec>() {
        flatten_inner_join_tree(cj.left(), out);
        flatten_inner_join_tree(cj.right(), out);
        return;
    }
    if let Some(hj) = plan.downcast_ref::<HashJoinExec>()
        && hj.join_type() == &JoinType::Inner
        && hj.projection.is_none()
        && hj.null_equality() == NullEquality::NullEqualsNothing
    {
        let left_schema = hj.left().schema();
        let right_schema = hj.right().schema();
        for (l_expr, r_expr) in hj.on() {
            let (Some(l_col), Some(r_col)) = (
                l_expr.downcast_ref::<Column>(),
                r_expr.downcast_ref::<Column>(),
            ) else {
                out.valid = false;
                return;
            };
            let Some(l_field) = left_schema.fields().get(l_col.index()) else {
                out.valid = false;
                return;
            };
            let Some(r_field) = right_schema.fields().get(r_col.index()) else {
                out.valid = false;
                return;
            };
            out.equi_edges
                .push((l_field.name().clone(), r_field.name().clone()));
        }
        if let Some(filter) = hj.filter() {
            let indices = filter.column_indices();
            let rewritten = Arc::clone(filter.expression()).transform_up(|expr| {
                if let Some(col) = expr.downcast_ref::<Column>() {
                    let Some(ci) = indices.get(col.index()) else {
                        return Ok(Transformed::no(expr));
                    };
                    let field = match ci.side {
                        JoinSide::Left => left_schema.fields().get(ci.index),
                        JoinSide::Right => right_schema.fields().get(ci.index),
                        JoinSide::None => None,
                    };
                    if let Some(field) = field {
                        return Ok(Transformed::yes(Arc::new(Column::new(field.name(), 0))));
                    }
                }
                Ok(Transformed::no(expr))
            });
            match rewritten {
                Ok(res) => split_physical_and(res.data, &mut out.extra_filters),
                Err(_) => {
                    out.valid = false;
                    return;
                }
            }
        }
        flatten_inner_join_tree(hj.left(), out);
        flatten_inner_join_tree(hj.right(), out);
        return;
    }
    out.leaves.push(Arc::clone(plan));
}

fn split_physical_and(expr: Arc<dyn PhysicalExpr>, out: &mut Vec<Arc<dyn PhysicalExpr>>) {
    if let Some(bin) = expr.downcast_ref::<BinaryExpr>()
        && *bin.op() == Operator::And
    {
        split_physical_and(Arc::clone(bin.left()), out);
        split_physical_and(Arc::clone(bin.right()), out);
    } else {
        out.push(expr);
    }
}

fn try_reorder_inner_cross_join_tree(
    root: &Arc<dyn ExecutionPlan>,
) -> PlanBackendResult<Option<Arc<dyn ExecutionPlan>>> {
    let mut flat = FlattenedInnerJoinTree {
        leaves: Vec::new(),
        equi_edges: Vec::new(),
        extra_filters: Vec::new(),
        valid: true,
    };
    flatten_inner_join_tree(root, &mut flat);
    if !flat.valid || flat.leaves.len() < 3 || flat.equi_edges.is_empty() {
        return Ok(None);
    }
    // Require unique column names across all leaves (guaranteed by `#<attribute_id>` naming).
    let mut all_cols = HashSet::new();
    let mut leaf_cols: Vec<HashSet<String>> = Vec::with_capacity(flat.leaves.len());
    for leaf in &flat.leaves {
        let mut cols = HashSet::new();
        for f in leaf.schema().fields() {
            if !all_cols.insert(f.name().clone()) {
                return Ok(None);
            }
            cols.insert(f.name().clone());
        }
        leaf_cols.push(cols);
    }

    let mut remaining: Vec<(Arc<dyn ExecutionPlan>, HashSet<String>)> =
        flat.leaves.into_iter().zip(leaf_cols).collect();
    let mut remaining_edges = flat.equi_edges;
    let mut remaining_filters = flat.extra_filters;

    let (mut current_plan, mut joined_cols) = remaining.remove(0);

    while !remaining.is_empty() {
        let next_idx = remaining
            .iter()
            .position(|(_, cols)| {
                remaining_edges.iter().any(|(a, b)| {
                    (joined_cols.contains(a) && cols.contains(b))
                        || (joined_cols.contains(b) && cols.contains(a))
                })
            })
            .or_else(|| {
                remaining.iter().position(|(_, cols)| {
                    remaining_filters.iter().any(|f| {
                        let referenced = collect_columns(f);
                        let touches_right = referenced.iter().any(|c| cols.contains(c.name()));
                        let touches_left =
                            referenced.iter().any(|c| joined_cols.contains(c.name()));
                        let all_covered = referenced
                            .iter()
                            .all(|c| joined_cols.contains(c.name()) || cols.contains(c.name()));
                        touches_right && touches_left && all_covered
                    })
                })
            })
            .unwrap_or(0);

        let (right_plan, right_cols) = remaining.remove(next_idx);
        let left_schema = current_plan.schema();
        let right_schema = right_plan.schema();
        let left_index: HashMap<&str, usize> = left_schema
            .fields()
            .iter()
            .enumerate()
            .map(|(i, f)| (f.name().as_str(), i))
            .collect();
        let right_index: HashMap<&str, usize> = right_schema
            .fields()
            .iter()
            .enumerate()
            .map(|(i, f)| (f.name().as_str(), i))
            .collect();

        let mut on_pairs: Vec<(Arc<dyn PhysicalExpr>, Arc<dyn PhysicalExpr>)> = Vec::new();
        let mut next_edges = Vec::with_capacity(remaining_edges.len());
        for (a, b) in remaining_edges {
            if let (Some(&li), Some(&ri)) =
                (left_index.get(a.as_str()), right_index.get(b.as_str()))
            {
                on_pairs.push((Arc::new(Column::new(&a, li)), Arc::new(Column::new(&b, ri))));
            } else if let (Some(&li), Some(&ri)) =
                (left_index.get(b.as_str()), right_index.get(a.as_str()))
            {
                on_pairs.push((Arc::new(Column::new(&b, li)), Arc::new(Column::new(&a, ri))));
            } else {
                next_edges.push((a, b));
            }
        }
        remaining_edges = next_edges;

        let mut applicable_filters = Vec::new();
        let mut next_filters = Vec::with_capacity(remaining_filters.len());
        for f in remaining_filters {
            let referenced = collect_columns(&f);
            if referenced
                .iter()
                .all(|c| left_index.contains_key(c.name()) || right_index.contains_key(c.name()))
            {
                applicable_filters.push(f);
            } else {
                next_filters.push(f);
            }
        }
        remaining_filters = next_filters;

        let join_filter = if let Some(combined) = applicable_filters
            .into_iter()
            .reduce(|acc, e| Arc::new(BinaryExpr::new(acc, Operator::And, e)))
        {
            let mut column_indices = Vec::new();
            let mut filter_fields = Vec::new();
            let mut seen_filter_cols: HashMap<String, usize> = HashMap::new();
            let rewritten = combined
                .transform_up(|expr| {
                    if let Some(col) = expr.downcast_ref::<Column>() {
                        let pos = if let Some(&existing) = seen_filter_cols.get(col.name()) {
                            existing
                        } else {
                            let idx = column_indices.len();
                            if let Some(&li) = left_index.get(col.name()) {
                                column_indices.push(ColumnIndex {
                                    index: li,
                                    side: JoinSide::Left,
                                });
                                filter_fields.push(Arc::clone(&left_schema.fields()[li]));
                            } else if let Some(&ri) = right_index.get(col.name()) {
                                column_indices.push(ColumnIndex {
                                    index: ri,
                                    side: JoinSide::Right,
                                });
                                filter_fields.push(Arc::clone(&right_schema.fields()[ri]));
                            } else {
                                return Ok(Transformed::no(expr));
                            }
                            seen_filter_cols.insert(col.name().to_string(), idx);
                            idx
                        };
                        return Ok(Transformed::yes(Arc::new(Column::new(col.name(), pos))));
                    }
                    Ok(Transformed::no(expr))
                })?
                .data;
            let filter_schema = Arc::new(arrow_schema::Schema::new(filter_fields));
            Some(JoinFilter::new(rewritten, column_indices, filter_schema))
        } else {
            None
        };

        current_plan = if !on_pairs.is_empty() {
            Arc::new(HashJoinExec::try_new(
                current_plan,
                right_plan,
                on_pairs,
                join_filter,
                &JoinType::Inner,
                None,
                PartitionMode::Auto,
                NullEquality::NullEqualsNothing,
                false,
            )?)
        } else if let Some(filter) = join_filter {
            Arc::new(
                datafusion::physical_plan::joins::NestedLoopJoinExec::try_new(
                    current_plan,
                    right_plan,
                    Some(filter),
                    &JoinType::Inner,
                    None,
                )?,
            )
        } else {
            Arc::new(CrossJoinExec::new(current_plan, right_plan))
        };
        joined_cols.extend(right_cols);
    }

    if !remaining_edges.is_empty() || !remaining_filters.is_empty() {
        return Ok(None);
    }

    // Restore original column ordering of `root`.
    let target_schema = root.schema();
    let current_schema = current_plan.schema();
    let mut proj_exprs = Vec::with_capacity(target_schema.fields().len());
    for field in target_schema.fields() {
        let Ok(idx) = current_schema.index_of(field.name()) else {
            return Ok(None);
        };
        proj_exprs.push(ProjectionExpr::new(
            Arc::new(Column::new(field.name(), idx)),
            field.name().clone(),
        ));
    }
    Ok(Some(Arc::new(ProjectionExec::try_new(
        proj_exprs,
        current_plan,
    )?)))
}

/// Applies the exit-boundary projection (when `exit_schema` is `Some`) after physical optimization
/// and validates the output schema against `expected_output_schema`.
pub fn finalize_execution_plan_output(
    physical: &PhysicalPlan,
    expected_output_schema: &arrow_schema::Schema,
    root_plan: Arc<dyn ExecutionPlan>,
    exit_schema: Option<&arrow_schema::Schema>,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    let graph = physical.graph();
    let root_plan = match exit_schema {
        Some(target) => project_to_schema(root_plan, target)?,
        None => root_plan,
    };

    // Check output schema compatibility against the expected root schema.
    let actual_schema = root_plan.schema();
    if !(matches!(graph.root(), PlanRoot::Command(_)) && expected_output_schema.fields().is_empty())
        && let Err(error) =
            validate_arrow_schema_match(actual_schema.as_ref(), expected_output_schema)
    {
        if actual_schema.fields().len() != expected_output_schema.fields().len() {
            return Err(error);
        }
        for (actual_field, expected_field) in actual_schema
            .fields()
            .iter()
            .zip(expected_output_schema.fields().iter())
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
