// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema};
use datafusion::physical_plan::ExecutionPlan;
use sail_plan_core::graph::{
    CommandKind, CommandResultProduction, Deferred, DisplayCommand, PlanGraph, PlanRoot, RelationId,
};
use sail_plan_engine::schedule::PhysicalPlan;

use crate::arrow::{
    relabel_schema_timestamps, relation_schema_to_arrow, schema_to_arrow,
    validate_arrow_schema_match,
};
use crate::error::{PlanBackendError, PlanBackendResult};
use crate::kernel::project_to_schema;
use crate::registry::ExecutionLease;

/// Computes the user-facing Arrow output schema for `plan` and verifies command site
/// availability in `lease`.
pub fn compute_plan_output_schema(
    plan: &PhysicalPlan,
    lease: &ExecutionLease,
) -> PlanBackendResult<Arc<Schema>> {
    let graph = plan.graph();
    lease.validate_provenance(graph)?;
    compute_root_output_schema(graph, graph.root(), lease)
}

/// Applies the exit-boundary projection (when `exit_schema` is `Some`) after physical optimization
/// and validates the output schema against `expected_output_schema`.
pub fn finalize_execution_plan_output(
    physical: &PhysicalPlan,
    expected_output_schema: &Schema,
    root_plan: Arc<dyn ExecutionPlan>,
    exit_schema: Option<&Schema>,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    let graph = physical.graph();
    let root_plan = match exit_schema {
        Some(target) => project_to_schema(root_plan, target)?,
        None => root_plan,
    };

    // Check output schema compatibility against the expected root schema.
    let actual_schema = root_plan.schema();
    let effective_root = match graph.root() {
        PlanRoot::Command(command_id) => match graph.command(command_id).map(|c| &c.kind) {
            Some(CommandKind::Explain(explain)) => explain.target,
            _ => PlanRoot::Command(command_id),
        },
        other => other,
    };
    let allow_sink_count_for_empty_command = match effective_root {
        PlanRoot::Command(command_id) if expected_output_schema.fields().is_empty() => {
            let is_empty_contract = graph.command(command_id).is_some_and(|command| {
                matches!(
                    command.result,
                    Deferred::Ready(contract)
                        if (if command.skipped {
                            contract.skipped_production
                        } else {
                            contract.production
                        }) == CommandResultProduction::Empty
                )
            });
            let is_single_sink_count = actual_schema.fields().len() == 1
                && actual_schema.field(0).name() == "count"
                && matches!(
                    actual_schema.field(0).data_type(),
                    DataType::Int64 | DataType::UInt64
                );
            is_empty_contract && is_single_sink_count
        }
        _ => false,
    };
    if !allow_sink_count_for_empty_command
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

pub(crate) fn compute_root_output_schema(
    graph: &PlanGraph,
    root: PlanRoot,
    lease: &ExecutionLease,
) -> PlanBackendResult<Arc<Schema>> {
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
                CommandKind::Display(DisplayCommand::ShowString(_)) => Ok(Arc::new(Schema::new(
                    vec![Field::new("show_string", DataType::Utf8, false)],
                ))),
                CommandKind::Display(DisplayCommand::HtmlString(_)) => Ok(Arc::new(Schema::new(
                    vec![Field::new("html_string", DataType::Utf8, false)],
                ))),
                CommandKind::Explain(_) => Ok(Arc::new(Schema::new(vec![Field::new(
                    "plan",
                    DataType::Utf8,
                    false,
                )]))),
                CommandKind::Noop => match &command.schema {
                    Deferred::Ready(schema) => Ok(Arc::new(schema_to_arrow(
                        graph.symbols(),
                        graph.data_types(),
                        schema,
                    )?)),
                    Deferred::Pending(_) => Err(PlanBackendError::Admission(format!(
                        "command {} output schema is pending",
                        command_id.0
                    ))),
                },
                CommandKind::Catalog(_)
                | CommandKind::Write(_)
                | CommandKind::Maintenance(_)
                | CommandKind::Cache(_)
                | CommandKind::Session(_)
                | CommandKind::Procedure(_)
                | CommandKind::Streaming(_) => {
                    if !command.skipped
                        && let Some(site) = command.site()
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
                        Deferred::Pending(_) => Err(PlanBackendError::Admission(format!(
                            "command {} output schema is pending",
                            command_id.0
                        ))),
                    }
                }
            }
        }
    }
}

pub(crate) fn restore_user_facing_schema(
    graph: &PlanGraph,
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
