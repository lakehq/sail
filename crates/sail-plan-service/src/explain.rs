// SPDX-License-Identifier: Apache-2.0

use std::fmt::Write;
use std::sync::Arc;

use datafusion::arrow::array::StringArray;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::physical_plan::displayable;
use datafusion::prelude::SessionContext;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::session::job::JobService;
use sail_plan_backend::arrow::require_symbol;
use sail_plan_backend::datafusion::{
    build_explain_target_execution_plan, finalize_execution_plan_output,
};
use sail_plan_backend::error::PlanBackendError;
use sail_plan_core::graph::{
    CommandId, CommandKind, Deferred, DisplayCommand, ExplainMode, PlanGraph, PlanRoot, RelationId,
    RelationKind, WriteCommand,
};

use crate::compile::{
    CompiledPlan, ExplainObservationOptions, ExplainObservations, PlanningMetrics,
    compile_observed_with_operation,
};
use crate::diagnostics::OriginMap;
use crate::error::PlanServiceResult;
use crate::execute::{BuiltExecutionPlan, optimize_physical_plan};
use crate::operation::PlanningOperation;

/// Shared explain text renderer used by every entry point (`explain_graph_with_operation`,
/// direct `build_graph_with_operation`, `compile -> build`, and `analyze -> optimize -> build`).
fn render_explain_text(
    context: &SessionContext,
    compiled: &CompiledPlan,
    target: PlanRoot,
    raw_execution_plan: Arc<dyn datafusion::physical_plan::ExecutionPlan>,
    exit_schema: Option<Arc<arrow_schema::Schema>>,
    target_output_schema: &arrow_schema::Schema,
    mode: ExplainMode,
    observations: Option<&ExplainObservations>,
) -> PlanServiceResult<String> {
    let state = context.state();
    let backend_rule_names: Vec<String> = if matches!(mode, ExplainMode::Verbose) {
        if raw_execution_plan.is::<sail_physical_plan::lake_procedure::LakeProcedureExec>() {
            Vec::new()
        } else {
            state
                .physical_optimizers()
                .iter()
                .map(|rule| rule.name().to_string())
                .collect()
        }
    } else {
        Vec::new()
    };
    let execution_plan = optimize_physical_plan(raw_execution_plan, &state)?;
    let execution_plan = finalize_execution_plan_output(
        &compiled.plan,
        target_output_schema,
        execution_plan,
        exit_schema.as_deref(),
    )?;
    let physical_display = displayable(execution_plan.as_ref())
        .indent(true)
        .to_string();
    let target_tree = format_root_tree(compiled.graph(), target);

    let mut output = String::new();
    match mode {
        ExplainMode::Unspecified | ExplainMode::Simple => {
            let _ = writeln!(output, "== Unified Physical Plan ==");
            let _ = write!(output, "{target_tree}");
            let _ = writeln!(output, "\n== Execution Plan ==");
            let _ = write!(output, "{physical_display}");
        }
        ExplainMode::Codegen => {
            let _ = writeln!(output, "Whole-stage codegen is not supported.\n");
            let _ = writeln!(output, "== Unified Physical Plan ==");
            let _ = write!(output, "{target_tree}");
            let _ = writeln!(output, "\n== Execution Plan ==");
            let _ = write!(output, "{physical_display}");
            if let Ok(service) = context.extension::<JobService>() {
                let distributed = match service.runner().explain(Arc::clone(&execution_plan)) {
                    Ok(plan) => plan,
                    Err(err) => format!("Distributed plan error: {err}"),
                };
                let _ = writeln!(output, "\n== Distributed Plan ==");
                let _ = write!(output, "{distributed}");
            }
        }
        ExplainMode::Extended
        | ExplainMode::Cost
        | ExplainMode::Formatted
        | ExplainMode::Analyze => {
            let analyzed_display = observations
                .and_then(|o| o.analyzed_graph.as_deref())
                .unwrap_or(target_tree.as_str());
            let _ = writeln!(output, "== Analyzed Unified Plan ==");
            let _ = write!(output, "{analyzed_display}");
            let _ = writeln!(output, "\n== Optimized Physical Unified Plan ==");
            let _ = write!(output, "{target_tree}");
            let _ = writeln!(output, "\n== Execution Plan ==");
            let _ = write!(output, "{physical_display}");
        }
        ExplainMode::Verbose => {
            if let Some(input_display) = observations.and_then(|o| o.input_graph.as_deref()) {
                let _ = writeln!(output, "== Input Unified Plan ==");
                let _ = write!(output, "{input_display}");
            }
            let _ = writeln!(output, "\n== Planning Steps ==");
            if let Some(obs) = observations {
                for (step, rendered) in &obs.steps {
                    let _ = writeln!(output, "-- {} (scope={}) --", step.rule, step.scope.0);
                    let _ = write!(output, "{rendered}");
                }
            }
            let analyzed_display = observations
                .and_then(|o| o.analyzed_graph.as_deref())
                .unwrap_or(target_tree.as_str());
            let _ = writeln!(output, "\n== Analyzed Unified Plan ==");
            let _ = write!(output, "{analyzed_display}");
            let _ = writeln!(output, "\n== Optimized Physical Unified Plan ==");
            let _ = write!(output, "{target_tree}");
            let _ = writeln!(output, "\n== Backend Physical Optimization ==");
            if backend_rule_names.is_empty() {
                let _ = writeln!(output, "(none)");
            } else {
                for rule_name in &backend_rule_names {
                    let _ = writeln!(output, "  backend: {rule_name}");
                }
            }
            let _ = writeln!(output, "\n== Execution Plan ==");
            let _ = write!(output, "{physical_display}");
        }
    }
    Ok(output)
}

/// Renders human-readable EXPLAIN output and returns external request metrics from a single
/// native `PlanningOperation` without duplicating analysis or executing the plan.
pub async fn explain_graph_with_operation_and_metrics(
    op: PlanningOperation,
    origins: OriginMap,
    mut graph: PlanGraph,
    mode: ExplainMode,
) -> PlanServiceResult<(String, PlanningMetrics)> {
    let already_explain = match graph.root() {
        PlanRoot::Command(command_id) => matches!(
            graph.command(command_id).map(|c| &c.kind),
            Some(CommandKind::Explain(_))
        ),
        PlanRoot::Relation(_) => false,
    };
    if !already_explain {
        let target = graph.root();
        let explain_cmd = graph
            .add_command(sail_plan_core::graph::Command::new(
                CommandKind::Explain(sail_plan_core::graph::Explain { target, mode }),
                sail_plan_core::graph::Origin::none(),
            ))
            .map_err(PlanBackendError::from)?;
        graph
            .set_command_root(explain_cmd)
            .map_err(PlanBackendError::from)?;
    }
    let context = op.context.clone();
    let options = ExplainObservationOptions::for_mode(mode);
    let observed =
        compile_observed_with_operation(op, origins, graph, options, format_explain_target_tree)
            .await?;
    let compiled = observed.compiled;
    let target_root = match compiled.graph().root() {
        PlanRoot::Command(command_id) => {
            match compiled.graph().command(command_id).map(|c| &c.kind) {
                Some(CommandKind::Explain(explain)) => explain.target,
                _ => compiled.graph().root(),
            }
        }
        other => other,
    };
    let state = context.state();
    let (raw_execution_plan, exit_schema, target_output_schema) =
        build_explain_target_execution_plan(
            &compiled.plan,
            compiled.lease(),
            compiled.kernels(),
            &state,
        )
        .await?;
    let obs = ExplainObservations {
        input_graph: observed.input_graph,
        analyzed_graph: observed.analyzed_graph,
        steps: observed.steps,
    };
    let output = render_explain_text(
        &context,
        &compiled,
        target_root,
        raw_execution_plan,
        exit_schema,
        target_output_schema.as_ref(),
        mode,
        Some(&obs),
    )?;
    Ok((output, observed.metrics))
}

/// Renders human-readable EXPLAIN output for a native `PlanGraph` within `op`.
pub async fn explain_graph_with_operation(
    op: PlanningOperation,
    origins: OriginMap,
    graph: PlanGraph,
    mode: ExplainMode,
) -> PlanServiceResult<String> {
    Ok(
        explain_graph_with_operation_and_metrics(op, origins, graph, mode)
            .await?
            .0,
    )
}

/// Builds a non-executing explain `BuiltExecutionPlan` directly from an already-compiled
/// `CommandKind::Explain` plan using the same unified renderer as `explain_graph_with_operation`,
/// without re-running analysis, optimization, or external side effects.
pub(crate) async fn build_compiled_explain_execution_plan(
    context: &SessionContext,
    compiled: &CompiledPlan,
    mode: ExplainMode,
    target: PlanRoot,
) -> PlanServiceResult<BuiltExecutionPlan> {
    let state = context.state();
    let (raw_execution_plan, exit_schema, target_output_schema) =
        build_explain_target_execution_plan(
            &compiled.plan,
            compiled.lease(),
            compiled.kernels(),
            &state,
        )
        .await?;
    let text = render_explain_text(
        context,
        compiled,
        target,
        raw_execution_plan,
        exit_schema,
        target_output_schema.as_ref(),
        mode,
        compiled.observations(),
    )?;
    let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
        "plan",
        arrow_schema::DataType::Utf8,
        false,
    )]));
    let batch = RecordBatch::try_new(schema, vec![Arc::new(StringArray::from(vec![text]))])
        .map_err(PlanBackendError::from)?;
    let exec = context.read_batch(batch)?.create_physical_plan().await?;
    Ok(BuiltExecutionPlan {
        plan: exec,
        placement: compiled.plan.root_placement(),
    })
}

pub(crate) fn format_graph_tree(graph: &PlanGraph) -> String {
    format_root_tree(graph, graph.root())
}

fn format_explain_target_tree(graph: &PlanGraph) -> String {
    let target = match graph.root() {
        PlanRoot::Command(command_id) => match graph.command(command_id).map(|c| &c.kind) {
            Some(CommandKind::Explain(explain)) => explain.target,
            _ => graph.root(),
        },
        other => other,
    };
    format_root_tree(graph, target)
}

pub(crate) fn format_root_tree(graph: &PlanGraph, root: PlanRoot) -> String {
    let mut output = String::new();
    match root {
        PlanRoot::Relation(root) => format_relation(graph, root, 0, &mut output),
        PlanRoot::Command(command_id) => format_command(graph, command_id, 0, &mut output),
    }
    output
}

fn format_command(graph: &PlanGraph, command_id: CommandId, depth: usize, output: &mut String) {
    let indent = "  ".repeat(depth);
    let Some(command) = graph.command(command_id) else {
        let _ = writeln!(output, "{indent}Command({})", command_id.0);
        return;
    };
    match &command.kind {
        CommandKind::Noop => {
            let _ = writeln!(output, "{indent}Noop");
        }
        CommandKind::Explain(explain) => {
            let _ = writeln!(output, "{indent}Explain[mode={:?}]", explain.mode);
            match explain.target {
                PlanRoot::Relation(rel) => format_relation(graph, rel, depth + 1, output),
                PlanRoot::Command(child_cmd) => format_command(graph, child_cmd, depth + 1, output),
            }
        }
        CommandKind::Display(DisplayCommand::ShowString(cmd)) => {
            let _ = writeln!(
                output,
                "{indent}ShowString[rows={}, truncate={}, vertical={}]",
                cmd.num_rows, cmd.truncate, cmd.vertical
            );
            format_relation(graph, cmd.input, depth + 1, output);
        }
        CommandKind::Display(DisplayCommand::HtmlString(cmd)) => {
            let _ = writeln!(
                output,
                "{indent}HtmlString[rows={}, truncate={}]",
                cmd.num_rows, cmd.truncate
            );
            format_relation(graph, cmd.input, depth + 1, output);
        }
        CommandKind::Write(WriteCommand::Delete(cmd)) => {
            let _ = writeln!(output, "{indent}Delete[cond={:?}]", cmd.condition);
            format_relation(graph, cmd.target.relation, depth + 1, output);
        }
        CommandKind::Write(WriteCommand::Update(cmd)) => {
            let _ = writeln!(
                output,
                "{indent}Update[cond={:?}, assignments={}]",
                cmd.condition,
                cmd.assignments.len()
            );
            format_relation(graph, cmd.target.relation, depth + 1, output);
        }
        CommandKind::Write(WriteCommand::Merge(cmd)) => {
            let _ = writeln!(output, "{indent}Merge[clauses={}]", cmd.clauses.len());
            format_relation(graph, cmd.target.relation, depth + 1, output);
            format_relation(graph, cmd.source, depth + 1, output);
        }
        CommandKind::Write(cmd) => {
            let _ = writeln!(
                output,
                "{indent}WriteCommand[{:?}]",
                std::mem::discriminant(cmd)
            );
            let mut inputs = Vec::new();
            cmd.push_input_relations(&mut inputs);
            for input in inputs {
                format_relation(graph, input, depth + 1, output);
            }
        }
        CommandKind::Session(cmd) => {
            let _ = writeln!(
                output,
                "{indent}SessionCommand[{:?}]",
                std::mem::discriminant(cmd)
            );
            let mut inputs = Vec::new();
            cmd.push_input_relations(&mut inputs);
            for input in inputs {
                format_relation(graph, input, depth + 1, output);
            }
        }
        CommandKind::Catalog(cmd) => {
            let _ = writeln!(
                output,
                "{indent}CatalogCommand[{:?}]",
                std::mem::discriminant(cmd)
            );
            let mut inputs = Vec::new();
            cmd.push_input_relations(&mut inputs);
            for input in inputs {
                format_relation(graph, input, depth + 1, output);
            }
        }
        CommandKind::Cache(cmd) => {
            let _ = writeln!(
                output,
                "{indent}CacheCommand[{:?}]",
                std::mem::discriminant(cmd)
            );
            let mut inputs = Vec::new();
            cmd.push_input_relations(&mut inputs);
            for input in inputs {
                format_relation(graph, input, depth + 1, output);
            }
        }
        CommandKind::Streaming(cmd) => {
            let _ = writeln!(
                output,
                "{indent}StreamingCommand[{:?}]",
                std::mem::discriminant(cmd)
            );
            let mut inputs = Vec::new();
            cmd.push_input_relations(&mut inputs);
            for input in inputs {
                format_relation(graph, input, depth + 1, output);
            }
        }
        CommandKind::Procedure(cmd) => {
            let _ = writeln!(
                output,
                "{indent}ProcedureCommand[{:?}]",
                std::mem::discriminant(cmd)
            );
        }
        CommandKind::Maintenance(cmd) => {
            let _ = writeln!(
                output,
                "{indent}MaintenanceCommand[{:?}]",
                std::mem::discriminant(cmd)
            );
        }
    }
}

fn format_relation(graph: &PlanGraph, relation_id: RelationId, depth: usize, output: &mut String) {
    let indent = "  ".repeat(depth);
    let Some(relation) = graph.relation(relation_id) else {
        let _ = writeln!(output, "{indent}<invalid relation {}>", relation_id.0);
        return;
    };
    let columns = match &relation.schema {
        Deferred::Ready(schema) => schema
            .attributes
            .iter()
            .map(|attribute| {
                let name = require_symbol(graph.symbols(), attribute.field.name)
                    .unwrap_or_else(|_| "?".to_string());
                format!("{name}#{}", attribute.id.0)
            })
            .collect::<Vec<_>>()
            .join(", "),
        Deferred::Pending(_) => "<pending>".to_string(),
    };
    match &relation.kind {
        RelationKind::Scan(scan) => {
            let source_description = match &scan.source {
                Deferred::Ready(source_id) => match graph.resources().source(*source_id) {
                    Some(source) => {
                        let format = require_symbol(graph.symbols(), source.key.format)
                            .unwrap_or_else(|_| "?".to_string());
                        let identifier = require_symbol(graph.symbols(), source.key.identifier)
                            .unwrap_or_else(|_| "?".to_string());
                        format!("{format}:{identifier}")
                    }
                    None => format!("source#{}", source_id.0),
                },
                Deferred::Pending(_) => "<pending>".to_string(),
            };
            let read_description = match &scan.read {
                Deferred::Ready(read) => format!(
                    "projection={:?}, pushed_filters={}, partitions={}",
                    read.projection,
                    read.pushed_filters.len(),
                    read.partition_count
                ),
                Deferred::Pending(_) => "read=<pending>".to_string(),
            };
            let _ = writeln!(
                output,
                "{indent}Scan[{source_description}, {read_description}] -> [{columns}]"
            );
        }
        RelationKind::Filter(filter) => {
            let _ = writeln!(
                output,
                "{indent}Filter[expr#{}] -> [{columns}]",
                filter.predicate.0
            );
            format_relation(graph, filter.input, depth + 1, output);
        }
        RelationKind::Project(project) => {
            let _ = writeln!(
                output,
                "{indent}Project[items={}] -> [{columns}]",
                project.items.len()
            );
            format_relation(graph, project.input, depth + 1, output);
        }
        RelationKind::SubqueryAlias(alias) => {
            let name =
                require_symbol(graph.symbols(), alias.alias).unwrap_or_else(|_| "?".to_string());
            let _ = writeln!(output, "{indent}SubqueryAlias[{name}] -> [{columns}]");
            format_relation(graph, alias.input, depth + 1, output);
        }
        RelationKind::Empty(empty) => {
            let _ = writeln!(
                output,
                "{indent}Empty[one_row={}] -> [{columns}]",
                empty.produce_one_row
            );
        }
        RelationKind::ExchangeWrite(write) => {
            let _ = writeln!(output, "{indent}ExchangeWrite -> [{columns}]");
            format_relation(graph, write.input, depth + 1, output);
        }
        RelationKind::ExchangeRead(read) => {
            let _ = writeln!(
                output,
                "{indent}ExchangeRead[producer={}] -> [{columns}]",
                read.producer.0
            );
        }
        RelationKind::FragmentInput(input_id) => {
            let _ = writeln!(
                output,
                "{indent}FragmentInput[{}] -> [{columns}]",
                input_id.0
            );
        }
        other => {
            let _ = writeln!(
                output,
                "{indent}{:?} -> [{columns}]",
                std::mem::discriminant(other)
            );
            let mut inputs = Vec::new();
            other.push_inputs(&mut inputs);
            for child in inputs {
                format_relation(graph, child, depth + 1, output);
            }
        }
    }
}
