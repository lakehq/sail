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
    build_execution_plan_for_optimization, build_explain_target_execution_plan,
    finalize_execution_plan_output,
};
use sail_plan_backend::error::PlanBackendError;
use sail_plan_core::graph::{
    CommandId, CommandKind, Deferred, DmlCommand, ExplainModeCmd, PlanGraph, PlanRoot, RelationId,
    RelationKind,
};

use crate::compile::{
    CompiledPlan, ExplainObservationOptions, PlanningMetrics, compile_observed_with_operation,
};
use crate::diagnostics::OriginMap;
use crate::error::PlanServiceResult;
use crate::execute::{BuiltExecutionPlan, optimize_physical_plan};
use crate::operation::PlanningOperation;

/// Renders human-readable EXPLAIN output and returns external request metrics from a single
/// native `PlanningOperation` without duplicating analysis or executing the plan.
pub async fn explain_graph_with_operation_and_metrics(
    op: PlanningOperation,
    origins: OriginMap,
    graph: PlanGraph,
    mode: ExplainModeCmd,
) -> PlanServiceResult<(String, PlanningMetrics)> {
    let context = op.context.clone();
    let options = match mode {
        ExplainModeCmd::Unspecified | ExplainModeCmd::Simple | ExplainModeCmd::Codegen => {
            ExplainObservationOptions::default()
        }
        ExplainModeCmd::Extended
        | ExplainModeCmd::Cost
        | ExplainModeCmd::Formatted
        | ExplainModeCmd::Analyze => ExplainObservationOptions {
            capture_input: false,
            capture_analyzed: true,
            record_steps: false,
        },
        ExplainModeCmd::Verbose => ExplainObservationOptions {
            capture_input: true,
            capture_analyzed: true,
            record_steps: true,
        },
    };
    let observed =
        compile_observed_with_operation(op, origins, graph, options, format_graph_tree).await?;
    let compiled = observed.compiled;
    let state = context.state();
    let (raw_execution_plan, exit_schema) = build_execution_plan_for_optimization(
        &compiled.plan,
        compiled.lease(),
        compiled.kernels(),
        &state,
    )
    .await?;
    let backend_rule_names: Vec<String> = if matches!(mode, ExplainModeCmd::Verbose) {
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
        compiled.output_schema().as_ref(),
        execution_plan,
        exit_schema.as_deref(),
    )?;
    let physical_display = displayable(execution_plan.as_ref())
        .indent(true)
        .to_string();

    let mut output = String::new();
    match mode {
        ExplainModeCmd::Unspecified | ExplainModeCmd::Simple => {
            let _ = writeln!(output, "== Unified Physical Plan ==");
            let _ = write!(output, "{}", format_graph_tree(compiled.graph()));
            let _ = writeln!(output, "\n== Execution Plan ==");
            let _ = write!(output, "{physical_display}");
        }
        ExplainModeCmd::Codegen => {
            let _ = writeln!(output, "Whole-stage codegen is not supported.\n");
            let _ = writeln!(output, "== Unified Physical Plan ==");
            let _ = write!(output, "{}", format_graph_tree(compiled.graph()));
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
        ExplainModeCmd::Extended
        | ExplainModeCmd::Cost
        | ExplainModeCmd::Formatted
        | ExplainModeCmd::Analyze => {
            let analyzed_display = observed
                .analyzed_graph
                .unwrap_or_else(|| format_graph_tree(compiled.graph()));
            let _ = writeln!(output, "== Analyzed Unified Plan ==");
            let _ = write!(output, "{analyzed_display}");
            let _ = writeln!(output, "\n== Optimized Physical Unified Plan ==");
            let _ = write!(output, "{}", format_graph_tree(compiled.graph()));
            let _ = writeln!(output, "\n== Execution Plan ==");
            let _ = write!(output, "{physical_display}");
        }
        ExplainModeCmd::Verbose => {
            if let Some(input_display) = observed.input_graph {
                let _ = writeln!(output, "== Input Unified Plan ==");
                let _ = write!(output, "{input_display}");
            }
            let _ = writeln!(output, "\n== Planning Steps ==");
            for (step, rendered) in &observed.steps {
                let _ = writeln!(output, "-- {} (scope={}) --", step.rule, step.scope.0);
                let _ = write!(output, "{rendered}");
            }
            let analyzed_display = observed
                .analyzed_graph
                .unwrap_or_else(|| format_graph_tree(compiled.graph()));
            let _ = writeln!(output, "\n== Analyzed Unified Plan ==");
            let _ = write!(output, "{analyzed_display}");
            let _ = writeln!(output, "\n== Optimized Physical Unified Plan ==");
            let _ = write!(output, "{}", format_graph_tree(compiled.graph()));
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
    Ok((output, observed.metrics))
}

/// Renders human-readable EXPLAIN output for a native `PlanGraph` within `op`.
pub async fn explain_graph_with_operation(
    op: PlanningOperation,
    origins: OriginMap,
    graph: PlanGraph,
    mode: ExplainModeCmd,
) -> PlanServiceResult<String> {
    Ok(
        explain_graph_with_operation_and_metrics(op, origins, graph, mode)
            .await?
            .0,
    )
}

/// Builds a non-executing explain `BuiltExecutionPlan` directly from an already-compiled
/// `CommandKind::Explain` plan without re-running analysis, optimization, or external side
/// effects.
pub(crate) async fn build_compiled_explain_execution_plan(
    context: &SessionContext,
    compiled: &CompiledPlan,
    mode: ExplainModeCmd,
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
    let execution_plan = optimize_physical_plan(raw_execution_plan, &state)?;
    let execution_plan = finalize_execution_plan_output(
        &compiled.plan,
        target_output_schema.as_ref(),
        execution_plan,
        exit_schema.as_deref(),
    )?;
    let physical_display = displayable(execution_plan.as_ref())
        .indent(true)
        .to_string();
    let target_tree = format_root_tree(compiled.graph(), target);
    let mut text = String::new();
    match mode {
        ExplainModeCmd::Unspecified | ExplainModeCmd::Simple => {
            let _ = writeln!(text, "== Unified Physical Plan ==");
            let _ = write!(text, "{target_tree}");
            let _ = writeln!(text, "\n== Execution Plan ==");
            let _ = write!(text, "{physical_display}");
        }
        ExplainModeCmd::Codegen => {
            let _ = writeln!(text, "Whole-stage codegen is not supported.\n");
            let _ = writeln!(text, "== Unified Physical Plan ==");
            let _ = write!(text, "{target_tree}");
            let _ = writeln!(text, "\n== Execution Plan ==");
            let _ = write!(text, "{physical_display}");
            if let Ok(service) = context.extension::<JobService>() {
                let distributed = match service.runner().explain(Arc::clone(&execution_plan)) {
                    Ok(plan) => plan,
                    Err(err) => format!("Distributed plan error: {err}"),
                };
                let _ = writeln!(text, "\n== Distributed Plan ==");
                let _ = write!(text, "{distributed}");
            }
        }
        ExplainModeCmd::Extended
        | ExplainModeCmd::Cost
        | ExplainModeCmd::Formatted
        | ExplainModeCmd::Analyze
        | ExplainModeCmd::Verbose => {
            let _ = writeln!(text, "== Optimized Physical Unified Plan ==");
            let _ = write!(text, "{target_tree}");
            let _ = writeln!(text, "\n== Execution Plan ==");
            let _ = write!(text, "{physical_display}");
        }
    }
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

fn format_root_tree(graph: &PlanGraph, root: PlanRoot) -> String {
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
        CommandKind::Explain { mode, target } => {
            let _ = writeln!(output, "{indent}Explain[mode={mode:?}]");
            match *target {
                PlanRoot::Relation(rel) => format_relation(graph, rel, depth + 1, output),
                PlanRoot::Command(child_cmd) => format_command(graph, child_cmd, depth + 1, output),
            }
        }
        CommandKind::ShowString {
            input,
            num_rows,
            truncate,
            vertical,
        } => {
            let _ = writeln!(
                output,
                "{indent}ShowString[rows={num_rows}, truncate={truncate}, vertical={vertical}]"
            );
            format_relation(graph, *input, depth + 1, output);
        }
        CommandKind::HtmlString {
            input,
            num_rows,
            truncate,
        } => {
            let _ = writeln!(
                output,
                "{indent}HtmlString[rows={num_rows}, truncate={truncate}]"
            );
            format_relation(graph, *input, depth + 1, output);
        }
        CommandKind::Dml(DmlCommand::Delete {
            target, condition, ..
        }) => {
            let _ = writeln!(output, "{indent}DmlDelete[cond={condition:?}]");
            format_relation(graph, *target, depth + 1, output);
        }
        CommandKind::Dml(DmlCommand::Update {
            target,
            condition,
            assignments,
            ..
        }) => {
            let _ = writeln!(
                output,
                "{indent}DmlUpdate[cond={condition:?}, assignments={}]",
                assignments.len()
            );
            format_relation(graph, *target, depth + 1, output);
        }
        CommandKind::Dml(DmlCommand::Merge {
            target,
            source,
            clauses,
            ..
        }) => {
            let _ = writeln!(output, "{indent}DmlMerge[clauses={}]", clauses.len());
            format_relation(graph, *target, depth + 1, output);
            format_relation(graph, *source, depth + 1, output);
        }
        CommandKind::Dml(DmlCommand::ScopedExpressions { target, source, .. }) => {
            let _ = writeln!(output, "{indent}DmlScopedExpressions");
            format_relation(graph, *target, depth + 1, output);
            if let Some(src) = source {
                format_relation(graph, *src, depth + 1, output);
            }
        }
        CommandKind::Session(cmd) => {
            let _ = writeln!(
                output,
                "{indent}SessionCommand[{:?}]",
                std::mem::discriminant(cmd)
            );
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
            let mut inputs = Vec::new();
            cmd.push_input_relations(&mut inputs);
            for input in inputs {
                format_relation(graph, input, depth + 1, output);
            }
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
