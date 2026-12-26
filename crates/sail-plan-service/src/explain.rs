// SPDX-License-Identifier: Apache-2.0

use std::fmt::Write;
use std::sync::Arc;

use datafusion::physical_plan::displayable;
use datafusion::prelude::SessionContext;
use sail_common::spec;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::session::job::JobService;
use sail_plan_backend::arrow::require_symbol;
use sail_plan_backend::datafusion::{
    build_execution_plan_for_optimization, finalize_execution_plan_output,
};
use sail_plan_backend::registry::FunctionKernels;
use sail_plan_core::graph::{Deferred, PlanGraph, PlanRoot, RelationId, RelationKind};

use crate::compile::{analyze_spec_with_operation, compile_spec_with_operation};
use crate::config::ServicePlanConfig;
use crate::error::PlanServiceResult;
use crate::execute::optimize_physical_plan;
use crate::operation::PlanningOperation;

/// Renders human-readable EXPLAIN output for a unified query plan within a single
/// `PlanningOperation` snapshot without executing the plan.
pub async fn explain_plan_with_operation(
    op: PlanningOperation,
    plan: &spec::Plan,
    mode: spec::ExplainMode,
) -> PlanServiceResult<String> {
    let context = op.context.clone();
    let mut analyze_op = op.child();
    let (analyzed, _origins) = analyze_spec_with_operation(&mut analyze_op, plan).await?;
    drop(analyze_op);
    let compiled = compile_spec_with_operation(op, plan).await?;
    let state = context.state();
    let (execution_plan, exit_schema) = build_execution_plan_for_optimization(
        &compiled.plan,
        compiled.lease(),
        compiled.kernels(),
        &state,
    )
    .await?;
    let execution_plan = optimize_physical_plan(execution_plan, &state)?;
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
        spec::ExplainMode::Unspecified | spec::ExplainMode::Simple => {
            let _ = writeln!(output, "== Unified Physical Plan ==");
            let _ = write!(output, "{}", format_graph_tree(compiled.graph()));
            let _ = writeln!(output, "\n== Execution Plan ==");
            let _ = write!(output, "{physical_display}");
        }
        spec::ExplainMode::Codegen => {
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
        spec::ExplainMode::Extended
        | spec::ExplainMode::Cost
        | spec::ExplainMode::Formatted
        | spec::ExplainMode::Verbose
        | spec::ExplainMode::Analyze => {
            let _ = writeln!(output, "== Analyzed Unified Plan ==");
            let _ = write!(output, "{}", format_graph_tree(analyzed.graph()));
            let _ = writeln!(output, "\n== Optimized Physical Unified Plan ==");
            let _ = write!(output, "{}", format_graph_tree(compiled.graph()));
            let _ = writeln!(output, "\n== Execution Plan ==");
            let _ = write!(output, "{physical_display}");
        }
    }
    Ok(output)
}

/// Renders human-readable EXPLAIN output for a unified query plan without executing it.
pub async fn explain_plan(
    context: &SessionContext,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    plan: &spec::Plan,
    mode: spec::ExplainMode,
) -> PlanServiceResult<String> {
    let op = PlanningOperation::new(context, config, kernels);
    explain_plan_with_operation(op, plan, mode).await
}

fn format_graph_tree(graph: &PlanGraph) -> String {
    let mut output = String::new();
    match graph.root() {
        PlanRoot::Relation(root) => format_relation(graph, root, 0, &mut output),
        PlanRoot::Command(command_id) => {
            let _ = writeln!(output, "Command({})", command_id.0);
        }
    }
    output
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
