// SPDX-License-Identifier: Apache-2.0

use std::fmt::Write;
use std::sync::Arc;

use datafusion::physical_plan::displayable;
use datafusion::prelude::SessionContext;
use sail_common::spec;
use sail_plan_backend::arrow::symbol_to_str;
use sail_plan_backend::datafusion::build_execution_plan;
use sail_plan_backend::registry::FunctionKernels;
use sail_plan_core::graph::deferred::Deferred;
use sail_plan_core::graph::id::RelationId;
use sail_plan_core::graph::relation::RelationKind;
use sail_plan_core::graph::{PlanGraph, PlanRoot};

use crate::compile::{analyze_spec, compile_spec};
use crate::config::ServicePlanConfig;
use crate::error::PlanServiceResult;

/// Renders human-readable EXPLAIN output for a unified query plan without executing it.
pub async fn explain_plan(
    ctx: &SessionContext,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    plan: &spec::Plan,
    mode: spec::ExplainMode,
) -> PlanServiceResult<String> {
    let (analyzed, _origins) = analyze_spec(ctx, config, plan).await?;
    let compiled = compile_spec(ctx, config, kernels, plan).await?;
    let state = ctx.state();
    let exec = build_execution_plan(&compiled.admitted, &state).await?;
    let physical_display = displayable(exec.as_ref()).indent(true).to_string();

    let mut out = String::new();
    match mode {
        spec::ExplainMode::Unspecified | spec::ExplainMode::Simple => {
            let _ = writeln!(out, "== Unified Physical Plan ==");
            let _ = write!(out, "{}", format_graph_tree(compiled.admitted.graph()));
            let _ = writeln!(out, "\n== Execution Plan ==");
            let _ = write!(out, "{physical_display}");
        }
        spec::ExplainMode::Codegen => {
            let _ = writeln!(out, "Whole-stage codegen is not supported.\n");
            let _ = writeln!(out, "== Unified Physical Plan ==");
            let _ = write!(out, "{}", format_graph_tree(compiled.admitted.graph()));
            let _ = writeln!(out, "\n== Execution Plan ==");
            let _ = write!(out, "{physical_display}");
        }
        spec::ExplainMode::Extended
        | spec::ExplainMode::Cost
        | spec::ExplainMode::Formatted
        | spec::ExplainMode::Verbose
        | spec::ExplainMode::Analyze => {
            let _ = writeln!(out, "== Analyzed Unified Plan ==");
            let _ = write!(out, "{}", format_graph_tree(analyzed.graph()));
            let _ = writeln!(out, "\n== Optimized Physical Unified Plan ==");
            let _ = write!(out, "{}", format_graph_tree(compiled.admitted.graph()));
            let _ = writeln!(out, "\n== Execution Plan ==");
            let _ = write!(out, "{physical_display}");
        }
    }
    Ok(out)
}

fn format_graph_tree(graph: &PlanGraph) -> String {
    let mut out = String::new();
    match graph.root() {
        PlanRoot::Relation(root) => format_relation(graph, root, 0, &mut out),
        PlanRoot::Command(cid) => {
            let _ = writeln!(out, "Command({})", cid.0);
        }
    }
    out
}

fn format_relation(graph: &PlanGraph, rid: RelationId, depth: usize, out: &mut String) {
    let indent = "  ".repeat(depth);
    let Some(rel) = graph.relation(rid) else {
        let _ = writeln!(out, "{indent}<invalid relation {}>", rid.0);
        return;
    };
    let cols = match &rel.schema {
        Deferred::Ready(s) => s
            .attributes
            .iter()
            .map(|a| {
                let name = symbol_to_str(graph.symbols(), a.field.name)
                    .unwrap_or_else(|_| "?".to_string());
                format!("{name}#{}", a.id.0)
            })
            .collect::<Vec<_>>()
            .join(", "),
        Deferred::Pending(_) => "<pending>".to_string(),
    };
    match &rel.kind {
        RelationKind::Scan(scan) => {
            let src_desc = match &scan.source {
                Deferred::Ready(sid) => match graph.resources().source(*sid) {
                    Some(def) => {
                        let fmt = symbol_to_str(graph.symbols(), def.key.format)
                            .unwrap_or_else(|_| "?".to_string());
                        let id = symbol_to_str(graph.symbols(), def.key.identifier)
                            .unwrap_or_else(|_| "?".to_string());
                        format!("{fmt}:{id}")
                    }
                    None => format!("source#{}", sid.0),
                },
                Deferred::Pending(_) => "<pending>".to_string(),
            };
            let read_desc = match &scan.read {
                Deferred::Ready(read) => format!(
                    "projection={:?}, pushed_filters={}, partitions={}",
                    read.projection,
                    read.pushed_filters.len(),
                    read.partition_count
                ),
                Deferred::Pending(_) => "read=<pending>".to_string(),
            };
            let _ = writeln!(out, "{indent}Scan[{src_desc}, {read_desc}] -> [{cols}]");
        }
        RelationKind::Filter(filter) => {
            let _ = writeln!(
                out,
                "{indent}Filter[expr#{}] -> [{cols}]",
                filter.predicate.0
            );
            format_relation(graph, filter.input, depth + 1, out);
        }
        RelationKind::Project(project) => {
            let _ = writeln!(
                out,
                "{indent}Project[items={}] -> [{cols}]",
                project.items.len()
            );
            format_relation(graph, project.input, depth + 1, out);
        }
        RelationKind::SubqueryAlias(alias) => {
            let name =
                symbol_to_str(graph.symbols(), alias.alias).unwrap_or_else(|_| "?".to_string());
            let _ = writeln!(out, "{indent}SubqueryAlias[{name}] -> [{cols}]");
            format_relation(graph, alias.input, depth + 1, out);
        }
        RelationKind::Empty(empty) => {
            let _ = writeln!(
                out,
                "{indent}Empty[one_row={}] -> [{cols}]",
                empty.produce_one_row
            );
        }
        RelationKind::ExchangeWrite(w) => {
            let _ = writeln!(out, "{indent}ExchangeWrite -> [{cols}]");
            format_relation(graph, w.input, depth + 1, out);
        }
        RelationKind::ExchangeRead(r) => {
            let _ = writeln!(
                out,
                "{indent}ExchangeRead[producer={}] -> [{cols}]",
                r.producer.0
            );
        }
        RelationKind::FragmentInput(fi) => {
            let _ = writeln!(out, "{indent}FragmentInput[{}] -> [{cols}]", fi.0);
        }
    }
}
