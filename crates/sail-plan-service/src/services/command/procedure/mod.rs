// SPDX-License-Identifier: Apache-2.0

mod argument;
mod invocation;

use std::path::Path;
use std::sync::Arc;

use datafusion::prelude::SessionContext;
use sail_catalog::manager::CatalogManager;
use sail_common_datafusion::catalog::TableKind;
use sail_common_datafusion::datasource::DataSourceRegistry;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::lakeprocedure::{
    LakeProcedure, LakeProcedureProvider, LakeProcedureResolution,
};
use sail_plan_analyzer::analysis::{ExternalCommandAnalysis, ExternalSchemaDescription};
use sail_plan_backend::arrow::require_symbol;
use sail_plan_core::graph::{
    CommandEffects, CommandId, PlanGraph, ProcedureCommand, ProcedureTarget,
};
use sail_plan_engine::runtime::CommandPrepareResponse;

use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::PlanningOperation;
use crate::services::command::catalog::table::create::normalize_table_location_url;
use crate::services::command::procedure::argument::{BoundProcedureArg, bind_procedure_arguments};
use crate::services::command::procedure::invocation::{
    analyze_lake_procedure, plan_lake_procedure,
};
use crate::services::command::{build_schema_description, name_parts, noop_prepare_response};

pub(super) struct ResolvedLakeProcedure {
    pub catalog: String,
    pub namespace: Vec<String>,
    pub lake_source: String,
    pub provider: Arc<dyn LakeProcedureProvider>,
    pub procedure: LakeProcedure,
}

/// Resolves procedure existence, target, parameter arity, output schema, and execution effects
/// during scheduled source resolution.
pub(crate) async fn resolve(
    op: &mut PlanningOperation,
    graph: &PlanGraph,
    cmd: &ProcedureCommand,
) -> PlanServiceResult<ExternalSchemaDescription> {
    let (resolved, positional, named) = find_procedure_for_command(&op.context, graph, cmd).await?;
    resolved.procedure.validate()?;
    let _ = bind_procedure_arguments(&resolved.procedure, positional, named)?;
    let output_schema = resolved.procedure.schema();
    let effects = CommandEffects {
        session: resolved.procedure.effects.session,
        catalog: resolved.procedure.effects.catalog,
        data: resolved.procedure.effects.data,
        external: resolved.procedure.effects.external,
    };
    build_schema_description(output_schema.as_ref(), None, effects, false)
}

/// Runs scheduled post-input procedure analysis in the authoritative `PlanGraph`, importing any
/// `RelationName` input scan into `executable_inputs` and any `SqlPredicate` expression into
/// `dynamic_expressions` so no child compilation or temporary graph is needed.
pub(crate) async fn analyze(
    op: &mut PlanningOperation,
    graph: &PlanGraph,
    command_id: CommandId,
    _site: u32,
    _scope_id: u32,
    round: u8,
    cmd: &ProcedureCommand,
) -> PlanServiceResult<ExternalCommandAnalysis> {
    let (resolved, positional, named) = find_procedure_for_command(&op.context, graph, cmd).await?;
    analyze_lake_procedure(op, graph, command_id, round, resolved, positional, named).await
}

/// Evaluates analyzed and bound procedure arguments and pins the lazy `LakeProcedureBuilder`
/// inside `op.registry` under `scope_id`.
pub(crate) async fn prepare(
    op: &mut PlanningOperation,
    graph: &PlanGraph,
    command_id: CommandId,
    site: u32,
    scope_id: u32,
    _for_explain: bool,
    cmd: &ProcedureCommand,
) -> PlanServiceResult<CommandPrepareResponse> {
    let (resolved, positional, named) = find_procedure_for_command(&op.context, graph, cmd).await?;
    let builder = plan_lake_procedure(op, graph, command_id, resolved, positional, named).await?;
    op.registry.register_site_builder(scope_id, site, builder);
    Ok(noop_prepare_response())
}

pub(super) fn is_procedure_path(path: &str) -> bool {
    Path::new(path).is_absolute() || path.starts_with('/') || path.contains(":/")
}

async fn find_procedure_for_command(
    context: &SessionContext,
    graph: &PlanGraph,
    command: &ProcedureCommand,
) -> PlanServiceResult<(
    ResolvedLakeProcedure,
    Vec<BoundProcedureArg>,
    Vec<(String, BoundProcedureArg)>,
)> {
    match command {
        ProcedureCommand::CallProcedure(call) => {
            let procedure_parts = name_parts(graph, &call.procedure)?;
            let part_refs: Vec<&str> = procedure_parts.iter().map(String::as_str).collect();
            let (procedure_catalog, procedure_namespace, procedure_leaf) = match part_refs
                .as_slice()
            {
                [namespace, proc_name] => (None, *namespace, *proc_name),
                [catalog, namespace, proc_name] => (Some(*catalog), *namespace, *proc_name),
                _ => {
                    return Err(PlanServiceError::InvalidInput(format!(
                        "procedure name must be <namespace>.<procedure> or <catalog>.<namespace>.<procedure>: {}",
                        procedure_parts.join(".")
                    )));
                }
            };
            let manager = context.extension::<CatalogManager>()?;
            let procedure_catalog = manager.resolve_catalog_reference(procedure_catalog)?;
            let procedure_namespace = vec![procedure_namespace.to_string()];
            let registry = context.extension::<DataSourceRegistry>()?;
            let mut resolved_procedure = None;
            for (lake_source_name, lake_source) in registry.lake_sources()? {
                let Some(provider) = lake_source.procedure_provider() else {
                    continue;
                };
                match provider.resolve_procedure(&procedure_namespace, procedure_leaf) {
                    LakeProcedureResolution::Supported(proc_def) => {
                        resolved_procedure = Some((lake_source_name, provider, proc_def));
                        break;
                    }
                    LakeProcedureResolution::Unsupported { reason } => {
                        return Err(PlanServiceError::Unsupported(reason));
                    }
                    LakeProcedureResolution::Unrecognized => {}
                }
            }
            let Some((lake_source_name, provider, proc_def)) = resolved_procedure else {
                return Err(PlanServiceError::InvalidInput(format!(
                    "Procedure not found: {}",
                    procedure_parts.join(".")
                )));
            };
            let positional = call
                .arguments
                .iter()
                .copied()
                .map(BoundProcedureArg::Expr)
                .collect();
            let mut named = Vec::with_capacity(call.named_arguments.len());
            for &(name_sym, expr_id) in &call.named_arguments {
                let name = require_symbol(graph.symbols(), name_sym)?;
                named.push((name, BoundProcedureArg::Expr(expr_id)));
            }
            Ok((
                ResolvedLakeProcedure {
                    catalog: procedure_catalog.to_string(),
                    namespace: procedure_namespace,
                    lake_source: lake_source_name,
                    provider,
                    procedure: proc_def,
                },
                positional,
                named,
            ))
        }
        ProcedureCommand::CallTableProcedure(call) => {
            let format = require_symbol(graph.symbols(), call.format)?;
            let procedure_name = require_symbol(graph.symbols(), call.procedure)?;
            let parts: Vec<String> = match &call.target {
                ProcedureTarget::Table(name) => name_parts(graph, name)?,
                ProcedureTarget::Path(path_sym) => {
                    let path = require_symbol(graph.symbols(), *path_sym)?;
                    if path.trim().is_empty() {
                        return Err(PlanServiceError::InvalidInput(
                            "table path cannot be empty".to_string(),
                        ));
                    }
                    let url = normalize_table_location_url(&path)?;
                    vec![format.clone(), url]
                }
            };
            let manager = context.extension::<CatalogManager>()?;
            let is_path = matches!(
                parts.as_slice(),
                [source, path] if source.eq_ignore_ascii_case(&format) && is_procedure_path(path)
            );
            let catalog = if is_path {
                manager.resolve_catalog_reference(None)?.to_string()
            } else {
                let status = manager.get_table_or_view(&parts).await?;
                if !matches!(status.kind, TableKind::Table { .. }) {
                    return Err(PlanServiceError::InvalidInput(format!(
                        "Lakehouse procedure '{procedure_name}' requires a table, but '{}' is a view",
                        parts.join(".")
                    )));
                }
                manager
                    .resolve_table_reference_with_default_catalog(
                        &manager.resolve_catalog_reference(None)?,
                        &parts,
                    )?
                    .catalog()
                    .to_string()
            };
            let registry = context.extension::<DataSourceRegistry>()?;
            let provider = registry
                .get_lake_source(&format)?
                .procedure_provider()
                .ok_or_else(|| {
                    PlanServiceError::Unsupported(format!(
                        "Lake source '{format}' does not provide procedures"
                    ))
                })?;
            let proc_def = match provider.get_procedure(&procedure_name) {
                LakeProcedureResolution::Supported(proc_def) => proc_def,
                LakeProcedureResolution::Unsupported { reason } => {
                    return Err(PlanServiceError::Unsupported(reason));
                }
                LakeProcedureResolution::Unrecognized => {
                    return Err(PlanServiceError::InvalidInput(format!(
                        "Procedure not found: {format}.{procedure_name}"
                    )));
                }
            };
            let table_arg = parts
                .iter()
                .map(|part| format!("`{}`", part.replace('`', "``")))
                .collect::<Vec<_>>()
                .join(".");
            let mut named = Vec::with_capacity(call.arguments.len());
            for &(name_sym, expr_id) in &call.arguments {
                let name = require_symbol(graph.symbols(), name_sym)?;
                named.push((name, BoundProcedureArg::Expr(expr_id)));
            }
            Ok((
                ResolvedLakeProcedure {
                    catalog,
                    namespace: vec![format.clone()],
                    lake_source: format,
                    provider,
                    procedure: proc_def,
                },
                vec![BoundProcedureArg::LiteralString(table_arg)],
                named,
            ))
        }
    }
}
