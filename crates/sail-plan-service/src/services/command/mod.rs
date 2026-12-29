// SPDX-License-Identifier: Apache-2.0

pub(crate) mod cache;
pub(crate) mod catalog;
pub(crate) mod maintenance;
pub(crate) mod procedure;
pub(crate) mod session;
pub(crate) mod streaming;
pub(crate) mod write;

use std::sync::Arc;

use sail_plan_analyzer::analysis::{
    CommandResolutionAction, ExternalCommandAnalysis, ExternalSchemaBinding,
    ExternalSchemaDescription,
};
use sail_plan_backend::arrow::{require_symbol, schema_from_arrow};
use sail_plan_core::graph::{
    ColumnPath, CommandEffects, CommandId, CommandKind, CommandOption, CommandResultContract,
    ObjectName, PlanGraph, PlanRoot, SymbolId, SymbolTable,
};
use sail_plan_engine::runtime::{
    CommandAnalysisRequest, CommandPrepareRequest, CommandPrepareResponse,
};

use crate::diagnostics::OriginMap;
use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::PlanningOperation;

/// Hierarchical family dispatch for host command resolution (`SourceLookupSyntax::Command`).
pub(crate) async fn resolve(
    op: &mut PlanningOperation,
    graph: &PlanGraph,
    origins: &mut OriginMap,
    command_id: CommandId,
    scope_id: u32,
) -> PlanServiceResult<ExternalSchemaDescription> {
    let command = graph.command(command_id).ok_or_else(|| {
        PlanServiceError::InvalidInput(format!("missing command node {}", command_id.0))
    })?;
    let site = command
        .site()
        .ok_or_else(|| PlanServiceError::InvalidInput("command missing site id".to_string()))?
        .0;

    match &command.kind {
        CommandKind::Catalog(cmd) => {
            catalog::resolve(op, graph, origins, command_id, site, scope_id, cmd).await
        }
        CommandKind::Write(cmd) => write::resolve(op, graph, command_id, site, scope_id, cmd).await,
        CommandKind::Maintenance(cmd) => maintenance::resolve(cmd),
        CommandKind::Cache(cmd) => cache::resolve(cmd),
        CommandKind::Session(cmd) => session::resolve(op, graph, site, scope_id, cmd),
        CommandKind::Procedure(cmd) => procedure::resolve(op, graph, cmd).await,
        CommandKind::Streaming(cmd) => streaming::resolve(op, graph, site, scope_id, cmd).await,
        CommandKind::Display(_) | CommandKind::Explain(_) | CommandKind::Noop => {
            Err(PlanServiceError::InvalidInput(
                "unexpected source lookup for non-site command".to_string(),
            ))
        }
    }
}

/// Hierarchical family dispatch for scheduled post-input command semantic analysis
/// (`RequestPayload::AnalyzeCommand`), invoked inside the authoritative `PlanGraph` schedule
/// before optimization and physical planning.
pub(crate) async fn analyze(
    op: &mut PlanningOperation,
    scope_id: u32,
    request: &CommandAnalysisRequest,
) -> PlanServiceResult<ExternalCommandAnalysis> {
    let graph = request.command_fragment.as_ref();
    let PlanRoot::Command(command_id) = graph.root() else {
        return Err(PlanServiceError::InvalidInput(
            "command analysis fragment is missing command root".to_string(),
        ));
    };
    let command = graph.command(command_id).ok_or_else(|| {
        PlanServiceError::InvalidInput(format!(
            "missing command node {} in analysis fragment",
            command_id.0
        ))
    })?;
    let site = request.site.0;
    let round = request.round;

    match &command.kind {
        CommandKind::Catalog(cmd) => {
            catalog::analyze(op, graph, command_id, site, scope_id, round, cmd).await
        }
        CommandKind::Write(cmd) => {
            write::analyze(op, graph, command_id, site, scope_id, round, cmd).await
        }
        CommandKind::Procedure(cmd) => {
            procedure::analyze(op, graph, command_id, site, scope_id, round, cmd).await
        }
        CommandKind::Maintenance(_)
        | CommandKind::Cache(_)
        | CommandKind::Session(_)
        | CommandKind::Streaming(_)
        | CommandKind::Display(_)
        | CommandKind::Explain(_)
        | CommandKind::Noop => Ok(ExternalCommandAnalysis::done()),
    }
}

/// Hierarchical family dispatch for scheduled host command resource preparation
/// (`RequestPayload::PrepareCommand`), invoked after analysis, optimization, and column binding.
pub(crate) async fn prepare(
    op: &mut PlanningOperation,
    scope_id: u32,
    request: &CommandPrepareRequest,
) -> PlanServiceResult<CommandPrepareResponse> {
    let graph = request.command_fragment.as_ref();
    let PlanRoot::Command(command_id) = graph.root() else {
        return Err(PlanServiceError::InvalidInput(
            "command prepare fragment is missing command root".to_string(),
        ));
    };
    let command = graph.command(command_id).ok_or_else(|| {
        PlanServiceError::InvalidInput(format!(
            "missing command node {} in prepare fragment",
            command_id.0
        ))
    })?;
    let site = request.site.0;
    let for_explain = request.for_explain;

    let mut response = match &command.kind {
        CommandKind::Catalog(cmd) => {
            catalog::prepare(op, graph, command_id, site, scope_id, for_explain, cmd).await?
        }
        CommandKind::Write(cmd) => {
            write::prepare(op, graph, command_id, site, scope_id, for_explain, cmd).await?
        }
        CommandKind::Procedure(cmd) => {
            procedure::prepare(op, graph, command_id, site, scope_id, for_explain, cmd).await?
        }
        CommandKind::Session(_)
        | CommandKind::Streaming(_)
        | CommandKind::Maintenance(_)
        | CommandKind::Cache(_)
        | CommandKind::Display(_)
        | CommandKind::Explain(_)
        | CommandKind::Noop => noop_prepare_response(),
    };
    if response.requires_driver_handle.is_none() {
        response.requires_driver_handle = op
            .registry
            .site_builder(site)
            .map(|builder| builder.requires_driver_handle());
    }
    Ok(response)
}

pub(crate) fn noop_prepare_response() -> CommandPrepareResponse {
    CommandPrepareResponse {
        requires_driver_handle: None,
    }
}

pub(crate) fn symbol_string(graph: &PlanGraph, sym: SymbolId) -> PlanServiceResult<String> {
    Ok(require_symbol(graph.symbols(), sym)?)
}

pub(crate) fn optional_symbol_string(
    graph: &PlanGraph,
    sym: Option<SymbolId>,
) -> PlanServiceResult<Option<String>> {
    sym.map(|s| symbol_string(graph, s)).transpose()
}

pub(crate) fn symbol_strings(
    graph: &PlanGraph,
    syms: &[SymbolId],
) -> PlanServiceResult<Vec<String>> {
    syms.iter().map(|&s| symbol_string(graph, s)).collect()
}

pub(crate) fn name_parts(graph: &PlanGraph, name: &ObjectName) -> PlanServiceResult<Vec<String>> {
    symbol_strings(graph, name.parts())
}

pub(crate) fn optional_name_parts(
    graph: &PlanGraph,
    name: Option<&ObjectName>,
) -> PlanServiceResult<Vec<String>> {
    match name {
        Some(n) => name_parts(graph, n),
        None => Ok(Vec::new()),
    }
}

pub(crate) fn column_path_parts(
    graph: &PlanGraph,
    path: &ColumnPath,
) -> PlanServiceResult<Vec<String>> {
    symbol_strings(graph, path.parts())
}

pub(crate) fn command_options(
    graph: &PlanGraph,
    opts: &[CommandOption],
) -> PlanServiceResult<Vec<(String, String)>> {
    opts.iter()
        .map(|opt| {
            Ok((
                symbol_string(graph, opt.key)?,
                symbol_string(graph, opt.value)?,
            ))
        })
        .collect()
}

pub(crate) fn bool_result_schema() -> Arc<arrow_schema::Schema> {
    Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
        "value",
        arrow_schema::DataType::Boolean,
        false,
    )]))
}

pub(crate) fn build_schema_description(
    arrow_schema: &arrow_schema::Schema,
    expression_target_arrow: Option<&arrow_schema::Schema>,
    effects: CommandEffects,
    requires_driver_handle: bool,
) -> PlanServiceResult<ExternalSchemaDescription> {
    build_schema_description_with_contract(
        arrow_schema,
        None,
        expression_target_arrow,
        effects,
        requires_driver_handle,
    )
}

pub(crate) fn build_schema_description_with_contract(
    arrow_schema: &arrow_schema::Schema,
    result: Option<CommandResultContract>,
    expression_target_arrow: Option<&arrow_schema::Schema>,
    effects: CommandEffects,
    requires_driver_handle: bool,
) -> PlanServiceResult<ExternalSchemaDescription> {
    let mut symbols = SymbolTable::new();
    let mut data_types = Vec::new();
    let schema = schema_from_arrow(&mut symbols, &mut data_types, arrow_schema)?;
    let mut schema_bindings = Vec::new();
    if let Some(target) = expression_target_arrow {
        let target_schema = schema_from_arrow(&mut symbols, &mut data_types, target)?;
        schema_bindings.push(ExternalSchemaBinding {
            schema: target_schema,
            qualifier: None,
            plan_id: None,
        });
    }
    Ok(ExternalSchemaDescription {
        symbols,
        data_types,
        schema,
        result,
        schema_bindings,
        dynamic_expressions: Vec::new(),
        insert_mode_override: None,
        defer_command_expressions: false,
        insert_defaults: None,
        action: CommandResolutionAction::Keep,
        effects,
        skipped: false,
        executable_inputs: None,
        requires_driver_handle,
        physical_requirements: None,
    })
}
