// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use sail_catalog::command;
use sail_catalog::manager::CatalogManager;
use sail_catalog::provider::{CreateViewColumnOptions, CreateViewOptions};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_plan_backend::arrow::relation_schema_to_arrow;
use sail_plan_backend::registry::PinnedPlanBuilder;
use sail_plan_core::graph::{
    CommandEffects, CreateTemporaryView, CreateView, PlanGraph, SiteId, ViewColumnDefinition,
};
use sail_plan_engine::runtime::CommandPrepareResponse;

use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::PlanningOperation;
use crate::services::command::catalog::catalog_builder;
use crate::services::command::catalog::view::exec::{CreateTempViewBuilder, PlannedViewColumn};
use crate::services::command::{
    command_options, name_parts, noop_prepare_response, optional_symbol_string, symbol_string,
};

pub(crate) fn prepare_create_view(
    op: &mut PlanningOperation,
    graph: &PlanGraph,
    site: u32,
    scope_id: u32,
    c: &CreateView,
) -> PlanServiceResult<CommandPrepareResponse> {
    let relation_schema = graph.relation_schema(c.input).ok_or_else(|| {
        PlanServiceError::InvalidInput("CREATE VIEW query schema not ready".to_string())
    })?;
    let arrow_schema =
        relation_schema_to_arrow(graph.symbols(), graph.data_types(), relation_schema)?;
    let view_cols = if let Some(cols) = c.columns.as_ref() {
        let field_count = arrow_schema.fields().len();
        if cols.len() != field_count {
            return Err(PlanServiceError::InvalidInput(format!(
                "CREATE VIEW column list has {} columns, but the query produces {} columns",
                cols.len(),
                field_count
            )));
        }
        cols.iter()
            .zip(arrow_schema.fields().iter())
            .map(|(col, field)| {
                Ok(CreateViewColumnOptions {
                    name: symbol_string(graph, col.name)?,
                    data_type: field.data_type().clone(),
                    nullable: field.is_nullable(),
                    comment: optional_symbol_string(graph, col.comment)?,
                })
            })
            .collect::<PlanServiceResult<Vec<_>>>()?
    } else {
        arrow_schema
            .fields()
            .iter()
            .map(|field| CreateViewColumnOptions {
                name: field.name().clone(),
                data_type: field.data_type().clone(),
                nullable: field.is_nullable(),
                comment: None,
            })
            .collect()
    };
    let raw_view = name_parts(graph, &c.view)?;
    let resolution_context = op.eval_context.view_resolution_context().or_else(|| {
        op.context
            .extension::<CatalogManager>()
            .ok()
            .and_then(|manager| manager.view_resolution_context().ok())
    });
    let qualified_view = if let Some(ctx) = resolution_context.as_ref()
        && let Ok(manager) = op.context.extension::<CatalogManager>()
    {
        manager
            .resolve_view_dependency(ctx, &raw_view)
            .unwrap_or_else(|_| {
                op.eval_context
                    .qualify_object_name(&raw_view)
                    .unwrap_or(raw_view)
            })
    } else {
        op.eval_context
            .qualify_object_name(&raw_view)
            .unwrap_or(raw_view)
    };
    if c.replace && op.catalog_state.has_resolved_view(&qualified_view) {
        return Err(PlanServiceError::InvalidInput(format!(
            "Recursive cycle in view detected: {}",
            qualified_view.join(".")
        )));
    }
    let (_, _, builder) = catalog_builder(
        &op.context,
        command::CatalogCommand::CreateView {
            view: qualified_view,
            options: CreateViewOptions {
                resolution_context,
                definition: symbol_string(graph, c.definition_sql)?,
                columns: view_cols,
                if_not_exists: c.if_not_exists,
                replace: c.replace,
                comment: optional_symbol_string(graph, c.comment)?,
                properties: command_options(graph, &c.properties)?,
            },
        },
        CommandEffects::catalog_only(),
    )?;
    op.registry.register_site_builder(scope_id, site, builder);
    Ok(noop_prepare_response())
}

pub(crate) fn prepare_create_temp_view(
    op: &mut PlanningOperation,
    graph: &PlanGraph,
    site: u32,
    scope_id: u32,
    c: &CreateTemporaryView,
) -> PlanServiceResult<CommandPrepareResponse> {
    let relation_schema = graph.relation_schema(c.input).ok_or_else(|| {
        PlanServiceError::InvalidInput("CREATE TEMPORARY VIEW query schema not ready".to_string())
    })?;
    let orig_schema = Arc::new(relation_schema_to_arrow(
        graph.symbols(),
        graph.data_types(),
        relation_schema,
    )?);
    let capture = op
        .catalog_state
        .pending_temp_view(SiteId(site))
        .cloned()
        .ok_or_else(|| {
            PlanServiceError::InvalidInput(format!(
                "missing captured temporary view definition for site {site}"
            ))
        })?;
    let view_columns = c
        .columns
        .as_ref()
        .map(|cols| {
            cols.iter()
                .map(|col: &ViewColumnDefinition| {
                    Ok(PlannedViewColumn {
                        name: symbol_string(graph, col.name)?,
                        comment: optional_symbol_string(graph, col.comment)?,
                    })
                })
                .collect::<PlanServiceResult<Vec<_>>>()
        })
        .transpose()?;
    let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(CreateTempViewBuilder {
        view_name: symbol_string(graph, c.view)?,
        is_global: c.is_global,
        columns: view_columns,
        if_not_exists: c.if_not_exists,
        replace: c.replace,
        comment: optional_symbol_string(graph, c.comment)?,
        properties: command_options(graph, &c.properties)?,
        orig_schema,
        stored_view: capture.stored_view,
        captured_sources: capture.captured_sources,
        source: capture.source,
    });
    op.registry.register_site_builder(scope_id, site, builder);
    Ok(noop_prepare_response())
}
