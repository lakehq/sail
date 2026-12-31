// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use async_trait::async_trait;
use datafusion::execution::SessionState;
use datafusion::physical_plan::ExecutionPlan;
use sail_common_datafusion::lakesource::{LakeSource, PhysicalDeleteRequest, WriteOutputKind};
use sail_common_datafusion::logical_expr::ExprWithSource;
use sail_plan_analyzer::analysis::{ExternalCommandAnalysis, ExternalSchemaDescription};
use sail_plan_backend::arrow::relation_schema_to_arrow;
use sail_plan_backend::error::PlanBackendResult;
use sail_plan_backend::finalize::{
    finalize_provider_execution_plan, without_datafusion_optimizers,
};
use sail_plan_backend::registry::PinnedPlanBuilder;
use sail_plan_core::graph::{CommandEffects, Delete, PlanGraph};
use sail_plan_engine::runtime::CommandPrepareResponse;

use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::{PlanningOperation, WriteTargetHandle};
use crate::services::command::write::assignment::build_write_expression;
use crate::services::command::write::is_expression_volatile;
use crate::services::command::write::target::resolve_row_level_target;
use crate::services::command::write::truncate::wrap_empty_barrier;
use crate::services::command::{
    build_schema_description, name_parts, noop_prepare_response, optional_symbol_string,
};

pub(crate) async fn resolve(
    op: &mut PlanningOperation,
    graph: &PlanGraph,
    site: u32,
    cmd: &Delete,
) -> PlanServiceResult<ExternalSchemaDescription> {
    let table_parts = name_parts(graph, &cmd.target.name)?;
    let resolved = resolve_row_level_target(
        &op.context,
        &op.config,
        &table_parts,
        Some(&mut op.catalog_state),
    )
    .await?;
    let output_schema = resolved
        .lake_source
        .write_output_schema(WriteOutputKind::Delete);
    op.catalog_state
        .pin_write_target(WriteTargetHandle(site), Arc::new(resolved));
    let mut desc = build_schema_description(
        output_schema.as_ref(),
        None,
        CommandEffects::data_only(),
        false,
    )?;
    desc.executable_inputs = Some(Vec::new());
    Ok(desc)
}

pub(crate) async fn analyze(
    op: &mut PlanningOperation,
    graph: &PlanGraph,
    site: u32,
    cmd: &Delete,
) -> PlanServiceResult<ExternalCommandAnalysis> {
    let _ = build_physical_delete_request(op, graph, site, cmd)?;
    Ok(ExternalCommandAnalysis::done())
}

pub(crate) async fn prepare(
    op: &mut PlanningOperation,
    graph: &PlanGraph,
    site: u32,
    scope_id: u32,
    cmd: &Delete,
) -> PlanServiceResult<CommandPrepareResponse> {
    let (lake_source, request) = build_physical_delete_request(op, graph, site, cmd)?;
    let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(PhysicalDeleteBuilder {
        lake_source,
        request,
        empty_output: false,
    });
    op.registry.register_site_builder(scope_id, site, builder);
    Ok(noop_prepare_response())
}

pub(crate) struct PhysicalDeleteBuilder {
    pub lake_source: Arc<dyn LakeSource>,
    pub request: PhysicalDeleteRequest,
    pub empty_output: bool,
}

#[async_trait]
impl PinnedPlanBuilder for PhysicalDeleteBuilder {
    async fn build(
        &self,
        _inputs: Vec<Arc<dyn ExecutionPlan>>,
        state: &SessionState,
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
        let no_opt_state = without_datafusion_optimizers(state);
        let plan = self
            .lake_source
            .plan_physical_delete(&no_opt_state, self.request.clone())
            .await?;
        let plan = finalize_provider_execution_plan(plan, state.config_options().as_ref())?;
        if self.empty_output {
            Ok(wrap_empty_barrier(plan))
        } else {
            Ok(plan)
        }
    }
}

fn build_physical_delete_request(
    op: &PlanningOperation,
    graph: &PlanGraph,
    site: u32,
    cmd: &Delete,
) -> PlanServiceResult<(Arc<dyn LakeSource>, PhysicalDeleteRequest)> {
    let resolved = op
        .catalog_state
        .write_target(WriteTargetHandle(site))
        .cloned()
        .ok_or_else(|| {
            PlanServiceError::InvalidInput(format!("missing pinned write target for site {site}"))
        })?;
    let table_parts = name_parts(graph, &cmd.target.name)?;
    let table_alias_str = optional_symbol_string(graph, cmd.target.alias)?;
    let cond_source_str = optional_symbol_string(graph, cmd.condition_source)?;
    let target_rel_schema = graph.relation_schema(cmd.target.relation).ok_or_else(|| {
        PlanServiceError::InvalidInput("missing target relation schema for DELETE".to_string())
    })?;
    let target_arrow_schema = Arc::new(relation_schema_to_arrow(
        graph.symbols(),
        graph.data_types(),
        target_rel_schema,
    )?);
    let outer_qual = table_alias_str
        .as_deref()
        .or_else(|| table_parts.last().map(String::as_str));
    let df_condition = match cmd.condition {
        Some(cond_id) => {
            if is_expression_volatile(graph, cond_id) {
                return Err(PlanServiceError::InvalidInput(
                    "Non-deterministic expressions are not allowed in DELETE conditions"
                        .to_string(),
                ));
            }
            let expr = build_write_expression(
                op,
                graph,
                cond_id,
                &target_arrow_schema,
                target_rel_schema,
                outer_qual,
            )?;
            if expr.is_volatile() {
                return Err(PlanServiceError::InvalidInput(
                    "Non-deterministic expressions are not allowed in DELETE conditions"
                        .to_string(),
                ));
            }
            Some(ExprWithSource::new(expr, cond_source_str))
        }
        None => None,
    };
    Ok((
        Arc::clone(&resolved.lake_source),
        PhysicalDeleteRequest {
            source_info: resolved.source_info.clone(),
            target: resolved.target.clone(),
            table_alias: table_alias_str,
            condition: df_condition,
            case_sensitive: op.config.case_sensitive,
        },
    ))
}
