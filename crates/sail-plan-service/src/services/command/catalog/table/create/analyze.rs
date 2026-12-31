// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use sail_plan_analyzer::analysis::ExternalCommandAnalysis;
use sail_plan_backend::arrow::relation_schema_to_arrow;
use sail_plan_backend::kernel::build_datafusion_expression_for_schema;
use sail_plan_core::graph::{
    CommandId, CreateTable, DynamicExpressionRole, PlanGraph, TableContents,
};

use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::PlanningOperation;
use crate::services::command::catalog::table::create::convert_table_definition;
use crate::services::command::write::constraint::validate_resolved_delta_check_expression;
use crate::services::command::write::insert::validate_write_options_before_create;
use crate::services::command::write::is_expression_volatile;

pub(crate) async fn analyze(
    op: &mut PlanningOperation,
    graph: &PlanGraph,
    command_id: CommandId,
    _round: u8,
    cmd: &CreateTable,
) -> PlanServiceResult<ExternalCommandAnalysis> {
    if matches!(cmd.contents, TableContents::Query(_)) {
        let planned_def = convert_table_definition(
            graph,
            &cmd.definition,
            cmd.mode,
            &op.config.default_table_file_format,
        )?;
        let format = planned_def
            .file_format
            .as_deref()
            .unwrap_or(&op.config.default_table_file_format)
            .to_ascii_lowercase();
        let mut pub_options = planned_def.options.clone();
        if planned_def.location.is_some() {
            pub_options.retain(|(k, _)| !k.eq_ignore_ascii_case("path"));
        }
        validate_write_options_before_create(
            &op.context,
            &op.context.state(),
            &op.config,
            &format,
            &planned_def.properties,
            &pub_options,
            planned_def.mode.is_replace(),
        )?;
        return Ok(ExternalCommandAnalysis::done());
    }
    if !matches!(cmd.contents, TableContents::Empty) {
        return Ok(ExternalCommandAnalysis::done());
    }
    let Some(command) = graph.command(command_id) else {
        return Ok(ExternalCommandAnalysis::done());
    };
    if command.dynamic_expressions.is_empty() {
        return Ok(ExternalCommandAnalysis::done());
    }
    let Some(binding) = graph.command_schema_binding(command_id, 0) else {
        return Ok(ExternalCommandAnalysis::done());
    };
    let arrow_schema = Arc::new(relation_schema_to_arrow(
        graph.symbols(),
        graph.data_types(),
        &binding.schema,
    )?);
    for dyn_expr in &command.dynamic_expressions {
        if !matches!(dyn_expr.role, DynamicExpressionRole::CheckConstraint) {
            continue;
        }
        let label = dyn_expr
            .label
            .and_then(|s| graph.symbols().get(s))
            .unwrap_or("");
        let (name, source) = label.split_once('\0').unwrap_or((label, ""));
        if is_expression_volatile(graph, dyn_expr.expression) {
            return Err(PlanServiceError::InvalidInput(format!(
                "[DELTA_NON_DETERMINISTIC_EXPRESSION_IN_CHECK_CONSTRAINT] CHECK constraint `{name}` cannot use a nondeterministic expression"
            )));
        }
        let df_expr = build_datafusion_expression_for_schema(
            graph,
            dyn_expr.expression,
            &arrow_schema,
            Some(&binding.schema),
            op.kernels.as_ref(),
            &op.registry,
        )?
        .ok_or_else(|| {
            PlanServiceError::InvalidInput(format!(
                "[DELTA_INVALID_CHECK_CONSTRAINT_REFERENCES] CHECK constraint `{name}`: failed to build expression"
            ))
        })?;
        if df_expr.is_volatile() {
            return Err(PlanServiceError::InvalidInput(format!(
                "[DELTA_NON_DETERMINISTIC_EXPRESSION_IN_CHECK_CONSTRAINT] CHECK constraint `{name}` cannot use a nondeterministic expression"
            )));
        }
        validate_resolved_delta_check_expression(name, source, &df_expr, &arrow_schema)?;
    }
    Ok(ExternalCommandAnalysis::done())
}
