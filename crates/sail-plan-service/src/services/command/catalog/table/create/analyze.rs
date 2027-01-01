// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use sail_plan_analyzer::analysis::{ExternalCommandAnalysis, ExternalSchemaBinding};
use sail_plan_backend::arrow::{relation_schema_to_arrow, schema_from_arrow};
use sail_plan_backend::kernel::build_datafusion_expression_for_schema;
use sail_plan_core::graph::{
    CommandId, CreateTable, DynamicExpressionRole, PlanGraph, TableContents,
};

use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::PlanningOperation;
use crate::services::command::catalog::table::create::{
    convert_table_definition, plan_service_err_to_retry_validation_error,
};
use crate::services::command::write::constraint::{
    build_analyzed_dynamic_table_exprs_with_input, build_check_constraint_dynamic_expressions,
    validate_resolved_delta_check_expression,
};
use crate::services::command::write::delta_overwrite::has_delta_txn_retry_options;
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
        let from_v1_save = graph
            .command(command_id)
            .and_then(|c| c.site)
            .is_some_and(|site| op.catalog_state.is_save_as_table_v1(site));
        validate_write_options_before_create(
            &op.context,
            &op.context.state(),
            &op.config,
            &format,
            &planned_def.properties,
            &pub_options,
            planned_def.mode.is_replace() && !from_v1_save,
        )?;
        if format == "delta"
            && !planned_def.mode.is_replace()
            && pub_options
                .iter()
                .rev()
                .find(|(k, _)| {
                    k.eq_ignore_ascii_case("dataChange") || k.eq_ignore_ascii_case("data_change")
                })
                .is_some_and(|(_, v)| v.eq_ignore_ascii_case("false"))
        {
            return Err(PlanServiceError::InvalidInput(
                "[DELTA_DATA_CHANGE_FALSE] Cannot create a Delta table with dataChange=false"
                    .to_string(),
            ));
        }
        if from_v1_save
            && let Some(command) = graph.command(command_id)
            && let Some(site_id) = command.site
            && let Some(existing_pre) = op.catalog_state.pre_analyzed_write(site_id)
        {
            let mut pre = (*existing_pre).clone();
            let input_arrow = match &cmd.contents {
                TableContents::Query(q) => graph.relation_schema(q.relation).and_then(|rs| {
                    relation_schema_to_arrow(graph.symbols(), graph.data_types(), rs).ok()
                }),
                _ => None,
            };
            let is_txn_retry = has_delta_txn_retry_options(&pub_options);
            if !pre.deferred_check_constraints.is_empty()
                && command.dynamic_expressions.is_empty()
                && let Some(ref in_schema) = input_arrow
            {
                let mut analysis = ExternalCommandAnalysis::done();
                let portable_schema =
                    schema_from_arrow(&mut analysis.symbols, &mut analysis.data_types, in_schema)?;
                analysis.schema_bindings = Some(vec![ExternalSchemaBinding {
                    schema: portable_schema,
                    qualifier: None,
                    plan_id: None,
                }]);
                let checks = std::mem::take(&mut pre.deferred_check_constraints);
                let in_arc = Arc::new(in_schema.clone());
                match build_check_constraint_dynamic_expressions(
                    op,
                    &in_arc,
                    &checks,
                    0,
                    &mut analysis.symbols,
                ) {
                    Ok(dyn_exprs) => {
                        analysis.dynamic_expressions = dyn_exprs;
                        analysis.needs_reanalysis = true;
                        op.catalog_state
                            .pin_pre_analyzed_write(site_id, Arc::new(pre));
                        return Ok(analysis);
                    }
                    Err(err) if is_txn_retry => {
                        pre.delta_retry_validation_error =
                            Some(plan_service_err_to_retry_validation_error(err));
                        op.catalog_state
                            .pin_pre_analyzed_write(site_id, Arc::new(pre));
                        return Ok(ExternalCommandAnalysis::done());
                    }
                    Err(err) => return Err(err),
                }
            }
            if !command.dynamic_expressions.is_empty() {
                match build_analyzed_dynamic_table_exprs_with_input(
                    op,
                    graph,
                    command_id,
                    0,
                    &pre.partition_columns,
                    input_arrow.as_ref(),
                ) {
                    Ok((generated_pairs, check_constraints, default_expressions)) => {
                        pre.generated_expressions = generated_pairs.into_iter().collect();
                        pre.check_constraints = check_constraints;
                        pre.default_expressions = default_expressions;
                    }
                    Err(err) if is_txn_retry => {
                        pre.delta_retry_validation_error =
                            Some(plan_service_err_to_retry_validation_error(err));
                    }
                    Err(err) => return Err(err),
                }
                op.catalog_state
                    .pin_pre_analyzed_write(site_id, Arc::new(pre));
            }
        }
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
