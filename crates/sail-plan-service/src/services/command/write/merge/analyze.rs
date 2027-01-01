// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::datatypes::Field;
use arrow_schema::Schema;
use datafusion_expr::Expr;
use sail_plan_analyzer::analysis::{ExternalCommandAnalysis, ExternalDynamicExpression};
use sail_plan_backend::arrow::{relation_schema_to_arrow, schema_from_arrow};
use sail_plan_backend::error::PlanBackendError;
use sail_plan_core::graph::{
    CommandId, DynamicExpressionRole, DynamicExpressionStatus, ExpressionScope,
    ExpressionUseContext, Merge, PlanGraph, RelationSchema,
};

use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::{PlanningOperation, WriteTargetHandle};
use crate::services::command::write::assignment::build_write_expression;
use crate::services::command::write::evolution::{
    MergeEvolutionTargetContext, finalize_evolved_merge_target_schema, plan_merge_evolution_steps,
};
use crate::services::command::write::merge::prepare::prepare_merge_builder;
use crate::services::command::{name_parts, optional_symbol_string};

/// Runs scheduled post-input MERGE semantic analysis directly in the authoritative `PlanGraph`:
/// - For schema-evolving targets, schedules schema-evolution proposal expressions via
///   `Command.dynamic_expressions` (reading `graph.relation_schema(cmd.source)` with zero child
///   operations), computes the evolved target schema, and updates the target relation schema
///   before analyzing static MERGE expressions.
/// - Validates all MERGE clause semantics, assignment types, defaults, and constraints before
///   optimization and `PhysicalPlan`.
pub(crate) async fn analyze(
    op: &mut PlanningOperation,
    graph: &PlanGraph,
    command_id: CommandId,
    site: u32,
    _round: u8,
    cmd: &Merge,
) -> PlanServiceResult<ExternalCommandAnalysis> {
    let Some(command) = graph.command(command_id) else {
        return Ok(ExternalCommandAnalysis::done());
    };
    if command.defer_command_expressions {
        let resolved = op
            .catalog_state
            .write_target(WriteTargetHandle(site))
            .cloned()
            .ok_or_else(|| {
                PlanServiceError::InvalidInput(format!(
                    "missing pinned write target for site {site}"
                ))
            })?;
        let target_rel_schema = graph.relation_schema(cmd.target.relation).ok_or_else(|| {
            PlanServiceError::InvalidInput("missing target relation schema for MERGE".to_string())
        })?;
        let source_rel_schema = graph.relation_schema(cmd.source).ok_or_else(|| {
            PlanServiceError::InvalidInput("missing source relation schema for MERGE".to_string())
        })?;
        let target_arrow_schema = Arc::new(relation_schema_to_arrow(
            graph.symbols(),
            graph.data_types(),
            target_rel_schema,
        )?);
        let source_schema = Arc::new(relation_schema_to_arrow(
            graph.symbols(),
            graph.data_types(),
            source_rel_schema,
        )?);
        let table_parts = name_parts(graph, &cmd.target.name)?;
        let target_alias = optional_symbol_string(graph, cmd.target.alias)?;
        let source_alias = optional_symbol_string(graph, cmd.source_alias)?;
        let original_target_names: Vec<String> = resolved
            .schema
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();

        let has_proposals = command
            .dynamic_expressions
            .iter()
            .any(|d| matches!(d.role, DynamicExpressionRole::SchemaEvolutionProposal));
        let evolution_target_ctx = MergeEvolutionTargetContext {
            target_schema: &resolved.schema,
            source_schema: &source_schema,
            target_names: &original_target_names,
            target_alias: target_alias.as_deref(),
            target_table_name: &resolved.target.table_name,
            parsed_target_identifier: &table_parts,
        };
        let evo_plan = match plan_merge_evolution_steps(
            graph,
            cmd.clauses.as_slice(),
            &evolution_target_ctx,
            &op.config,
        ) {
            Ok(plan) => plan,
            Err(err) => {
                let mut updated = (*resolved).clone();
                updated.evolved_merge_fields = Some(Err(err.to_string()));
                op.catalog_state
                    .pin_write_target(WriteTargetHandle(site), Arc::new(updated));
                let mut out = ExternalCommandAnalysis::done();
                out.defer_command_expressions = Some(false);
                out.needs_reanalysis = true;
                return Ok(out);
            }
        };

        if !has_proposals && !evo_plan.pending_assignments.is_empty() {
            let mut out = ExternalCommandAnalysis::done();
            for (idx, item) in evo_plan.pending_assignments.iter().enumerate() {
                let fragment = graph
                    .extract_expression_fragment(&[item.value_id], None, Vec::new())
                    .map_err(PlanBackendError::from)?;
                let label = out
                    .symbols
                    .intern(&idx.to_string())
                    .map_err(PlanBackendError::from)?;
                let scope = if item.is_insert {
                    ExpressionScope::relation(cmd.source)
                } else {
                    ExpressionScope::relations(cmd.target.relation, cmd.source)
                };
                let context = ExpressionUseContext {
                    allow_default_keyword: false,
                    is_predicate: false,
                    is_assignment_value: true,
                    required: !item.target_exists,
                };
                out.dynamic_expressions.push(ExternalDynamicExpression {
                    fragment,
                    root_index: 0,
                    role: DynamicExpressionRole::SchemaEvolutionProposal,
                    label: Some(label),
                    scope,
                    context,
                });
            }
            out.needs_reanalysis = true;
            return Ok(out);
        }

        let source_column_aliases: Vec<(String, String)> = source_schema
            .fields()
            .iter()
            .enumerate()
            .map(|(i, f)| {
                (
                    f.name().clone(),
                    format!("__sail_merge_src_{i}_{}", f.name()),
                )
            })
            .collect();
        let aliased_source_fields: Vec<Arc<Field>> = source_schema
            .fields()
            .iter()
            .zip(source_column_aliases.iter())
            .map(|(f, (_, alias))| Arc::new(f.as_ref().clone().with_name(alias.clone())))
            .collect();
        let aliased_source_arrow = Arc::new(Schema::new(aliased_source_fields.clone()));
        let mut combined_fields: Vec<Arc<Field>> =
            target_arrow_schema.fields().iter().cloned().collect();
        combined_fields.extend(aliased_source_fields);
        let combined_arrow = Arc::new(Schema::new(combined_fields));
        let combined_rel = {
            let mut attrs = Vec::with_capacity(
                target_rel_schema.attributes.len() + source_rel_schema.attributes.len(),
            );
            attrs.extend(target_rel_schema.attributes.iter().cloned());
            attrs.extend(source_rel_schema.attributes.iter().cloned());
            RelationSchema::new(attrs)
        };
        let mut resolved_batch: Vec<Option<Expr>> = vec![None; evo_plan.pending_assignments.len()];
        for dyn_expr in &command.dynamic_expressions {
            if !matches!(
                dyn_expr.role,
                DynamicExpressionRole::SchemaEvolutionProposal
            ) || matches!(dyn_expr.status, DynamicExpressionStatus::Failed)
            {
                continue;
            }
            let Some(idx) = dyn_expr
                .label
                .and_then(|s| graph.symbols().get(s))
                .and_then(|s| s.parse::<usize>().ok())
            else {
                continue;
            };
            let Some(item) = evo_plan.pending_assignments.get(idx) else {
                continue;
            };
            let built = if item.is_insert {
                build_write_expression(
                    op,
                    graph,
                    dyn_expr.expression,
                    &aliased_source_arrow,
                    source_rel_schema,
                    source_alias.as_deref(),
                )?
            } else {
                build_write_expression(
                    op,
                    graph,
                    dyn_expr.expression,
                    &combined_arrow,
                    &combined_rel,
                    None,
                )?
            };
            resolved_batch[idx] = Some(built);
        }

        let mut out = ExternalCommandAnalysis::done();
        match finalize_evolved_merge_target_schema(
            op,
            &resolved,
            &source_schema,
            &table_parts,
            target_alias.as_deref(),
            &evo_plan,
            &resolved_batch,
        ) {
            Ok((read_schema, write_fields)) => {
                let mut updated = (*resolved).clone();
                updated.evolved_merge_fields = Some(Ok(write_fields));
                op.catalog_state
                    .pin_write_target(WriteTargetHandle(site), Arc::new(updated));
                let portable_read =
                    schema_from_arrow(&mut out.symbols, &mut out.data_types, read_schema.as_ref())?;
                out.target_relation_schema_override = Some((cmd.target.relation, portable_read));
            }
            Err(err) => {
                let mut updated = (*resolved).clone();
                updated.evolved_merge_fields = Some(Err(err.to_string()));
                op.catalog_state
                    .pin_write_target(WriteTargetHandle(site), Arc::new(updated));
            }
        }
        out.defer_command_expressions = Some(false);
        out.needs_reanalysis = true;
        return Ok(out);
    }

    let _ = prepare_merge_builder(op, graph, command_id, site, cmd)?;
    Ok(ExternalCommandAnalysis::done())
}
