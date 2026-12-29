// SPDX-License-Identifier: Apache-2.0

pub(crate) mod clause;
pub(crate) mod preparation;

use std::collections::HashSet;
use std::sync::Arc;

use arrow::datatypes::Field;
use datafusion_common::{DFSchema, ScalarValue};
use datafusion_expr::lit;
use sail_common_datafusion::column_features::ColumnFeatures;
use sail_common_datafusion::datasource::{
    MergeMatchedAction, MergeMatchedClause, MergeNotMatchedBySourceAction,
    MergeNotMatchedBySourceClause, MergeNotMatchedByTargetAction, MergeNotMatchedByTargetClause,
};
use sail_common_datafusion::lakesource::WriteOutputKind;
use sail_common_datafusion::logical_expr::ExprWithSource;
use sail_common_datafusion::utils::datetime::{arrow_timezone_label, resolve_spark_timezone};
use sail_plan_analyzer::analysis::{
    ExternalCommandAnalysis, ExternalDynamicExpression, ExternalSchemaDescription,
};
use sail_plan_backend::arrow::{relation_schema_to_arrow, require_symbol, schema_from_arrow};
use sail_plan_backend::error::PlanBackendError;
use sail_plan_backend::registry::PinnedPlanBuilder;
use sail_plan_core::graph::{
    CommandEffects, CommandId, DynamicExpressionRole, DynamicExpressionStatus, ExpressionScope,
    ExpressionUseContext, Merge, MergeActionKind, MergeClauseKind, PlanGraph, RelationSchema,
};
use sail_plan_engine::runtime::CommandPrepareResponse;

use crate::config::StoreAssignmentPolicy;
use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::{PlanningOperation, WriteTargetHandle};
use crate::services::command::write::assignment::{
    DefaultColumnContext, build_write_graph_expr, resolve_default_column_from_analyzed,
};
use crate::services::command::write::constraint::{
    build_analyzed_dynamic_table_exprs, collect_table_dynamic_expressions,
};
use crate::services::command::write::evolution::{
    finalize_evolved_merge_target_schema, plan_merge_evolution_steps, resolve_merge_star_fields,
    validate_and_align_explicit_merge_assignment_types,
};
use crate::services::command::write::merge::clause::{
    are_merge_names_equal, build_merge_update_assignments, merge_name_key,
    resolve_merge_insert_target_column, validate_merge_clause_order,
};
use crate::services::command::write::merge::preparation::{
    PhysicalMergeBuilder, bind_merge_expression, build_merge_read_target, split_merge_on_predicates,
};
use crate::services::command::write::target::resolve_row_level_target;
use crate::services::command::write::{
    has_default_expression, is_default_expression, is_expression_volatile,
};
use crate::services::command::{
    build_schema_description, name_parts, noop_prepare_response, optional_symbol_string,
    symbol_strings,
};

pub(crate) async fn resolve(
    op: &mut PlanningOperation,
    graph: &PlanGraph,
    site: u32,
    cmd: &Merge,
) -> PlanServiceResult<ExternalSchemaDescription> {
    if op.config.store_assignment_policy == StoreAssignmentPolicy::Legacy {
        return Err(PlanServiceError::InvalidInput(
            "LEGACY store assignment policy is disallowed in Spark data source V2. Please set the configuration spark.sql.storeAssignmentPolicy to other values."
                .to_string(),
        ));
    }
    validate_merge_clause_order(&cmd.clauses)?;
    let table_parts = name_parts(graph, &cmd.target.name)?;
    let resolved = resolve_row_level_target(&op.context, &op.config, &table_parts).await?;
    let pre_evolve = resolved
        .lake_source
        .pre_evolves_merge_target_schema(&resolved.target.options)
        && cmd.schema_evolution;
    let output_schema = resolved
        .lake_source
        .write_output_schema(WriteOutputKind::Merge);
    let target_schema = Arc::clone(&resolved.schema);
    let live_properties = resolved.live_properties.clone();
    let lake_source = Arc::clone(&resolved.lake_source);
    op.catalog_state
        .pin_write_target(WriteTargetHandle(site), Arc::new(resolved));
    let mut desc = build_schema_description(
        output_schema.as_ref(),
        Some(target_schema.as_ref()),
        CommandEffects::data_only(),
        false,
    )?;
    let (dynamic_exprs, physical_reqs) = collect_table_dynamic_expressions(
        op,
        lake_source.as_ref(),
        &target_schema,
        &live_properties,
        0,
        &mut desc.symbols,
    )
    .await?;
    desc.dynamic_expressions = dynamic_exprs;
    desc.physical_requirements = Some(physical_reqs);
    desc.defer_command_expressions = pre_evolve;
    desc.executable_inputs = Some(vec![cmd.source]);
    Ok(desc)
}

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
        let evo_plan = match plan_merge_evolution_steps(
            graph,
            cmd.clauses.as_slice(),
            &resolved.schema,
            &source_schema,
            &original_target_names,
            target_alias.as_deref(),
            &resolved.target.table_name,
            &table_parts,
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
        let aliased_source_arrow =
            Arc::new(arrow_schema::Schema::new(aliased_source_fields.clone()));
        let mut combined_fields: Vec<Arc<Field>> =
            target_arrow_schema.fields().iter().cloned().collect();
        combined_fields.extend(aliased_source_fields);
        let combined_arrow = Arc::new(arrow_schema::Schema::new(combined_fields));
        let combined_rel = {
            let mut attrs = Vec::with_capacity(
                target_rel_schema.attributes.len() + source_rel_schema.attributes.len(),
            );
            attrs.extend(target_rel_schema.attributes.iter().cloned());
            attrs.extend(source_rel_schema.attributes.iter().cloned());
            RelationSchema::new(attrs)
        };
        let mut resolved_batch: Vec<Option<datafusion_expr::Expr>> =
            vec![None; evo_plan.pending_assignments.len()];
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
                build_write_graph_expr(
                    op,
                    graph,
                    dyn_expr.expression,
                    &aliased_source_arrow,
                    source_rel_schema,
                    source_alias.as_deref(),
                )?
            } else {
                build_write_graph_expr(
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

pub(crate) async fn prepare(
    op: &mut PlanningOperation,
    graph: &PlanGraph,
    command_id: CommandId,
    site: u32,
    scope_id: u32,
    cmd: &Merge,
) -> PlanServiceResult<CommandPrepareResponse> {
    let builder = prepare_merge_builder(op, graph, command_id, site, cmd)?;
    op.registry.register_site_builder(scope_id, site, builder);
    Ok(noop_prepare_response())
}

fn prepare_merge_builder(
    op: &PlanningOperation,
    graph: &PlanGraph,
    command_id: CommandId,
    site: u32,
    cmd: &Merge,
) -> PlanServiceResult<Arc<dyn PinnedPlanBuilder>> {
    let target_alias_sym = cmd.target.alias;
    let source_alias_sym = cmd.source_alias;
    let target = cmd.target.relation;
    let source = cmd.source;
    let match_condition = cmd.condition;
    let match_condition_source = cmd.condition_source;
    let merge_clauses = cmd.clauses.as_slice();
    let cmd_with_schema_evolution = cmd.schema_evolution;
    let resolved = op
        .catalog_state
        .write_target(WriteTargetHandle(site))
        .cloned()
        .ok_or_else(|| {
            PlanServiceError::InvalidInput(format!("missing pinned write target for site {site}"))
        })?;
    let orig_target_rel_schema = graph.relation_schema(target).ok_or_else(|| {
        PlanServiceError::InvalidInput("missing target relation schema for MERGE".to_string())
    })?;
    let target_rel_schema = cmd
        .target_schema_binding
        .and_then(|idx| graph.command_schema_binding(command_id, idx))
        .map(|b| &b.schema)
        .unwrap_or(orig_target_rel_schema);
    let source_rel_schema = graph.relation_schema(source).ok_or_else(|| {
        PlanServiceError::InvalidInput("missing source relation schema for MERGE".to_string())
    })?;
    let orig_target_arrow_schema = Arc::new(relation_schema_to_arrow(
        graph.symbols(),
        graph.data_types(),
        orig_target_rel_schema,
    )?);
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
    let orig_combined_rel_schema = {
        let mut attrs = Vec::with_capacity(
            orig_target_rel_schema.attributes.len() + source_rel_schema.attributes.len(),
        );
        attrs.extend(orig_target_rel_schema.attributes.iter().cloned());
        attrs.extend(source_rel_schema.attributes.iter().cloned());
        RelationSchema::new(attrs)
    };
    let combined_rel_schema = {
        let mut attrs = Vec::with_capacity(
            target_rel_schema.attributes.len() + source_rel_schema.attributes.len(),
        );
        attrs.extend(target_rel_schema.attributes.iter().cloned());
        attrs.extend(source_rel_schema.attributes.iter().cloned());
        RelationSchema::new(attrs)
    };

    let parsed_target_identifier = name_parts(graph, &cmd.target.name)?;
    let target_alias = target_alias_sym
        .map(|s| require_symbol(graph.symbols(), s))
        .transpose()?;
    let target_leaf = parsed_target_identifier.last().cloned();
    let source_alias = source_alias_sym
        .map(|s| require_symbol(graph.symbols(), s))
        .transpose()?;
    let match_cond_source_str = match_condition_source
        .map(|s| require_symbol(graph.symbols(), s))
        .transpose()?;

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
    let aliased_source_arrow_schema =
        Arc::new(arrow_schema::Schema::new(aliased_source_fields.clone()));
    let aliased_source_df_schema =
        DFSchema::try_from(aliased_source_arrow_schema.as_ref().clone())?;
    let original_target_df_schema = DFSchema::try_from(resolved.schema.as_ref().clone())?;
    let mut orig_combined_graph_fields: Vec<Arc<Field>> =
        orig_target_arrow_schema.fields().iter().cloned().collect();
    orig_combined_graph_fields.extend(aliased_source_fields.iter().cloned());
    let orig_combined_arrow_schema =
        Arc::new(arrow_schema::Schema::new(orig_combined_graph_fields));
    let mut combined_graph_fields: Vec<Arc<Field>> =
        target_arrow_schema.fields().iter().cloned().collect();
    combined_graph_fields.extend(aliased_source_fields.iter().cloned());
    let combined_arrow_schema = Arc::new(arrow_schema::Schema::new(combined_graph_fields));
    let mut combined_orig_fields: Vec<Arc<Field>> =
        resolved.schema.fields().iter().cloned().collect();
    combined_orig_fields.extend(aliased_source_fields);
    let combined_orig_df_schema =
        DFSchema::try_from(arrow_schema::Schema::new(combined_orig_fields))?;

    let lake_caps = resolved.lake_source.write_capabilities();
    let pre_evolves_schema = resolved
        .lake_source
        .pre_evolves_merge_target_schema(&resolved.target.options);
    let with_schema_evolution =
        cmd_with_schema_evolution && (!lake_caps.staged_table_replace || pre_evolves_schema);
    let pre_evolving_target = lake_caps.staged_table_replace && with_schema_evolution;

    let source_names: Vec<String> = source_schema
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();

    let mut write_fields: Vec<Field> = resolved
        .schema
        .fields()
        .iter()
        .map(|f| f.as_ref().clone())
        .collect();
    let has_star = merge_clauses.iter().any(|clause| {
        matches!(
            (clause.kind, &clause.action),
            (MergeClauseKind::Matched, MergeActionKind::UpdateAll)
                | (
                    MergeClauseKind::NotMatchedByTarget,
                    MergeActionKind::InsertAll
                )
        )
    });

    if pre_evolving_target {
        if let Some(evolved) = &resolved.evolved_merge_fields {
            match evolved {
                Ok(fields) => write_fields = fields.clone(),
                Err(msg) => return Err(PlanServiceError::InvalidInput(msg.clone())),
            }
        }
    } else if has_star {
        resolve_merge_star_fields(
            &mut write_fields,
            &source_schema,
            &source_names,
            with_schema_evolution,
            None,
            &op.config,
        )?;
    }

    let session_tz = op.config.session_timezone.clone();
    let resolved_tz = resolve_spark_timezone(&session_tz);
    let tz_label = arrow_timezone_label(&resolved_tz);
    let (evolved_target_schema, target_bindings) = build_merge_read_target(
        &resolved.schema,
        &write_fields,
        op.config.case_sensitive,
        &tz_label,
    )?;

    if is_expression_volatile(graph, match_condition) {
        return Err(PlanServiceError::InvalidInput(
            "Non-deterministic expressions are not allowed in MERGE ON condition".to_string(),
        ));
    }
    if has_default_expression(graph, match_condition) {
        return Err(PlanServiceError::InvalidInput(
            "DEFAULT is not allowed in a MERGE search condition".to_string(),
        ));
    }
    let on_expr = build_write_graph_expr(
        op,
        graph,
        match_condition,
        &orig_combined_arrow_schema,
        &orig_combined_rel_schema,
        None,
    )?;
    let on_expr = bind_merge_expression(on_expr, &target_bindings)?;
    if on_expr.is_volatile() {
        return Err(PlanServiceError::InvalidInput(
            "Non-deterministic expressions are not allowed in MERGE ON condition".to_string(),
        ));
    }

    let target_col_names: HashSet<String> = resolved
        .schema
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    let source_col_names: HashSet<String> = source_column_aliases
        .iter()
        .map(|(_, alias)| alias.clone())
        .collect();
    let (join_key_pairs, residual_predicates, target_only_predicates) =
        split_merge_on_predicates(&on_expr, &target_col_names, &source_col_names);

    let evolved_target_names: Vec<String> = evolved_target_schema
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    let (generated_column_exprs, check_constraint_exprs, analyzed_defaults) =
        build_analyzed_dynamic_table_exprs(
            op,
            graph,
            command_id,
            0,
            &resolved.target.partition_by,
        )?;
    let mut matched_clauses = Vec::new();
    let mut not_matched_by_source_clauses = Vec::new();
    let mut not_matched_by_target_clauses = Vec::new();

    for merge_clause in merge_clauses {
        let clause_cond_source = merge_clause
            .condition_source
            .map(|s| require_symbol(graph.symbols(), s))
            .transpose()?;
        match merge_clause.kind {
            MergeClauseKind::Matched => {
                let cond = match merge_clause.condition {
                    Some(cond_id) => {
                        if is_expression_volatile(graph, cond_id) {
                            return Err(PlanServiceError::InvalidInput(
                                "Non-deterministic expressions are not allowed in MERGE MATCHED condition".to_string(),
                            ));
                        }
                        if has_default_expression(graph, cond_id) {
                            return Err(PlanServiceError::InvalidInput(
                                "DEFAULT is not allowed in a MERGE clause condition".to_string(),
                            ));
                        }
                        let translated = build_write_graph_expr(
                            op,
                            graph,
                            cond_id,
                            &orig_combined_arrow_schema,
                            &orig_combined_rel_schema,
                            None,
                        )?;
                        let bound = bind_merge_expression(translated, &target_bindings)?;
                        if bound.is_volatile() {
                            return Err(PlanServiceError::InvalidInput(
                                "Non-deterministic expressions are not allowed in MERGE MATCHED condition".to_string(),
                            ));
                        }
                        Some(ExprWithSource::new(bound, clause_cond_source))
                    }
                    None => None,
                };
                let action = match &merge_clause.action {
                    MergeActionKind::Delete => MergeMatchedAction::Delete,
                    MergeActionKind::UpdateAll => MergeMatchedAction::UpdateAll,
                    MergeActionKind::UpdateSet(merge_assignments) => {
                        let resolved_asgn = build_merge_update_assignments(
                            op,
                            graph,
                            merge_assignments.as_slice(),
                            &resolved.schema,
                            &evolved_target_schema,
                            &combined_arrow_schema,
                            &combined_rel_schema,
                            &write_fields,
                            &evolved_target_names,
                            &target_bindings,
                            target_alias.as_deref(),
                            &resolved.target.table_name,
                            &parsed_target_identifier,
                            pre_evolving_target,
                            with_schema_evolution,
                            &analyzed_defaults,
                        )?;
                        MergeMatchedAction::UpdateSet(resolved_asgn)
                    }
                    _ => {
                        return Err(PlanServiceError::InvalidInput(
                            "invalid action in MERGE MATCHED clause".to_string(),
                        ));
                    }
                };
                matched_clauses.push(MergeMatchedClause {
                    condition: cond,
                    action,
                });
            }
            MergeClauseKind::NotMatchedBySource => {
                let cond = match merge_clause.condition {
                    Some(cond_id) => {
                        if is_expression_volatile(graph, cond_id) {
                            return Err(PlanServiceError::InvalidInput(
                                "Non-deterministic expressions are not allowed in MERGE NOT MATCHED BY SOURCE condition".to_string(),
                            ));
                        }
                        if has_default_expression(graph, cond_id) {
                            return Err(PlanServiceError::InvalidInput(
                                "DEFAULT is not allowed in a MERGE clause condition".to_string(),
                            ));
                        }
                        let translated = build_write_graph_expr(
                            op,
                            graph,
                            cond_id,
                            &orig_target_arrow_schema,
                            orig_target_rel_schema,
                            target_alias.as_deref().or(target_leaf.as_deref()),
                        )?;
                        let bound = bind_merge_expression(translated, &target_bindings)?;
                        if bound.is_volatile() {
                            return Err(PlanServiceError::InvalidInput(
                                "Non-deterministic expressions are not allowed in MERGE NOT MATCHED BY SOURCE condition".to_string(),
                            ));
                        }
                        Some(ExprWithSource::new(bound, clause_cond_source))
                    }
                    None => None,
                };
                let action = match &merge_clause.action {
                    MergeActionKind::Delete => MergeNotMatchedBySourceAction::Delete,
                    MergeActionKind::UpdateSet(merge_assignments) => {
                        let resolved_asgn = build_merge_update_assignments(
                            op,
                            graph,
                            merge_assignments.as_slice(),
                            &resolved.schema,
                            &evolved_target_schema,
                            &target_arrow_schema,
                            target_rel_schema,
                            &write_fields,
                            &evolved_target_names,
                            &target_bindings,
                            target_alias.as_deref(),
                            &resolved.target.table_name,
                            &parsed_target_identifier,
                            pre_evolving_target,
                            with_schema_evolution,
                            &analyzed_defaults,
                        )?;
                        MergeNotMatchedBySourceAction::UpdateSet(resolved_asgn)
                    }
                    _ => {
                        return Err(PlanServiceError::InvalidInput(
                            "invalid action in MERGE NOT MATCHED BY SOURCE clause".to_string(),
                        ));
                    }
                };
                not_matched_by_source_clauses.push(MergeNotMatchedBySourceClause {
                    condition: cond,
                    action,
                });
            }
            MergeClauseKind::NotMatchedByTarget => {
                let cond = match merge_clause.condition {
                    Some(cond_id) => {
                        if is_expression_volatile(graph, cond_id) {
                            return Err(PlanServiceError::InvalidInput(
                                "Non-deterministic expressions are not allowed in MERGE NOT MATCHED condition".to_string(),
                            ));
                        }
                        if has_default_expression(graph, cond_id) {
                            return Err(PlanServiceError::InvalidInput(
                                "DEFAULT is not allowed in a MERGE clause condition".to_string(),
                            ));
                        }
                        let translated = build_write_graph_expr(
                            op,
                            graph,
                            cond_id,
                            &aliased_source_arrow_schema,
                            source_rel_schema,
                            source_alias.as_deref(),
                        )?;
                        if translated.is_volatile() {
                            return Err(PlanServiceError::InvalidInput(
                                "Non-deterministic expressions are not allowed in MERGE NOT MATCHED condition".to_string(),
                            ));
                        }
                        Some(ExprWithSource::new(translated, clause_cond_source))
                    }
                    None => None,
                };
                let action = match &merge_clause.action {
                    MergeActionKind::InsertAll => MergeNotMatchedByTargetAction::InsertAll,
                    MergeActionKind::InsertColumns { columns, values } => {
                        if columns.len() != values.len() {
                            return Err(PlanServiceError::InvalidInput(
                                "MERGE INSERT column and value counts do not match".to_string(),
                            ));
                        }
                        let mut seen_cols = HashSet::new();
                        let mut cols = Vec::with_capacity(columns.len());
                        for col_syms in columns {
                            let parts = symbol_strings(graph, col_syms.parts())?;
                            let target_col = resolve_merge_insert_target_column(
                                &parts,
                                &evolved_target_schema,
                                target_alias.as_deref(),
                                &resolved.target.table_name,
                                &parsed_target_identifier,
                                op.config.case_sensitive,
                                !pre_evolving_target && with_schema_evolution,
                            )?;
                            let dup_key = merge_name_key(&target_col, op.config.case_sensitive);
                            if !seen_cols.insert(dup_key) {
                                return Err(PlanServiceError::InvalidInput(format!(
                                    "Multiple assignments for MERGE target column `{target_col}`"
                                )));
                            }
                            cols.push(target_col);
                        }
                        let mut vals = Vec::with_capacity(values.len());
                        for (col_idx, &val_id) in values.iter().enumerate() {
                            let translated = if is_default_expression(graph, val_id) {
                                let target_col = &cols[col_idx];
                                if let Ok(field) = evolved_target_schema.field_with_name(target_col)
                                {
                                    resolve_default_column_from_analyzed(
                                        field,
                                        &analyzed_defaults,
                                        DefaultColumnContext::MergeInsert,
                                    )?
                                } else {
                                    lit(ScalarValue::Null)
                                }
                            } else if has_default_expression(graph, val_id) {
                                return Err(PlanServiceError::InvalidInput(
                                    "DEFAULT can only be used as a standalone expression, not inside a complex expression"
                                        .to_string(),
                                ));
                            } else {
                                build_write_graph_expr(
                                    op,
                                    graph,
                                    val_id,
                                    &aliased_source_arrow_schema,
                                    source_rel_schema,
                                    source_alias.as_deref(),
                                )?
                            };
                            vals.push(translated);
                        }
                        MergeNotMatchedByTargetAction::InsertColumns {
                            columns: cols,
                            values: vals,
                        }
                    }
                    _ => {
                        return Err(PlanServiceError::InvalidInput(
                            "invalid action in MERGE NOT MATCHED clause".to_string(),
                        ));
                    }
                };
                not_matched_by_target_clauses.push(MergeNotMatchedByTargetClause {
                    condition: cond,
                    action,
                });
            }
        }
    }

    let mut default_column_exprs: Vec<(String, datafusion_expr::Expr)> = Vec::new();
    for field in resolved.schema.fields() {
        let features = ColumnFeatures::from_field(field);
        if let Some(default_value) = features.current_default_value()? {
            default_column_exprs.push((field.name().clone(), lit(default_value)));
        } else if let Some(expr) = analyzed_defaults.get(field.name()) {
            default_column_exprs.push((field.name().clone(), expr.clone()));
        }
    }

    if pre_evolving_target {
        for clause in &not_matched_by_target_clauses {
            let supplied: &[String] = match &clause.action {
                MergeNotMatchedByTargetAction::InsertAll => &source_names,
                MergeNotMatchedByTargetAction::InsertColumns { columns, .. } => columns,
            };
            for field in resolved.schema.fields() {
                let name = field.name();
                if (!field.is_nullable()
                    || ColumnFeatures::from_field(field).is_not_null_constraint())
                    && !supplied
                        .iter()
                        .any(|col| are_merge_names_equal(col, name, op.config.case_sensitive))
                    && !default_column_exprs
                        .iter()
                        .any(|(col, _)| are_merge_names_equal(col, name, op.config.case_sensitive))
                {
                    return Err(PlanServiceError::InvalidInput(format!(
                        "[DATATYPE_MISMATCH.INVALID_ROW_LEVEL_OPERATION_ASSIGNMENTS] MERGE INSERT omits required column `{name}` without a default value."
                    )));
                }
            }
        }
    }

    validate_and_align_explicit_merge_assignment_types(
        &mut matched_clauses,
        &mut not_matched_by_source_clauses,
        &mut not_matched_by_target_clauses,
        &combined_orig_df_schema,
        &original_target_df_schema,
        &aliased_source_df_schema,
        &resolved.schema,
        pre_evolving_target.then_some(write_fields.as_slice()),
        !pre_evolving_target && with_schema_evolution,
        &op.config,
        &tz_label,
    )?;

    let explicit_write_fields = if pre_evolving_target || (has_star && with_schema_evolution) {
        Some(arrow_schema::Fields::from(write_fields))
    } else {
        None
    };
    Ok(Arc::new(PhysicalMergeBuilder {
        config: op.config.clone(),
        lake_source: Arc::clone(&resolved.lake_source),
        target_source_info: resolved.source_info.clone(),
        target: resolved.target.clone(),
        target_alias,
        source_alias,
        with_schema_evolution,
        write_fields: explicit_write_fields,
        source_column_aliases,
        on_condition: ExprWithSource::new(on_expr, match_cond_source_str),
        matched_clauses,
        not_matched_by_source_clauses,
        not_matched_by_target_clauses,
        join_key_pairs,
        residual_predicates,
        target_only_predicates,
        generated_column_exprs,
        default_column_exprs,
        check_constraint_exprs,
    }))
}
