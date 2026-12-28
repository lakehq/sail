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
use sail_plan_analyzer::analysis::ExternalSchemaDescription;
use sail_plan_backend::arrow::{relation_schema_to_arrow, require_symbol};
use sail_plan_backend::registry::PinnedPlanBuilder;
use sail_plan_core::graph::{
    CommandEffects, Merge, MergeActionKind, MergeClauseKind, PlanGraph, RelationId, RelationKind,
    RelationSchema,
};
use sail_plan_engine::runtime::CommandPrepareResponse;

use crate::config::StoreAssignmentPolicy;
use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::{PlanningOperation, WriteTargetHandle};
use crate::services::command::write::assignment::{
    DefaultColumnContext, build_write_graph_expr, resolve_default_column_df_expr,
};
use crate::services::command::write::constraint::{
    delta_constraints_from_schema_and_properties, resolve_delta_check_constraints,
    resolve_delta_generated_column_exprs, resolve_merge_default_column_exprs, table_property_bool,
};
use crate::services::command::write::evolution::{
    MergeEvolutionFailure, MergePathIndex, collect_merge_changes,
    compute_evolved_merge_target_schema, resolve_merge_star_fields,
    validate_and_align_explicit_merge_assignment_types, validate_merge_field_paths,
};
use crate::services::command::write::merge::clause::{
    build_merge_update_assignments, merge_name_key, merge_names_equal,
    resolve_merge_insert_target_column, validate_merge_clause_order,
};
use crate::services::command::write::merge::preparation::{
    PhysicalMergeBuilder, bind_merge_expression, build_merge_read_target, split_merge_on_predicates,
};
use crate::services::command::write::target::resolve_row_level_target;
use crate::services::command::write::{expr_contains_default, expr_is_default, expr_is_volatile};
use crate::services::command::{
    make_schema_desc, name_parts, noop_prepare_response, sym_opt, sym_vec,
};

pub(crate) fn extract_source_plan_id(graph: &PlanGraph, rel_id: RelationId) -> Option<i64> {
    let mut cur = rel_id;
    for _ in 0..8 {
        match graph.relation(cur).map(|r| &r.kind) {
            Some(RelationKind::PlanIdScope(p)) => return Some(p.plan_id),
            Some(RelationKind::SubqueryAlias(s)) => cur = s.input,
            Some(RelationKind::Hint(h)) => cur = h.input,
            _ => return None,
        }
    }
    None
}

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
    let mut resolved = resolve_row_level_target(&op.context, &op.config, &table_parts).await?;
    let pre_evolve = resolved
        .lake_source
        .pre_evolves_merge_target_schema(&resolved.target.options)
        && cmd.schema_evolution
        && table_property_bool(
            &resolved.target.options,
            "write.spark.auto-schema-evolution.enabled",
        )
        .unwrap_or(true);
    if pre_evolve {
        let target_alias_str = sym_opt(graph, cmd.target.alias)?;
        let source_alias_str = sym_opt(graph, cmd.source_alias)?;
        match compute_evolved_merge_target_schema(
            op,
            graph,
            &resolved,
            &table_parts,
            target_alias_str.as_deref(),
            source_alias_str.as_deref(),
            cmd.source,
            &cmd.clauses,
        )
        .await
        {
            Ok((read_schema, write_fields)) => {
                resolved.evolved_merge_fields = Some(Ok(write_fields));
                op.catalog_state
                    .pin_evolved_write_target_schema(table_parts, read_schema);
            }
            Err(MergeEvolutionFailure::SourceUnavailable) => {}
            Err(MergeEvolutionFailure::Validation(err)) => {
                resolved.evolved_merge_fields = Some(Err(err.to_string()));
            }
        }
    }
    let output_schema = resolved
        .lake_source
        .write_output_schema(WriteOutputKind::Merge);
    op.catalog_state
        .pin_write_target(WriteTargetHandle(site), Arc::new(resolved));
    let mut desc = make_schema_desc(
        output_schema.as_ref(),
        None,
        CommandEffects::data_only(),
        false,
    )?;
    desc.executable_inputs = Some(vec![cmd.source]);
    Ok(desc)
}

pub(crate) async fn prepare(
    op: &mut PlanningOperation,
    graph: &PlanGraph,
    site: u32,
    scope_id: u32,
    cmd: &Merge,
) -> PlanServiceResult<CommandPrepareResponse> {
    let builder = prepare_merge_builder(op, graph, site, cmd).await?;
    op.registry.register_site_builder(scope_id, site, builder);
    Ok(noop_prepare_response())
}

async fn prepare_merge_builder(
    op: &mut PlanningOperation,
    graph: &PlanGraph,
    site: u32,
    cmd: &Merge,
) -> PlanServiceResult<Arc<dyn PinnedPlanBuilder>> {
    let target_alias_sym = cmd.target.alias;
    let source_alias_sym = cmd.source_alias;
    let target = cmd.target.relation;
    let source = cmd.source;
    let match_condition = cmd.condition;
    let match_condition_source = cmd.condition_source;
    let dml_clauses = cmd.clauses.as_slice();
    let cmd_with_schema_evolution = cmd.schema_evolution;
    let resolved = op
        .catalog_state
        .write_target(WriteTargetHandle(site))
        .cloned()
        .ok_or_else(|| {
            PlanServiceError::InvalidInput(format!("missing pinned write target for site {site}"))
        })?;
    let target_rel_schema = graph.relation_schema(target).ok_or_else(|| {
        PlanServiceError::InvalidInput("missing target relation schema for MERGE".to_string())
    })?;
    let source_rel_schema = graph.relation_schema(source).ok_or_else(|| {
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
    let mut combined_graph_fields: Vec<Arc<Field>> =
        target_arrow_schema.fields().iter().cloned().collect();
    combined_graph_fields.extend(aliased_source_fields.iter().cloned());
    let combined_arrow_schema = Arc::new(arrow_schema::Schema::new(combined_graph_fields));
    let mut combined_orig_fields: Vec<Arc<Field>> =
        resolved.schema.fields().iter().cloned().collect();
    combined_orig_fields.extend(aliased_source_fields);
    let combined_orig_df_schema =
        DFSchema::try_from(arrow_schema::Schema::new(combined_orig_fields))?;

    let is_iceberg = resolved.target.format.eq_ignore_ascii_case("iceberg");
    let with_schema_evolution = cmd_with_schema_evolution
        && (!is_iceberg
            || table_property_bool(
                &resolved.target.options,
                "write.spark.auto-schema-evolution.enabled",
            )
            .unwrap_or(true));
    let iceberg_evolution = is_iceberg && with_schema_evolution;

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
    let has_star = dml_clauses.iter().any(|clause| {
        matches!(
            (clause.kind, &clause.action),
            (MergeClauseKind::Matched, MergeActionKind::UpdateAll)
                | (
                    MergeClauseKind::NotMatchedByTarget,
                    MergeActionKind::InsertAll
                )
        )
    });

    if iceberg_evolution {
        if let Some(evolved) = &resolved.evolved_merge_fields {
            match evolved {
                Ok(fields) => write_fields = fields.clone(),
                Err(msg) => return Err(PlanServiceError::InvalidInput(msg.clone())),
            }
        } else {
            let original_target_names: Vec<String> = resolved
                .schema
                .fields()
                .iter()
                .map(|f| f.name().clone())
                .collect();
            let source_plan_id = extract_source_plan_id(graph, source);
            collect_merge_changes(
                op,
                graph,
                dml_clauses,
                &mut write_fields,
                &resolved.schema,
                &source_schema,
                &aliased_source_df_schema,
                &source_column_aliases,
                &original_target_names,
                &source_names,
                target_alias.as_deref(),
                target_leaf.as_deref(),
                &resolved.target.table_name,
                &parsed_target_identifier,
                source_alias.as_deref(),
                source_plan_id,
            )
            .await?;
            for index in [MergePathIndex::Canonical, MergePathIndex::Short] {
                let mut paths = HashSet::new();
                for field in &write_fields {
                    validate_merge_field_paths(
                        field.data_type(),
                        field.name(),
                        &mut paths,
                        index,
                        op.config.case_sensitive,
                    )?;
                }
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
    let resolved_tz = sail_common_datafusion::utils::datetime::resolve_spark_timezone(&session_tz);
    let tz_label = sail_common_datafusion::utils::datetime::arrow_timezone_label(&resolved_tz);
    let (evolved_target_schema, target_bindings) = build_merge_read_target(
        &resolved.schema,
        &write_fields,
        op.config.case_sensitive,
        &tz_label,
    )?;

    if expr_is_volatile(graph, match_condition) {
        return Err(PlanServiceError::InvalidInput(
            "Non-deterministic expressions are not allowed in MERGE ON condition".to_string(),
        ));
    }
    if expr_contains_default(graph, match_condition) {
        return Err(PlanServiceError::InvalidInput(
            "DEFAULT is not allowed in a MERGE search condition".to_string(),
        ));
    }
    let on_expr = build_write_graph_expr(
        op,
        graph,
        match_condition,
        &combined_arrow_schema,
        &combined_rel_schema,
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
    let mut matched_clauses = Vec::new();
    let mut not_matched_by_source_clauses = Vec::new();
    let mut not_matched_by_target_clauses = Vec::new();

    for dml_clause in dml_clauses {
        let clause_cond_source = dml_clause
            .condition_source
            .map(|s| require_symbol(graph.symbols(), s))
            .transpose()?;
        match dml_clause.kind {
            MergeClauseKind::Matched => {
                let cond = match dml_clause.condition {
                    Some(cond_id) => {
                        if expr_is_volatile(graph, cond_id) {
                            return Err(PlanServiceError::InvalidInput(
                                "Non-deterministic expressions are not allowed in MERGE MATCHED condition".to_string(),
                            ));
                        }
                        if expr_contains_default(graph, cond_id) {
                            return Err(PlanServiceError::InvalidInput(
                                "DEFAULT is not allowed in a MERGE clause condition".to_string(),
                            ));
                        }
                        let lowered = build_write_graph_expr(
                            op,
                            graph,
                            cond_id,
                            &combined_arrow_schema,
                            &combined_rel_schema,
                            None,
                        )?;
                        let bound = bind_merge_expression(lowered, &target_bindings)?;
                        if bound.is_volatile() {
                            return Err(PlanServiceError::InvalidInput(
                                "Non-deterministic expressions are not allowed in MERGE MATCHED condition".to_string(),
                            ));
                        }
                        Some(ExprWithSource::new(bound, clause_cond_source))
                    }
                    None => None,
                };
                let action = match &dml_clause.action {
                    MergeActionKind::Delete => MergeMatchedAction::Delete,
                    MergeActionKind::UpdateAll => MergeMatchedAction::UpdateAll,
                    MergeActionKind::UpdateSet(dml_assignments) => {
                        let resolved_asgn = build_merge_update_assignments(
                            op,
                            graph,
                            dml_assignments.as_slice(),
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
                            iceberg_evolution,
                            with_schema_evolution,
                        )
                        .await?;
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
                let cond = match dml_clause.condition {
                    Some(cond_id) => {
                        if expr_is_volatile(graph, cond_id) {
                            return Err(PlanServiceError::InvalidInput(
                                "Non-deterministic expressions are not allowed in MERGE NOT MATCHED BY SOURCE condition".to_string(),
                            ));
                        }
                        if expr_contains_default(graph, cond_id) {
                            return Err(PlanServiceError::InvalidInput(
                                "DEFAULT is not allowed in a MERGE clause condition".to_string(),
                            ));
                        }
                        let lowered = build_write_graph_expr(
                            op,
                            graph,
                            cond_id,
                            &target_arrow_schema,
                            target_rel_schema,
                            target_alias.as_deref().or(target_leaf.as_deref()),
                        )?;
                        let bound = bind_merge_expression(lowered, &target_bindings)?;
                        if bound.is_volatile() {
                            return Err(PlanServiceError::InvalidInput(
                                "Non-deterministic expressions are not allowed in MERGE NOT MATCHED BY SOURCE condition".to_string(),
                            ));
                        }
                        Some(ExprWithSource::new(bound, clause_cond_source))
                    }
                    None => None,
                };
                let action = match &dml_clause.action {
                    MergeActionKind::Delete => MergeNotMatchedBySourceAction::Delete,
                    MergeActionKind::UpdateSet(dml_assignments) => {
                        let resolved_asgn = build_merge_update_assignments(
                            op,
                            graph,
                            dml_assignments.as_slice(),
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
                            iceberg_evolution,
                            with_schema_evolution,
                        )
                        .await?;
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
                let cond = match dml_clause.condition {
                    Some(cond_id) => {
                        if expr_is_volatile(graph, cond_id) {
                            return Err(PlanServiceError::InvalidInput(
                                "Non-deterministic expressions are not allowed in MERGE NOT MATCHED condition".to_string(),
                            ));
                        }
                        if expr_contains_default(graph, cond_id) {
                            return Err(PlanServiceError::InvalidInput(
                                "DEFAULT is not allowed in a MERGE clause condition".to_string(),
                            ));
                        }
                        let lowered = build_write_graph_expr(
                            op,
                            graph,
                            cond_id,
                            &aliased_source_arrow_schema,
                            source_rel_schema,
                            source_alias.as_deref(),
                        )?;
                        if lowered.is_volatile() {
                            return Err(PlanServiceError::InvalidInput(
                                "Non-deterministic expressions are not allowed in MERGE NOT MATCHED condition".to_string(),
                            ));
                        }
                        Some(ExprWithSource::new(lowered, clause_cond_source))
                    }
                    None => None,
                };
                let action = match &dml_clause.action {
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
                            let parts = sym_vec(graph, col_syms.parts())?;
                            let target_col = resolve_merge_insert_target_column(
                                &parts,
                                &evolved_target_schema,
                                target_alias.as_deref(),
                                &resolved.target.table_name,
                                &parsed_target_identifier,
                                op.config.case_sensitive,
                                !iceberg_evolution && with_schema_evolution,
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
                            let lowered = if expr_is_default(graph, val_id) {
                                let target_col = &cols[col_idx];
                                if let Ok(field) = evolved_target_schema.field_with_name(target_col)
                                {
                                    resolve_default_column_df_expr(
                                        op,
                                        field,
                                        &evolved_target_schema,
                                        DefaultColumnContext::MergeInsert,
                                    )
                                    .await?
                                } else {
                                    lit(ScalarValue::Null)
                                }
                            } else if expr_contains_default(graph, val_id) {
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
                            vals.push(lowered);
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

    let default_column_exprs = resolve_merge_default_column_exprs(op, &resolved.schema).await?;

    if iceberg_evolution {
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
                        .any(|col| merge_names_equal(col, name, op.config.case_sensitive))
                    && !default_column_exprs
                        .iter()
                        .any(|(col, _)| merge_names_equal(col, name, op.config.case_sensitive))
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
        iceberg_evolution.then_some(write_fields.as_slice()),
        !iceberg_evolution && with_schema_evolution,
        &op.config,
        &tz_label,
    )?;

    let (generated_column_exprs, check_constraint_exprs) =
        if resolved.target.format.eq_ignore_ascii_case("delta") {
            let gen_exprs = resolve_delta_generated_column_exprs(op, &resolved.schema).await?;
            let raw_constraints = delta_constraints_from_schema_and_properties(
                resolved.schema.fields().iter().map(|f| f.as_ref()),
                &resolved.live_properties,
            )?;
            let check_exprs = resolve_delta_check_constraints(
                op,
                raw_constraints,
                &resolved.schema,
                &resolved.target.partition_by,
            )
            .await?;
            (gen_exprs, check_exprs)
        } else {
            (Vec::new(), Vec::new())
        };

    let explicit_write_fields = if iceberg_evolution || (has_star && with_schema_evolution) {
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
