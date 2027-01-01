// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::sync::Arc;

use arrow::datatypes::Field;
use arrow_schema::{Fields, Schema};
use datafusion_common::{DFSchema, ScalarValue};
use datafusion_expr::{Expr, lit};
use sail_common_datafusion::column_features::ColumnFeatures;
use sail_common_datafusion::datasource::{
    MergeMatchedAction, MergeMatchedClause, MergeNotMatchedBySourceAction,
    MergeNotMatchedBySourceClause, MergeNotMatchedByTargetAction, MergeNotMatchedByTargetClause,
};
use sail_common_datafusion::logical_expr::ExprWithSource;
use sail_common_datafusion::utils::datetime::{arrow_timezone_label, resolve_spark_timezone};
use sail_plan_backend::arrow::{relation_schema_to_arrow, require_symbol};
use sail_plan_backend::registry::PinnedPlanBuilder;
use sail_plan_core::graph::{
    CommandId, Merge, MergeActionKind, MergeClauseKind, PlanGraph, RelationSchema,
};
use sail_plan_engine::runtime::CommandPrepareResponse;

use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::{PlanningOperation, WriteTargetHandle};
use crate::services::command::write::assignment::{
    DefaultColumnContext, build_write_expression, resolve_default_column_from_analyzed,
};
use crate::services::command::write::constraint::build_analyzed_dynamic_table_exprs;
use crate::services::command::write::evolution::{
    MergeExplicitAlignmentContext, resolve_merge_star_fields,
    validate_and_align_explicit_merge_assignment_types,
};
use crate::services::command::write::merge::builder::{
    PhysicalMergeBuilder, bind_merge_expression, build_merge_read_target,
    extract_merge_key_file_predicates, split_merge_on_predicates,
};
use crate::services::command::write::merge::clause::{
    MergeUpdateAssignmentContext, are_merge_names_equal, build_merge_update_assignments,
    merge_name_key, resolve_merge_insert_target_column,
};
use crate::services::command::write::{
    has_default_expression, is_default_expression, is_expression_volatile,
};
use crate::services::command::{name_parts, noop_prepare_response, symbol_strings};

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

pub(crate) fn prepare_merge_builder(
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
    let target_rel_schema = cmd
        .target_schema_binding
        .and_then(|idx| graph.command_schema_binding(command_id, idx))
        .map(|b| &b.schema)
        .or_else(|| graph.relation_schema(target))
        .ok_or_else(|| {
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
    let aliased_source_arrow_schema = Arc::new(Schema::new(aliased_source_fields.clone()));
    let aliased_source_df_schema =
        DFSchema::try_from(aliased_source_arrow_schema.as_ref().clone())?;
    let original_target_df_schema = DFSchema::try_from(resolved.schema.as_ref().clone())?;
    let mut combined_graph_fields: Vec<Arc<Field>> =
        target_arrow_schema.fields().iter().cloned().collect();
    combined_graph_fields.extend(aliased_source_fields.iter().cloned());
    let combined_arrow_schema = Arc::new(Schema::new(combined_graph_fields));
    let mut combined_orig_fields: Vec<Arc<Field>> =
        resolved.schema.fields().iter().cloned().collect();
    combined_orig_fields.extend(aliased_source_fields);
    let combined_orig_df_schema = DFSchema::try_from(Schema::new(combined_orig_fields))?;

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

    if pre_evolving_target {
        validate_initial_merge_reads(
            graph,
            match_condition,
            merge_clauses,
            &resolved.schema,
            &evolved_target_schema,
            target_rel_schema,
            op.config.case_sensitive,
        )?;
    }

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
    let on_expr = build_write_expression(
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
    let (generated_column_expressions, check_constraint_expressions, analyzed_defaults) =
        build_analyzed_dynamic_table_exprs(
            op,
            graph,
            command_id,
            0,
            &resolved.target.partition_by,
        )?;
    let assignment_ctx = MergeUpdateAssignmentContext {
        original_target_schema: &resolved.schema,
        evolved_target_schema: &evolved_target_schema,
        write_fields: &write_fields,
        evolved_target_names: &evolved_target_names,
        target_bindings: &target_bindings,
        target_alias: target_alias.as_deref(),
        target_table_name: &resolved.target.table_name,
        parsed_target_identifier: &parsed_target_identifier,
        iceberg_evolution: pre_evolving_target,
        with_schema_evolution,
        analyzed_defaults: &analyzed_defaults,
    };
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
                        let translated = build_write_expression(
                            op,
                            graph,
                            cond_id,
                            &combined_arrow_schema,
                            &combined_rel_schema,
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
                            &combined_arrow_schema,
                            &combined_rel_schema,
                            &assignment_ctx,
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
                        let translated = build_write_expression(
                            op,
                            graph,
                            cond_id,
                            &target_arrow_schema,
                            target_rel_schema,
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
                            &target_arrow_schema,
                            target_rel_schema,
                            &assignment_ctx,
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
                        let translated = build_write_expression(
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
                                build_write_expression(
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

    let mut default_column_expressions: Vec<(String, Expr)> = Vec::new();
    for field in resolved.schema.fields() {
        let features = ColumnFeatures::from_field(field);
        if let Some(default_value) = features.current_default_value()? {
            default_column_expressions.push((field.name().clone(), lit(default_value)));
        } else if let Some(expr) = analyzed_defaults.get(field.name()) {
            default_column_expressions.push((field.name().clone(), expr.clone()));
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
                    && !default_column_expressions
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

    let alignment_ctx = MergeExplicitAlignmentContext {
        merge_schema: &combined_orig_df_schema,
        target_schema: &original_target_df_schema,
        source_schema: &aliased_source_df_schema,
        original_target_arrow: &resolved.schema,
        evolved: pre_evolving_target.then_some(write_fields.as_slice()),
        allow_delta_new_explicit_columns: !pre_evolving_target && with_schema_evolution,
        config: &op.config,
        tz_label: &tz_label,
    };
    validate_and_align_explicit_merge_assignment_types(
        &mut matched_clauses,
        &mut not_matched_by_source_clauses,
        &mut not_matched_by_target_clauses,
        &alignment_ctx,
    )?;

    let explicit_write_fields = if pre_evolving_target || (has_star && with_schema_evolution) {
        Some(Fields::from(write_fields))
    } else {
        None
    };
    let key_file_predicates = extract_merge_key_file_predicates(
        graph,
        source,
        &resolved.schema,
        &source_column_aliases,
        &join_key_pairs,
        !not_matched_by_source_clauses.is_empty(),
    );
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
        key_file_predicates,
        generated_column_expressions,
        default_column_expressions,
        check_constraint_expressions,
    }))
}

fn validate_initial_merge_reads(
    graph: &PlanGraph,
    on_condition: sail_plan_core::graph::ExpressionId,
    clauses: &[sail_plan_core::graph::MergeClause],
    initial_target_schema: &Schema,
    evolved_target_schema: &Schema,
    target_rel_schema: &RelationSchema,
    case_sensitive: bool,
) -> PlanServiceResult<()> {
    let existing_nested_evolved = initial_target_schema
        .fields()
        .iter()
        .zip(evolved_target_schema.fields().iter())
        .any(|(old, new)| old.data_type().is_nested() && old.data_type() != new.data_type());
    if !existing_nested_evolved {
        return Ok(());
    }
    let mut initial_attrs: std::collections::HashMap<sail_plan_core::graph::AttributeId, &Field> =
        std::collections::HashMap::new();
    for (idx, field) in initial_target_schema.fields().iter().enumerate() {
        if let Some(attr) = target_rel_schema.attributes.get(idx) {
            initial_attrs.insert(attr.id, field.as_ref());
        }
    }
    check_expr_against_initial_nested_fields(graph, on_condition, &initial_attrs, case_sensitive)?;
    for clause in clauses {
        match clause.kind {
            MergeClauseKind::Matched => {
                if let Some(cond) = clause.condition {
                    check_expr_against_initial_nested_fields(
                        graph,
                        cond,
                        &initial_attrs,
                        case_sensitive,
                    )?;
                }
            }
            MergeClauseKind::NotMatchedBySource => {
                if let MergeActionKind::UpdateSet(assignments) = &clause.action {
                    for assignment in assignments {
                        check_expr_against_initial_nested_fields(
                            graph,
                            assignment.value,
                            &initial_attrs,
                            case_sensitive,
                        )?;
                    }
                }
            }
            MergeClauseKind::NotMatchedByTarget => {}
        }
    }
    Ok(())
}

fn check_expr_against_initial_nested_fields(
    graph: &PlanGraph,
    root: sail_plan_core::graph::ExpressionId,
    initial_attrs: &std::collections::HashMap<sail_plan_core::graph::AttributeId, &Field>,
    case_sensitive: bool,
) -> PlanServiceResult<()> {
    let mut stack = vec![root];
    let mut steps = 0usize;
    let bound = graph
        .expressions()
        .len()
        .saturating_mul(2)
        .saturating_add(4);
    while let Some(expr_id) = stack.pop() {
        steps += 1;
        if steps > bound {
            break;
        }
        let Some(expr) = graph.expression(expr_id) else {
            continue;
        };
        if let Some((attr_id, field_path)) = extract_resolved_struct_field_chain(graph, expr_id)
            && let Some(initial_field) = initial_attrs.get(&attr_id)
        {
            let mut cur_dt = initial_field.data_type();
            for step in &field_path {
                match cur_dt {
                    arrow_schema::DataType::Struct(children) => {
                        let Some(matched) = children.iter().find(|f| {
                            if case_sensitive {
                                f.name() == step
                            } else {
                                sail_common::utils::string::spark_case_insensitive_name_eq(
                                    f.name(),
                                    step,
                                )
                            }
                        }) else {
                            return Err(PlanServiceError::InvalidInput(format!(
                                "cannot resolve attribute `{}.{}`",
                                initial_field.name(),
                                field_path.join(".")
                            )));
                        };
                        cur_dt = matched.data_type();
                    }
                    arrow_schema::DataType::List(elem)
                    | arrow_schema::DataType::LargeList(elem)
                    | arrow_schema::DataType::FixedSizeList(elem, _) => {
                        if let arrow_schema::DataType::Struct(children) = elem.data_type() {
                            let Some(matched) = children.iter().find(|f| {
                                if case_sensitive {
                                    f.name() == step
                                } else {
                                    sail_common::utils::string::spark_case_insensitive_name_eq(
                                        f.name(),
                                        step,
                                    )
                                }
                            }) else {
                                return Err(PlanServiceError::InvalidInput(format!(
                                    "cannot resolve attribute `{}.{}`",
                                    initial_field.name(),
                                    field_path.join(".")
                                )));
                            };
                            cur_dt = matched.data_type();
                        } else {
                            break;
                        }
                    }
                    _ => break,
                }
            }
            continue;
        }
        expr.push_children(&mut stack);
    }
    Ok(())
}

fn extract_resolved_struct_field_chain(
    graph: &PlanGraph,
    expr_id: sail_plan_core::graph::ExpressionId,
) -> Option<(sail_plan_core::graph::AttributeId, Vec<String>)> {
    let mut rev_path = Vec::new();
    let mut current = expr_id;
    let mut steps = 0usize;
    let bound = graph.expressions().len().saturating_add(2);
    while steps < bound {
        steps += 1;
        let expr = graph.expression(current)?;
        match &expr.kind {
            sail_plan_core::graph::ExpressionKind::GetStructField(gsf) => {
                let name = graph.symbols().get(gsf.field_name)?.to_string();
                rev_path.push(name);
                current = gsf.expression;
            }
            sail_plan_core::graph::ExpressionKind::ExtractValue { child, extraction } => {
                let ext = graph.expression(*extraction)?;
                let sail_plan_core::graph::ExpressionKind::Literal(tv) = &ext.kind else {
                    return None;
                };
                let vid = tv.value?;
                let sail_plan_core::graph::Value::Utf8(sym) = graph.values().get(vid)? else {
                    return None;
                };
                rev_path.push(graph.symbols().get(*sym)?.to_string());
                current = *child;
            }
            sail_plan_core::graph::ExpressionKind::Column(
                sail_plan_core::graph::ColumnReference::Resolved(attr_id),
            ) => {
                if rev_path.is_empty() {
                    return None;
                }
                rev_path.reverse();
                return Some((*attr_id, rev_path));
            }
            _ => return None,
        }
    }
    None
}
