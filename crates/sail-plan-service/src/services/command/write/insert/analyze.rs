// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow_schema::{Field, Schema};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::empty::EmptyExec;
use sail_common_datafusion::datasource::{DataSourceRegistry, SinkMode};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_plan_analyzer::analysis::{
    ExternalCommandAnalysis, ExternalInsertMode, ExternalSchemaBinding, resolve_column_mapping,
};
use sail_plan_backend::arrow::{relation_schema_to_arrow, schema_from_arrow};
use sail_plan_backend::error::PlanBackendError;
use sail_plan_core::graph::{
    ColumnMapping, CommandId, Field as GraphField, Insert, InsertMode, PlanGraph, SiteId,
    WriteExistencePolicy, WriteSaveMode, WriteTarget,
};

use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::PlanningOperation;
use crate::services::command::write::constraint::{
    build_analyzed_dynamic_table_exprs_with_input, build_check_constraint_dynamic_expressions,
};
use crate::services::command::write::input::{
    InputAlignmentContext, align_delta_save_as_table_input, align_input_to_table_columns,
};
use crate::services::command::write::insert::helpers::{
    build_sql_planned_insert_mode, extract_source_qualifier_in_graph,
};
use crate::services::command::write::insert::normalize::{
    AnalyzedReplaceOnContext, build_analyzed_replace_on, build_analyzed_replace_where,
    disambiguate_replace_on_condition, resolve_dataframe_sink_mode,
};
use crate::services::command::write::insert::sink::{
    PlannedInsertMode, parse_cluster_by_identifiers,
};
use crate::services::command::write::partition::{
    ResolvedInsertPartitions, evaluate_analyzed_insert_partitions, resolve_insert_partition_clause,
};
use crate::services::command::write::replace::{
    ReplaceMatchingContext, capture_replace_using_source_keys_aligned,
    prepare_replace_matching_input,
};
use crate::services::command::write::{
    PreAnalyzedWriteMetadata, is_lakehouse_format, lake_write_capabilities,
};
use crate::services::command::{optional_symbol_string, symbol_strings};

/// Scheduled post-input semantic analysis for `Insert`: disambiguates `REPLACE ON` against the
/// resolved input and target schemas inside the authoritative `PlanGraph`, evaluates static
/// partition constants, builds analyzed `REPLACE WHERE`, generated column, default, and check
/// constraint expressions, and pins `PreAnalyzedWriteMetadata` before `PhysicalPlan`.
pub(crate) async fn analyze(
    op: &mut PlanningOperation,
    graph: &PlanGraph,
    command_id: CommandId,
    site: u32,
    _scope_id: u32,
    round: u8,
    cmd: &Insert,
) -> PlanServiceResult<ExternalCommandAnalysis> {
    let Some(command) = graph.command(command_id) else {
        return Ok(ExternalCommandAnalysis::done());
    };
    let mut pre = op
        .catalog_state
        .pre_analyzed_write(SiteId(site))
        .map(|arc| (*arc).clone())
        .unwrap_or_default();

    let input_rel_schema = graph.relation_schema(cmd.input.relation).ok_or_else(|| {
        PlanServiceError::InvalidInput("missing input relation schema for INSERT".to_string())
    })?;
    let raw_input_schema = Arc::new(relation_schema_to_arrow(
        graph.symbols(),
        graph.data_types(),
        input_rel_schema,
    )?);

    // Initial analysis pass (round == 0): disambiguate deferred `REPLACE ON`, attach fallback
    // `schema_bindings[0]` when targeting a new path with `targetAlias` or provider check
    // constraints, and schedule the follow-up pass.
    if round == 0
        && (command.defer_command_expressions || !pre.deferred_check_constraints.is_empty())
    {
        let mut analysis = ExternalCommandAnalysis::done();
        let mut needs_reanalysis = false;

        if (command.schema_bindings.is_empty()
            && (pre.deferred_replace_where_target_alias.is_some()
                || matches!(
                    cmd.mode,
                    InsertMode::ReplaceWhere(_) | InsertMode::ReplaceOn(_)
                )))
            || !pre.deferred_check_constraints.is_empty()
        {
            let portable_schema = schema_from_arrow(
                &mut analysis.symbols,
                &mut analysis.data_types,
                raw_input_schema.as_ref(),
            )?;
            let qualifier = pre
                .deferred_replace_where_target_alias
                .as_deref()
                .map(|a| analysis.symbols.intern(a).map_err(PlanBackendError::from))
                .transpose()?;
            analysis.schema_bindings = Some(vec![ExternalSchemaBinding {
                schema: portable_schema,
                qualifier,
                plan_id: None,
            }]);
            if !pre.deferred_check_constraints.is_empty() {
                let check_only_fields: Vec<Arc<Field>> = raw_input_schema
                    .fields()
                    .iter()
                    .map(|f| Arc::new(f.as_ref().clone().with_nullable(true)))
                    .collect();
                let check_only_schema = Arc::new(Schema::new(check_only_fields));
                analysis.dynamic_expressions = build_check_constraint_dynamic_expressions(
                    op,
                    &check_only_schema,
                    &pre.deferred_check_constraints,
                    0,
                    &mut analysis.symbols,
                )?;
            }
            pre.deferred_check_constraints.clear();
            needs_reanalysis = true;
        }

        if let InsertMode::ReplaceOn(replace) = &cmd.mode {
            let target_arrow = match command.schema_bindings.first() {
                Some(b) => Arc::new(relation_schema_to_arrow(
                    graph.symbols(),
                    graph.data_types(),
                    &b.schema,
                )?),
                None => Arc::clone(&raw_input_schema),
            };
            let target_alias = optional_symbol_string(graph, replace.target_alias)?;
            let source_alias = op
                .catalog_state
                .command_source_alias(SiteId(site))
                .or_else(|| extract_source_qualifier_in_graph(graph, cmd.input.relation));
            let disambiguated = disambiguate_replace_on_condition(
                op.plan_context(),
                graph,
                replace.condition,
                target_arrow.as_ref(),
                raw_input_schema.as_ref(),
                target_alias.as_deref(),
                source_alias.as_deref(),
                op.config.case_sensitive,
            )?;
            let cond_source_sym = match optional_symbol_string(graph, replace.condition_source)? {
                Some(s) => Some(
                    analysis
                        .symbols
                        .intern(&s)
                        .map_err(PlanBackendError::from)?,
                ),
                None => None,
            };
            let target_alias_sym = match target_alias.as_deref() {
                Some(a) => Some(analysis.symbols.intern(a).map_err(PlanBackendError::from)?),
                None => None,
            };
            analysis.insert_mode_override = Some(Box::new(ExternalInsertMode::ReplaceOn {
                condition: disambiguated,
                condition_source: cond_source_sym,
                target_alias: target_alias_sym,
            }));
            needs_reanalysis = true;
        }

        if command.defer_command_expressions {
            analysis.defer_command_expressions = Some(false);
            needs_reanalysis = true;
        }
        if needs_reanalysis {
            op.catalog_state
                .pin_pre_analyzed_write(SiteId(site), Arc::new(pre));
            analysis.needs_reanalysis = true;
            return Ok(analysis);
        }
    }

    // Final round: all static and dynamic command expressions have been resolved and type-checked
    // in the authoritative `PlanGraph`. Materialize typed pre-analyzed write expressions.
    pre.static_partitions = evaluate_analyzed_insert_partitions(op, graph, &cmd.partition.items)?;

    let (generated_pairs, check_constraints, default_expressions) =
        build_analyzed_dynamic_table_exprs_with_input(
            op,
            graph,
            command_id,
            0,
            &pre.partition_columns,
            Some(raw_input_schema.as_ref()),
        )?;
    pre.generated_expressions = generated_pairs.into_iter().collect();
    pre.check_constraints = check_constraints;
    pre.default_expressions = default_expressions;

    let target_rel_schema = command
        .schema_bindings
        .first()
        .map(|b| &b.schema)
        .unwrap_or(input_rel_schema);
    let target_arrow = Arc::new(relation_schema_to_arrow(
        graph.symbols(),
        graph.data_types(),
        target_rel_schema,
    )?);

    match &cmd.mode {
        InsertMode::ReplaceWhere(replace) => {
            let cond_src = optional_symbol_string(graph, replace.condition_source)?;
            let built = build_analyzed_replace_where(
                op,
                graph,
                replace.condition,
                target_rel_schema,
                &target_arrow,
                "OVERWRITE",
            )?;
            pre.replace_where = Some((built, cond_src));
        }
        InsertMode::ReplaceOn(replace) => {
            let by_name = if cmd.is_sql_insert {
                matches!(cmd.input.mapping, ColumnMapping::ByName)
            } else {
                !matches!(cmd.input.mapping, ColumnMapping::ByPosition)
            };
            let condition_source = optional_symbol_string(graph, replace.condition_source)?;
            let analyzed_ro = build_analyzed_replace_on(
                op,
                graph,
                replace.condition,
                AnalyzedReplaceOnContext {
                    condition_source,
                    target_rel_schema,
                    target_schema: &target_arrow,
                    input_rel_schema,
                    raw_input_schema: &raw_input_schema,
                    by_name,
                },
            )?;
            pre.replace_on = Some(analyzed_ro);
        }
        InsertMode::ReplaceUsing(replace) => {
            pre.replace_using = Some(symbol_strings(graph, &replace.columns)?);
        }
        InsertMode::Append | InsertMode::Overwrite | InsertMode::OverwritePartitions => {}
    }

    if matches!(cmd.target, WriteTarget::Table(_)) {
        if let Some(binding) = command.schema_bindings.first()
            && !pre.merge_schema
            && !pre.overwrite_schema
            && cmd.is_sql_insert
            && cmd.partition.items.is_empty()
            && pre.generated_expressions.is_empty()
            && pre.default_expressions.is_empty()
        {
            let target_fields: Vec<GraphField> = binding
                .schema
                .attributes
                .iter()
                .map(|a| a.field.clone())
                .collect();
            let input_fields: Vec<GraphField> = input_rel_schema
                .attributes
                .iter()
                .map(|a| a.field.clone())
                .collect();
            let _portable_mapping = resolve_column_mapping(
                graph.symbols(),
                &cmd.input.mapping,
                target_fields.as_slice(),
                input_fields.as_slice(),
                &[],
                op.config.case_sensitive,
                true,
            );
        }
        validate_insert_table_semantics(op, graph, cmd, &raw_input_schema, &pre)?;
    }

    op.catalog_state
        .pin_pre_analyzed_write(SiteId(site), Arc::new(pre));
    Ok(ExternalCommandAnalysis::done())
}

fn validate_insert_table_semantics(
    op: &PlanningOperation,
    graph: &PlanGraph,
    cmd: &Insert,
    raw_input_schema: &Arc<Schema>,
    pre: &PreAnalyzedWriteMetadata,
) -> PlanServiceResult<()> {
    if !pre.has_existing_target || pre.target_columns.is_empty() {
        return Ok(());
    }
    let context = &op.context;
    let config = &op.config;
    let state = context.state();
    let format = &pre.target_format;
    let format_caps = lake_write_capabilities(context, format);
    let dummy_input: Arc<dyn ExecutionPlan> =
        Arc::new(EmptyExec::new(Arc::clone(raw_input_schema)));

    if cmd.is_sql_insert {
        if pre.is_temp_view && !pre.static_partitions.is_empty() {
            return Err(PlanServiceError::Unsupported(
                "PARTITION for writes to temporary views".to_string(),
            ));
        }
        let mode = build_sql_planned_insert_mode(graph, cmd)?;
        let is_listing_table = !pre.is_format_path
            && context
                .extension::<DataSourceRegistry>()
                .ok()
                .and_then(|reg| reg.get_data_source(format).ok())
                .is_some_and(|ds| ds.supports_registered_partitions());
        let resolved_parts = resolve_insert_partition_clause(
            context,
            config,
            &pre.static_partitions,
            format,
            &pre.target_columns,
            &pre.target_partition_by,
            is_listing_table,
        )?;
        let (input, effective_cols) =
            if let PlannedInsertMode::ReplaceUsing { columns, by_name } = &mode {
                if !format_caps.replace_using {
                    return Err(PlanServiceError::InvalidInput(
                        "REPLACE USING requires a Delta table".to_string(),
                    ));
                }
                let rm_ctx = ReplaceMatchingContext {
                    session_ctx: context,
                    state: &state,
                    config,
                    format,
                    target_columns: &pre.target_columns,
                    table_properties: &pre.target_properties,
                    partition_by: &pre.target_partition_by,
                    columns,
                    by_name: *by_name,
                    sql_insert: true,
                    merge_schema: false,
                };
                prepare_replace_matching_input(&rm_ctx, dummy_input)?
            } else {
                (dummy_input, pre.target_columns.clone())
            };
        let extra_tail = pre
            .replace_on
            .as_ref()
            .map(|ro| ro.originals.as_slice())
            .unwrap_or(&[]);
        let align_ctx = InputAlignmentContext {
            context,
            config,
            target_columns: &effective_cols,
            mode: &mode,
            resolved_partitions: &resolved_parts,
            format,
            case_sensitive: config.case_sensitive,
            ansi_mode: config.ansi_mode,
            session_timezone: &config.session_timezone,
            extra_tail_columns: extra_tail,
            pre_analyzed: pre,
        };
        let (aligned, _) = align_input_to_table_columns(&align_ctx, input)?;
        if let PlannedInsertMode::ReplaceUsing {
            columns,
            by_name: true,
        } = &mode
        {
            let _ = capture_replace_using_source_keys_aligned(
                columns,
                raw_input_schema.as_ref(),
                aligned.schema().as_ref(),
                config.case_sensitive,
            )?;
        }
        return Ok(());
    }

    let clustering_columns = symbol_strings(graph, &cmd.input.options.clustering_columns)?;
    let has_selective = pre.has_selective_overwrite
        || pre.replace_where.is_some()
        || pre.replace_on.is_some()
        || pre.replace_using.is_some();

    if let WriteExistencePolicy::TableSave { save_mode } = cmd.existence {
        let _ = parse_cluster_by_identifiers(&clustering_columns)?;
        if matches!(save_mode, Some(WriteSaveMode::Overwrite)) && format_caps.in_place_table_replace
        {
            if pre.overwrite_schema && !has_selective {
                return Ok(());
            }
            let (effective_sink_mode, replace_on_originals) = resolve_dataframe_sink_mode(
                SinkMode::Overwrite,
                pre,
                raw_input_schema.as_ref(),
                true,
                config.case_sensitive,
            );
            let (pre_input, effective_cols) =
                if let SinkMode::OverwriteUsing { columns, .. } = &effective_sink_mode {
                    let rm_ctx = ReplaceMatchingContext {
                        session_ctx: context,
                        state: &state,
                        config,
                        format,
                        target_columns: &pre.target_columns,
                        table_properties: &pre.target_properties,
                        partition_by: &pre.target_partition_by,
                        columns,
                        by_name: true,
                        sql_insert: false,
                        merge_schema: pre.merge_schema,
                    };
                    prepare_replace_matching_input(&rm_ctx, dummy_input)?
                } else {
                    (dummy_input, pre.target_columns.clone())
                };
            let (aligned, _) = align_delta_save_as_table_input(
                context,
                config,
                pre_input,
                &effective_cols,
                pre.merge_schema,
                pre.replace_where.is_some(),
                &replace_on_originals,
                pre,
            )?;
            if let SinkMode::OverwriteUsing {
                columns,
                case_sensitive,
                ..
            } = &effective_sink_mode
            {
                let _ = capture_replace_using_source_keys_aligned(
                    columns,
                    raw_input_schema.as_ref(),
                    aligned.schema().as_ref(),
                    *case_sensitive,
                )?;
            }
        } else if matches!(save_mode, Some(WriteSaveMode::Append))
            && format_caps.staged_table_replace
            && !pre.merge_schema
        {
            let empty_parts = ResolvedInsertPartitions {
                static_values: Vec::new(),
            };
            let by_name_mode = PlannedInsertMode::InsertByName { overwrite: false };
            let align_ctx = InputAlignmentContext {
                context,
                config,
                target_columns: &pre.target_columns,
                mode: &by_name_mode,
                resolved_partitions: &empty_parts,
                format,
                case_sensitive: config.case_sensitive,
                ansi_mode: config.ansi_mode,
                session_timezone: &config.session_timezone,
                extra_tail_columns: &[],
                pre_analyzed: pre,
            };
            let _ = align_input_to_table_columns(&align_ctx, dummy_input)?;
        }
        return Ok(());
    }

    if pre.is_format_path {
        return Ok(());
    }

    let is_positional_insert = matches!(cmd.input.mapping, ColumnMapping::ByPosition)
        && matches!(
            cmd.mode,
            InsertMode::Append
                | InsertMode::Overwrite
                | InsertMode::ReplaceOn(_)
                | InsertMode::ReplaceUsing(_)
        );
    let base_sink_mode = match cmd.mode {
        InsertMode::Append => SinkMode::Append,
        InsertMode::OverwritePartitions => SinkMode::OverwritePartitions,
        _ => SinkMode::Overwrite,
    };
    let (sink_mode, replace_on_originals) = resolve_dataframe_sink_mode(
        base_sink_mode,
        pre,
        raw_input_schema.as_ref(),
        !is_positional_insert,
        config.case_sensitive,
    );
    let (pre_input, effective_cols) = if let SinkMode::OverwriteUsing { columns, .. } = &sink_mode {
        let rm_ctx = ReplaceMatchingContext {
            session_ctx: context,
            state: &state,
            config,
            format,
            target_columns: &pre.target_columns,
            table_properties: &pre.target_properties,
            partition_by: &pre.target_partition_by,
            columns,
            by_name: !is_positional_insert,
            sql_insert: false,
            merge_schema: pre.merge_schema,
        };
        prepare_replace_matching_input(&rm_ctx, dummy_input)?
    } else {
        (dummy_input, pre.target_columns.clone())
    };
    let empty_parts = ResolvedInsertPartitions {
        static_values: Vec::new(),
    };
    let by_name_mode = PlannedInsertMode::InsertByName { overwrite: false };
    let by_pos_mode = PlannedInsertMode::InsertByPosition { overwrite: false };
    if is_positional_insert {
        let align_ctx = InputAlignmentContext {
            context,
            config,
            target_columns: &effective_cols,
            mode: &by_pos_mode,
            resolved_partitions: &empty_parts,
            format,
            case_sensitive: config.case_sensitive,
            ansi_mode: config.ansi_mode,
            session_timezone: &config.session_timezone,
            extra_tail_columns: &replace_on_originals,
            pre_analyzed: pre,
        };
        let _ = align_input_to_table_columns(&align_ctx, pre_input)?;
    } else if format_caps.in_place_table_replace {
        let _ = align_delta_save_as_table_input(
            context,
            config,
            pre_input,
            &effective_cols,
            pre.merge_schema,
            pre.replace_where.is_some(),
            &replace_on_originals,
            pre,
        )?;
    } else if is_lakehouse_format(context, format) {
        let align_ctx = InputAlignmentContext {
            context,
            config,
            target_columns: &effective_cols,
            mode: &by_name_mode,
            resolved_partitions: &empty_parts,
            format,
            case_sensitive: config.case_sensitive,
            ansi_mode: config.ansi_mode,
            session_timezone: &config.session_timezone,
            extra_tail_columns: &replace_on_originals,
            pre_analyzed: pre,
        };
        let _ = align_input_to_table_columns(&align_ctx, pre_input)?;
    } else {
        let by_name_ctx = InputAlignmentContext {
            context,
            config,
            target_columns: &effective_cols,
            mode: &by_name_mode,
            resolved_partitions: &empty_parts,
            format,
            case_sensitive: config.case_sensitive,
            ansi_mode: config.ansi_mode,
            session_timezone: &config.session_timezone,
            extra_tail_columns: &replace_on_originals,
            pre_analyzed: pre,
        };
        if align_input_to_table_columns(&by_name_ctx, Arc::clone(&pre_input)).is_err() {
            let by_pos_ctx = InputAlignmentContext {
                mode: &by_pos_mode,
                ..by_name_ctx
            };
            let _ = align_input_to_table_columns(&by_pos_ctx, pre_input)?;
        }
    }
    Ok(())
}
