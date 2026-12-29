// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::execution::SessionState;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{Column, Literal};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::prelude::SessionContext;
use datafusion_common::{DataFusionError, ScalarValue};
use sail_common::utils::string::spark_case_insensitive_name_eq;
use sail_common_datafusion::catalog::{CatalogPartitionField, TableColumnStatus};
use sail_common_datafusion::column_features::ColumnFeatures;
use sail_common_datafusion::datasource::SinkMode;
use sail_plan_analyzer::analysis::insert_default_slot_count;
use sail_plan_backend::error::PlanBackendError;
use sail_plan_backend::kernel::build_physical_cast;
use sail_plan_core::graph::{
    ColumnMapping, DataType, Expression, ExpressionFragment, ExpressionId, ExpressionKind, Insert,
    Origin, PlanGraph, RelationId, RelationKind, SelectItem, TypedValue,
};

use crate::compile::scalar_value_to_graph_fragment;
use crate::config::ServicePlanConfig;
use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::PlanningOperation;
use crate::services::command::write::insert::PlannedInsertMode;
use crate::services::command::write::partition::ResolvedInsertPartitions;
use crate::services::command::write::target::lookup_insert_target_columns;
use crate::services::command::{sym_str, sym_vec};

fn collect_insert_default_slots(
    graph: &PlanGraph,
    start_rel: RelationId,
    slot_count: usize,
) -> PlanServiceResult<Vec<bool>> {
    let mut used = vec![false; slot_count];
    let mut stack = vec![start_rel];
    let mut visited = vec![false; graph.relations().len()];
    while let Some(rel_id) = stack.pop() {
        let idx = rel_id.0 as usize;
        if idx >= visited.len() || visited[idx] {
            continue;
        }
        visited[idx] = true;
        let Some(rel) = graph.relation(rel_id) else {
            continue;
        };
        match &rel.kind {
            RelationKind::Values(values) => {
                for row in &values.rows {
                    for (slot_idx, &expr_id) in row.iter().enumerate() {
                        if expr_contains_default(graph, expr_id) {
                            if !expr_is_standalone_default(graph, expr_id) {
                                return Err(PlanServiceError::InvalidInput(
                                    "DEFAULT must be a standalone INSERT value".to_string(),
                                ));
                            }
                            if slot_idx < used.len() {
                                used[slot_idx] = true;
                            }
                        }
                    }
                }
            }
            RelationKind::Project(project) => {
                for (slot_idx, item) in project.items.iter().enumerate() {
                    if let SelectItem::Expression { expression, .. } = item
                        && expr_contains_default(graph, *expression)
                    {
                        if !expr_is_standalone_default(graph, *expression) {
                            return Err(PlanServiceError::InvalidInput(
                                "DEFAULT must be a standalone INSERT value".to_string(),
                            ));
                        }
                        if slot_idx < used.len() {
                            used[slot_idx] = true;
                        }
                    }
                }
                stack.push(project.input);
            }
            RelationKind::SubqueryAlias(s) => stack.push(s.input),
            RelationKind::Limit(l) => stack.push(l.input),
            RelationKind::Sort(s) => stack.push(s.input),
            RelationKind::Filter(f) => stack.push(f.input),
            RelationKind::SetOperation(s) => {
                stack.push(s.left);
                stack.push(s.right);
            }
            _ => {}
        }
    }
    Ok(used)
}

fn expr_contains_default(graph: &PlanGraph, root: ExpressionId) -> bool {
    let mut stack = vec![root];
    let mut visited = vec![false; graph.expressions().len()];
    while let Some(id) = stack.pop() {
        let idx = id.0 as usize;
        if idx >= visited.len() || visited[idx] {
            continue;
        }
        visited[idx] = true;
        let Some(expr) = graph.expression(id) else {
            continue;
        };
        if matches!(expr.kind, ExpressionKind::DefaultColumnValue) {
            return true;
        }
        expr.push_children(&mut stack);
    }
    false
}

fn expr_is_standalone_default(graph: &PlanGraph, mut cur: ExpressionId) -> bool {
    let mut visited = vec![false; graph.expressions().len()];
    loop {
        let idx = cur.0 as usize;
        if idx >= visited.len() || visited[idx] {
            return false;
        }
        visited[idx] = true;
        let Some(expr) = graph.expression(cur) else {
            return false;
        };
        match &expr.kind {
            ExpressionKind::DefaultColumnValue => return true,
            ExpressionKind::Alias(a) => cur = a.expression,
            ExpressionKind::Cast(c) => cur = c.expression,
            _ => return false,
        }
    }
}

/// Computes portable default `ExpressionFragment`s per input slot for an `Insert` containing
/// `ExpressionKind::DefaultColumnValue`, using the captured operation snapshot.
pub(crate) async fn compute_insert_default_fragments(
    op: &mut PlanningOperation,
    graph: &PlanGraph,
    table_parts: &[String],
    insert: &Insert,
) -> PlanServiceResult<Option<Vec<Option<ExpressionFragment>>>> {
    let slot_count = insert_default_slot_count(graph, insert.input.relation);
    if slot_count == 0 {
        return Ok(None);
    }
    let used_slots = collect_insert_default_slots(graph, insert.input.relation, slot_count)?;
    if !used_slots.iter().any(|&used| used) {
        return Ok(None);
    }
    let qualified_parts = op
        .eval_context
        .qualify_object_name(table_parts)
        .unwrap_or_else(|| table_parts.to_vec());
    let target_columns =
        lookup_insert_target_columns(&op.context, &op.config, &qualified_parts).await?;
    let mode_columns = match &insert.input.mapping {
        ColumnMapping::ByColumns(cols) => Some(sym_vec(graph, cols)?),
        ColumnMapping::ByPosition | ColumnMapping::ByName => None,
    };
    let mut static_partition_cols = Vec::new();
    for item in &insert.partition.items {
        if item.value.is_some() {
            static_partition_cols.push(sym_str(graph, item.column)?);
        }
    }
    let mut fragments = Vec::with_capacity(slot_count);
    for (slot_idx, &used) in used_slots.iter().enumerate() {
        if !used {
            fragments.push(None);
            continue;
        }
        let target = map_slot_to_target_column(
            slot_idx,
            &target_columns,
            mode_columns.as_deref(),
            &static_partition_cols,
            op.config.case_sensitive,
        );
        let frag = build_target_default_fragment(op, target)?;
        fragments.push(Some(frag));
    }
    Ok(Some(fragments))
}

fn build_target_default_fragment(
    op: &mut PlanningOperation,
    col: Option<&TableColumnStatus>,
) -> PlanServiceResult<ExpressionFragment> {
    let make_null = |ctx| -> PlanServiceResult<ExpressionFragment> {
        let mut g = PlanGraph::from_empty(ctx, true, Origin::none());
        let null_dt = g
            .add_data_type(DataType::Null)
            .map_err(PlanBackendError::from)?;
        let expr_id = g
            .add_expression(Expression::new(
                ExpressionKind::Literal(TypedValue {
                    data_type: null_dt,
                    value: None,
                }),
                Origin::none(),
            ))
            .map_err(PlanBackendError::from)?;
        Ok(g.extract_expression_fragment(&[expr_id], None, Vec::new())
            .map_err(PlanBackendError::from)?)
    };
    let Some(col) = col else {
        return make_null(op.plan_context());
    };
    let features = ColumnFeatures::from_metadata_map(&col.metadata);
    if let Ok(Some(default_val)) = features.current_default_value() {
        return scalar_value_to_graph_fragment(&default_val, op.plan_context());
    }
    if let Some(default_sql) = &col.default {
        let frontend = op.sql_frontend.clone().ok_or_else(|| {
            PlanServiceError::Unsupported(
                "persisted column DEFAULT expression requires a SqlFrontend".to_string(),
            )
        })?;
        frontend
            .translate_sql_expr(default_sql, op.plan_context(), &mut op.catalog_state)
            .map_err(|e| {
                PlanServiceError::InvalidInput(format!(
                    "failed to parse DEFAULT expression '{default_sql}' for column '{}': {e}",
                    col.name
                ))
            })
    } else {
        make_null(op.plan_context())
    }
}

fn map_slot_to_target_column<'a>(
    slot_idx: usize,
    target_columns: &'a [TableColumnStatus],
    mode_columns: Option<&[String]>,
    static_partition_cols: &[String],
    case_sensitive: bool,
) -> Option<&'a TableColumnStatus> {
    let names_equal = |left: &str, right: &str| {
        if case_sensitive {
            left == right
        } else {
            spark_case_insensitive_name_eq(left, right)
        }
    };
    if let Some(columns) = mode_columns {
        let col_name = columns.get(slot_idx)?;
        return target_columns
            .iter()
            .find(|c| names_equal(&c.name, col_name));
    }
    let non_static: Vec<&TableColumnStatus> = target_columns
        .iter()
        .filter(|c| {
            !static_partition_cols
                .iter()
                .any(|p| names_equal(&c.name, p))
        })
        .collect();
    non_static.get(slot_idx).copied()
}

pub(crate) fn is_column_omittable(col: &TableColumnStatus) -> bool {
    col.generated_always_as.is_some()
        || col.identity.is_some()
        || col.default.is_some()
        || ColumnFeatures::from_metadata_map(&col.metadata)
            .current_default_value()
            .ok()
            .flatten()
            .is_some()
}

/// Aligns, renames, and casts streaming input columns to match the target table schema
/// without buffering batches in memory, returning the aligned plan and any omitted identity
/// columns to track on commit.
#[expect(clippy::too_many_arguments)]
pub(crate) fn align_input_to_table_columns(
    context: &SessionContext,
    config: &ServicePlanConfig,
    input: Arc<dyn ExecutionPlan>,
    target_columns: &[TableColumnStatus],
    mode: &PlannedInsertMode,
    resolved_partitions: &ResolvedInsertPartitions,
    format: &str,
    case_sensitive: bool,
    ansi_mode: bool,
    session_timezone: &str,
    extra_tail_columns: &[(usize, String)],
    pre_analyzed: &crate::services::command::write::PreAnalyzedWriteMetadata,
) -> datafusion_common::Result<(Arc<dyn ExecutionPlan>, Vec<String>)> {
    if target_columns.is_empty() {
        return Ok((input, Vec::new()));
    }
    let input_schema = input.schema();
    let input_fields = input_schema.fields();
    let names_equal = |left: &str, right: &str| {
        if case_sensitive {
            left == right
        } else {
            spark_case_insensitive_name_eq(left, right)
        }
    };

    let caps = crate::services::command::write::lake_write_capabilities(context, format);
    let is_lake = crate::services::command::write::is_lakehouse_format(context, format);
    let allows_positional_omittable = !is_lake || caps.allows_positional_omittable_columns;

    // Map static partition expressions (e.g. `PARTITION (p = 'x')`) by target column index.
    let mut static_partitions: std::collections::HashMap<usize, Arc<dyn PhysicalExpr>> =
        std::collections::HashMap::new();
    let mut static_partition_names: Vec<&str> = Vec::new();
    for (idx, name, scalar) in &resolved_partitions.static_values {
        static_partition_names.push(name.as_str());
        // Providers such as Delta normalize empty string partition values to NULL on write.
        let write_scalar =
            if caps.empty_string_partition_to_null && scalar.try_as_str() == Some(Some("")) {
                ScalarValue::try_from(scalar.data_type())?
            } else {
                scalar.clone()
            };
        static_partitions.insert(*idx, Arc::new(Literal::new(write_scalar)));
    }

    let mut exprs: Vec<ProjectionExpr> = Vec::with_capacity(target_columns.len());
    let mut user_gen_exprs: std::collections::HashMap<usize, Arc<dyn PhysicalExpr>> =
        std::collections::HashMap::new();
    let mut identity_columns_to_track: Vec<String> = Vec::new();
    let mut identity_gen_cols: Vec<sail_physical_plan::identity_generate::IdentityGenerateColumn> =
        Vec::new();
    let mut identity_gen_slot_by_target: std::collections::HashMap<usize, (usize, String)> =
        std::collections::HashMap::new();
    let mut schedule_identity_gen = |target_idx: usize, target: &TableColumnStatus| {
        if let Some(identity) = &target.identity {
            let gen_name = format!("__sail_identity_{target_idx}");
            let gen_idx = input_fields.len() + identity_gen_cols.len();
            identity_columns_to_track.push(target.name.clone());
            identity_gen_cols.push(
                sail_physical_plan::identity_generate::IdentityGenerateColumn {
                    output: gen_name.clone(),
                    column_name: target.name.clone(),
                    mask: None,
                    start: identity.start,
                    step: identity.step,
                    high_water_mark: identity.high_water_mark,
                },
            );
            identity_gen_slot_by_target.insert(target_idx, (gen_idx, gen_name));
            true
        } else {
            false
        }
    };
    let check_not_generated_always_identity =
        |target: &TableColumnStatus| -> datafusion_common::Result<()> {
            if target
                .identity
                .as_ref()
                .is_some_and(|i| !i.allow_explicit_insert)
            {
                return Err(DataFusionError::Plan(format!(
                    "Providing values for GENERATED ALWAYS AS IDENTITY column `{}` is not supported",
                    target.name
                )));
            }
            Ok(())
        };
    match mode {
        PlannedInsertMode::InsertByPosition { .. }
        | PlannedInsertMode::ReplaceUsing { by_name: false, .. }
        | PlannedInsertMode::ReplaceOn { by_name: false, .. } => {
            let non_static_indices: Vec<usize> = (0..target_columns.len())
                .filter(|idx| !static_partitions.contains_key(idx))
                .collect();
            let required_indices: Vec<usize> = non_static_indices
                .iter()
                .copied()
                .filter(|&idx| !is_column_omittable(&target_columns[idx]))
                .collect();
            let mut input_slot_for_target: Vec<Option<usize>> = vec![None; target_columns.len()];
            if input_fields.len() == non_static_indices.len() {
                for (in_idx, &target_idx) in non_static_indices.iter().enumerate() {
                    check_not_generated_always_identity(&target_columns[target_idx])?;
                    input_slot_for_target[target_idx] = Some(in_idx);
                }
            } else if allows_positional_omittable && input_fields.len() == required_indices.len() {
                for (in_idx, &target_idx) in required_indices.iter().enumerate() {
                    input_slot_for_target[target_idx] = Some(in_idx);
                }
            } else if allows_positional_omittable
                && input_fields.len() < non_static_indices.len()
                && non_static_indices[input_fields.len()..]
                    .iter()
                    .all(|&idx| is_column_omittable(&target_columns[idx]))
            {
                for (in_idx, &target_idx) in non_static_indices
                    .iter()
                    .take(input_fields.len())
                    .enumerate()
                {
                    check_not_generated_always_identity(&target_columns[target_idx])?;
                    input_slot_for_target[target_idx] = Some(in_idx);
                }
            } else if !static_partitions.is_empty() {
                return Err(DataFusionError::Plan(format!(
                    "INSERT has {} input columns for {} specified target columns",
                    input_fields.len(),
                    non_static_indices.len()
                )));
            } else {
                return Err(DataFusionError::Plan(format!(
                    "input schema for INSERT has {} fields, expected {}",
                    input_fields.len(),
                    non_static_indices.len()
                )));
            }
            for (target_idx, target) in target_columns.iter().enumerate() {
                if !static_partitions.contains_key(&target_idx)
                    && input_slot_for_target[target_idx].is_none()
                {
                    schedule_identity_gen(target_idx, target);
                }
            }
            for (target_idx, target) in target_columns.iter().enumerate() {
                let expr: Arc<dyn PhysicalExpr> =
                    if let Some(static_expr) = static_partitions.get(&target_idx) {
                        Arc::clone(static_expr)
                    } else if let Some(in_idx) = input_slot_for_target[target_idx] {
                        let src_field = &input_fields[in_idx];
                        let target_field = target.field();
                        let col: Arc<dyn PhysicalExpr> =
                            Arc::new(Column::new(src_field.name(), in_idx));
                        let casted = cast_if_needed(
                            col,
                            src_field.as_ref(),
                            &target_field,
                            ansi_mode,
                            session_timezone,
                            input_schema.as_ref(),
                        )?;
                        if target.generated_always_as.is_some() {
                            user_gen_exprs.insert(target_idx, Arc::clone(&casted));
                        }
                        casted
                    } else if let Some((gen_idx, gen_name)) =
                        identity_gen_slot_by_target.get(&target_idx)
                    {
                        Arc::new(Column::new(gen_name, *gen_idx))
                    } else {
                        eval_omitted_column_physical_expr(
                            context,
                            config,
                            target,
                            input_schema.as_ref(),
                            pre_analyzed,
                        )?
                    };
                exprs.push(ProjectionExpr::new(expr, target.name.clone()));
            }
        }
        PlannedInsertMode::InsertByName { .. }
        | PlannedInsertMode::ReplaceUsing { by_name: true, .. }
        | PlannedInsertMode::ReplaceOn { by_name: true, .. } => {
            // Reject duplicate input columns and static partition column overlaps.
            let mut seen_input_names: Vec<&str> = Vec::with_capacity(input_fields.len());
            for field in input_fields {
                if seen_input_names
                    .iter()
                    .any(|prev| names_equal(prev, field.name()))
                {
                    return Err(DataFusionError::Plan(format!(
                        "duplicate column in INSERT input: {}",
                        field.name()
                    )));
                }
                seen_input_names.push(field.name().as_str());
                if static_partition_names
                    .iter()
                    .any(|p| names_equal(p, field.name()))
                {
                    return Err(DataFusionError::Plan(format!(
                        "static partition column {} also specified in INSERT input",
                        field.name()
                    )));
                }
                if !target_columns
                    .iter()
                    .any(|target| names_equal(&target.name, field.name()))
                {
                    return Err(DataFusionError::Plan(format!(
                        "column not found in target table: {}",
                        field.name()
                    )));
                }
            }
            let allow_nullable_omission = caps.allows_nullable_column_omission
                || ((caps.replace_on || caps.replace_using)
                    && matches!(
                        mode,
                        PlannedInsertMode::ReplaceUsing { by_name: true, .. }
                            | PlannedInsertMode::ReplaceOn { by_name: true, .. }
                    ));
            for (target_idx, target) in target_columns.iter().enumerate() {
                if static_partitions.contains_key(&target_idx) {
                    continue;
                }
                let matched = input_fields
                    .iter()
                    .enumerate()
                    .find(|(_, f)| names_equal(f.name(), &target.name));
                if matched.is_none()
                    && (is_column_omittable(target) || (allow_nullable_omission && target.nullable))
                {
                    schedule_identity_gen(target_idx, target);
                }
            }
            for (target_idx, target) in target_columns.iter().enumerate() {
                if let Some(static_expr) = static_partitions.get(&target_idx) {
                    exprs.push(ProjectionExpr::new(
                        Arc::clone(static_expr),
                        target.name.clone(),
                    ));
                    continue;
                }
                let matched = input_fields
                    .iter()
                    .enumerate()
                    .find(|(_, f)| names_equal(f.name(), &target.name));
                let expr: Arc<dyn PhysicalExpr> = match matched {
                    Some((idx, src_field)) => {
                        check_not_generated_always_identity(target)?;
                        let target_field = target.field();
                        let col: Arc<dyn PhysicalExpr> =
                            Arc::new(Column::new(src_field.name(), idx));
                        let casted = cast_if_needed(
                            col,
                            src_field.as_ref(),
                            &target_field,
                            ansi_mode,
                            session_timezone,
                            input_schema.as_ref(),
                        )?;
                        if target.generated_always_as.is_some() {
                            user_gen_exprs.insert(target_idx, Arc::clone(&casted));
                        }
                        casted
                    }
                    None if is_column_omittable(target)
                        || (allow_nullable_omission && target.nullable) =>
                    {
                        if let Some((gen_idx, gen_name)) =
                            identity_gen_slot_by_target.get(&target_idx)
                        {
                            Arc::new(Column::new(gen_name, *gen_idx))
                        } else {
                            eval_omitted_column_physical_expr(
                                context,
                                config,
                                target,
                                input_schema.as_ref(),
                                pre_analyzed,
                            )?
                        }
                    }
                    None => {
                        return Err(DataFusionError::Plan(format!(
                            "missing value for required column: {}",
                            target.name
                        )));
                    }
                };
                exprs.push(ProjectionExpr::new(expr, target.name.clone()));
            }
        }
        PlannedInsertMode::InsertByColumns { columns, .. } => {
            if input_fields.len() != columns.len() {
                return Err(DataFusionError::Plan(format!(
                    "INSERT has {} input columns for {} specified target columns",
                    input_fields.len(),
                    columns.len()
                )));
            }
            let mut seen_col_names: Vec<&str> = Vec::with_capacity(columns.len());
            for col in columns {
                let name = col.as_str();
                if seen_col_names.iter().any(|prev| names_equal(prev, name)) {
                    return Err(DataFusionError::Plan(format!(
                        "duplicate column in INSERT column list: {name}"
                    )));
                }
                seen_col_names.push(name);
                if static_partition_names.iter().any(|p| names_equal(p, name)) {
                    return Err(DataFusionError::Plan(format!(
                        "static partition column {name} also specified in INSERT input"
                    )));
                }
                if !target_columns
                    .iter()
                    .any(|target| names_equal(&target.name, name))
                {
                    return Err(DataFusionError::Plan(format!(
                        "column not found in target table: {name}"
                    )));
                }
            }
            for (target_idx, target) in target_columns.iter().enumerate() {
                if static_partitions.contains_key(&target_idx) {
                    continue;
                }
                let pos = columns
                    .iter()
                    .position(|c| names_equal(c.as_str(), &target.name));
                if pos.is_none() {
                    if !is_column_omittable(target) && !target.nullable {
                        return Err(DataFusionError::Plan(format!(
                            "missing value for required column: {}",
                            target.name
                        )));
                    }
                    schedule_identity_gen(target_idx, target);
                }
            }
            for (target_idx, target) in target_columns.iter().enumerate() {
                if let Some(static_expr) = static_partitions.get(&target_idx) {
                    exprs.push(ProjectionExpr::new(
                        Arc::clone(static_expr),
                        target.name.clone(),
                    ));
                    continue;
                }
                let pos = columns
                    .iter()
                    .position(|c| names_equal(c.as_str(), &target.name));
                let expr: Arc<dyn PhysicalExpr> = match pos {
                    Some(idx) => {
                        check_not_generated_always_identity(target)?;
                        let src_field = &input_fields[idx];
                        let target_field = target.field();
                        let col: Arc<dyn PhysicalExpr> =
                            Arc::new(Column::new(src_field.name(), idx));
                        let casted = cast_if_needed(
                            col,
                            src_field.as_ref(),
                            &target_field,
                            ansi_mode,
                            session_timezone,
                            input_schema.as_ref(),
                        )?;
                        if target.generated_always_as.is_some() {
                            user_gen_exprs.insert(target_idx, Arc::clone(&casted));
                        }
                        casted
                    }
                    None => {
                        if let Some((gen_idx, gen_name)) =
                            identity_gen_slot_by_target.get(&target_idx)
                        {
                            Arc::new(Column::new(gen_name, *gen_idx))
                        } else {
                            eval_omitted_column_physical_expr(
                                context,
                                config,
                                target,
                                input_schema.as_ref(),
                                pre_analyzed,
                            )?
                        }
                    }
                };
                exprs.push(ProjectionExpr::new(expr, target.name.clone()));
            }
        }
        PlannedInsertMode::Replace => {
            if input_fields.len() == target_columns.len() {
                for (idx, target) in target_columns.iter().enumerate() {
                    let src_field = &input_fields[idx];
                    let target_field = target.field();
                    let col: Arc<dyn PhysicalExpr> = Arc::new(Column::new(src_field.name(), idx));
                    let expr = cast_if_needed(
                        col,
                        src_field.as_ref(),
                        &target_field,
                        ansi_mode,
                        session_timezone,
                        input_schema.as_ref(),
                    )?;
                    if target.generated_always_as.is_some() {
                        user_gen_exprs.insert(idx, Arc::clone(&expr));
                    }
                    exprs.push(ProjectionExpr::new(expr, target.name.clone()));
                }
            } else {
                return Ok((input, Vec::new()));
            }
        }
    }

    let proj_input: Arc<dyn ExecutionPlan> = if identity_gen_cols.is_empty() {
        input
    } else {
        Arc::new(
            sail_physical_plan::identity_generate::IdentityGenerateExec::try_new(
                input,
                identity_gen_cols,
                None,
            )?,
        )
    };
    let mut target_fields: Vec<Arc<arrow_schema::Field>> =
        target_columns.iter().map(|c| Arc::new(c.field())).collect();
    for (raw_idx, orig_name) in extra_tail_columns {
        let src_field = &input_fields[*raw_idx];
        exprs.push(ProjectionExpr::new(
            Arc::new(Column::new(src_field.name(), *raw_idx)),
            orig_name.clone(),
        ));
        target_fields.push(Arc::new(
            src_field.as_ref().clone().with_name(orig_name.clone()),
        ));
    }
    let target_meta_schema = arrow_schema::Schema::new(target_fields);
    let projected: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new_with_schema_metadata(
        exprs,
        proj_input,
        &target_meta_schema,
    )?);
    let final_plan = apply_generated_columns_if_needed(
        context,
        config,
        projected,
        target_columns,
        &user_gen_exprs.keys().copied().collect(),
        &target_meta_schema,
        pre_analyzed,
    )?;
    Ok((final_plan, identity_columns_to_track))
}

pub(crate) fn eval_omitted_column_physical_expr(
    context: &SessionContext,
    config: &ServicePlanConfig,
    target: &TableColumnStatus,
    input_schema: &arrow_schema::Schema,
    pre_analyzed: &crate::services::command::write::PreAnalyzedWriteMetadata,
) -> datafusion_common::Result<Arc<dyn PhysicalExpr>> {
    let session_ctx = context;
    if let Some(default_val) =
        ColumnFeatures::from_metadata_map(&target.metadata).current_default_value()?
    {
        return Ok(Arc::new(Literal::new(default_val)));
    }
    if target.default.is_some() {
        let df_expr = pre_analyzed
            .default_exprs
            .get(&target.name)
            .cloned()
            .ok_or_else(|| {
                DataFusionError::Plan(format!(
                    "missing pre-analyzed DEFAULT expression for column `{}`",
                    target.name
                ))
            })?;
        let df_schema = datafusion_common::DFSchema::try_from(input_schema.clone())?;
        let phys = session_ctx
            .state()
            .create_physical_expr(df_expr, &df_schema)?;
        let src_field = phys.return_field(input_schema)?;
        let target_field = target.field();
        return cast_if_needed(
            phys,
            src_field.as_ref(),
            &target_field,
            config.ansi_mode,
            &config.session_timezone,
            input_schema,
        );
    }
    let null_val = ScalarValue::try_from(&target.data_type)?;
    Ok(Arc::new(Literal::new(null_val)))
}

pub(crate) fn apply_generated_columns_if_needed(
    context: &SessionContext,
    config: &ServicePlanConfig,
    projected: Arc<dyn ExecutionPlan>,
    target_columns: &[TableColumnStatus],
    user_provided_gen_indices: &std::collections::HashSet<usize>,
    target_meta_schema: &arrow_schema::Schema,
    pre_analyzed: &crate::services::command::write::PreAnalyzedWriteMetadata,
) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
    let session_ctx = context;
    if !target_columns
        .iter()
        .any(|c| c.generated_always_as.is_some())
    {
        return Ok(projected);
    }
    let cur_schema = projected.schema();
    let df_schema = datafusion_common::DFSchema::try_from(cur_schema.as_ref().clone())?;
    let mut final_exprs: Vec<ProjectionExpr> = Vec::with_capacity(cur_schema.fields().len());
    for (idx, field) in cur_schema.fields().iter().enumerate() {
        let Some(target) = target_columns.get(idx) else {
            final_exprs.push(ProjectionExpr::new(
                Arc::new(Column::new(field.name(), idx)),
                field.name().clone(),
            ));
            continue;
        };
        let Some(gen_sql) = target.generated_always_as.as_deref() else {
            final_exprs.push(ProjectionExpr::new(
                Arc::new(Column::new(field.name(), idx)),
                field.name().clone(),
            ));
            continue;
        };
        let df_expr = pre_analyzed
            .generated_exprs
            .get(&target.name)
            .cloned()
            .ok_or_else(|| {
                DataFusionError::Plan(format!(
                    "missing pre-analyzed generation expression for column `{}`",
                    target.name
                ))
            })?;
        let raw_gen = session_ctx
            .state()
            .create_physical_expr(df_expr, &df_schema)?;
        let gen_src_field = raw_gen.return_field(cur_schema.as_ref())?;
        let target_field = target.field();
        let gen_expr = cast_if_needed(
            raw_gen,
            gen_src_field.as_ref(),
            &target_field,
            config.ansi_mode,
            &config.session_timezone,
            cur_schema.as_ref(),
        )?;
        let final_col_expr: Arc<dyn PhysicalExpr> = if user_provided_gen_indices.contains(&idx) {
            let user_col: Arc<dyn PhysicalExpr> = Arc::new(Column::new(field.name(), idx));
            let matches_expr: Arc<dyn PhysicalExpr> =
                Arc::new(datafusion::physical_expr::expressions::BinaryExpr::new(
                    user_col,
                    datafusion_expr::Operator::IsNotDistinctFrom,
                    Arc::clone(&gen_expr),
                ));
            let msg = format!(
                "[DELTA_GENERATED_COLUMNS_VALUE_MISMATCH] Generated column `{}` value does not match generation expression `{}`",
                target.name, gen_sql
            );
            let raise_df =
                crate::services::command::write::constraint::build_raise_error_expr(&msg);
            let raise_call = session_ctx
                .state()
                .create_physical_expr(raise_df, &df_schema)?;
            let raise_cast: Arc<dyn PhysicalExpr> =
                Arc::new(datafusion::physical_expr::expressions::CastExpr::new(
                    raise_call,
                    target.data_type.clone(),
                    None,
                ));
            Arc::new(datafusion::physical_expr::expressions::CaseExpr::try_new(
                None,
                vec![(matches_expr, gen_expr)],
                Some(raise_cast),
            )?)
        } else {
            gen_expr
        };
        final_exprs.push(ProjectionExpr::new(final_col_expr, target.name.clone()));
    }
    Ok(Arc::new(ProjectionExec::try_new_with_schema_metadata(
        final_exprs,
        projected,
        target_meta_schema,
    )?))
}

#[expect(clippy::too_many_arguments)]
pub(crate) fn prepare_delta_selective_overwrite_input(
    context: &SessionContext,
    config: &ServicePlanConfig,
    state: &SessionState,
    format: &str,
    input: Arc<dyn ExecutionPlan>,
    target_columns: &[TableColumnStatus],
    table_properties: &[(String, String)],
    partition_by: &[CatalogPartitionField],
    raw_input_schema: &Arc<arrow_schema::Schema>,
    sink_mode: &mut SinkMode,
    merge_schema: bool,
    replace_on_originals: &[(usize, String)],
    pre_analyzed: &crate::services::command::write::PreAnalyzedWriteMetadata,
) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
    let session_ctx = context;
    let (pre_input, effective_cols) = if let SinkMode::OverwriteUsing { columns, .. } = &*sink_mode
    {
        let rm_ctx = crate::services::replace_matching::ReplaceMatchingContext {
            session_ctx,
            state,
            config,
            format,
            target_columns,
            table_properties,
            partition_by,
            columns,
            by_name: true,
            sql_insert: false,
            merge_schema,
        };
        crate::services::replace_matching::prepare_replace_matching_input(&rm_ctx, input)?
    } else {
        (input, target_columns.to_vec())
    };
    let (aligned, _) = align_delta_save_as_table_input(
        context,
        config,
        pre_input,
        &effective_cols,
        merge_schema,
        true,
        replace_on_originals,
        pre_analyzed,
    )?;
    if let SinkMode::OverwriteUsing {
        columns,
        case_sensitive,
        source_keys,
    } = sink_mode
    {
        *source_keys =
            crate::services::replace_matching::capture_replace_using_source_keys_aligned(
                columns,
                raw_input_schema.as_ref(),
                aligned.schema().as_ref(),
                *case_sensitive,
            )?;
    }
    Ok(aligned)
}

pub(crate) fn align_delta_save_as_table_input(
    context: &SessionContext,
    config: &ServicePlanConfig,
    input: Arc<dyn ExecutionPlan>,
    target_columns: &[TableColumnStatus],
    merge_schema: bool,
    has_replace_where: bool,
    extra_tail_columns: &[(usize, String)],
    pre_analyzed: &crate::services::command::write::PreAnalyzedWriteMetadata,
) -> datafusion_common::Result<(Arc<dyn ExecutionPlan>, Vec<String>)> {
    if target_columns.is_empty() {
        return Ok((input, Vec::new()));
    }
    let input_schema = input.schema();
    let input_fields = input_schema.fields();
    // Delta assigns columns by name case-insensitively even in case-sensitive sessions.
    let names_equal = |left: &str, right: &str| spark_case_insensitive_name_eq(left, right);
    let mut matched_input_indices = std::collections::HashSet::new();
    let mut matched_slot_by_target: Vec<Option<usize>> = vec![None; target_columns.len()];
    for (target_idx, target) in target_columns.iter().enumerate() {
        let mut matches = input_fields
            .iter()
            .enumerate()
            .filter(|(_, f)| names_equal(f.name(), &target.name));
        if let Some((in_idx, _)) = matches.next() {
            if matches.next().is_some() {
                return Err(DataFusionError::Plan(format!(
                    "ambiguous column for table write: {}",
                    target.name
                )));
            }
            matched_slot_by_target[target_idx] = Some(in_idx);
            matched_input_indices.insert(in_idx);
        }
    }
    let extra_input_indices: Vec<usize> = (0..input_fields.len())
        .filter(|i| !matched_input_indices.contains(i))
        .collect();
    if !extra_input_indices.is_empty() && !merge_schema {
        // Leave schema mismatch handling to Delta when unknown columns appear without mergeSchema,
        // unless `replaceWhere` is active where unknown columns are explicitly rejected.
        if has_replace_where {
            return Err(DataFusionError::Plan(format!(
                "column not found in target table: {}",
                input_fields[extra_input_indices[0]].name()
            )));
        }
        return Ok((input, Vec::new()));
    }

    let mut identity_columns_to_track: Vec<String> = Vec::new();
    let mut identity_gen_cols: Vec<sail_physical_plan::identity_generate::IdentityGenerateColumn> =
        Vec::new();
    let mut identity_gen_slot_by_target: std::collections::HashMap<usize, (usize, String)> =
        std::collections::HashMap::new();
    let mut user_provided_gen_indices = std::collections::HashSet::new();

    for (target_idx, target) in target_columns.iter().enumerate() {
        if matched_slot_by_target[target_idx].is_none()
            && let Some(identity) = &target.identity
        {
            let gen_name = format!("__sail_identity_{target_idx}");
            let gen_idx = input_fields.len() + identity_gen_cols.len();
            identity_columns_to_track.push(target.name.clone());
            identity_gen_cols.push(
                sail_physical_plan::identity_generate::IdentityGenerateColumn {
                    output: gen_name.clone(),
                    column_name: target.name.clone(),
                    mask: None,
                    start: identity.start,
                    step: identity.step,
                    high_water_mark: identity.high_water_mark,
                },
            );
            identity_gen_slot_by_target.insert(target_idx, (gen_idx, gen_name));
        }
    }

    let mut exprs: Vec<ProjectionExpr> =
        Vec::with_capacity(target_columns.len() + extra_input_indices.len());
    let mut out_fields: Vec<Arc<arrow_schema::Field>> =
        Vec::with_capacity(target_columns.len() + extra_input_indices.len());
    for (target_idx, target) in target_columns.iter().enumerate() {
        let expr: Arc<dyn PhysicalExpr> = if let Some(in_idx) = matched_slot_by_target[target_idx] {
            if target
                .identity
                .as_ref()
                .is_some_and(|i| !i.allow_explicit_insert)
            {
                return Err(DataFusionError::Plan(format!(
                    "Providing values for GENERATED ALWAYS AS IDENTITY column `{}` is not supported",
                    target.name
                )));
            }
            let src_field = &input_fields[in_idx];
            let target_field = target.field();
            let col: Arc<dyn PhysicalExpr> = Arc::new(Column::new(src_field.name(), in_idx));
            if target.generated_always_as.is_some() {
                user_provided_gen_indices.insert(target_idx);
            }
            if src_field.data_type() == target_field.data_type() {
                out_fields.push(Arc::new(target_field));
            } else {
                // Do not silently cast type mismatches on saveAsTable. Let Delta validate
                // schema compatibility / reject unsupported type changes.
                out_fields.push(Arc::new(
                    src_field.as_ref().clone().with_name(target.name.clone()),
                ));
            }
            col
        } else if let Some((gen_idx, gen_name)) = identity_gen_slot_by_target.get(&target_idx) {
            out_fields.push(Arc::new(target.field()));
            Arc::new(Column::new(gen_name, *gen_idx))
        } else if has_replace_where || target.nullable || is_column_omittable(target) {
            out_fields.push(Arc::new(target.field()));
            eval_omitted_column_physical_expr(
                context,
                config,
                target,
                input_schema.as_ref(),
                pre_analyzed,
            )?
        } else {
            return Ok((input, Vec::new()));
        };
        exprs.push(ProjectionExpr::new(expr, target.name.clone()));
    }
    for extra_idx in extra_input_indices {
        let f = &input_fields[extra_idx];
        exprs.push(ProjectionExpr::new(
            Arc::new(Column::new(f.name(), extra_idx)),
            f.name().clone(),
        ));
        out_fields.push(Arc::clone(f));
    }
    for (raw_idx, orig_name) in extra_tail_columns {
        let f = &input_fields[*raw_idx];
        exprs.push(ProjectionExpr::new(
            Arc::new(Column::new(f.name(), *raw_idx)),
            orig_name.clone(),
        ));
        out_fields.push(Arc::new(f.as_ref().clone().with_name(orig_name.clone())));
    }

    let proj_input: Arc<dyn ExecutionPlan> = if identity_gen_cols.is_empty() {
        input
    } else {
        Arc::new(
            sail_physical_plan::identity_generate::IdentityGenerateExec::try_new(
                input,
                identity_gen_cols,
                None,
            )?,
        )
    };
    let out_meta_schema = arrow_schema::Schema::new(out_fields);
    let projected: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new_with_schema_metadata(
        exprs,
        proj_input,
        &out_meta_schema,
    )?);
    let final_plan = apply_generated_columns_if_needed(
        context,
        config,
        projected,
        target_columns,
        &user_provided_gen_indices,
        &out_meta_schema,
        pre_analyzed,
    )?;
    Ok((final_plan, identity_columns_to_track))
}

fn cast_if_needed(
    expr: Arc<dyn PhysicalExpr>,
    src_field: &arrow_schema::Field,
    target_field: &arrow_schema::Field,
    ansi_mode: bool,
    session_timezone: &str,
    schema: &arrow_schema::Schema,
) -> datafusion_common::Result<Arc<dyn PhysicalExpr>> {
    let source_is_variant = sail_common_datafusion::variant::is_variant_storage_field(src_field);
    let target_is_variant = sail_common_datafusion::variant::is_variant_storage_field(target_field);
    if source_is_variant && target_is_variant {
        return Ok(expr);
    }
    let needs_variant = source_is_variant != target_is_variant;
    let needs_uuid = sail_common_datafusion::uuid::contains_uuid(src_field)
        || sail_common_datafusion::uuid::contains_uuid(target_field);
    if src_field.data_type() == target_field.data_type() && !needs_uuid && !needs_variant {
        Ok(expr)
    } else {
        build_physical_cast(
            expr,
            target_field,
            false,
            ansi_mode,
            session_timezone,
            schema,
        )
        .map_err(|e| DataFusionError::Plan(e.to_string()))
    }
}
