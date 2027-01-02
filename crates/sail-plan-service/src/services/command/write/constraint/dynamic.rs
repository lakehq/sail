// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;

use arrow_schema::{Field, Schema};
use datafusion_expr::Expr;
use sail_common::utils::string::spark_case_insensitive_name_eq;
use sail_common_datafusion::catalog::TableColumnStatus;
use sail_common_datafusion::column_features::ColumnFeatures;
use sail_common_datafusion::datasource::{DeltaCheckConstraintExpr, DeltaConstraintViolation};
use sail_common_datafusion::lakesource::{
    LakeCheckConstraint, LakeSource, LakeWriteRequirementsRequest, WriteOutputKind,
};
use sail_plan_analyzer::analysis::ExternalDynamicExpression;
use sail_plan_backend::arrow::relation_schema_to_arrow;
use sail_plan_backend::error::PlanBackendError;
use sail_plan_backend::kernel::build_datafusion_expression_for_schema;
use sail_plan_core::graph::{
    CommandId, CommandPhysicalRequirements, DynamicExpressionRole, DynamicExpressionStatus,
    ExpressionScope, ExpressionUseContext, PlanGraph, RelationSchema, SymbolTable,
};

use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::PlanningOperation;
use crate::services::command::write::constraint::check::{
    rewrite_expr_for_string_partition_normalization, validate_check_expression,
    validate_resolved_delta_check_expression,
};
use crate::services::command::write::{is_expression_volatile, physical_requirements_from_lake};

pub(crate) type AnalyzedDynamicTableExprs = (
    Vec<(String, Expr)>,
    Vec<DeltaCheckConstraintExpr>,
    HashMap<String, Expr>,
);

pub(crate) fn build_check_constraint_dynamic_expressions(
    op: &mut PlanningOperation,
    target_schema: &Arc<Schema>,
    constraints: &[LakeCheckConstraint],
    schema_binding_index: u32,
    symbols: &mut SymbolTable,
) -> PlanServiceResult<Vec<ExternalDynamicExpression>> {
    let col_names: Vec<String> = target_schema
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    let mut out = Vec::with_capacity(constraints.len());
    for constraint in constraints {
        let frontend = op.require_sql_frontend_arc()?;
        let fragment = frontend
            .translate_sql_expr(
                &constraint.expression,
                op.plan_context(),
                &mut op.catalog_state,
            )
            .map_err(|e| {
                let msg = e.to_string();
                if msg.to_ascii_lowercase().contains("subquery")
                    || msg.to_ascii_lowercase().contains("subqueries")
                {
                    PlanServiceError::InvalidInput(format!(
                        "[DELTA_UNSUPPORTED_EXPRESSION_CHECK_CONSTRAINT] CHECK constraint `{}` cannot use windows or subqueries",
                        constraint.name
                    ))
                } else {
                    PlanServiceError::InvalidInput(format!(
                        "failed to analyze Delta CHECK constraint `{}` expression `{}`: {msg}",
                        constraint.name, constraint.expression
                    ))
                }
            })?;
        let preview = fragment.to_eval_graph().map_err(PlanBackendError::from)?;
        if let Some(&root_expr) = fragment.roots.first() {
            validate_check_expression(
                &op.context,
                &preview,
                root_expr,
                &constraint.name,
                &col_names,
                &[],
                op.config.case_sensitive,
            )?;
        }
        let violation_tag = match &constraint.violation {
            DeltaConstraintViolation::Check => "check".to_string(),
            DeltaConstraintViolation::NotNull { column } => format!("notnull:{column}"),
            DeltaConstraintViolation::ReplaceWhere => "replacewhere".to_string(),
            DeltaConstraintViolation::Invariant { column } => format!("invariant:{column}"),
        };
        let label = symbols
            .intern(&format!(
                "{}\0{}\0{}",
                constraint.name, violation_tag, constraint.expression
            ))
            .map_err(PlanBackendError::from)?;
        out.push(ExternalDynamicExpression {
            fragment,
            root_index: 0,
            role: DynamicExpressionRole::CheckConstraint,
            label: Some(label),
            scope: ExpressionScope::schema(schema_binding_index, None),
            context: ExpressionUseContext::predicate(),
        });
    }
    Ok(out)
}

/// Collects portable `ExternalDynamicExpression`s for all provider-declared check constraints,
/// generated columns, and SQL column defaults on `target_schema`, `live_properties`, and
/// `write_options` so they are analyzed directly in the authoritative `PlanGraph` schedule.
pub(crate) async fn collect_table_dynamic_expressions_with_options(
    op: &mut PlanningOperation,
    lake_source: &dyn LakeSource,
    target_schema: &Arc<Schema>,
    live_properties: &[(String, String)],
    write_options: &[(String, String)],
    schema_binding_index: u32,
    symbols: &mut SymbolTable,
) -> PlanServiceResult<(Vec<ExternalDynamicExpression>, CommandPhysicalRequirements)> {
    let caps = lake_source.write_capabilities();
    let req = lake_source
        .write_requirements(
            &op.context.state(),
            LakeWriteRequirementsRequest {
                table_properties: live_properties.to_vec(),
                write_options: write_options.to_vec(),
                schema: Arc::clone(target_schema),
                kind: WriteOutputKind::Insert,
                is_replace: false,
            },
        )
        .await?;
    let physical_reqs = physical_requirements_from_lake(&req, symbols)?;
    let mut out = Vec::new();

    if caps.check_constraints {
        out.extend(build_check_constraint_dynamic_expressions(
            op,
            target_schema,
            &req.check_constraints,
            schema_binding_index,
            symbols,
        )?);
    }

    if caps.generated_columns {
        for (col_name, gen_sql) in req.generated_columns {
            let frontend = op.require_sql_frontend_arc()?;
            let fragment = frontend
                .translate_sql_expr(&gen_sql, op.plan_context(), &mut op.catalog_state)
                .map_err(|e| {
                    PlanServiceError::InvalidInput(format!(
                        "failed to analyze generation expression `{gen_sql}`: {e}"
                    ))
                })?;
            let label = symbols.intern(&col_name).map_err(PlanBackendError::from)?;
            out.push(ExternalDynamicExpression {
                fragment,
                root_index: 0,
                role: DynamicExpressionRole::GeneratedColumn,
                label: Some(label),
                scope: ExpressionScope::schema(schema_binding_index, None),
                context: ExpressionUseContext::scalar(),
            });
        }
    }

    for (col_name, default_sql) in req.default_columns {
        let frontend = op.require_sql_frontend_arc()?;
        let fragment = frontend
            .translate_sql_expr(&default_sql, op.plan_context(), &mut op.catalog_state)
            .map_err(|e| {
                PlanServiceError::InvalidInput(format!(
                    "failed to analyze DEFAULT expression `{default_sql}`: {e}"
                ))
            })?;
        let label = symbols.intern(&col_name).map_err(PlanBackendError::from)?;
        out.push(ExternalDynamicExpression {
            fragment,
            root_index: 0,
            role: DynamicExpressionRole::ColumnDefault,
            label: Some(label),
            scope: ExpressionScope::empty(),
            context: ExpressionUseContext::scalar(),
        });
    }

    Ok((out, physical_reqs))
}

/// Collects portable `ExternalDynamicExpression`s for all provider-declared check constraints,
/// generated columns, and SQL column defaults on `target_schema` + `live_properties` so they are
/// analyzed directly in the authoritative `PlanGraph` schedule without temporary graphs.
pub(crate) async fn collect_table_dynamic_expressions(
    op: &mut PlanningOperation,
    lake_source: &dyn LakeSource,
    target_schema: &Arc<Schema>,
    live_properties: &[(String, String)],
    schema_binding_index: u32,
    symbols: &mut SymbolTable,
) -> PlanServiceResult<(Vec<ExternalDynamicExpression>, CommandPhysicalRequirements)> {
    collect_table_dynamic_expressions_with_options(
        op,
        lake_source,
        target_schema,
        live_properties,
        &[],
        schema_binding_index,
        symbols,
    )
    .await
}

/// Collects `TableColumnStatus::default` SQL expressions not already covered by `ColumnFeatures`
/// metadata into `DynamicExpressionRole::ColumnDefault` items for authoritative scheduling.
pub(crate) fn collect_column_status_default_expressions(
    op: &mut PlanningOperation,
    columns: &[TableColumnStatus],
    existing: &[ExternalDynamicExpression],
    symbols: &mut SymbolTable,
) -> PlanServiceResult<Vec<ExternalDynamicExpression>> {
    let mut out = Vec::new();
    for col in columns {
        let Some(default_sql) = col.default.as_deref() else {
            continue;
        };
        if ColumnFeatures::from_metadata_map(&col.metadata)
            .current_default_value()
            .ok()
            .flatten()
            .is_some()
        {
            continue;
        }
        let already = existing.iter().any(|item| {
            matches!(item.role, DynamicExpressionRole::ColumnDefault)
                && item
                    .label
                    .and_then(|s| symbols.get(s))
                    .is_some_and(|n| n == col.name)
        });
        if already {
            continue;
        }
        let frontend = op.require_sql_frontend_arc()?;
        let fragment = frontend
            .translate_sql_expr(default_sql, op.plan_context(), &mut op.catalog_state)
            .map_err(|e| {
                PlanServiceError::InvalidInput(format!(
                    "failed to analyze DEFAULT expression `{default_sql}`: {e}"
                ))
            })?;
        let label = symbols.intern(&col.name).map_err(PlanBackendError::from)?;
        out.push(ExternalDynamicExpression {
            fragment,
            root_index: 0,
            role: DynamicExpressionRole::ColumnDefault,
            label: Some(label),
            scope: ExpressionScope::empty(),
            context: ExpressionUseContext::scalar(),
        });
    }
    Ok(out)
}

/// Builds DataFusion expressions for already-analyzed `CheckConstraint`, `GeneratedColumn`, and
/// `ColumnDefault` entries stored in `command.dynamic_expressions` on the authoritative
/// `PlanGraph`.
pub(crate) fn build_analyzed_dynamic_table_exprs(
    op: &PlanningOperation,
    graph: &PlanGraph,
    command_id: CommandId,
    schema_binding_index: u32,
    partition_columns: &[String],
) -> PlanServiceResult<AnalyzedDynamicTableExprs> {
    build_analyzed_dynamic_table_exprs_with_input(
        op,
        graph,
        command_id,
        schema_binding_index,
        partition_columns,
        None,
    )
}

pub(crate) fn build_analyzed_dynamic_table_exprs_with_input(
    op: &PlanningOperation,
    graph: &PlanGraph,
    command_id: CommandId,
    schema_binding_index: u32,
    partition_columns: &[String],
    input_nullability_schema: Option<&Schema>,
) -> PlanServiceResult<AnalyzedDynamicTableExprs> {
    let Some(command) = graph.command(command_id) else {
        return Ok((Vec::new(), Vec::new(), HashMap::new()));
    };
    let binding = graph.command_schema_binding(command_id, schema_binding_index);
    let binding_arrow = match binding {
        Some(b) => Some(Arc::new(relation_schema_to_arrow(
            graph.symbols(),
            graph.data_types(),
            &b.schema,
        )?)),
        None => None,
    };
    let check_arrow = match (&binding_arrow, input_nullability_schema) {
        (Some(base), Some(in_schema)) => {
            let fields: Vec<Arc<Field>> = base
                .fields()
                .iter()
                .enumerate()
                .map(|(idx, f)| {
                    let matched_in = in_schema
                        .fields()
                        .iter()
                        .find(|inf| {
                            if op.config.case_sensitive {
                                inf.name() == f.name()
                            } else {
                                spark_case_insensitive_name_eq(inf.name(), f.name())
                            }
                        })
                        .or_else(|| in_schema.fields().get(idx));
                    if let Some(inf) = matched_in
                        && inf.data_type() == f.data_type()
                        && !inf.is_nullable()
                        && f.is_nullable()
                    {
                        Arc::new(f.as_ref().clone().with_nullable(false))
                    } else {
                        Arc::clone(f)
                    }
                })
                .collect();
            Some(Arc::new(Schema::new(fields)))
        }
        (base, _) => base.clone(),
    };
    let empty_rel = RelationSchema::new(Vec::new());
    let empty_arrow = Arc::new(Schema::empty());

    let mut generated_expressions = Vec::new();
    let mut check_expressions = Vec::new();
    let mut default_expressions = HashMap::new();

    for dyn_expr in &command.dynamic_expressions {
        if matches!(dyn_expr.status, DynamicExpressionStatus::Failed) {
            continue;
        }
        let label = dyn_expr
            .label
            .and_then(|s| graph.symbols().get(s))
            .unwrap_or("");
        match dyn_expr.role {
            DynamicExpressionRole::GeneratedColumn => {
                let (Some(b), Some(arrow_s)) = (binding, binding_arrow.as_ref()) else {
                    continue;
                };
                let expr = build_datafusion_expression_for_schema(
                    graph,
                    dyn_expr.expression,
                    arrow_s,
                    Some(&b.schema),
                    op.kernels.as_ref(),
                    &op.registry,
                )?
                .ok_or_else(|| {
                    PlanServiceError::InvalidInput(format!(
                        "failed to build analyzed generation expression for column `{label}`"
                    ))
                })?;
                generated_expressions.push((label.to_string(), expr));
            }
            DynamicExpressionRole::CheckConstraint => {
                let (Some(b), Some(arrow_s)) = (binding, check_arrow.as_ref()) else {
                    continue;
                };
                let mut parts = label.splitn(3, '\0');
                let name = parts.next().unwrap_or("");
                let violation_tag = parts.next().unwrap_or("check");
                let source = parts.next().unwrap_or("");
                let violation = if let Some(col) = violation_tag.strip_prefix("notnull:") {
                    DeltaConstraintViolation::NotNull {
                        column: col.to_string(),
                    }
                } else if let Some(col) = violation_tag.strip_prefix("invariant:") {
                    DeltaConstraintViolation::Invariant {
                        column: col.to_string(),
                    }
                } else if violation_tag == "replacewhere" {
                    DeltaConstraintViolation::ReplaceWhere
                } else {
                    DeltaConstraintViolation::Check
                };
                if is_expression_volatile(graph, dyn_expr.expression) {
                    return Err(PlanServiceError::InvalidInput(format!(
                        "[DELTA_NON_DETERMINISTIC_EXPRESSION_IN_CHECK_CONSTRAINT] CHECK constraint `{name}` cannot use a nondeterministic expression"
                    )));
                }
                let expr = build_datafusion_expression_for_schema(
                    graph,
                    dyn_expr.expression,
                    arrow_s,
                    Some(&b.schema),
                    op.kernels.as_ref(),
                    &op.registry,
                )?
                .ok_or_else(|| {
                    PlanServiceError::InvalidInput(format!(
                        "[DELTA_INVALID_CHECK_CONSTRAINT_REFERENCES] CHECK constraint `{name}`: failed to build expression"
                    ))
                })?;
                if expr.is_volatile() {
                    return Err(PlanServiceError::InvalidInput(format!(
                        "[DELTA_NON_DETERMINISTIC_EXPRESSION_IN_CHECK_CONSTRAINT] CHECK constraint `{name}` cannot use a nondeterministic expression"
                    )));
                }
                validate_resolved_delta_check_expression(name, source, &expr, arrow_s)?;
                let expr = rewrite_expr_for_string_partition_normalization(
                    expr,
                    arrow_s.as_ref(),
                    partition_columns,
                    op.config.case_sensitive,
                )?;
                check_expressions.push(DeltaCheckConstraintExpr {
                    name: name.to_string(),
                    expression: source.to_string(),
                    expr,
                    violation,
                });
            }
            DynamicExpressionRole::ColumnDefault => {
                let expr = build_datafusion_expression_for_schema(
                    graph,
                    dyn_expr.expression,
                    &empty_arrow,
                    Some(&empty_rel),
                    op.kernels.as_ref(),
                    &op.registry,
                )?
                .ok_or_else(|| {
                    PlanServiceError::InvalidInput(format!(
                        "failed to build analyzed DEFAULT expression for column `{label}`"
                    ))
                })?;
                default_expressions.insert(label.to_string(), expr);
            }
            DynamicExpressionRole::OptionPredicate
            | DynamicExpressionRole::SchemaEvolutionProposal
            | DynamicExpressionRole::Standalone => {}
        }
    }
    Ok((
        generated_expressions,
        check_expressions,
        default_expressions,
    ))
}
