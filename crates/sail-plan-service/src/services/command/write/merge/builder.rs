// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow::datatypes::Field;
use arrow_schema::{Fields, Schema};
use async_trait::async_trait;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::execution::SessionState;
use datafusion::physical_expr::expressions;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion_common::{Column, ScalarValue};
use datafusion_expr::{Expr, Operator, lit};
use sail_common_datafusion::datasource::{
    DeltaCheckConstraintExpr, MergeMatchedClause, MergeNotMatchedBySourceClause,
    MergeNotMatchedByTargetClause, RowLevelTarget, SourceInfo,
};
use sail_common_datafusion::lakesource::{LakeSource, PhysicalMergeRequest};
use sail_common_datafusion::logical_expr::ExprWithSource;
use sail_common_datafusion::utils::datetime::resolve_spark_timezone;
use sail_logical_plan::row_level::{StructFieldAlignment, align_row_level_value};
use sail_plan_backend::error::{PlanBackendError, PlanBackendResult};
use sail_plan_backend::finalize::{
    finalize_provider_execution_plan, without_datafusion_optimizers,
};
use sail_plan_backend::registry::PinnedPlanBuilder;

use crate::config::ServicePlanConfig;
use crate::error::PlanServiceResult;

pub(crate) struct PhysicalMergeBuilder {
    pub config: ServicePlanConfig,
    pub lake_source: Arc<dyn LakeSource>,
    pub target_source_info: SourceInfo,
    pub target: RowLevelTarget,
    pub target_alias: Option<String>,
    pub source_alias: Option<String>,
    pub with_schema_evolution: bool,
    pub write_fields: Option<Fields>,
    pub source_column_aliases: Vec<(String, String)>,
    pub on_condition: ExprWithSource,
    pub matched_clauses: Vec<MergeMatchedClause>,
    pub not_matched_by_source_clauses: Vec<MergeNotMatchedBySourceClause>,
    pub not_matched_by_target_clauses: Vec<MergeNotMatchedByTargetClause>,
    pub join_key_pairs: Vec<(Expr, Expr)>,
    pub residual_predicates: Vec<Expr>,
    pub target_only_predicates: Vec<Expr>,
    pub key_file_predicates: Vec<Expr>,
    pub generated_column_expressions: Vec<(String, Expr)>,
    pub default_column_expressions: Vec<(String, Expr)>,
    pub check_constraint_expressions: Vec<DeltaCheckConstraintExpr>,
}

#[async_trait]
impl PinnedPlanBuilder for PhysicalMergeBuilder {
    async fn build(
        &self,
        inputs: Vec<Arc<dyn ExecutionPlan>>,
        state: &SessionState,
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
        let Some(raw_source) = inputs.into_iter().next() else {
            return Err(PlanBackendError::Admission(
                "MERGE source plan is missing".to_string(),
            ));
        };
        let src_schema = raw_source.schema();
        let alias_exprs: Vec<ProjectionExpr> = src_schema
            .fields()
            .iter()
            .enumerate()
            .zip(self.source_column_aliases.iter())
            .map(|((idx, field), (_, alias))| {
                ProjectionExpr::new(
                    Arc::new(expressions::Column::new(field.name(), idx)),
                    alias.clone(),
                )
            })
            .collect();
        let aliased_source: Arc<dyn ExecutionPlan> =
            Arc::new(ProjectionExec::try_new(alias_exprs, raw_source)?);
        let request = PhysicalMergeRequest {
            target_source_info: self.target_source_info.clone(),
            target: self.target.clone(),
            target_alias: self.target_alias.clone(),
            source_alias: self.source_alias.clone(),
            source_plan: aliased_source,
            with_schema_evolution: self.with_schema_evolution,
            merge_nested_type_coercion: self.config.merge_nested_type_coercion,
            write_fields: self.write_fields.clone(),
            case_sensitive: self.config.case_sensitive,
            session_timezone: Arc::from(
                resolve_spark_timezone(&self.config.session_timezone).as_ref(),
            ),
            source_column_aliases: self.source_column_aliases.clone(),
            on_condition: self.on_condition.clone(),
            matched_clauses: self.matched_clauses.clone(),
            not_matched_by_source_clauses: self.not_matched_by_source_clauses.clone(),
            not_matched_by_target_clauses: self.not_matched_by_target_clauses.clone(),
            join_key_pairs: self.join_key_pairs.clone(),
            residual_predicates: self.residual_predicates.clone(),
            target_only_predicates: self.target_only_predicates.clone(),
            key_file_predicates: self.key_file_predicates.clone(),
            generated_column_expressions: self.generated_column_expressions.clone(),
            default_column_expressions: self.default_column_expressions.clone(),
            check_constraint_expressions: self.check_constraint_expressions.clone(),
        };
        let no_opt_state = without_datafusion_optimizers(state);
        let plan = self
            .lake_source
            .plan_physical_merge(&no_opt_state, request)
            .await?;
        finalize_provider_execution_plan(plan, state.config_options().as_ref())
    }
}

pub(crate) fn build_merge_read_target(
    original_schema: &Arc<Schema>,
    write_fields: &[Field],
    case_sensitive: bool,
    tz_label: &str,
) -> PlanServiceResult<(Arc<Schema>, HashMap<String, Expr>)> {
    let mut columns: Vec<Arc<Field>> = Vec::with_capacity(write_fields.len());
    let mut bindings = HashMap::new();
    for (idx, field) in write_fields.iter().enumerate() {
        if let Some(original) = original_schema.fields().get(idx) {
            if field.data_type() == original.data_type() {
                columns.push(Arc::clone(original));
                continue;
            }
            let aligned = align_row_level_value(
                Expr::Column(Column::from_name(original.name())),
                original.data_type(),
                field.data_type(),
                case_sensitive,
                StructFieldAlignment::FillMissingWithNull,
                tz_label,
            )?;
            columns.push(Arc::new(field.clone().with_name(original.name())));
            bindings.insert(original.name().clone(), aligned);
        } else {
            let null_expr = lit(ScalarValue::try_new_null(field.data_type())?);
            columns.push(Arc::new(field.clone()));
            bindings.insert(field.name().clone(), null_expr);
        }
    }
    if bindings.is_empty() {
        return Ok((Arc::clone(original_schema), bindings));
    }
    Ok((
        Arc::new(Schema::new_with_metadata(
            columns,
            original_schema.metadata().clone(),
        )),
        bindings,
    ))
}

pub(crate) fn bind_merge_expression(
    expr: Expr,
    bindings: &HashMap<String, Expr>,
) -> PlanServiceResult<Expr> {
    if bindings.is_empty() {
        return Ok(expr);
    }
    Ok(expr
        .transform_up(|node| {
            if let Expr::Column(col) = &node
                && let Some(replacement) = bindings.get(&col.name)
            {
                return Ok(Transformed::yes(replacement.clone()));
            }
            Ok(Transformed::no(node))
        })?
        .data)
}

pub(crate) fn split_merge_on_predicates(
    expr: &Expr,
    target_cols: &HashSet<String>,
    source_cols: &HashSet<String>,
) -> (Vec<(Expr, Expr)>, Vec<Expr>, Vec<Expr>) {
    let mut conjuncts = Vec::new();
    collect_and_conjuncts(expr, &mut conjuncts);
    let mut join_keys = Vec::new();
    let mut residuals = Vec::new();
    let mut target_only = Vec::new();
    for c in conjuncts {
        if let Expr::BinaryExpr(bin) = &c
            && bin.op == Operator::Eq
        {
            let l_cols = expr_column_names(&bin.left);
            let r_cols = expr_column_names(&bin.right);
            let l_target = !l_cols.is_empty() && l_cols.iter().all(|n| target_cols.contains(n));
            let r_source = !r_cols.is_empty() && r_cols.iter().all(|n| source_cols.contains(n));
            let l_source = !l_cols.is_empty() && l_cols.iter().all(|n| source_cols.contains(n));
            let r_target = !r_cols.is_empty() && r_cols.iter().all(|n| target_cols.contains(n));
            if l_target && r_source {
                join_keys.push((*bin.left.clone(), *bin.right.clone()));
                continue;
            }
            if l_source && r_target {
                join_keys.push((*bin.right.clone(), *bin.left.clone()));
                continue;
            }
        }
        let cols = expr_column_names(&c);
        if !cols.is_empty() && cols.iter().all(|n| target_cols.contains(n)) {
            target_only.push(c.clone());
        }
        residuals.push(c);
    }
    (join_keys, residuals, target_only)
}

fn collect_and_conjuncts(expr: &Expr, out: &mut Vec<Expr>) {
    if let Expr::BinaryExpr(bin) = expr
        && bin.op == Operator::And
    {
        collect_and_conjuncts(&bin.left, out);
        collect_and_conjuncts(&bin.right, out);
    } else {
        out.push(expr.clone());
    }
}

fn expr_column_names(expr: &Expr) -> Vec<String> {
    let mut names = Vec::new();
    let _ = expr.apply(|node| {
        if let Expr::Column(col) = node {
            names.push(col.name.clone());
        }
        Ok(TreeNodeRecursion::Continue)
    });
    names
}

const MAX_MERGE_KEY_FILE_VALUES: usize = 64;

/// Extracts target file-level pruning predicates from bounded source join keys in the unified
/// `PlanGraph`, matching Sail `merge_key_file_predicates` semantics.
pub(crate) fn extract_merge_key_file_predicates(
    graph: &sail_plan_core::graph::PlanGraph,
    source_rel: sail_plan_core::graph::RelationId,
    target_schema: &arrow_schema::Schema,
    source_column_aliases: &[(String, String)],
    join_key_pairs: &[(datafusion_expr::Expr, datafusion_expr::Expr)],
    has_not_matched_by_source: bool,
) -> Vec<datafusion_expr::Expr> {
    use arrow_schema::DataType;

    if has_not_matched_by_source {
        return Vec::new();
    }
    let mut out = Vec::new();
    for (target_expr, source_expr) in join_key_pairs {
        let datafusion_expr::Expr::Column(target_col) = target_expr else {
            continue;
        };
        let Ok(target_field) = target_schema.field_with_name(&target_col.name) else {
            continue;
        };
        let key_type = target_field.data_type();
        if !(key_type.is_integer()
            || matches!(
                key_type,
                DataType::Date32 | DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8
            ))
        {
            continue;
        }
        let datafusion_expr::Expr::Column(source_col) = source_expr else {
            continue;
        };
        let Some(src_idx) = source_column_aliases
            .iter()
            .position(|(_, alias)| alias == &source_col.name)
        else {
            continue;
        };
        let Some(raw_values) = extract_graph_column_values(graph, source_rel, src_idx, 64) else {
            continue;
        };
        let Some(casted) = cast_and_dedup_key_values(raw_values, key_type) else {
            continue;
        };
        let literals: Vec<datafusion_expr::Expr> = casted
            .into_iter()
            .filter(|v| !v.is_null())
            .map(lit)
            .collect();
        let pred = if literals.is_empty() {
            lit(false)
        } else {
            datafusion_expr::Expr::Column(Column::from_name(target_field.name()))
                .in_list(literals, false)
        };
        out.push(pred);
    }
    out
}

fn cast_and_dedup_key_values(
    values: Vec<ScalarValue>,
    target_type: &arrow_schema::DataType,
) -> Option<Vec<ScalarValue>> {
    let mut seen = std::collections::HashSet::new();
    let mut distinct = Vec::new();
    for val in values {
        let converted = if val.data_type() == *target_type {
            val
        } else if val.is_null() {
            ScalarValue::try_new_null(target_type).ok()?
        } else {
            let arr = val.to_array_of_size(1).ok()?;
            let casted = arrow::compute::cast(&arr, target_type).ok()?;
            ScalarValue::try_from_array(&casted, 0).ok()?
        };
        if seen.insert(converted.clone()) {
            if seen.len() > MAX_MERGE_KEY_FILE_VALUES {
                return None;
            }
            distinct.push(converted);
        }
    }
    Some(distinct)
}

fn extract_graph_column_values(
    graph: &sail_plan_core::graph::PlanGraph,
    rel_id: sail_plan_core::graph::RelationId,
    col_idx: usize,
    fuel: usize,
) -> Option<Vec<ScalarValue>> {
    use sail_plan_core::graph::{Deferred, RelationKind, SelectItem};

    if fuel == 0 {
        return None;
    }
    let rel = graph.relation(rel_id)?;
    match &rel.kind {
        RelationKind::SubqueryAlias(alias) => {
            extract_graph_column_values(graph, alias.input, col_idx, fuel - 1)
        }
        RelationKind::Cooperative(coop) => {
            extract_graph_column_values(graph, coop.input, col_idx, fuel - 1)
        }
        RelationKind::Filter(filter) => {
            let input_schema = graph.relation_schema(filter.input)?;
            let attr_id = input_schema.attributes.get(col_idx)?.id;
            if let Some(vals) = extract_filter_key_values(graph, filter.predicate, attr_id) {
                return Some(vals);
            }
            extract_graph_column_values(graph, filter.input, col_idx, fuel - 1)
        }
        RelationKind::Scan(scan) => {
            let Deferred::Ready(read) = &scan.read else {
                return None;
            };
            let schema = graph.relation_schema(rel_id)?;
            let attr_id = schema.attributes.get(col_idx)?.id;
            for pred in &read.pushed_filters {
                if let Some(vals) = extract_filter_key_values(graph, pred.expression, attr_id) {
                    return Some(vals);
                }
            }
            None
        }
        RelationKind::Project(project) => {
            let SelectItem::Expression { expression, .. } = project.items.get(col_idx)? else {
                return None;
            };
            extract_graph_expr_values(graph, *expression, Some(project.input), fuel - 1)
        }
        RelationKind::Values(values) => {
            let mut out = Vec::with_capacity(values.rows.len());
            for row in &values.rows {
                let &cell = row.get(col_idx)?;
                let mut cell_vals = extract_graph_expr_values(graph, cell, None, fuel - 1)?;
                if cell_vals.len() != 1 {
                    return None;
                }
                out.push(cell_vals.pop()?);
                if out.len() > MAX_MERGE_KEY_FILE_VALUES * 4 {
                    return None;
                }
            }
            Some(out)
        }
        _ => None,
    }
}

fn extract_graph_expr_values(
    graph: &sail_plan_core::graph::PlanGraph,
    expr_id: sail_plan_core::graph::ExpressionId,
    input_rel: Option<sail_plan_core::graph::RelationId>,
    fuel: usize,
) -> Option<Vec<ScalarValue>> {
    use sail_plan_core::graph::{ColumnReference, ExpressionKind};

    if fuel == 0 {
        return None;
    }
    let expr = graph.expression(expr_id)?;
    match &expr.kind {
        ExpressionKind::Alias(alias) => {
            extract_graph_expr_values(graph, alias.expression, input_rel, fuel - 1)
        }
        ExpressionKind::Column(ColumnReference::Resolved(attribute)) => {
            let rel = input_rel?;
            let schema = graph.relation_schema(rel)?;
            let idx = schema.attributes.iter().position(|a| a.id == *attribute)?;
            extract_graph_column_values(graph, rel, idx, fuel - 1)
        }
        ExpressionKind::Literal(tv) => {
            let val = sail_plan_backend::arrow::typed_value_to_scalar(graph, *tv).ok()?;
            Some(vec![val])
        }
        ExpressionKind::Cast(cast) => {
            let target_dt = sail_plan_backend::arrow::data_type_to_arrow(
                graph.symbols(),
                graph.data_types(),
                cast.target_type,
            )
            .ok()?;
            let inner_vals =
                extract_graph_expr_values(graph, cast.expression, input_rel, fuel - 1)?;
            cast_and_dedup_key_values(inner_vals, &target_dt)
        }
        ExpressionKind::FunctionCall(call) => {
            // Handle simple unary date/cast-like scalar calls (e.g. `date('2026-01-01')`).
            if call.arguments.len() != 1 {
                return None;
            }
            let target_dt = match &expr.field {
                sail_plan_core::graph::Deferred::Ready(f) => {
                    sail_plan_backend::arrow::data_type_to_arrow(
                        graph.symbols(),
                        graph.data_types(),
                        f.data_type,
                    )
                    .ok()?
                }
                sail_plan_core::graph::Deferred::Pending(_) => return None,
            };
            if !matches!(target_dt, arrow_schema::DataType::Date32) {
                return None;
            }
            let arg_id = call.arguments[0].expression;
            let inner_vals = extract_graph_expr_values(graph, arg_id, input_rel, fuel - 1)?;
            cast_and_dedup_key_values(inner_vals, &target_dt)
        }
        _ => None,
    }
}

fn extract_filter_key_values(
    graph: &sail_plan_core::graph::PlanGraph,
    pred_id: sail_plan_core::graph::ExpressionId,
    target_attr: sail_plan_core::graph::AttributeId,
) -> Option<Vec<ScalarValue>> {
    use sail_plan_core::graph::{BinaryOperator, ExpressionKind};

    let expr = graph.expression(pred_id)?;
    match &expr.kind {
        ExpressionKind::Binary {
            operator: BinaryOperator::And,
            left,
            right,
        } => extract_filter_key_values(graph, *left, target_attr)
            .or_else(|| extract_filter_key_values(graph, *right, target_attr)),
        ExpressionKind::Binary {
            operator: BinaryOperator::Or,
            left,
            right,
        } => {
            let mut lv = extract_filter_key_values(graph, *left, target_attr)?;
            let rv = extract_filter_key_values(graph, *right, target_attr)?;
            lv.extend(rv);
            if lv.len() > MAX_MERGE_KEY_FILE_VALUES {
                return None;
            }
            Some(lv)
        }
        ExpressionKind::Binary {
            operator: BinaryOperator::Equal,
            left,
            right,
        } => {
            if is_attr_ref(graph, *left, target_attr) {
                extract_graph_expr_values(graph, *right, None, 16)
            } else if is_attr_ref(graph, *right, target_attr) {
                extract_graph_expr_values(graph, *left, None, 16)
            } else {
                None
            }
        }
        ExpressionKind::InList(in_list) if !in_list.negated => {
            if !is_attr_ref(graph, in_list.expression, target_attr) {
                return None;
            }
            let mut vals = Vec::with_capacity(in_list.list.len());
            for &item in &in_list.list {
                let mut item_vals = extract_graph_expr_values(graph, item, None, 16)?;
                if item_vals.len() != 1 {
                    return None;
                }
                vals.push(item_vals.pop()?);
                if vals.len() > MAX_MERGE_KEY_FILE_VALUES {
                    return None;
                }
            }
            Some(vals)
        }
        _ => None,
    }
}

fn is_attr_ref(
    graph: &sail_plan_core::graph::PlanGraph,
    expr_id: sail_plan_core::graph::ExpressionId,
    target_attr: sail_plan_core::graph::AttributeId,
) -> bool {
    use sail_plan_core::graph::{ColumnReference, ExpressionKind};

    let Some(expr) = graph.expression(expr_id) else {
        return false;
    };
    match &expr.kind {
        ExpressionKind::Alias(alias) => is_attr_ref(graph, alias.expression, target_attr),
        ExpressionKind::Column(ColumnReference::Resolved(attribute)) => *attribute == target_attr,
        _ => false,
    }
}
