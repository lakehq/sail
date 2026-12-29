// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, FieldRef, IntervalUnit, TimeUnit};
use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::datasource::{TableProvider, TableType, provider_as_source};
use datafusion::physical_expr::expressions::Literal;
use datafusion::physical_expr::{PhysicalExpr, expressions};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::prelude::SessionContext;
use datafusion_common::{Column, ScalarValue, TableReference};
use datafusion_expr::expr::{AggregateFunction, Exists, InSubquery};
use datafusion_expr::{Expr, JoinType, LogicalPlan, LogicalPlanBuilder, Subquery, lit};
use sail_common_datafusion::column_features::ColumnFeatures;
use sail_plan_backend::arrow::{field_to_arrow, require_symbol, typed_value_to_scalar};
use sail_plan_backend::kernel::{
    build_datafusion_expression_for_schema, build_datafusion_filter_expression,
};
use sail_plan_backend::registry::{
    AggregateFunctionKernelContext, FunctionKernels, PinnedScanProvider, ResourceRegistry,
    build_binding_key,
};
use sail_plan_core::graph::{
    AttributeId, BinaryOperator, ColumnReference, Deferred, ExpressionId, ExpressionKind,
    FunctionKind, JoinKind, Metadata, PlanGraph, RelationId, RelationKind, RelationSchema,
    SelectItem, SetOpKind, UnaryOperator,
};

use crate::config::{ServicePlanConfig, StoreAssignmentPolicy};
use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::PlanningOperation;
use crate::services::command::write::evolution::{MergeAssignmentKind, MergeEvolutionAssignment};
use crate::services::command::write::has_expression_subquery;
use crate::services::command::write::merge::clause::are_merge_names_equal;

pub(crate) fn build_write_graph_expr(
    op: &PlanningOperation,
    graph: &PlanGraph,
    expr_id: ExpressionId,
    arrow_schema: &Arc<arrow_schema::Schema>,
    relation_schema: &RelationSchema,
    outer_qualifier: Option<&str>,
) -> PlanServiceResult<datafusion_expr::Expr> {
    if has_expression_subquery(graph, expr_id) {
        let mut outer_map: HashMap<AttributeId, (Field, Option<String>)> = HashMap::new();
        for (idx, col) in relation_schema.attributes.iter().enumerate() {
            if let Some(field) = arrow_schema.fields().get(idx) {
                outer_map.insert(
                    col.id,
                    (field.as_ref().clone(), outer_qualifier.map(str::to_string)),
                );
            }
        }
        let mut used_outer_refs = Vec::new();
        return build_analyzed_expr_with_subqueries(
            &op.context,
            graph,
            expr_id,
            arrow_schema,
            Some(relation_schema),
            &outer_map,
            &op.registry,
            op.kernels.as_ref(),
            &mut used_outer_refs,
        );
    }
    if let Some(expr) = build_datafusion_expression_for_schema(
        graph,
        expr_id,
        arrow_schema,
        Some(relation_schema),
        op.kernels.as_ref(),
        &op.registry,
    )? {
        return Ok(expr);
    }
    build_datafusion_filter_expression(
        graph,
        expr_id,
        arrow_schema.as_ref(),
        Some(relation_schema),
    )?
    .ok_or_else(|| {
        PlanServiceError::Unsupported(
            "write expression cannot be built as DataFusion expression".to_string(),
        )
    })
}

/// Resolves a column `DEFAULT` expression using pre-analyzed `ColumnDefault` entries from
/// `Command.dynamic_expressions` on the authoritative `PlanGraph` (or a stored literal / NULL
/// fallback), without constructing a temporary graph.
pub(crate) fn resolve_default_column_from_analyzed(
    target_field: &arrow_schema::Field,
    analyzed_defaults: &std::collections::HashMap<String, datafusion_expr::Expr>,
    ctx: DefaultColumnContext,
) -> PlanServiceResult<datafusion_expr::Expr> {
    let features = ColumnFeatures::from_field(target_field);
    if features.identity().is_some() {
        return match ctx {
            DefaultColumnContext::MergeUpdate => Err(PlanServiceError::InvalidInput(format!(
                "MERGE UPDATE cannot assign Delta identity column `{}`",
                target_field.name()
            ))),
            DefaultColumnContext::MergeInsert => Err(PlanServiceError::Unsupported(
                "MERGE DEFAULT for an identity column is not supported; omit the column"
                    .to_string(),
            )),
            DefaultColumnContext::Update => Err(PlanServiceError::InvalidInput(format!(
                "UPDATE cannot assign Delta identity column `{}`",
                target_field.name()
            ))),
        };
    }
    if features.generation_expression().is_some() {
        return Err(PlanServiceError::InvalidInput(format!(
            "DEFAULT is not supported for generated column `{}`",
            target_field.name()
        )));
    }
    if let Some(default_value) = features.current_default_value()? {
        return Ok(datafusion_expr::lit(default_value));
    }
    if let Some(expr) = analyzed_defaults.get(target_field.name()) {
        return Ok(expr.clone());
    }
    if !target_field.is_nullable() {
        return Err(PlanServiceError::InvalidInput(format!(
            "[NO_DEFAULT_COLUMN_VALUE_AVAILABLE] Column '{}' is not nullable and has no default value",
            target_field.name()
        )));
    }
    let null_scalar = ScalarValue::try_from(target_field.data_type())?;
    Ok(datafusion_expr::lit(null_scalar))
}

/// Builds an already-analyzed and column-bound `WriteCommand` root expression (`Delete`,
/// `Update`, or `Merge`) into its pinned format-adapter `PinnedPlanBuilder` inside the enclosing
/// `PlanningOperation`.

#[derive(Clone, Copy)]
pub(crate) enum DefaultColumnContext {
    Update,
    MergeUpdate,
    MergeInsert,
}

pub(crate) fn is_default_column_expr(
    graph: &PlanGraph,
    expr_id: ExpressionId,
    scope_schemas: &[&arrow_schema::Schema],
    case_sensitive: bool,
) -> bool {
    let Some(expr) = graph.expression(expr_id) else {
        return false;
    };
    if matches!(expr.kind, ExpressionKind::DefaultColumnValue) {
        return true;
    }
    let ExpressionKind::Column(ColumnReference::Unresolved(u)) = &expr.kind else {
        return false;
    };
    if !u.qualifier.is_empty() || u.plan_id.is_some() || u.is_metadata_column {
        return false;
    }
    let Some(name) = graph.symbols().get(u.name) else {
        return false;
    };
    if !name.eq_ignore_ascii_case("DEFAULT") {
        return false;
    }
    let shadowed_by_column = scope_schemas.iter().any(|schema| {
        schema.fields().iter().any(|f| {
            if case_sensitive {
                f.name() == name
            } else {
                f.name().eq_ignore_ascii_case(name)
            }
        })
    });
    !shadowed_by_column
}

pub(crate) fn expr_contains_unshadowed_default(
    graph: &PlanGraph,
    root: ExpressionId,
    scope_schemas: &[&arrow_schema::Schema],
    case_sensitive: bool,
) -> bool {
    let mut visited = vec![false; graph.expressions().len()];
    let mut stack = vec![root];
    while let Some(id) = stack.pop() {
        let idx = id.0 as usize;
        if idx >= visited.len() || visited[idx] {
            continue;
        }
        visited[idx] = true;
        if is_default_column_expr(graph, id, scope_schemas, case_sensitive) {
            return true;
        }
        if let Some(expr) = graph.expression(id) {
            expr.push_children(&mut stack);
        }
    }
    false
}

struct PinnedScanTableProvider {
    context: SessionContext,
    provider: Arc<dyn PinnedScanProvider>,
}

impl std::fmt::Debug for PinnedScanTableProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PinnedScanTableProvider")
            .field("schema", &self.provider.schema())
            .finish()
    }
}

#[async_trait]
impl TableProvider for PinnedScanTableProvider {
    fn schema(&self) -> arrow_schema::SchemaRef {
        self.provider.schema()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        _limit: Option<usize>,
    ) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
        let state = self.context.state();
        self.provider
            .scan(&state, projection, filters)
            .await
            .map_err(|e| datafusion_common::DataFusionError::Plan(e.to_string()))
    }
}

struct LocalExecTableProvider {
    plan: Arc<dyn ExecutionPlan>,
}

impl std::fmt::Debug for LocalExecTableProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LocalExecTableProvider")
            .field("schema", &self.plan.schema())
            .finish()
    }
}

#[async_trait]
impl TableProvider for LocalExecTableProvider {
    fn schema(&self) -> arrow_schema::SchemaRef {
        self.plan.schema()
    }

    fn table_type(&self) -> TableType {
        TableType::Temporary
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&[usize]>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
        if let Some(indices) = projection {
            let schema = self.plan.schema();
            let exprs = indices
                .iter()
                .map(|&idx| {
                    let field = schema.field(idx);
                    ProjectionExpr {
                        expr: Arc::new(expressions::Column::new(field.name(), idx)),
                        alias: field.name().clone(),
                    }
                })
                .collect::<Vec<_>>();
            Ok(Arc::new(ProjectionExec::try_new(
                exprs,
                Arc::clone(&self.plan),
            )?))
        } else {
            Ok(Arc::clone(&self.plan))
        }
    }
}

fn has_graph_expression_subquery(graph: &PlanGraph, expr_id: ExpressionId) -> bool {
    let Some(node) = graph.expression(expr_id) else {
        return false;
    };
    match &node.kind {
        ExpressionKind::ScalarSubquery { .. }
        | ExpressionKind::Exists { .. }
        | ExpressionKind::InSubquery { .. } => true,
        ExpressionKind::Unary { expression, .. } => {
            has_graph_expression_subquery(graph, *expression)
        }
        ExpressionKind::Binary { left, right, .. } => {
            has_graph_expression_subquery(graph, *left)
                || has_graph_expression_subquery(graph, *right)
        }
        ExpressionKind::Cast(c) => has_graph_expression_subquery(graph, c.expression),
        ExpressionKind::Case(c) => {
            c.operand
                .is_some_and(|e| has_graph_expression_subquery(graph, e))
                || c.when_then.iter().any(|(w, t)| {
                    has_graph_expression_subquery(graph, *w)
                        || has_graph_expression_subquery(graph, *t)
                })
                || c.else_expr
                    .is_some_and(|e| has_graph_expression_subquery(graph, e))
        }
        ExpressionKind::InList(in_list) => {
            has_graph_expression_subquery(graph, in_list.expression)
                || in_list
                    .list
                    .iter()
                    .any(|e| has_graph_expression_subquery(graph, *e))
        }
        ExpressionKind::Like(like) => {
            has_graph_expression_subquery(graph, like.expression)
                || has_graph_expression_subquery(graph, like.pattern)
        }
        ExpressionKind::GetStructField(g) => has_graph_expression_subquery(graph, g.expression),
        ExpressionKind::ExtractValue { child, extraction } => {
            has_graph_expression_subquery(graph, *child)
                || has_graph_expression_subquery(graph, *extraction)
        }
        ExpressionKind::Alias(a) => has_graph_expression_subquery(graph, a.expression),
        ExpressionKind::FunctionCall(call) => {
            call.arguments
                .iter()
                .any(|a| has_graph_expression_subquery(graph, a.expression))
                || call
                    .filter
                    .is_some_and(|e| has_graph_expression_subquery(graph, e))
        }
        _ => false,
    }
}

fn build_leaf_expr_with_outer_refs(
    graph: &PlanGraph,
    expr_id: ExpressionId,
    input_schema: &Arc<arrow_schema::Schema>,
    relation_schema: Option<&RelationSchema>,
    outer_map: &HashMap<AttributeId, (Field, Option<String>)>,
    registry: &ResourceRegistry,
    kernels: &dyn FunctionKernels,
    used_outer_refs: &mut Vec<Expr>,
) -> PlanServiceResult<Expr> {
    let mut fields: Vec<FieldRef> = input_schema.fields().iter().cloned().collect();
    let mut sentinel_map: HashMap<String, (Field, Option<String>)> = HashMap::new();
    for (attr_id, (field, qualifier)) in outer_map {
        let sentinel = format!("__sail_outer_{}", attr_id.0);
        fields.push(Arc::new(Field::new(
            sentinel.clone(),
            field.data_type().clone(),
            field.is_nullable(),
        )));
        sentinel_map.insert(sentinel, (field.clone(), qualifier.clone()));
    }
    let extended_schema = Arc::new(arrow_schema::Schema::new(fields));
    let raw = build_datafusion_expression_for_schema(
        graph,
        expr_id,
        &extended_schema,
        relation_schema,
        kernels,
        registry,
    )?
    .or(build_datafusion_filter_expression(
        graph,
        expr_id,
        extended_schema.as_ref(),
        relation_schema,
    )?)
    .ok_or_else(|| {
        PlanServiceError::Unsupported(
            "row-level expression cannot be translated to DataFusion expression".to_string(),
        )
    })?;
    let transformed = raw
        .transform(|e| {
            if let Expr::Column(col) = &e
                && let Some((field, qualifier)) = sentinel_map.get(col.name())
            {
                let outer_col = match qualifier {
                    Some(q) => Column::new(Some(TableReference::bare(q.clone())), field.name()),
                    None => Column::new_unqualified(field.name()),
                };
                let outer_expr = Expr::OuterReferenceColumn(Arc::new(field.clone()), outer_col);
                if !used_outer_refs.contains(&outer_expr) {
                    used_outer_refs.push(outer_expr.clone());
                }
                return Ok(Transformed::yes(outer_expr));
            }
            Ok(Transformed::no(e))
        })?
        .data;
    Ok(transformed)
}

#[expect(
    clippy::too_many_arguments,
    reason = "expression translation requires session, graph, schema bindings, and subquery context"
)]
pub(crate) fn build_analyzed_expr_with_subqueries(
    context: &SessionContext,
    graph: &PlanGraph,
    expr_id: ExpressionId,
    input_schema: &Arc<arrow_schema::Schema>,
    relation_schema: Option<&RelationSchema>,
    outer_map: &HashMap<AttributeId, (Field, Option<String>)>,
    registry: &ResourceRegistry,
    kernels: &dyn FunctionKernels,
    used_outer_refs: &mut Vec<Expr>,
) -> PlanServiceResult<Expr> {
    if !has_graph_expression_subquery(graph, expr_id) {
        return build_leaf_expr_with_outer_refs(
            graph,
            expr_id,
            input_schema,
            relation_schema,
            outer_map,
            registry,
            kernels,
            used_outer_refs,
        );
    }
    let node = graph.expression(expr_id).ok_or_else(|| {
        PlanServiceError::InvalidInput("missing expression node in row-level subquery".to_string())
    })?;
    match &node.kind {
        ExpressionKind::ScalarSubquery { subquery } => {
            let mut sub_outer_refs = Vec::new();
            let sub_plan = build_subquery_relation(
                context,
                graph,
                *subquery,
                outer_map,
                registry,
                kernels,
                &mut sub_outer_refs,
            )?;
            for r in &sub_outer_refs {
                if !used_outer_refs.contains(r) {
                    used_outer_refs.push(r.clone());
                }
            }
            Ok(Expr::ScalarSubquery(Subquery {
                subquery: Arc::new(sub_plan),
                outer_ref_columns: sub_outer_refs,
                spans: Default::default(),
            }))
        }
        ExpressionKind::Exists { subquery, negated } => {
            let mut sub_outer_refs = Vec::new();
            let sub_plan = build_subquery_relation(
                context,
                graph,
                *subquery,
                outer_map,
                registry,
                kernels,
                &mut sub_outer_refs,
            )?;
            for r in &sub_outer_refs {
                if !used_outer_refs.contains(r) {
                    used_outer_refs.push(r.clone());
                }
            }
            Ok(Expr::Exists(Exists {
                subquery: Subquery {
                    subquery: Arc::new(sub_plan),
                    outer_ref_columns: sub_outer_refs,
                    spans: Default::default(),
                },
                negated: *negated,
            }))
        }
        ExpressionKind::InSubquery {
            expression,
            subquery,
            negated,
        } => {
            let lhs = build_analyzed_expr_with_subqueries(
                context,
                graph,
                *expression,
                input_schema,
                relation_schema,
                outer_map,
                registry,
                kernels,
                used_outer_refs,
            )?;
            let mut sub_outer_refs = Vec::new();
            let sub_plan = build_subquery_relation(
                context,
                graph,
                *subquery,
                outer_map,
                registry,
                kernels,
                &mut sub_outer_refs,
            )?;
            for r in &sub_outer_refs {
                if !used_outer_refs.contains(r) {
                    used_outer_refs.push(r.clone());
                }
            }
            Ok(Expr::InSubquery(InSubquery {
                expr: Box::new(lhs),
                subquery: Subquery {
                    subquery: Arc::new(sub_plan),
                    outer_ref_columns: sub_outer_refs,
                    spans: Default::default(),
                },
                negated: *negated,
            }))
        }
        ExpressionKind::Unary {
            operator,
            expression,
        } => {
            let inner = build_analyzed_expr_with_subqueries(
                context,
                graph,
                *expression,
                input_schema,
                relation_schema,
                outer_map,
                registry,
                kernels,
                used_outer_refs,
            )?;
            match operator {
                UnaryOperator::Not => Ok(Expr::Not(Box::new(inner))),
                UnaryOperator::Negate => Ok(Expr::Negative(Box::new(inner))),
                UnaryOperator::IsNull | UnaryOperator::IsUnknown => {
                    Ok(Expr::IsNull(Box::new(inner)))
                }
                UnaryOperator::IsNotNull | UnaryOperator::IsNotUnknown => {
                    Ok(Expr::IsNotNull(Box::new(inner)))
                }
                UnaryOperator::IsTrue => Ok(Expr::IsTrue(Box::new(inner))),
                UnaryOperator::IsNotTrue => Ok(Expr::IsNotTrue(Box::new(inner))),
                UnaryOperator::IsFalse => Ok(Expr::IsFalse(Box::new(inner))),
                UnaryOperator::IsNotFalse => Ok(Expr::IsNotFalse(Box::new(inner))),
                _ => Err(PlanServiceError::Unsupported(format!(
                    "unsupported unary operator over row-level subquery: {operator:?}"
                ))),
            }
        }
        ExpressionKind::Binary {
            operator,
            left,
            right,
        } => {
            let l = build_analyzed_expr_with_subqueries(
                context,
                graph,
                *left,
                input_schema,
                relation_schema,
                outer_map,
                registry,
                kernels,
                used_outer_refs,
            )?;
            let r = build_analyzed_expr_with_subqueries(
                context,
                graph,
                *right,
                input_schema,
                relation_schema,
                outer_map,
                registry,
                kernels,
                used_outer_refs,
            )?;
            let op = match operator {
                BinaryOperator::And => datafusion_expr::Operator::And,
                BinaryOperator::Or => datafusion_expr::Operator::Or,
                BinaryOperator::Equal => datafusion_expr::Operator::Eq,
                BinaryOperator::NotEqual => datafusion_expr::Operator::NotEq,
                BinaryOperator::IsNotDistinctFrom => datafusion_expr::Operator::IsNotDistinctFrom,
                BinaryOperator::IsDistinctFrom => datafusion_expr::Operator::IsDistinctFrom,
                BinaryOperator::LessThan => datafusion_expr::Operator::Lt,
                BinaryOperator::LessThanOrEqual => datafusion_expr::Operator::LtEq,
                BinaryOperator::GreaterThan => datafusion_expr::Operator::Gt,
                BinaryOperator::GreaterThanOrEqual => datafusion_expr::Operator::GtEq,
                BinaryOperator::Add => datafusion_expr::Operator::Plus,
                BinaryOperator::Subtract => datafusion_expr::Operator::Minus,
                BinaryOperator::Multiply => datafusion_expr::Operator::Multiply,
                BinaryOperator::Divide => datafusion_expr::Operator::Divide,
                BinaryOperator::Modulo => datafusion_expr::Operator::Modulo,
                _ => {
                    return Err(PlanServiceError::Unsupported(format!(
                        "unsupported binary operator over row-level subquery: {operator:?}"
                    )));
                }
            };
            Ok(Expr::BinaryExpr(datafusion_expr::BinaryExpr::new(
                Box::new(l),
                op,
                Box::new(r),
            )))
        }
        ExpressionKind::Cast(cast_expr) => {
            let inner = build_analyzed_expr_with_subqueries(
                context,
                graph,
                cast_expr.expression,
                input_schema,
                relation_schema,
                outer_map,
                registry,
                kernels,
                used_outer_refs,
            )?;
            let Deferred::Ready(ret_field) = &node.field else {
                return Err(PlanServiceError::InvalidInput(
                    "unresolved cast type over row-level subquery".to_string(),
                ));
            };
            let arrow_field = field_to_arrow(graph.symbols(), graph.data_types(), ret_field)?;
            if cast_expr.is_try {
                Ok(Expr::TryCast(datafusion_expr::TryCast::new(
                    Box::new(inner),
                    arrow_field.data_type().clone(),
                )))
            } else {
                Ok(Expr::Cast(datafusion_expr::Cast::new(
                    Box::new(inner),
                    arrow_field.data_type().clone(),
                )))
            }
        }
        ExpressionKind::Case(case_expr) => {
            let operand = match case_expr.operand {
                Some(op) => Some(Box::new(build_analyzed_expr_with_subqueries(
                    context,
                    graph,
                    op,
                    input_schema,
                    relation_schema,
                    outer_map,
                    registry,
                    kernels,
                    used_outer_refs,
                )?)),
                None => None,
            };
            let mut when_then = Vec::with_capacity(case_expr.when_then.len());
            for &(cond_id, res_id) in &case_expr.when_then {
                let w = build_analyzed_expr_with_subqueries(
                    context,
                    graph,
                    cond_id,
                    input_schema,
                    relation_schema,
                    outer_map,
                    registry,
                    kernels,
                    used_outer_refs,
                )?;
                let t = build_analyzed_expr_with_subqueries(
                    context,
                    graph,
                    res_id,
                    input_schema,
                    relation_schema,
                    outer_map,
                    registry,
                    kernels,
                    used_outer_refs,
                )?;
                when_then.push((Box::new(w), Box::new(t)));
            }
            let else_expr = match case_expr.else_expr {
                Some(el) => Some(Box::new(build_analyzed_expr_with_subqueries(
                    context,
                    graph,
                    el,
                    input_schema,
                    relation_schema,
                    outer_map,
                    registry,
                    kernels,
                    used_outer_refs,
                )?)),
                None => None,
            };
            Ok(Expr::Case(datafusion_expr::Case::new(
                operand, when_then, else_expr,
            )))
        }
        ExpressionKind::Alias(a) => build_analyzed_expr_with_subqueries(
            context,
            graph,
            a.expression,
            input_schema,
            relation_schema,
            outer_map,
            registry,
            kernels,
            used_outer_refs,
        ),
        _ => Err(PlanServiceError::Unsupported(
            "unsupported expression wrapping row-level subquery".to_string(),
        )),
    }
}

fn relation_schema_internal_arrow(
    graph: &PlanGraph,
    relation_schema: &RelationSchema,
) -> PlanServiceResult<Arc<arrow_schema::Schema>> {
    let mut fields = Vec::with_capacity(relation_schema.attributes.len());
    for col in &relation_schema.attributes {
        let f = field_to_arrow(graph.symbols(), graph.data_types(), &col.field)?;
        fields.push(Arc::new(f.with_name(format!("#{}", col.id.0))));
    }
    Ok(Arc::new(arrow_schema::Schema::new(fields)))
}

fn build_subquery_relation(
    context: &SessionContext,
    graph: &PlanGraph,
    relation_id: RelationId,
    outer_map: &HashMap<AttributeId, (Field, Option<String>)>,
    registry: &ResourceRegistry,
    kernels: &dyn FunctionKernels,
    used_outer_refs: &mut Vec<Expr>,
) -> PlanServiceResult<LogicalPlan> {
    let relation = graph.relation(relation_id).ok_or_else(|| {
        PlanServiceError::InvalidInput("missing subquery relation node".to_string())
    })?;
    let Deferred::Ready(relation_schema) = &relation.schema else {
        return Err(PlanServiceError::InvalidInput(
            "unresolved subquery relation schema".to_string(),
        ));
    };
    match &relation.kind {
        RelationKind::Scan(scan) => {
            let Deferred::Ready(source_id) = scan.source else {
                return Err(PlanServiceError::InvalidInput(
                    "unresolved scan source in row-level subquery".to_string(),
                ));
            };
            let Deferred::Ready(snapshot_id) = scan.snapshot else {
                return Err(PlanServiceError::InvalidInput(
                    "unresolved scan snapshot in row-level subquery".to_string(),
                ));
            };
            let key = build_binding_key(graph, source_id, snapshot_id)?;
            let pinned = registry.source(&key).ok_or_else(|| {
                PlanServiceError::InvalidInput(format!(
                    "missing pinned provider for {}:{}",
                    key.format, key.identifier
                ))
            })?;
            let provider = Arc::new(PinnedScanTableProvider {
                context: context.clone(),
                provider: Arc::clone(&pinned.provider),
            });
            let scan_name = format!("__subq_scan_{}", relation_id.0);
            let plan =
                LogicalPlanBuilder::scan(scan_name, provider_as_source(provider), None)?.build()?;
            let scan_schema = Arc::clone(plan.schema().inner());
            let mut builder = LogicalPlanBuilder::from(plan);
            let read_projection = match &scan.read {
                Deferred::Ready(read) => {
                    if !read.pushed_filters.is_empty() {
                        let empty_outer = HashMap::new();
                        let mut ignored_outer = Vec::new();
                        for pf in &read.pushed_filters {
                            let pred = build_analyzed_expr_with_subqueries(
                                context,
                                graph,
                                pf.expression,
                                &scan_schema,
                                None,
                                &empty_outer,
                                registry,
                                kernels,
                                &mut ignored_outer,
                            )?;
                            builder = builder.filter(pred)?;
                        }
                    }
                    read.projection.as_deref()
                }
                Deferred::Pending(_) => None,
            };
            let proj_exprs: Vec<Expr> = relation_schema
                .attributes
                .iter()
                .enumerate()
                .map(|(i, col)| {
                    let src_idx = read_projection
                        .and_then(|p| p.get(i).copied())
                        .map(|p| p as usize)
                        .unwrap_or(i);
                    let src_name = scan_schema.field(src_idx).name();
                    Expr::Column(Column::new_unqualified(src_name)).alias(format!("#{}", col.id.0))
                })
                .collect();
            Ok(builder.project(proj_exprs)?.build()?)
        }
        RelationKind::LocalRelation(local) => {
            let binding_id = require_symbol(graph.symbols(), local.binding_id)?;
            let exec = registry.local_relation(&binding_id).ok_or_else(|| {
                PlanServiceError::InvalidInput(format!(
                    "missing local relation '{binding_id}' in row-level subquery"
                ))
            })?;
            let provider = Arc::new(LocalExecTableProvider {
                plan: Arc::clone(exec),
            });
            let plan = LogicalPlanBuilder::scan(
                format!("__subq_local_{}", relation_id.0),
                provider_as_source(provider),
                None,
            )?
            .build()?;
            let local_schema = plan.schema().inner();
            let proj_exprs: Vec<Expr> = relation_schema
                .attributes
                .iter()
                .enumerate()
                .map(|(i, col)| {
                    let src_name = local_schema.field(i).name();
                    Expr::Column(Column::new_unqualified(src_name)).alias(format!("#{}", col.id.0))
                })
                .collect();
            Ok(LogicalPlanBuilder::from(plan)
                .project(proj_exprs)?
                .build()?)
        }
        RelationKind::Empty(empty) => Ok(LogicalPlanBuilder::empty(empty.produce_one_row).build()?),
        RelationKind::Values(values) => {
            let empty_schema = Arc::new(arrow_schema::Schema::empty());
            let mut rows = Vec::with_capacity(values.rows.len());
            for row in &values.rows {
                let mut exprs = Vec::with_capacity(row.len());
                for &expr_id in row {
                    exprs.push(build_analyzed_expr_with_subqueries(
                        context,
                        graph,
                        expr_id,
                        &empty_schema,
                        None,
                        outer_map,
                        registry,
                        kernels,
                        used_outer_refs,
                    )?);
                }
                rows.push(exprs);
            }
            let plan = LogicalPlanBuilder::values(rows)?.build()?;
            let val_schema = plan.schema().inner();
            let proj_exprs: Vec<Expr> = relation_schema
                .attributes
                .iter()
                .enumerate()
                .map(|(i, col)| {
                    let src_name = val_schema.field(i).name();
                    let target_field =
                        field_to_arrow(graph.symbols(), graph.data_types(), &col.field)?;
                    let mut e = Expr::Column(Column::new_unqualified(src_name));
                    if val_schema.field(i).data_type() != target_field.data_type() {
                        e = Expr::Cast(datafusion_expr::Cast::new(
                            Box::new(e),
                            target_field.data_type().clone(),
                        ));
                    }
                    Ok(e.alias(format!("#{}", col.id.0)))
                })
                .collect::<PlanServiceResult<Vec<_>>>()?;
            Ok(LogicalPlanBuilder::from(plan)
                .project(proj_exprs)?
                .build()?)
        }
        RelationKind::Range(range) => {
            let mut rows = Vec::new();
            if range.step > 0 {
                let mut cur = range.start;
                while cur < range.end {
                    rows.push(vec![lit(cur)]);
                    cur = cur.saturating_add(range.step);
                }
            } else if range.step < 0 {
                let mut cur = range.start;
                while cur > range.end {
                    rows.push(vec![lit(cur)]);
                    cur = cur.saturating_add(range.step);
                }
            }
            let col_name = relation_schema
                .attributes
                .first()
                .map(|c| format!("#{}", c.id.0))
                .unwrap_or_else(|| "id".to_string());
            if rows.is_empty() {
                let empty = LogicalPlanBuilder::empty(false).build()?;
                let proj = vec![
                    Expr::Cast(datafusion_expr::Cast::new(
                        Box::new(lit(ScalarValue::Int64(None))),
                        DataType::Int64,
                    ))
                    .alias(col_name),
                ];
                return Ok(LogicalPlanBuilder::from(empty).project(proj)?.build()?);
            }
            let plan = LogicalPlanBuilder::values(rows)?.build()?;
            let src_name = plan.schema().inner().field(0).name().clone();
            Ok(LogicalPlanBuilder::from(plan)
                .project([Expr::Column(Column::new_unqualified(src_name)).alias(col_name)])?
                .build()?)
        }
        RelationKind::Project(proj) => {
            let child = build_subquery_relation(
                context,
                graph,
                proj.input,
                outer_map,
                registry,
                kernels,
                used_outer_refs,
            )?;
            let child_relation = graph.relation(proj.input).ok_or_else(|| {
                PlanServiceError::InvalidInput("missing project input in subquery".to_string())
            })?;
            let Deferred::Ready(child_relation_schema) = &child_relation.schema else {
                return Err(PlanServiceError::InvalidInput(
                    "unresolved project input schema in subquery".to_string(),
                ));
            };
            let child_arrow = relation_schema_internal_arrow(graph, child_relation_schema)?;
            let mut exprs = Vec::with_capacity(proj.items.len());
            for (idx, item) in proj.items.iter().enumerate() {
                let SelectItem::Expression { expression, .. } = item else {
                    return Err(PlanServiceError::Unsupported(
                        "wildcard item in row-level subquery projection".to_string(),
                    ));
                };
                let translated = build_analyzed_expr_with_subqueries(
                    context,
                    graph,
                    *expression,
                    &child_arrow,
                    Some(child_relation_schema),
                    outer_map,
                    registry,
                    kernels,
                    used_outer_refs,
                )?;
                let alias = relation_schema
                    .attributes
                    .get(idx)
                    .map(|c| format!("#{}", c.id.0))
                    .unwrap_or_else(|| format!("__proj_{idx}"));
                exprs.push(translated.alias(alias));
            }
            Ok(LogicalPlanBuilder::from(child).project(exprs)?.build()?)
        }
        RelationKind::Filter(filter) => {
            let child = build_subquery_relation(
                context,
                graph,
                filter.input,
                outer_map,
                registry,
                kernels,
                used_outer_refs,
            )?;
            let child_relation = graph.relation(filter.input).ok_or_else(|| {
                PlanServiceError::InvalidInput("missing filter input in subquery".to_string())
            })?;
            let Deferred::Ready(child_relation_schema) = &child_relation.schema else {
                return Err(PlanServiceError::InvalidInput(
                    "unresolved filter input schema in subquery".to_string(),
                ));
            };
            let child_arrow = relation_schema_internal_arrow(graph, child_relation_schema)?;
            let pred = build_analyzed_expr_with_subqueries(
                context,
                graph,
                filter.predicate,
                &child_arrow,
                Some(child_relation_schema),
                outer_map,
                registry,
                kernels,
                used_outer_refs,
            )?;
            Ok(LogicalPlanBuilder::from(child).filter(pred)?.build()?)
        }
        RelationKind::Aggregate(agg) => {
            let child = build_subquery_relation(
                context,
                graph,
                agg.input,
                outer_map,
                registry,
                kernels,
                used_outer_refs,
            )?;
            let child_relation = graph.relation(agg.input).ok_or_else(|| {
                PlanServiceError::InvalidInput("missing aggregate input in subquery".to_string())
            })?;
            let Deferred::Ready(child_relation_schema) = &child_relation.schema else {
                return Err(PlanServiceError::InvalidInput(
                    "unresolved aggregate input schema in subquery".to_string(),
                ));
            };
            let child_arrow = relation_schema_internal_arrow(graph, child_relation_schema)?;
            let mut group_exprs = Vec::with_capacity(agg.grouping.len());
            for (i, &g_id) in agg.grouping.iter().enumerate() {
                let expr = build_analyzed_expr_with_subqueries(
                    context,
                    graph,
                    g_id,
                    &child_arrow,
                    Some(child_relation_schema),
                    outer_map,
                    registry,
                    kernels,
                    used_outer_refs,
                )?;
                group_exprs.push(expr.alias(format!("__grp_{i}")));
            }
            let mut aggr_exprs: Vec<Expr> = Vec::new();
            let mut post_exprs: Vec<Expr> = Vec::new();
            if agg.with_grouping_expressions {
                for i in 0..agg.grouping.len() {
                    post_exprs.push(Expr::Column(Column::new_unqualified(format!("__grp_{i}"))));
                }
            }
            for &expr_id in &agg.aggregates {
                let post = build_agg_output_expr(
                    context,
                    graph,
                    expr_id,
                    &agg.grouping,
                    &child_arrow,
                    child_relation_schema,
                    outer_map,
                    registry,
                    kernels,
                    &mut aggr_exprs,
                    used_outer_refs,
                )?;
                post_exprs.push(post);
            }
            let agg_plan = LogicalPlanBuilder::from(child)
                .aggregate(group_exprs, aggr_exprs)?
                .build()?;
            let proj_exprs: Vec<Expr> = post_exprs
                .into_iter()
                .enumerate()
                .map(|(i, expr)| {
                    let alias = relation_schema
                        .attributes
                        .get(i)
                        .map(|c| format!("#{}", c.id.0))
                        .unwrap_or_else(|| format!("__agg_out_{i}"));
                    expr.alias(alias)
                })
                .collect();
            Ok(LogicalPlanBuilder::from(agg_plan)
                .project(proj_exprs)?
                .build()?)
        }
        RelationKind::Distinct(distinct) => {
            let child = build_subquery_relation(
                context,
                graph,
                distinct.input,
                outer_map,
                registry,
                kernels,
                used_outer_refs,
            )?;
            Ok(LogicalPlanBuilder::from(child).distinct()?.build()?)
        }
        RelationKind::Limit(limit) => {
            let child = build_subquery_relation(
                context,
                graph,
                limit.input,
                outer_map,
                registry,
                kernels,
                used_outer_refs,
            )?;
            let skip = limit.resolved_skip.unwrap_or(0) as usize;
            let fetch = limit.resolved_fetch.map(|n| n as usize);
            Ok(LogicalPlanBuilder::from(child)
                .limit(skip, fetch)?
                .build()?)
        }
        RelationKind::Sort(sort) => {
            let child = build_subquery_relation(
                context,
                graph,
                sort.input,
                outer_map,
                registry,
                kernels,
                used_outer_refs,
            )?;
            let child_relation = graph.relation(sort.input).ok_or_else(|| {
                PlanServiceError::InvalidInput("missing sort input in subquery".to_string())
            })?;
            let Deferred::Ready(child_relation_schema) = &child_relation.schema else {
                return Err(PlanServiceError::InvalidInput(
                    "unresolved sort input schema in subquery".to_string(),
                ));
            };
            let child_arrow = relation_schema_internal_arrow(graph, child_relation_schema)?;
            let mut sort_exprs = Vec::with_capacity(sort.order.len());
            for item in &sort.order {
                let expr = build_analyzed_expr_with_subqueries(
                    context,
                    graph,
                    item.expression,
                    &child_arrow,
                    Some(child_relation_schema),
                    outer_map,
                    registry,
                    kernels,
                    used_outer_refs,
                )?;
                sort_exprs.push(datafusion_expr::SortExpr::new(
                    expr,
                    item.ascending,
                    item.nulls_first,
                ));
            }
            let mut builder = LogicalPlanBuilder::from(child).sort(sort_exprs)?;
            if let Some(fetch) = sort.fetch {
                builder = builder.limit(0, Some(fetch as usize))?;
            }
            Ok(builder.build()?)
        }
        RelationKind::Join(join) => {
            let left = build_subquery_relation(
                context,
                graph,
                join.left,
                outer_map,
                registry,
                kernels,
                used_outer_refs,
            )?;
            let right = build_subquery_relation(
                context,
                graph,
                join.right,
                outer_map,
                registry,
                kernels,
                used_outer_refs,
            )?;
            let left_relation = graph.relation(join.left).ok_or_else(|| {
                PlanServiceError::InvalidInput("missing left join input in subquery".to_string())
            })?;
            let right_relation = graph.relation(join.right).ok_or_else(|| {
                PlanServiceError::InvalidInput("missing right join input in subquery".to_string())
            })?;
            let (Deferred::Ready(left_schema), Deferred::Ready(right_schema)) =
                (&left_relation.schema, &right_relation.schema)
            else {
                return Err(PlanServiceError::InvalidInput(
                    "unresolved join input schema in subquery".to_string(),
                ));
            };
            let mut combined_attrs = left_schema.attributes.clone();
            combined_attrs.extend(right_schema.attributes.clone());
            let combined_rel_schema = RelationSchema {
                attributes: combined_attrs,
                metadata: Metadata {
                    entries: Vec::new(),
                },
            };
            let combined_arrow = relation_schema_internal_arrow(graph, &combined_rel_schema)?;
            let join_type = match join.kind {
                JoinKind::Inner | JoinKind::Cross => JoinType::Inner,
                JoinKind::LeftOuter => JoinType::Left,
                JoinKind::RightOuter => JoinType::Right,
                JoinKind::FullOuter => JoinType::Full,
                JoinKind::LeftSemi => JoinType::LeftSemi,
                JoinKind::RightSemi => JoinType::RightSemi,
                JoinKind::LeftAnti => JoinType::LeftAnti,
                JoinKind::RightAnti => JoinType::RightAnti,
                JoinKind::LeftMark => JoinType::LeftMark,
                JoinKind::RightMark => JoinType::RightMark,
            };
            let filter_expr = match &join.condition {
                Deferred::Ready(cond) => {
                    let mut parts = Vec::new();
                    for pair in &cond.equi_keys {
                        let l = build_analyzed_expr_with_subqueries(
                            context,
                            graph,
                            pair.left,
                            &combined_arrow,
                            Some(&combined_rel_schema),
                            outer_map,
                            registry,
                            kernels,
                            used_outer_refs,
                        )?;
                        let r = build_analyzed_expr_with_subqueries(
                            context,
                            graph,
                            pair.right,
                            &combined_arrow,
                            Some(&combined_rel_schema),
                            outer_map,
                            registry,
                            kernels,
                            used_outer_refs,
                        )?;
                        let op = if pair.null_safe {
                            datafusion_expr::Operator::IsNotDistinctFrom
                        } else {
                            datafusion_expr::Operator::Eq
                        };
                        parts.push(Expr::BinaryExpr(datafusion_expr::BinaryExpr::new(
                            Box::new(l),
                            op,
                            Box::new(r),
                        )));
                    }
                    if let Some(f_id) = cond.filter {
                        parts.push(build_analyzed_expr_with_subqueries(
                            context,
                            graph,
                            f_id,
                            &combined_arrow,
                            Some(&combined_rel_schema),
                            outer_map,
                            registry,
                            kernels,
                            used_outer_refs,
                        )?);
                    }
                    parts.into_iter().reduce(|a, b| a.and(b))
                }
                _ => None,
            };
            let plan = if matches!(join.kind, JoinKind::Cross) && filter_expr.is_none() {
                LogicalPlanBuilder::from(left).cross_join(right)?.build()?
            } else {
                LogicalPlanBuilder::from(left)
                    .join_on(
                        right,
                        join_type,
                        filter_expr.into_iter().collect::<Vec<_>>(),
                    )?
                    .build()?
            };
            Ok(plan)
        }
        RelationKind::SetOperation(set_op) => {
            let left = build_subquery_relation(
                context,
                graph,
                set_op.left,
                outer_map,
                registry,
                kernels,
                used_outer_refs,
            )?;
            let right = build_subquery_relation(
                context,
                graph,
                set_op.right,
                outer_map,
                registry,
                kernels,
                used_outer_refs,
            )?;
            let align = |plan: LogicalPlan| -> PlanServiceResult<LogicalPlan> {
                let in_schema = plan.schema().inner();
                let exprs: Vec<Expr> = relation_schema
                    .attributes
                    .iter()
                    .enumerate()
                    .map(|(i, col)| {
                        let src = in_schema.field(i).name();
                        Expr::Column(Column::new_unqualified(src)).alias(format!("#{}", col.id.0))
                    })
                    .collect();
                Ok(LogicalPlanBuilder::from(plan).project(exprs)?.build()?)
            };
            let left = align(left)?;
            let right = align(right)?;
            match set_op.kind {
                SetOpKind::Union => {
                    let b = LogicalPlanBuilder::from(left);
                    let plan = if set_op.is_all {
                        b.union(right)?.build()?
                    } else {
                        b.union_distinct(right)?.build()?
                    };
                    Ok(plan)
                }
                SetOpKind::Intersect => {
                    Ok(LogicalPlanBuilder::intersect(left, right, !set_op.is_all)?)
                }
                SetOpKind::Except => Ok(LogicalPlanBuilder::except(left, right, !set_op.is_all)?),
            }
        }
        RelationKind::SubqueryAlias(sa) => build_subquery_relation(
            context,
            graph,
            sa.input,
            outer_map,
            registry,
            kernels,
            used_outer_refs,
        ),
        other => Err(PlanServiceError::Unsupported(format!(
            "unsupported relation in row-level subquery: {other:?}"
        ))),
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "expression translation requires session, graph, schema bindings, and subquery context"
)]
fn build_agg_output_expr(
    context: &SessionContext,
    graph: &PlanGraph,
    expr_id: ExpressionId,
    grouping: &[ExpressionId],
    child_arrow: &Arc<arrow_schema::Schema>,
    child_relation_schema: &RelationSchema,
    outer_map: &HashMap<AttributeId, (Field, Option<String>)>,
    registry: &ResourceRegistry,
    kernels: &dyn FunctionKernels,
    aggr_exprs: &mut Vec<Expr>,
    used_outer_refs: &mut Vec<Expr>,
) -> PlanServiceResult<Expr> {
    if let Some(pos) = grouping.iter().position(|&g| g == expr_id) {
        return Ok(Expr::Column(Column::new_unqualified(format!(
            "__grp_{pos}"
        ))));
    }
    let node = graph.expression(expr_id).ok_or_else(|| {
        PlanServiceError::InvalidInput("missing aggregate output expression".to_string())
    })?;
    match &node.kind {
        ExpressionKind::Alias(a) => build_agg_output_expr(
            context,
            graph,
            a.expression,
            grouping,
            child_arrow,
            child_relation_schema,
            outer_map,
            registry,
            kernels,
            aggr_exprs,
            used_outer_refs,
        ),
        ExpressionKind::Cast(c) => {
            let inner = build_agg_output_expr(
                context,
                graph,
                c.expression,
                grouping,
                child_arrow,
                child_relation_schema,
                outer_map,
                registry,
                kernels,
                aggr_exprs,
                used_outer_refs,
            )?;
            let Deferred::Ready(ret_field) = &node.field else {
                return Err(PlanServiceError::InvalidInput(
                    "unresolved aggregate cast type".to_string(),
                ));
            };
            let target_field = field_to_arrow(graph.symbols(), graph.data_types(), ret_field)?;
            if c.is_try {
                Ok(Expr::TryCast(datafusion_expr::TryCast::new(
                    Box::new(inner),
                    target_field.data_type().clone(),
                )))
            } else {
                Ok(Expr::Cast(datafusion_expr::Cast::new(
                    Box::new(inner),
                    target_field.data_type().clone(),
                )))
            }
        }
        ExpressionKind::FunctionCall(call)
            if matches!(
                &call.function,
                Deferred::Ready(func_id)
                    if graph
                        .function(*func_id)
                        .is_some_and(|def| def.kind == FunctionKind::Aggregate)
            ) =>
        {
            let Deferred::Ready(func_id) = &call.function else {
                unreachable!()
            };
            let definition = graph.function(*func_id).ok_or_else(|| {
                PlanServiceError::InvalidInput("missing aggregate function definition".to_string())
            })?;
            let Deferred::Ready(ret_field) = &node.field else {
                return Err(PlanServiceError::InvalidInput(
                    "unresolved aggregate return field".to_string(),
                ));
            };
            let ret_arrow = Arc::new(field_to_arrow(
                graph.symbols(),
                graph.data_types(),
                ret_field,
            )?);
            let primitive_name = require_symbol(graph.symbols(), definition.primitive.name)?;
            let mut df_args = Vec::with_capacity(call.arguments.len());
            let mut phys_args = Vec::with_capacity(call.arguments.len());
            let mut arg_fields = Vec::with_capacity(call.arguments.len());
            let mut arg_constants = Vec::with_capacity(call.arguments.len());
            let mut arg_names = Vec::with_capacity(call.arguments.len());
            for arg in &call.arguments {
                let df_arg = build_analyzed_expr_with_subqueries(
                    context,
                    graph,
                    arg.expression,
                    child_arrow,
                    Some(child_relation_schema),
                    outer_map,
                    registry,
                    kernels,
                    used_outer_refs,
                )?;
                let arg_node = graph.expression(arg.expression).ok_or_else(|| {
                    PlanServiceError::InvalidInput("missing aggregate arg".to_string())
                })?;
                let Deferred::Ready(arg_field) = &arg_node.field else {
                    return Err(PlanServiceError::InvalidInput(
                        "unresolved aggregate arg field".to_string(),
                    ));
                };
                let arg_arrow = field_to_arrow(graph.symbols(), graph.data_types(), arg_field)?;
                let dummy_phys: Arc<dyn PhysicalExpr> =
                    Arc::new(Literal::new(ScalarValue::try_from(arg_arrow.data_type())?));
                let constant = match &arg_node.kind {
                    ExpressionKind::Literal(tv) => Some(typed_value_to_scalar(graph, *tv)?),
                    _ => None,
                };
                arg_names.push(arg_arrow.name().clone());
                arg_fields.push(Arc::new(arg_arrow));
                arg_constants.push(constant);
                phys_args.push(dummy_phys);
                df_args.push(df_arg);
            }
            let session_timezone = graph.context().semantic.session_timezone.clone();
            let bound_function = sail_plan_backend::registry::parse_leased_udaf_id(&primitive_name)
                .and_then(|id| registry.bound_function(id).cloned());
            let agg_ctx = AggregateFunctionKernelContext {
                input_schema: Arc::clone(child_arrow),
                argument_expressions: phys_args,
                argument_fields: arg_fields,
                argument_constants: arg_constants,
                argument_names: arg_names,
                return_field: ret_arrow,
                is_distinct: call.is_distinct,
                ignore_nulls: call.ignore_nulls,
                filter: None,
                order_by: vec![],
                ansi_mode: graph.context().semantic.ansi_mode,
                session_timezone,
                policy_options: sail_plan_backend::registry::FunctionPolicyOptions::from_semantic(
                    &graph.context().semantic,
                ),
                bound_function,
            };
            let kernel = kernels.build_aggregate_kernel(
                &primitive_name,
                definition.primitive.version,
                definition,
                &agg_ctx,
            )?;
            let Some(agg_phys) = kernel.aggregate else {
                return Err(PlanServiceError::Unsupported(
                    "constant-folded aggregate in row-level subquery".to_string(),
                ));
            };
            let df_filter = match call.filter {
                Some(f_id) => Some(Box::new(build_analyzed_expr_with_subqueries(
                    context,
                    graph,
                    f_id,
                    child_arrow,
                    Some(child_relation_schema),
                    outer_map,
                    registry,
                    kernels,
                    used_outer_refs,
                )?)),
                None => None,
            };
            let udf = Arc::new(agg_phys.fun().clone());
            let alias = format!("__agg_{}", aggr_exprs.len());
            let df_agg = Expr::AggregateFunction(AggregateFunction::new_udf(
                udf,
                df_args,
                call.is_distinct,
                df_filter,
                vec![],
                None,
            ))
            .alias(alias.clone());
            aggr_exprs.push(df_agg);
            Ok(Expr::Column(Column::new_unqualified(alias)))
        }
        ExpressionKind::Literal(val) => {
            let scalar = typed_value_to_scalar(graph, *val)?;
            Ok(lit(scalar))
        }
        _ => build_analyzed_expr_with_subqueries(
            context,
            graph,
            expr_id,
            child_arrow,
            Some(child_relation_schema),
            outer_map,
            registry,
            kernels,
            used_outer_refs,
        ),
    }
}

pub(crate) fn validate_store_assignment_type_with_evolution(
    write_type: &DataType,
    target_type: &DataType,
    target_name: &str,
    config: &ServicePlanConfig,
    evolution: Option<MergeEvolutionAssignment>,
) -> PlanServiceResult<()> {
    if store_assignment_compatible(
        write_type,
        target_type,
        config.store_assignment_policy,
        config.case_sensitive,
        evolution,
    ) {
        Ok(())
    } else {
        Err(PlanServiceError::InvalidInput(format!(
            "[INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST] Cannot write incompatible data for the table: Cannot safely cast `{target_name}` \"{write_type}\" to \"{target_type}\"."
        )))
    }
}

pub(crate) fn store_assignment_compatible(
    write_type: &DataType,
    target_type: &DataType,
    policy: StoreAssignmentPolicy,
    case_sensitive: bool,
    evolution: Option<MergeEvolutionAssignment>,
) -> bool {
    if write_type.is_null() {
        return !evolution.is_some_and(|e| {
            e.allow_missing_fields
                && matches!(e.kind, MergeAssignmentKind::Star { update: true, .. })
                && matches!(target_type, DataType::Struct(_))
        });
    }
    if evolution.is_some() {
        let variable_binary = |ty: &DataType| {
            matches!(
                ty,
                DataType::Binary | DataType::LargeBinary | DataType::BinaryView
            )
        };
        if variable_binary(write_type) && variable_binary(target_type) {
            return true;
        }
    }
    if let DataType::Dictionary(_, value_type) = write_type {
        return store_assignment_compatible(
            value_type,
            target_type,
            policy,
            case_sensitive,
            evolution,
        );
    }
    if let DataType::Dictionary(_, value_type) = target_type {
        return store_assignment_compatible(
            write_type,
            value_type,
            policy,
            case_sensitive,
            evolution,
        );
    }
    let collection = evolution.map(|policy| MergeEvolutionAssignment {
        kind: MergeAssignmentKind::Explicit,
        ..policy
    });
    if let (Some(write_field), Some(target_field)) = (
        list_element_field(write_type),
        list_element_field(target_type),
    ) {
        return is_nullability_resolvable(write_field.is_nullable(), target_field.is_nullable())
            && store_assignment_compatible(
                write_field.data_type(),
                target_field.data_type(),
                policy,
                case_sensitive,
                collection,
            );
    }
    if let (Some((write_key, write_value)), Some((target_key, target_value))) =
        (map_fields(write_type), map_fields(target_type))
    {
        return is_nullability_resolvable(write_value.is_nullable(), target_value.is_nullable())
            && store_assignment_compatible(
                write_key.data_type(),
                target_key.data_type(),
                policy,
                case_sensitive,
                collection,
            )
            && store_assignment_compatible(
                write_value.data_type(),
                target_value.data_type(),
                policy,
                case_sensitive,
                collection,
            );
    }
    if let (DataType::Struct(write_fields), DataType::Struct(target_fields)) =
        (write_type, target_type)
    {
        let allow_missing_fields = evolution.is_some_and(|e| e.allow_missing_fields);
        let preserves_target = evolution.is_some_and(|e| {
            matches!(
                e.kind,
                MergeAssignmentKind::Star {
                    update: true,
                    insert: false
                }
            )
        });
        if !allow_missing_fields && write_fields.len() != target_fields.len() {
            return false;
        }
        let all_write_fields_valid = write_fields.iter().all(|write_field| {
            let mut matching_targets = target_fields.iter().filter(|target_field| {
                are_merge_names_equal(write_field.name(), target_field.name(), case_sensitive)
            });
            let Some(target_field) = matching_targets.next() else {
                return false;
            };
            matching_targets.next().is_none()
                && (evolution.is_some()
                    || is_nullability_resolvable(
                        write_field.is_nullable(),
                        target_field.is_nullable(),
                    ))
                && store_assignment_compatible(
                    write_field.data_type(),
                    target_field.data_type(),
                    policy,
                    case_sensitive,
                    evolution,
                )
        });
        if !all_write_fields_valid {
            return false;
        }
        return target_fields.iter().all(|target_field| {
            let mut matching_fields = write_fields.iter().filter(|write_field| {
                are_merge_names_equal(write_field.name(), target_field.name(), case_sensitive)
            });
            match matching_fields.next() {
                Some(_) => matching_fields.next().is_none(),
                None => allow_missing_fields && (preserves_target || target_field.is_nullable()),
            }
        });
    }
    if is_nested_type(write_type) || is_nested_type(target_type) {
        return false;
    }
    match policy {
        StoreAssignmentPolicy::Ansi => ansi_store_assignment_compatible(write_type, target_type),
        StoreAssignmentPolicy::Strict => {
            strict_store_assignment_compatible(write_type, target_type)
        }
        StoreAssignmentPolicy::Legacy => false,
    }
}

pub(crate) fn list_element_field(data_type: &DataType) -> Option<&FieldRef> {
    match data_type {
        DataType::List(field)
        | DataType::ListView(field)
        | DataType::FixedSizeList(field, _)
        | DataType::LargeList(field)
        | DataType::LargeListView(field) => Some(field),
        _ => None,
    }
}

pub(crate) fn map_fields(data_type: &DataType) -> Option<(&Field, &Field)> {
    let DataType::Map(entries, _) = data_type else {
        return None;
    };
    let DataType::Struct(fields) = entries.data_type() else {
        return None;
    };
    let [key, value] = fields.as_ref() else {
        return None;
    };
    Some((key.as_ref(), value.as_ref()))
}

pub(crate) fn is_nested_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::List(_)
            | DataType::ListView(_)
            | DataType::FixedSizeList(_, _)
            | DataType::LargeList(_)
            | DataType::LargeListView(_)
            | DataType::Struct(_)
            | DataType::Map(_, _)
            | DataType::Union(_, _)
            | DataType::RunEndEncoded(_, _)
    )
}

fn is_nullability_resolvable(write_nullable: bool, target_nullable: bool) -> bool {
    !write_nullable || target_nullable
}

pub(crate) fn ansi_store_assignment_compatible(
    write_type: &DataType,
    target_type: &DataType,
) -> bool {
    write_type == target_type
        || (is_numeric_type(write_type) && is_numeric_type(target_type))
        || (is_atomic_type(write_type) && is_string_type(target_type))
        || (is_interval_type(write_type) && is_string_type(target_type))
        || (is_datetime_type(write_type) && is_datetime_type(target_type))
}

pub(crate) fn strict_store_assignment_compatible(
    write_type: &DataType,
    target_type: &DataType,
) -> bool {
    write_type == target_type
        || is_decimal_wider_than(target_type, write_type)
        || is_decimal_tighter_than(write_type, target_type)
        || is_legal_numeric_precedence(write_type, target_type)
        || (is_date_type(write_type) && is_timestamp_type(target_type))
        || (is_timestamp_type(write_type) && is_timestamp_type(target_type))
        || (is_atomic_type(write_type) && is_string_type(target_type))
        || (is_interval_type(write_type) && is_string_type(target_type))
        || (is_timestamp_ltz_type(write_type) && matches!(target_type, DataType::Int64))
        || (matches!(write_type, DataType::Int64) && is_timestamp_ltz_type(target_type))
        || is_matching_interval_family(write_type, target_type)
}

fn is_numeric_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Float16
            | DataType::Float32
            | DataType::Float64
            | DataType::Decimal32(_, _)
            | DataType::Decimal64(_, _)
            | DataType::Decimal128(_, _)
            | DataType::Decimal256(_, _)
    )
}

fn is_string_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    )
}

fn is_datetime_type(data_type: &DataType) -> bool {
    is_date_type(data_type) || is_timestamp_type(data_type)
}

fn is_date_type(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Date32 | DataType::Date64)
}

fn is_timestamp_type(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Timestamp(_, _))
}

fn is_timestamp_ltz_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Timestamp(TimeUnit::Microsecond, Some(_))
    )
}

fn is_interval_type(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Interval(_))
}

fn is_atomic_type(data_type: &DataType) -> bool {
    !matches!(data_type, DataType::Null) && !is_nested_type(data_type)
}

fn decimal_parts(data_type: &DataType) -> Option<(u8, i8)> {
    match data_type {
        DataType::Decimal32(precision, scale)
        | DataType::Decimal64(precision, scale)
        | DataType::Decimal128(precision, scale)
        | DataType::Decimal256(precision, scale) => Some((*precision, *scale)),
        _ => None,
    }
}

fn integral_decimal_precision(data_type: &DataType) -> Option<u8> {
    match data_type {
        DataType::Int8 | DataType::UInt8 => Some(3),
        DataType::Int16 | DataType::UInt16 => Some(5),
        DataType::Int32 | DataType::UInt32 => Some(10),
        DataType::Int64 | DataType::UInt64 => Some(20),
        _ => None,
    }
}

fn is_decimal_wider_than(target_type: &DataType, write_type: &DataType) -> bool {
    let Some((target_precision, target_scale)) = decimal_parts(target_type) else {
        return false;
    };
    let write_decimal = decimal_parts(write_type)
        .or_else(|| integral_decimal_precision(write_type).map(|precision| (precision, 0)));
    let Some((write_precision, write_scale)) = write_decimal else {
        return false;
    };
    i16::from(target_precision) - i16::from(target_scale)
        >= i16::from(write_precision) - i16::from(write_scale)
        && target_scale >= write_scale
}

fn is_decimal_tighter_than(write_type: &DataType, target_type: &DataType) -> bool {
    let Some((write_precision, write_scale)) = decimal_parts(write_type) else {
        return false;
    };
    if let Some((target_precision, target_scale)) = decimal_parts(target_type) {
        return i16::from(write_precision) - i16::from(write_scale)
            <= i16::from(target_precision) - i16::from(target_scale)
            && write_scale <= target_scale;
    }
    integral_decimal_precision(target_type)
        .is_some_and(|target_precision| write_precision < target_precision && write_scale == 0)
}

fn is_legal_numeric_precedence(write_type: &DataType, target_type: &DataType) -> bool {
    let rank = |data_type: &DataType| match data_type {
        DataType::Int8 => Some(0),
        DataType::Int16 => Some(1),
        DataType::Int32 => Some(2),
        DataType::Int64 => Some(3),
        DataType::Float16 | DataType::Float32 => Some(4),
        DataType::Float64 => Some(5),
        _ => None,
    };
    if let (Some(write_rank), Some(target_rank)) = (rank(write_type), rank(target_type)) {
        return write_rank < target_rank;
    }
    let unsigned_bits = |data_type: &DataType| match data_type {
        DataType::UInt8 => Some(8),
        DataType::UInt16 => Some(16),
        DataType::UInt32 => Some(32),
        DataType::UInt64 => Some(64),
        _ => None,
    };
    let signed_bits = |data_type: &DataType| match data_type {
        DataType::Int8 => Some(8),
        DataType::Int16 => Some(16),
        DataType::Int32 => Some(32),
        DataType::Int64 => Some(64),
        _ => None,
    };
    match (unsigned_bits(write_type), unsigned_bits(target_type)) {
        (Some(write_bits), Some(target_bits)) => return write_bits < target_bits,
        (Some(write_bits), None) => {
            if let Some(target_bits) = signed_bits(target_type) {
                return write_bits < target_bits;
            }
            return matches!(
                target_type,
                DataType::Float16 | DataType::Float32 | DataType::Float64
            );
        }
        _ => {}
    }
    false
}

fn is_matching_interval_family(write_type: &DataType, target_type: &DataType) -> bool {
    matches!(
        (write_type, target_type),
        (
            DataType::Interval(IntervalUnit::YearMonth),
            DataType::Interval(IntervalUnit::YearMonth)
        ) | (
            DataType::Interval(IntervalUnit::DayTime | IntervalUnit::MonthDayNano),
            DataType::Interval(IntervalUnit::DayTime | IntervalUnit::MonthDayNano)
        )
    )
}
