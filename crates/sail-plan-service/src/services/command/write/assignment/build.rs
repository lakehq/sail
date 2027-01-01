// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, FieldRef};
use arrow_schema::Schema;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::datasource::provider_as_source;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::Literal;
use datafusion::prelude::SessionContext;
use datafusion_common::{Column, ScalarValue, TableReference};
use datafusion_expr::expr::{AggregateFunction, Exists, InSubquery};
use datafusion_expr::{
    BinaryExpr, Case, Cast, Expr, JoinType, LogicalPlan, LogicalPlanBuilder, Operator, SortExpr,
    Subquery, TryCast, lit,
};
use sail_plan_backend::arrow::{field_to_arrow, require_symbol, typed_value_to_scalar};
use sail_plan_backend::kernel::{
    build_datafusion_expression_for_schema, build_datafusion_filter_expression,
};
use sail_plan_backend::registry::{
    AggregateFunctionKernelContext, FunctionKernels, FunctionPolicyOptions, ResourceRegistry,
    build_binding_key, parse_leased_udaf_id,
};
use sail_plan_core::graph::{
    AttributeId, BinaryOperator, Deferred, ExpressionId, ExpressionKind, FunctionKind, JoinKind,
    Metadata, PlanGraph, RelationId, RelationKind, RelationSchema, SelectItem, SetOpKind,
    UnaryOperator,
};

use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::PlanningOperation;
use crate::services::command::write::assignment::provider::{
    LocalExecTableProvider, PinnedScanTableProvider,
};
use crate::services::command::write::has_expression_subquery;

struct SubqueryBuildContext<'a> {
    context: &'a SessionContext,
    graph: &'a PlanGraph,
    outer_map: &'a HashMap<AttributeId, (Field, Option<String>)>,
    registry: &'a ResourceRegistry,
    kernels: &'a dyn FunctionKernels,
}

pub(crate) fn build_write_expression(
    op: &PlanningOperation,
    graph: &PlanGraph,
    expr_id: ExpressionId,
    arrow_schema: &Arc<Schema>,
    relation_schema: &RelationSchema,
    outer_qualifier: Option<&str>,
) -> PlanServiceResult<Expr> {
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
        let ctx = SubqueryBuildContext {
            context: &op.context,
            graph,
            outer_map: &outer_map,
            registry: &op.registry,
            kernels: op.kernels.as_ref(),
        };
        let mut used_outer_refs = Vec::new();
        return build_analyzed_expr_with_subqueries(
            &ctx,
            expr_id,
            arrow_schema,
            Some(relation_schema),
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
        return Ok(fold_write_literal_casts(expr));
    }
    build_datafusion_filter_expression(
        graph,
        expr_id,
        arrow_schema.as_ref(),
        Some(relation_schema),
    )?
    .map(fold_write_literal_casts)
    .ok_or_else(|| {
        PlanServiceError::Unsupported(
            "write expression cannot be built as DataFusion expression".to_string(),
        )
    })
}

fn fold_write_literal_casts(expr: Expr) -> Expr {
    match expr.clone().transform_up(|node| {
        if let Expr::Cast(Cast {
            expr: ref inner,
            ref field,
        }) = node
            && let Expr::Literal(ref scalar, _) = **inner
            && let Ok(casted) = scalar.cast_to(field.data_type())
        {
            return Ok(Transformed::yes(Expr::Literal(casted, None)));
        }
        Ok(Transformed::no(node))
    }) {
        Ok(t) => t.data,
        Err(_) => expr,
    }
}

fn build_analyzed_expr_with_subqueries(
    ctx: &SubqueryBuildContext<'_>,
    expr_id: ExpressionId,
    input_schema: &Arc<Schema>,
    relation_schema: Option<&RelationSchema>,
    used_outer_refs: &mut Vec<Expr>,
) -> PlanServiceResult<Expr> {
    if !has_graph_expression_subquery(ctx.graph, expr_id) {
        return build_leaf_expr_with_outer_refs(
            ctx,
            expr_id,
            input_schema,
            relation_schema,
            used_outer_refs,
        );
    }
    let node = ctx.graph.expression(expr_id).ok_or_else(|| {
        PlanServiceError::InvalidInput("missing expression node in row-level subquery".to_string())
    })?;
    match &node.kind {
        ExpressionKind::ScalarSubquery { subquery } => {
            let mut sub_outer_refs = Vec::new();
            let sub_plan = build_subquery_relation(ctx, *subquery, &mut sub_outer_refs)?;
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
            let sub_plan = build_subquery_relation(ctx, *subquery, &mut sub_outer_refs)?;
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
            let left = build_analyzed_expr_with_subqueries(
                ctx,
                *expression,
                input_schema,
                relation_schema,
                used_outer_refs,
            )?;
            let mut sub_outer_refs = Vec::new();
            let sub_plan = build_subquery_relation(ctx, *subquery, &mut sub_outer_refs)?;
            for r in &sub_outer_refs {
                if !used_outer_refs.contains(r) {
                    used_outer_refs.push(r.clone());
                }
            }
            Ok(Expr::InSubquery(InSubquery {
                expr: Box::new(left),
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
                ctx,
                *expression,
                input_schema,
                relation_schema,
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
            let left_expr = build_analyzed_expr_with_subqueries(
                ctx,
                *left,
                input_schema,
                relation_schema,
                used_outer_refs,
            )?;
            let right_expr = build_analyzed_expr_with_subqueries(
                ctx,
                *right,
                input_schema,
                relation_schema,
                used_outer_refs,
            )?;
            let op = match operator {
                BinaryOperator::And => Operator::And,
                BinaryOperator::Or => Operator::Or,
                BinaryOperator::Equal => Operator::Eq,
                BinaryOperator::NotEqual => Operator::NotEq,
                BinaryOperator::IsNotDistinctFrom => Operator::IsNotDistinctFrom,
                BinaryOperator::IsDistinctFrom => Operator::IsDistinctFrom,
                BinaryOperator::LessThan => Operator::Lt,
                BinaryOperator::LessThanOrEqual => Operator::LtEq,
                BinaryOperator::GreaterThan => Operator::Gt,
                BinaryOperator::GreaterThanOrEqual => Operator::GtEq,
                BinaryOperator::Add => Operator::Plus,
                BinaryOperator::Subtract => Operator::Minus,
                BinaryOperator::Multiply => Operator::Multiply,
                BinaryOperator::Divide => Operator::Divide,
                BinaryOperator::Modulo => Operator::Modulo,
                _ => {
                    return Err(PlanServiceError::Unsupported(format!(
                        "unsupported binary operator over row-level subquery: {operator:?}"
                    )));
                }
            };
            Ok(Expr::BinaryExpr(BinaryExpr::new(
                Box::new(left_expr),
                op,
                Box::new(right_expr),
            )))
        }
        ExpressionKind::Cast(cast_expr) => {
            let inner = build_analyzed_expr_with_subqueries(
                ctx,
                cast_expr.expression,
                input_schema,
                relation_schema,
                used_outer_refs,
            )?;
            let Deferred::Ready(ret_field) = &node.field else {
                return Err(PlanServiceError::InvalidInput(
                    "unresolved cast type over row-level subquery".to_string(),
                ));
            };
            let arrow_field =
                field_to_arrow(ctx.graph.symbols(), ctx.graph.data_types(), ret_field)?;
            if cast_expr.is_try {
                Ok(Expr::TryCast(TryCast::new(
                    Box::new(inner),
                    arrow_field.data_type().clone(),
                )))
            } else {
                Ok(Expr::Cast(Cast::new(
                    Box::new(inner),
                    arrow_field.data_type().clone(),
                )))
            }
        }
        ExpressionKind::Case(case_expr) => {
            let operand = match case_expr.operand {
                Some(op) => Some(Box::new(build_analyzed_expr_with_subqueries(
                    ctx,
                    op,
                    input_schema,
                    relation_schema,
                    used_outer_refs,
                )?)),
                None => None,
            };
            let mut when_then = Vec::with_capacity(case_expr.when_then.len());
            for &(cond_id, res_id) in &case_expr.when_then {
                let w = build_analyzed_expr_with_subqueries(
                    ctx,
                    cond_id,
                    input_schema,
                    relation_schema,
                    used_outer_refs,
                )?;
                let t = build_analyzed_expr_with_subqueries(
                    ctx,
                    res_id,
                    input_schema,
                    relation_schema,
                    used_outer_refs,
                )?;
                when_then.push((Box::new(w), Box::new(t)));
            }
            let else_expression = match case_expr.else_expression {
                Some(el) => Some(Box::new(build_analyzed_expr_with_subqueries(
                    ctx,
                    el,
                    input_schema,
                    relation_schema,
                    used_outer_refs,
                )?)),
                None => None,
            };
            Ok(Expr::Case(Case::new(operand, when_then, else_expression)))
        }
        ExpressionKind::Alias(a) => build_analyzed_expr_with_subqueries(
            ctx,
            a.expression,
            input_schema,
            relation_schema,
            used_outer_refs,
        ),
        _ => Err(PlanServiceError::Unsupported(
            "unsupported expression wrapping row-level subquery".to_string(),
        )),
    }
}

fn build_subquery_relation(
    ctx: &SubqueryBuildContext<'_>,
    relation_id: RelationId,
    used_outer_refs: &mut Vec<Expr>,
) -> PlanServiceResult<LogicalPlan> {
    let graph = ctx.graph;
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
            let pinned = ctx.registry.source(&key).ok_or_else(|| {
                PlanServiceError::InvalidInput(format!(
                    "missing pinned provider for {}:{}",
                    key.format, key.identifier
                ))
            })?;
            let provider = Arc::new(PinnedScanTableProvider {
                context: ctx.context.clone(),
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
                        let scan_ctx = SubqueryBuildContext {
                            outer_map: &empty_outer,
                            ..*ctx
                        };
                        let mut ignored_outer = Vec::new();
                        for pf in &read.pushed_filters {
                            let pred = build_analyzed_expr_with_subqueries(
                                &scan_ctx,
                                pf.expression,
                                &scan_schema,
                                None,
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
            let exec = ctx.registry.local_relation(&binding_id).ok_or_else(|| {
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
            let empty_schema = Arc::new(Schema::empty());
            let mut rows = Vec::with_capacity(values.rows.len());
            for row in &values.rows {
                let mut exprs = Vec::with_capacity(row.len());
                for &expr_id in row {
                    exprs.push(build_analyzed_expr_with_subqueries(
                        ctx,
                        expr_id,
                        &empty_schema,
                        None,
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
                        e = Expr::Cast(Cast::new(Box::new(e), target_field.data_type().clone()));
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
                    Expr::Cast(Cast::new(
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
            let child = build_subquery_relation(ctx, proj.input, used_outer_refs)?;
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
                    ctx,
                    *expression,
                    &child_arrow,
                    Some(child_relation_schema),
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
            let child = build_subquery_relation(ctx, filter.input, used_outer_refs)?;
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
                ctx,
                filter.predicate,
                &child_arrow,
                Some(child_relation_schema),
                used_outer_refs,
            )?;
            Ok(LogicalPlanBuilder::from(child).filter(pred)?.build()?)
        }
        RelationKind::Aggregate(agg) => {
            let child = build_subquery_relation(ctx, agg.input, used_outer_refs)?;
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
                    ctx,
                    g_id,
                    &child_arrow,
                    Some(child_relation_schema),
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
                    ctx,
                    expr_id,
                    &agg.grouping,
                    &child_arrow,
                    child_relation_schema,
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
            let child = build_subquery_relation(ctx, distinct.input, used_outer_refs)?;
            Ok(LogicalPlanBuilder::from(child).distinct()?.build()?)
        }
        RelationKind::Limit(limit) => {
            let child = build_subquery_relation(ctx, limit.input, used_outer_refs)?;
            let skip = limit.resolved_skip.unwrap_or(0) as usize;
            let fetch = limit.resolved_fetch.map(|n| n as usize);
            Ok(LogicalPlanBuilder::from(child)
                .limit(skip, fetch)?
                .build()?)
        }
        RelationKind::Sort(sort) => {
            let child = build_subquery_relation(ctx, sort.input, used_outer_refs)?;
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
                    ctx,
                    item.expression,
                    &child_arrow,
                    Some(child_relation_schema),
                    used_outer_refs,
                )?;
                sort_exprs.push(SortExpr::new(expr, item.ascending, item.nulls_first));
            }
            let mut builder = LogicalPlanBuilder::from(child).sort(sort_exprs)?;
            if let Some(fetch) = sort.fetch {
                builder = builder.limit(0, Some(fetch as usize))?;
            }
            Ok(builder.build()?)
        }
        RelationKind::Join(join) => {
            let left = build_subquery_relation(ctx, join.left, used_outer_refs)?;
            let right = build_subquery_relation(ctx, join.right, used_outer_refs)?;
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
                        let left_expr = build_analyzed_expr_with_subqueries(
                            ctx,
                            pair.left,
                            &combined_arrow,
                            Some(&combined_rel_schema),
                            used_outer_refs,
                        )?;
                        let right_expr = build_analyzed_expr_with_subqueries(
                            ctx,
                            pair.right,
                            &combined_arrow,
                            Some(&combined_rel_schema),
                            used_outer_refs,
                        )?;
                        let op = if pair.null_safe {
                            Operator::IsNotDistinctFrom
                        } else {
                            Operator::Eq
                        };
                        parts.push(Expr::BinaryExpr(BinaryExpr::new(
                            Box::new(left_expr),
                            op,
                            Box::new(right_expr),
                        )));
                    }
                    if let Some(f_id) = cond.filter {
                        parts.push(build_analyzed_expr_with_subqueries(
                            ctx,
                            f_id,
                            &combined_arrow,
                            Some(&combined_rel_schema),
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
            let left = build_subquery_relation(ctx, set_op.left, used_outer_refs)?;
            let right = build_subquery_relation(ctx, set_op.right, used_outer_refs)?;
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
        RelationKind::SubqueryAlias(sa) => build_subquery_relation(ctx, sa.input, used_outer_refs),
        other => Err(PlanServiceError::Unsupported(format!(
            "unsupported relation in row-level subquery: {other:?}"
        ))),
    }
}

fn build_agg_output_expr(
    ctx: &SubqueryBuildContext<'_>,
    expr_id: ExpressionId,
    grouping: &[ExpressionId],
    child_arrow: &Arc<Schema>,
    child_relation_schema: &RelationSchema,
    aggr_exprs: &mut Vec<Expr>,
    used_outer_refs: &mut Vec<Expr>,
) -> PlanServiceResult<Expr> {
    let graph = ctx.graph;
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
            ctx,
            a.expression,
            grouping,
            child_arrow,
            child_relation_schema,
            aggr_exprs,
            used_outer_refs,
        ),
        ExpressionKind::Cast(c) => {
            let inner = build_agg_output_expr(
                ctx,
                c.expression,
                grouping,
                child_arrow,
                child_relation_schema,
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
                Ok(Expr::TryCast(TryCast::new(
                    Box::new(inner),
                    target_field.data_type().clone(),
                )))
            } else {
                Ok(Expr::Cast(Cast::new(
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
                    ctx,
                    arg.expression,
                    child_arrow,
                    Some(child_relation_schema),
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
            let bound_function = parse_leased_udaf_id(&primitive_name)
                .and_then(|id| ctx.registry.bound_function(id).cloned());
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
                policy_options: FunctionPolicyOptions::from_semantic(&graph.context().semantic),
                bound_function,
            };
            let kernel = ctx.kernels.build_aggregate_kernel(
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
                    ctx,
                    f_id,
                    child_arrow,
                    Some(child_relation_schema),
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
            ctx,
            expr_id,
            child_arrow,
            Some(child_relation_schema),
            used_outer_refs,
        ),
    }
}

fn build_leaf_expr_with_outer_refs(
    ctx: &SubqueryBuildContext<'_>,
    expr_id: ExpressionId,
    input_schema: &Arc<Schema>,
    relation_schema: Option<&RelationSchema>,
    used_outer_refs: &mut Vec<Expr>,
) -> PlanServiceResult<Expr> {
    let mut fields: Vec<FieldRef> = input_schema.fields().iter().cloned().collect();
    let mut sentinel_map: HashMap<String, (Field, Option<String>)> = HashMap::new();
    for (attr_id, (field, qualifier)) in ctx.outer_map {
        let sentinel = format!("__sail_outer_{}", attr_id.0);
        fields.push(Arc::new(Field::new(
            sentinel.clone(),
            field.data_type().clone(),
            field.is_nullable(),
        )));
        sentinel_map.insert(sentinel, (field.clone(), qualifier.clone()));
    }
    let extended_schema = Arc::new(Schema::new(fields));
    let raw = build_datafusion_expression_for_schema(
        ctx.graph,
        expr_id,
        &extended_schema,
        relation_schema,
        ctx.kernels,
        ctx.registry,
    )?
    .or(build_datafusion_filter_expression(
        ctx.graph,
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
                || c.else_expression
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

fn relation_schema_internal_arrow(
    graph: &PlanGraph,
    relation_schema: &RelationSchema,
) -> PlanServiceResult<Arc<Schema>> {
    let mut fields = Vec::with_capacity(relation_schema.attributes.len());
    for col in &relation_schema.attributes {
        let f = field_to_arrow(graph.symbols(), graph.data_types(), &col.field)?;
        fields.push(Arc::new(f.with_name(format!("#{}", col.id.0))));
    }
    Ok(Arc::new(Schema::new(fields)))
}
