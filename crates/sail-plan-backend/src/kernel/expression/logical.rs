// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow_schema::{Field, Schema};
use datafusion::functions::core::get_field;
use datafusion_common::Column as LogicalColumn;
use datafusion_expr::{
    BinaryExpr as LogicalBinaryExpr, Case, Cast, Expr, Like, TryCast, expr as logical_expr, lit,
};
use datafusion_physical_expr::expressions::{
    BinaryExpr, CaseExpr, CastExpr, Column, InListExpr, IsNotNullExpr, IsNullExpr, LambdaExpr,
    LambdaVariable, LikeExpr, Literal, NegativeExpr, NotExpr, TryCastExpr,
};
use datafusion_physical_expr::{HigherOrderFunctionExpr, PhysicalExpr, ScalarFunctionExpr};
use sail_common_datafusion::time_truncate::field_needs_time_truncation;
use sail_plan_core::graph::{
    ColumnReference, ExpressionId, ExpressionKind, PlanGraph, RelationSchema, UnaryOperator,
};

use crate::arrow::{data_type_to_arrow, require_symbol, typed_value_to_scalar};
use crate::error::{PlanBackendError, PlanBackendResult};
use crate::kernel::expression::physical::{
    ColumnResolver, ExprBuildEnv, build_physical_expression_inner, to_datafusion_operator,
};
use crate::registry::{BoundFunctionLookup, FunctionKernels};

/// Lowers any bound `PlanGraph` expression (including scalar functions, casts, and struct ops)
/// to a `datafusion_expr::Expr` by first building its `PhysicalExpr` via `FunctionKernels` and
/// translating the resulting expression tree.
pub fn build_datafusion_expression(
    graph: &PlanGraph,
    id: ExpressionId,
    input_schema: &Arc<Schema>,
    kernels: &dyn FunctionKernels,
    bound_functions: &dyn BoundFunctionLookup,
) -> PlanBackendResult<Option<Expr>> {
    build_datafusion_expression_for_schema(graph, id, input_schema, None, kernels, bound_functions)
}

pub fn build_datafusion_expression_for_schema(
    graph: &PlanGraph,
    id: ExpressionId,
    input_schema: &Arc<Schema>,
    relation_schema: Option<&RelationSchema>,
    kernels: &dyn FunctionKernels,
    bound_functions: &dyn BoundFunctionLookup,
) -> PlanBackendResult<Option<Expr>> {
    let resolver = match relation_schema {
        Some(rs) => ColumnResolver::Resolved(rs),
        None => ColumnResolver::Unary,
    };
    let env = ExprBuildEnv {
        kernels,
        bound_functions,
    };
    let physical = build_physical_expression_inner(graph, id, input_schema, resolver, &[], env)?;
    Ok(physical_expr_to_datafusion_expr(&physical))
}

/// Builds a DataFusion logical `Expr` referencing `source_schema` for `TableProvider` filter
/// pushdown negotiation (`supports_filters_pushdown`) and `TableProvider::scan`.
pub fn build_datafusion_filter_expression(
    graph: &PlanGraph,
    id: ExpressionId,
    source_schema: &Schema,
    source_relation_schema: Option<&RelationSchema>,
) -> PlanBackendResult<Option<Expr>> {
    let expression = graph
        .expression(id)
        .ok_or_else(|| PlanBackendError::Admission(format!("invalid expression id {}", id.0)))?;
    match &expression.kind {
        ExpressionKind::Literal(typed_value) => {
            let scalar = typed_value_to_scalar(graph, *typed_value)?;
            Ok(Some(Expr::Literal(scalar, None)))
        }
        ExpressionKind::Column(column) => {
            let position = match column {
                ColumnReference::Bound { slot, .. } => slot.position as usize,
                ColumnReference::Resolved(attribute_id) => {
                    let Some(relation_schema) = source_relation_schema else {
                        return Ok(None);
                    };
                    let Some(position) = relation_schema.find_position(*attribute_id) else {
                        return Ok(None);
                    };
                    position as usize
                }
                ColumnReference::Unresolved(_) => return Ok(None),
            };
            let Some(field) = source_schema.fields().get(position) else {
                return Ok(None);
            };
            Ok(Some(Expr::Column(LogicalColumn::new_unqualified(
                field.name(),
            ))))
        }
        ExpressionKind::Unary {
            operator,
            expression: child,
        } => {
            let Some(child) = build_datafusion_filter_expression(
                graph,
                *child,
                source_schema,
                source_relation_schema,
            )?
            else {
                return Ok(None);
            };
            let built = match operator {
                UnaryOperator::Not => Expr::Not(Box::new(child)),
                UnaryOperator::Negate => Expr::Negative(Box::new(child)),
                UnaryOperator::IsNull | UnaryOperator::IsUnknown => Expr::IsNull(Box::new(child)),
                UnaryOperator::IsNotNull | UnaryOperator::IsNotUnknown => {
                    Expr::IsNotNull(Box::new(child))
                }
                UnaryOperator::IsTrue => Expr::IsTrue(Box::new(child)),
                UnaryOperator::IsNotTrue => Expr::IsNotTrue(Box::new(child)),
                UnaryOperator::IsFalse => Expr::IsFalse(Box::new(child)),
                UnaryOperator::IsNotFalse => Expr::IsNotFalse(Box::new(child)),
                UnaryOperator::BitwiseNot => return Ok(None),
            };
            Ok(Some(built))
        }
        ExpressionKind::Binary {
            operator,
            left,
            right,
        } => {
            let Some(left) = build_datafusion_filter_expression(
                graph,
                *left,
                source_schema,
                source_relation_schema,
            )?
            else {
                return Ok(None);
            };
            let Some(right) = build_datafusion_filter_expression(
                graph,
                *right,
                source_schema,
                source_relation_schema,
            )?
            else {
                return Ok(None);
            };
            Ok(Some(Expr::BinaryExpr(LogicalBinaryExpr::new(
                Box::new(left),
                to_datafusion_operator(*operator),
                Box::new(right),
            ))))
        }
        ExpressionKind::Cast(cast) => {
            let Some(child) = build_datafusion_filter_expression(
                graph,
                cast.expression,
                source_schema,
                source_relation_schema,
            )?
            else {
                return Ok(None);
            };
            let target_type =
                data_type_to_arrow(graph.symbols(), graph.data_types(), cast.target_type)?;
            if field_needs_time_truncation(None, &Field::new("cast", target_type.clone(), true)) {
                return Ok(None);
            }
            if cast.is_try {
                Ok(Some(Expr::TryCast(TryCast::new(
                    Box::new(child),
                    target_type,
                ))))
            } else {
                Ok(Some(Expr::Cast(Cast::new(Box::new(child), target_type))))
            }
        }
        ExpressionKind::InList(in_list_expr) => {
            let Some(expr) = build_datafusion_filter_expression(
                graph,
                in_list_expr.expression,
                source_schema,
                source_relation_schema,
            )?
            else {
                return Ok(None);
            };
            let mut list = Vec::with_capacity(in_list_expr.list.len());
            for &item in &in_list_expr.list {
                let Some(item_expr) = build_datafusion_filter_expression(
                    graph,
                    item,
                    source_schema,
                    source_relation_schema,
                )?
                else {
                    return Ok(None);
                };
                list.push(item_expr);
            }
            Ok(Some(Expr::InList(logical_expr::InList::new(
                Box::new(expr),
                list,
                in_list_expr.negated,
            ))))
        }
        ExpressionKind::Case(case) => {
            let operand = match case.operand {
                Some(op) => {
                    let Some(built) = build_datafusion_filter_expression(
                        graph,
                        op,
                        source_schema,
                        source_relation_schema,
                    )?
                    else {
                        return Ok(None);
                    };
                    Some(Box::new(built))
                }
                None => None,
            };
            let mut when_then = Vec::with_capacity(case.when_then.len());
            for &(w, t) in &case.when_then {
                let Some(w_expr) = build_datafusion_filter_expression(
                    graph,
                    w,
                    source_schema,
                    source_relation_schema,
                )?
                else {
                    return Ok(None);
                };
                let Some(t_expr) = build_datafusion_filter_expression(
                    graph,
                    t,
                    source_schema,
                    source_relation_schema,
                )?
                else {
                    return Ok(None);
                };
                when_then.push((Box::new(w_expr), Box::new(t_expr)));
            }
            let else_expression = match case.else_expression {
                Some(e) => {
                    let Some(built) = build_datafusion_filter_expression(
                        graph,
                        e,
                        source_schema,
                        source_relation_schema,
                    )?
                    else {
                        return Ok(None);
                    };
                    Some(Box::new(built))
                }
                None => None,
            };
            Ok(Some(Expr::Case(Case::new(
                operand,
                when_then,
                else_expression,
            ))))
        }
        ExpressionKind::Like(like) => {
            let Some(expr) = build_datafusion_filter_expression(
                graph,
                like.expression,
                source_schema,
                source_relation_schema,
            )?
            else {
                return Ok(None);
            };
            let Some(pattern) = build_datafusion_filter_expression(
                graph,
                like.pattern,
                source_schema,
                source_relation_schema,
            )?
            else {
                return Ok(None);
            };
            Ok(Some(Expr::Like(Like::new(
                like.negated,
                Box::new(expr),
                Box::new(pattern),
                None,
                like.case_insensitive,
            ))))
        }
        ExpressionKind::GetStructField(get) => {
            let Some(child) = build_datafusion_filter_expression(
                graph,
                get.expression,
                source_schema,
                source_relation_schema,
            )?
            else {
                return Ok(None);
            };
            let field_name = require_symbol(graph.symbols(), get.field_name)?;
            Ok(Some(get_field().call(vec![child, lit(field_name)])))
        }
        _ => Ok(None),
    }
}

fn physical_expr_to_datafusion_expr(expr: &Arc<dyn PhysicalExpr>) -> Option<Expr> {
    if let Some(lit) = expr.downcast_ref::<Literal>() {
        return Some(Expr::Literal(lit.value().clone(), None));
    }
    if let Some(col) = expr.downcast_ref::<Column>() {
        return Some(Expr::Column(LogicalColumn::new_unqualified(col.name())));
    }
    if let Some(sf) = expr.downcast_ref::<ScalarFunctionExpr>() {
        let args = sf
            .args()
            .iter()
            .map(physical_expr_to_datafusion_expr)
            .collect::<Option<Vec<_>>>()?;
        return Some(Expr::ScalarFunction(logical_expr::ScalarFunction::new_udf(
            Arc::new(sf.fun().clone()),
            args,
        )));
    }
    if let Some(bin) = expr.downcast_ref::<BinaryExpr>() {
        let left = physical_expr_to_datafusion_expr(bin.left())?;
        let right = physical_expr_to_datafusion_expr(bin.right())?;
        return Some(Expr::BinaryExpr(LogicalBinaryExpr::new(
            Box::new(left),
            *bin.op(),
            Box::new(right),
        )));
    }
    if let Some(cast) = expr.downcast_ref::<CastExpr>() {
        let inner = physical_expr_to_datafusion_expr(cast.expr())?;
        return Some(Expr::Cast(Cast::new(
            Box::new(inner),
            cast.cast_type().clone(),
        )));
    }
    if let Some(cast) = expr.downcast_ref::<TryCastExpr>() {
        let inner = physical_expr_to_datafusion_expr(cast.expr())?;
        return Some(Expr::TryCast(TryCast::new(
            Box::new(inner),
            cast.cast_type().clone(),
        )));
    }
    if let Some(not) = expr.downcast_ref::<NotExpr>() {
        let inner = physical_expr_to_datafusion_expr(not.arg())?;
        return Some(Expr::Not(Box::new(inner)));
    }
    if let Some(neg) = expr.downcast_ref::<NegativeExpr>() {
        let inner = physical_expr_to_datafusion_expr(neg.arg())?;
        return Some(Expr::Negative(Box::new(inner)));
    }
    if let Some(is_null) = expr.downcast_ref::<IsNullExpr>() {
        let inner = physical_expr_to_datafusion_expr(is_null.arg())?;
        return Some(Expr::IsNull(Box::new(inner)));
    }
    if let Some(is_not_null) = expr.downcast_ref::<IsNotNullExpr>() {
        let inner = physical_expr_to_datafusion_expr(is_not_null.arg())?;
        return Some(Expr::IsNotNull(Box::new(inner)));
    }
    if let Some(case) = expr.downcast_ref::<CaseExpr>() {
        let operand = match case.expr() {
            Some(op) => Some(Box::new(physical_expr_to_datafusion_expr(op)?)),
            None => None,
        };
        let when_then = case
            .when_then_expr()
            .iter()
            .map(|(w, t)| {
                Some((
                    Box::new(physical_expr_to_datafusion_expr(w)?),
                    Box::new(physical_expr_to_datafusion_expr(t)?),
                ))
            })
            .collect::<Option<Vec<_>>>()?;
        let else_expression = match case.else_expr() {
            Some(e) => Some(Box::new(physical_expr_to_datafusion_expr(e)?)),
            None => None,
        };
        return Some(Expr::Case(Case::new(operand, when_then, else_expression)));
    }
    if let Some(like) = expr.downcast_ref::<LikeExpr>() {
        let inner = physical_expr_to_datafusion_expr(like.expr())?;
        let pattern = physical_expr_to_datafusion_expr(like.pattern())?;
        return Some(Expr::Like(Like::new(
            like.negated(),
            Box::new(inner),
            Box::new(pattern),
            None,
            like.case_insensitive(),
        )));
    }
    if let Some(in_list_expr) = expr.downcast_ref::<InListExpr>() {
        let inner = physical_expr_to_datafusion_expr(in_list_expr.expr())?;
        let list = in_list_expr
            .list()
            .iter()
            .map(physical_expr_to_datafusion_expr)
            .collect::<Option<Vec<_>>>()?;
        return Some(Expr::InList(logical_expr::InList::new(
            Box::new(inner),
            list,
            in_list_expr.negated(),
        )));
    }
    if let Some(hof) = expr.downcast_ref::<HigherOrderFunctionExpr>() {
        let args = hof
            .args()
            .iter()
            .map(physical_expr_to_datafusion_expr)
            .collect::<Option<Vec<_>>>()?;
        return Some(Expr::HigherOrderFunction(
            logical_expr::HigherOrderFunction::new(Arc::new(hof.fun().clone()), args),
        ));
    }
    if let Some(lambda) = expr.downcast_ref::<LambdaExpr>() {
        let body = physical_expr_to_datafusion_expr(lambda.body())?;
        return Some(Expr::Lambda(logical_expr::Lambda::new(
            lambda.params().to_vec(),
            body,
        )));
    }
    if let Some(var) = expr.downcast_ref::<LambdaVariable>() {
        return Some(Expr::LambdaVariable(logical_expr::LambdaVariable::new(
            var.field().name().clone(),
            Some(Arc::clone(var.field())),
        )));
    }
    None
}
