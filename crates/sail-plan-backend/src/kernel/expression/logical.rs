// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::{RecordBatch, RecordBatchOptions};
use arrow_schema::{DataType, Schema};
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::functions::core::get_field;
use datafusion_common::{Column as LogicalColumn, ScalarValue};
use datafusion_expr::{
    BinaryExpr as LogicalBinaryExpr, Case, Cast, ColumnarValue, Expr, Like, TryCast, Volatility,
    expr as logical_expr, lit,
};
use datafusion_physical_expr::expressions::{
    BinaryExpr, CaseExpr, CastExpr, Column, InListExpr, IsNotNullExpr, IsNullExpr, LambdaExpr,
    LambdaVariable, LikeExpr, Literal, NegativeExpr, NotExpr, TryCastExpr,
};
use datafusion_physical_expr::{HigherOrderFunctionExpr, PhysicalExpr, ScalarFunctionExpr};
use sail_plan_core::graph::{
    BinaryOperator, ColumnReference, ExpressionId, ExpressionKind, PlanGraph, RelationSchema,
    UnaryOperator,
};

use crate::arrow::{data_type_to_arrow, require_symbol, typed_value_to_scalar};
use crate::error::{PlanBackendError, PlanBackendResult};
use crate::kernel::expression::cast::is_fixed_zero_offset_tz;
use crate::kernel::expression::physical::{
    ColumnResolver, ExprBuildEnv, build_physical_expression_inner, graph_expression_arrow_type,
    scalar_timestamp_to_wall_clock_ntz, to_datafusion_operator, try_unwrap_ntz_cast_target,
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
            left: left_id,
            right: right_id,
        } => {
            let is_cmp = matches!(
                operator,
                BinaryOperator::Equal
                    | BinaryOperator::NotEqual
                    | BinaryOperator::LessThan
                    | BinaryOperator::LessThanOrEqual
                    | BinaryOperator::GreaterThan
                    | BinaryOperator::GreaterThanOrEqual
                    | BinaryOperator::IsDistinctFrom
                    | BinaryOperator::IsNotDistinctFrom
            );
            if is_cmp {
                if let Some((unwrapped, wall)) = try_unwrap_ntz_filter_pair(
                    graph,
                    *left_id,
                    *right_id,
                    source_schema,
                    source_relation_schema,
                )? {
                    return Ok(Some(Expr::BinaryExpr(LogicalBinaryExpr::new(
                        Box::new(unwrapped),
                        to_datafusion_operator(*operator),
                        Box::new(wall),
                    ))));
                }
                if let Some((unwrapped, wall)) = try_unwrap_ntz_filter_pair(
                    graph,
                    *right_id,
                    *left_id,
                    source_schema,
                    source_relation_schema,
                )? {
                    return Ok(Some(Expr::BinaryExpr(LogicalBinaryExpr::new(
                        Box::new(wall),
                        to_datafusion_operator(*operator),
                        Box::new(unwrapped),
                    ))));
                }
            }
            let Some(left) = build_datafusion_filter_expression(
                graph,
                *left_id,
                source_schema,
                source_relation_schema,
            )?
            else {
                return Ok(None);
            };
            let Some(right) = build_datafusion_filter_expression(
                graph,
                *right_id,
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
            let target_type =
                data_type_to_arrow(graph.symbols(), graph.data_types(), cast.target_type)?;
            if !is_fixed_zero_offset_tz(&graph.context().semantic.session_timezone)
                && let Some(src_dt) = graph_expression_arrow_type(graph, cast.expression)
                && matches!(
                    (&src_dt, &target_type),
                    (
                        DataType::Timestamp(_, None),
                        DataType::Timestamp(_, Some(_))
                    ) | (
                        DataType::Timestamp(_, Some(_)),
                        DataType::Timestamp(_, None)
                    ) | (DataType::Timestamp(_, Some(_)), DataType::Date32)
                )
            {
                return Ok(None);
            }
            let Some(child) = build_datafusion_filter_expression(
                graph,
                cast.expression,
                source_schema,
                source_relation_schema,
            )?
            else {
                return Ok(None);
            };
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
            if let Some((unwrapped, walls)) = try_unwrap_ntz_filter_in_list(
                graph,
                in_list_expr.expression,
                &in_list_expr.list,
                source_schema,
                source_relation_schema,
            )? {
                return Ok(Some(Expr::InList(logical_expr::InList::new(
                    Box::new(unwrapped),
                    walls,
                    in_list_expr.negated,
                ))));
            }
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

pub(crate) fn physical_expr_to_datafusion_expr(expr: &Arc<dyn PhysicalExpr>) -> Option<Expr> {
    let mut lambda_scopes: Vec<Vec<(String, String)>> = Vec::new();
    physical_expr_to_datafusion_expr_scoped(expr, &mut lambda_scopes)
}

fn is_foldable_constant_physical_expr(expr: &Arc<dyn PhysicalExpr>) -> bool {
    let mut foldable = true;
    let _ = TreeNode::apply(expr, |node| {
        if node.is::<Column>() || node.is::<LambdaVariable>() || node.is::<LambdaExpr>() {
            foldable = false;
            return Ok(TreeNodeRecursion::Stop);
        }
        if let Some(sf) = node.downcast_ref::<ScalarFunctionExpr>()
            && sf.fun().signature().volatility == Volatility::Volatile
        {
            foldable = false;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    });
    foldable
}

fn try_fold_constant_physical_expr(expr: &Arc<dyn PhysicalExpr>) -> Option<Expr> {
    let schema = Arc::new(Schema::empty());
    let options = RecordBatchOptions::new().with_row_count(Some(1));
    let batch = RecordBatch::try_new_with_options(schema, vec![], &options).ok()?;
    let val = expr.evaluate(&batch).ok()?;
    let scalar = match val {
        ColumnarValue::Scalar(s) => s,
        ColumnarValue::Array(arr) if arr.len() == 1 => ScalarValue::try_from_array(&arr, 0).ok()?,
        _ => return None,
    };
    Some(Expr::Literal(scalar, None))
}

fn physical_expr_to_datafusion_expr_scoped(
    expr: &Arc<dyn PhysicalExpr>,
    lambda_scopes: &mut Vec<Vec<(String, String)>>,
) -> Option<Expr> {
    if let Some(lit) = expr.downcast_ref::<Literal>() {
        return Some(Expr::Literal(lit.value().clone(), None));
    }
    if let Some(col) = expr.downcast_ref::<Column>() {
        return Some(Expr::Column(LogicalColumn::new_unqualified(col.name())));
    }
    if lambda_scopes.is_empty()
        && is_foldable_constant_physical_expr(expr)
        && let Some(folded) = try_fold_constant_physical_expr(expr)
    {
        return Some(folded);
    }
    if let Some(sf) = expr.downcast_ref::<ScalarFunctionExpr>() {
        let args = sf
            .args()
            .iter()
            .map(|a| physical_expr_to_datafusion_expr_scoped(a, lambda_scopes))
            .collect::<Option<Vec<_>>>()?;
        return Some(Expr::ScalarFunction(logical_expr::ScalarFunction::new_udf(
            Arc::new(sf.fun().clone()),
            args,
        )));
    }
    if let Some(bin) = expr.downcast_ref::<BinaryExpr>() {
        let left = physical_expr_to_datafusion_expr_scoped(bin.left(), lambda_scopes)?;
        let right = physical_expr_to_datafusion_expr_scoped(bin.right(), lambda_scopes)?;
        return Some(Expr::BinaryExpr(LogicalBinaryExpr::new(
            Box::new(left),
            *bin.op(),
            Box::new(right),
        )));
    }
    if let Some(cast) = expr.downcast_ref::<CastExpr>() {
        let inner = physical_expr_to_datafusion_expr_scoped(cast.expr(), lambda_scopes)?;
        return Some(Expr::Cast(Cast::new(
            Box::new(inner),
            cast.cast_type().clone(),
        )));
    }
    if let Some(cast) = expr.downcast_ref::<TryCastExpr>() {
        let inner = physical_expr_to_datafusion_expr_scoped(cast.expr(), lambda_scopes)?;
        return Some(Expr::TryCast(TryCast::new(
            Box::new(inner),
            cast.cast_type().clone(),
        )));
    }
    if let Some(not) = expr.downcast_ref::<NotExpr>() {
        let inner = physical_expr_to_datafusion_expr_scoped(not.arg(), lambda_scopes)?;
        return Some(Expr::Not(Box::new(inner)));
    }
    if let Some(neg) = expr.downcast_ref::<NegativeExpr>() {
        let inner = physical_expr_to_datafusion_expr_scoped(neg.arg(), lambda_scopes)?;
        return Some(Expr::Negative(Box::new(inner)));
    }
    if let Some(is_null) = expr.downcast_ref::<IsNullExpr>() {
        let inner = physical_expr_to_datafusion_expr_scoped(is_null.arg(), lambda_scopes)?;
        return Some(Expr::IsNull(Box::new(inner)));
    }
    if let Some(is_not_null) = expr.downcast_ref::<IsNotNullExpr>() {
        let inner = physical_expr_to_datafusion_expr_scoped(is_not_null.arg(), lambda_scopes)?;
        return Some(Expr::IsNotNull(Box::new(inner)));
    }
    if let Some(case) = expr.downcast_ref::<CaseExpr>() {
        let operand = match case.expr() {
            Some(op) => Some(Box::new(physical_expr_to_datafusion_expr_scoped(
                op,
                lambda_scopes,
            )?)),
            None => None,
        };
        let when_then = case
            .when_then_expr()
            .iter()
            .map(|(w, t)| {
                Some((
                    Box::new(physical_expr_to_datafusion_expr_scoped(w, lambda_scopes)?),
                    Box::new(physical_expr_to_datafusion_expr_scoped(t, lambda_scopes)?),
                ))
            })
            .collect::<Option<Vec<_>>>()?;
        let else_expression = match case.else_expr() {
            Some(e) => Some(Box::new(physical_expr_to_datafusion_expr_scoped(
                e,
                lambda_scopes,
            )?)),
            None => None,
        };
        return Some(Expr::Case(Case::new(operand, when_then, else_expression)));
    }
    if let Some(like) = expr.downcast_ref::<LikeExpr>() {
        let inner = physical_expr_to_datafusion_expr_scoped(like.expr(), lambda_scopes)?;
        let pattern = physical_expr_to_datafusion_expr_scoped(like.pattern(), lambda_scopes)?;
        return Some(Expr::Like(Like::new(
            like.negated(),
            Box::new(inner),
            Box::new(pattern),
            None,
            like.case_insensitive(),
        )));
    }
    if let Some(in_list_expr) = expr.downcast_ref::<InListExpr>() {
        let inner = physical_expr_to_datafusion_expr_scoped(in_list_expr.expr(), lambda_scopes)?;
        let list = in_list_expr
            .list()
            .iter()
            .map(|a| physical_expr_to_datafusion_expr_scoped(a, lambda_scopes))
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
            .map(|a| physical_expr_to_datafusion_expr_scoped(a, lambda_scopes))
            .collect::<Option<Vec<_>>>()?;
        return Some(Expr::HigherOrderFunction(
            logical_expr::HigherOrderFunction::new(Arc::new(hof.fun().clone()), args),
        ));
    }
    if let Some(lambda) = expr.downcast_ref::<LambdaExpr>() {
        let depth = lambda_scopes.len();
        let renamed_pairs: Vec<(String, String)> = lambda
            .params()
            .iter()
            .enumerate()
            .map(|(idx, p)| (p.clone(), format!("__sail_lp_{depth}_{idx}")))
            .collect();
        let renamed_params: Vec<String> = renamed_pairs.iter().map(|(_, r)| r.clone()).collect();
        lambda_scopes.push(renamed_pairs);
        let body = physical_expr_to_datafusion_expr_scoped(lambda.body(), lambda_scopes);
        lambda_scopes.pop();
        let body = body?;
        return Some(Expr::Lambda(logical_expr::Lambda::new(
            renamed_params,
            body,
        )));
    }
    if let Some(var) = expr.downcast_ref::<LambdaVariable>() {
        let raw_name = var.field().name();
        let mapped_name = lambda_scopes
            .iter()
            .rev()
            .find_map(|scope| {
                scope
                    .iter()
                    .find(|(orig, _)| orig == raw_name)
                    .map(|(_, renamed)| renamed.clone())
            })
            .unwrap_or_else(|| raw_name.clone());
        let field = Arc::new(var.field().as_ref().clone().with_name(mapped_name.clone()));
        return Some(Expr::LambdaVariable(logical_expr::LambdaVariable::new(
            mapped_name,
            Some(field),
        )));
    }
    None
}

fn try_unwrap_ntz_filter_pair(
    graph: &PlanGraph,
    cast_expr_id: ExpressionId,
    constant_id: ExpressionId,
    source_schema: &Schema,
    source_relation_schema: Option<&RelationSchema>,
) -> PlanBackendResult<Option<(Expr, Expr)>> {
    let Some((inner_id, src_unit, target_unit)) = try_unwrap_ntz_cast_target(graph, cast_expr_id)
    else {
        return Ok(None);
    };
    let Some(const_expr) = graph.expression(constant_id) else {
        return Ok(None);
    };
    let ExpressionKind::Literal(typed_value) = &const_expr.kind else {
        return Ok(None);
    };
    let const_scalar = typed_value_to_scalar(graph, *typed_value)?;
    let Some(wall_scalar) = scalar_timestamp_to_wall_clock_ntz(
        &const_scalar,
        target_unit,
        &graph.context().semantic.session_timezone,
    ) else {
        return Ok(None);
    };
    let Some(inner_df) =
        build_datafusion_filter_expression(graph, inner_id, source_schema, source_relation_schema)?
    else {
        return Ok(None);
    };
    let value = if src_unit == target_unit {
        inner_df
    } else {
        Expr::Cast(Cast::new(
            Box::new(inner_df),
            DataType::Timestamp(target_unit, None),
        ))
    };
    Ok(Some((value, Expr::Literal(wall_scalar, None))))
}

fn try_unwrap_ntz_filter_in_list(
    graph: &PlanGraph,
    cast_expr_id: ExpressionId,
    list_ids: &[ExpressionId],
    source_schema: &Schema,
    source_relation_schema: Option<&RelationSchema>,
) -> PlanBackendResult<Option<(Expr, Vec<Expr>)>> {
    if list_ids.is_empty() {
        return Ok(None);
    }
    let Some((inner_id, src_unit, target_unit)) = try_unwrap_ntz_cast_target(graph, cast_expr_id)
    else {
        return Ok(None);
    };
    let session_timezone = &graph.context().semantic.session_timezone;
    let mut walls = Vec::with_capacity(list_ids.len());
    for &item_id in list_ids {
        let Some(item_expr) = graph.expression(item_id) else {
            return Ok(None);
        };
        let ExpressionKind::Literal(typed_value) = &item_expr.kind else {
            return Ok(None);
        };
        let const_scalar = typed_value_to_scalar(graph, *typed_value)?;
        let Some(wall_scalar) =
            scalar_timestamp_to_wall_clock_ntz(&const_scalar, target_unit, session_timezone)
        else {
            return Ok(None);
        };
        walls.push(Expr::Literal(wall_scalar, None));
    }
    let Some(inner_df) =
        build_datafusion_filter_expression(graph, inner_id, source_schema, source_relation_schema)?
    else {
        return Ok(None);
    };
    let value = if src_unit == target_unit {
        inner_df
    } else {
        Expr::Cast(Cast::new(
            Box::new(inner_df),
            DataType::Timestamp(target_unit, None),
        ))
    };
    Ok(Some((value, walls)))
}
