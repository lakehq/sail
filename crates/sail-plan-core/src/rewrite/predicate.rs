// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::error::{PlanError, PlanResult};
use crate::graph::{
    BinaryOperator, DataTypeId, Deferred, Expression, ExpressionId, ExpressionKind,
    ExpressionProperties, Field, Origin, PlanGraph, SymbolId,
};

/// Combines two typed boolean expressions with `BinaryOperator::And`.
pub fn combine_and(
    graph: &mut PlanGraph,
    left: ExpressionId,
    right: ExpressionId,
    boolean_type: DataTypeId,
    name: SymbolId,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let (left_field, left_properties) =
        graph.require_expression_field_and_properties(left, origin)?;
    let left_nullable = left_field.nullable;
    let (right_field, right_properties) =
        graph.require_expression_field_and_properties(right, origin)?;
    let right_nullable = right_field.nullable;
    graph.add_expression(Expression {
        kind: ExpressionKind::Binary {
            operator: BinaryOperator::And,
            left,
            right,
        },
        field: Deferred::Ready(Field::new(
            name,
            boolean_type,
            left_nullable || right_nullable,
        )),
        properties: Deferred::Ready(ExpressionProperties {
            volatile: left_properties.volatile || right_properties.volatile,
            fallible: left_properties.fallible || right_properties.fallible,
            constant: left_properties.constant && right_properties.constant,
        }),
        origin,
    })
}

/// Combines a slice of boolean conjuncts left-to-right with `BinaryOperator::And`.
pub fn combine_conjuncts(
    graph: &mut PlanGraph,
    conjuncts: &[ExpressionId],
    boolean_type: DataTypeId,
    name: SymbolId,
    origin: Origin,
) -> PlanResult<Option<ExpressionId>> {
    if conjuncts.is_empty() {
        return Ok(None);
    }
    let mut combined = conjuncts[0];
    for &conjunct in &conjuncts[1..] {
        combined = combine_and(graph, combined, conjunct, boolean_type, name, origin)?;
    }
    Ok(Some(combined))
}

/// Splits a boolean expression into top-level `AND` conjuncts in left-to-right order.
pub fn split_conjuncts(graph: &PlanGraph, root: ExpressionId) -> PlanResult<Vec<ExpressionId>> {
    let mut conjuncts = Vec::new();
    let mut stack = Vec::new();
    stack.push(root);
    let max_visits = graph.expressions().len() + 1;
    let mut visits = 0;
    while let Some(expression_id) = stack.pop() {
        if visits >= max_visits {
            return Err(PlanError::ResourceLimit {
                origin: Origin::none(),
            });
        }
        visits += 1;
        let expression = graph.require_expression(expression_id, Origin::none())?;
        if let ExpressionKind::Binary {
            operator: BinaryOperator::And,
            left,
            right,
        } = expression.kind
        {
            stack.push(right);
            stack.push(left);
        } else {
            conjuncts.push(expression_id);
        }
    }
    Ok(conjuncts)
}

/// Checks whether an expression tree is pure and total (non-volatile, non-fallible).
pub fn is_pure_total_expression(graph: &PlanGraph, root: ExpressionId) -> bool {
    let mut stack = Vec::new();
    stack.push(root);
    let max_visits = graph.expressions().len() + 1;
    let mut visits = 0;
    while let Some(expression_id) = stack.pop() {
        if visits >= max_visits {
            return false;
        }
        visits += 1;
        let Some(expression) = graph.expression(expression_id) else {
            return false;
        };
        let Some(properties) = expression.properties.as_ready() else {
            return false;
        };
        if properties.volatile || properties.fallible {
            return false;
        }
        if matches!(
            expression.kind,
            ExpressionKind::Alias(_) | ExpressionKind::Between(_)
        ) {
            return false;
        }
        expression.push_children(&mut stack);
    }
    true
}
