// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::error::{PlanError, PlanResult};
use crate::graph::{
    BinaryOperator, DataTypeId, Deferred, Expression, ExpressionId, ExpressionKind, Field, Origin,
    PlanGraph, SymbolId,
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
        properties: Deferred::Ready(left_properties.combine(right_properties)),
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

/// Splits a boolean expression into top-level `AND` conjuncts in left-to-right order,
/// preserving duplicate occurrences (for example, volatile conjuncts) while detecting cycles.
pub fn split_conjuncts(graph: &PlanGraph, root: ExpressionId) -> PlanResult<Vec<ExpressionId>> {
    let mut conjuncts = Vec::new();
    let mut active = alloc::vec![false; graph.expressions().len()];
    let mut stack: Vec<(ExpressionId, bool)> = Vec::new();
    stack.push((root, false));
    while let Some((expression_id, exiting)) = stack.pop() {
        let idx = expression_id.0 as usize;
        if idx >= active.len() {
            return Err(PlanError::InvalidIndex {
                origin: Origin::none(),
            });
        }
        if exiting {
            active[idx] = false;
            continue;
        }
        let expression = graph.require_expression(expression_id, Origin::none())?;
        if active[idx] {
            return Err(PlanError::InvalidGraph {
                origin: expression.origin,
            });
        }
        if let ExpressionKind::Binary {
            operator: BinaryOperator::And,
            left,
            right,
        } = expression.kind
        {
            active[idx] = true;
            stack.push((expression_id, true));
            stack.push((right, false));
            stack.push((left, false));
        } else {
            conjuncts.push(expression_id);
        }
    }
    Ok(conjuncts)
}

struct PureTotalVisitor {
    pure_total: bool,
}

impl crate::rewrite::expression::ExpressionVisitor for PureTotalVisitor {
    fn visit(
        &mut self,
        _graph: &PlanGraph,
        _id: ExpressionId,
        expression: &Expression,
    ) -> PlanResult<crate::rewrite::expression::WalkControl> {
        let Some(properties) = expression.properties.as_ready() else {
            self.pure_total = false;
            return Ok(crate::rewrite::expression::WalkControl::Stop);
        };
        if properties.volatile
            || properties.fallible
            || expression.is_surface_syntax()
            || expression.kind.is_correlated_or_subquery()
        {
            self.pure_total = false;
            return Ok(crate::rewrite::expression::WalkControl::Stop);
        }
        Ok(crate::rewrite::expression::WalkControl::Continue)
    }
}

/// Checks whether an expression DAG is pure and total (non-volatile, non-fallible, no surface
/// syntax).
pub fn is_pure_total_expression(graph: &PlanGraph, root: ExpressionId) -> bool {
    let mut visitor = PureTotalVisitor { pure_total: true };
    match crate::rewrite::expression::walk_expression_unique(graph, root, &mut visitor) {
        Ok(_) => visitor.pure_total,
        Err(_) => false,
    }
}
