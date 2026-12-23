// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use crate::error::{PlanError, PlanResult};
use crate::graph::{
    AttributeId, CallArgument, ColumnReference, Expression, ExpressionId, ExpressionKind, Origin,
    PlanGraph,
};

/// Bottom-up node rewriter used with `rewrite_expression`.
pub trait ExpressionRewriter {
    fn rewrite_node(
        &mut self,
        graph: &mut PlanGraph,
        id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId>;
}

/// Returns a remapped `ExpressionId` from a partial expression table.
pub fn require_mapped_expression(
    map: &[Option<ExpressionId>],
    id: ExpressionId,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let Some(&Some(mapped)) = map.get(id.0 as usize) else {
        return Err(PlanError::InvalidIndex { origin });
    };
    Ok(mapped)
}

/// Remaps all expression IDs inside a slice of function call arguments.
pub fn remap_call_arguments(
    arguments: &[CallArgument],
    expression_map: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<CallArgument>> {
    let mut remapped = Vec::with_capacity(arguments.len());
    for argument in arguments {
        let expression = require_mapped_expression(expression_map, argument.expression, origin)?;
        remapped.push(CallArgument {
            name: argument.name,
            expression,
        });
    }
    Ok(remapped)
}

/// Rewrites an expression tree bottom-up in post-order without recursion.
pub fn rewrite_expression<R: ExpressionRewriter>(
    graph: &mut PlanGraph,
    root: ExpressionId,
    allow_surface_syntax: bool,
    rewriter: &mut R,
) -> PlanResult<ExpressionId> {
    let original_count = graph.expressions().len();
    let mut mapped = vec![None; original_count];
    let mut stack = Vec::new();
    stack.push((root, false));

    while let Some((expression_id, ready)) = stack.pop() {
        let index = expression_id.0 as usize;
        if index < mapped.len() && mapped[index].is_some() {
            continue;
        }
        let expression = graph
            .require_expression(expression_id, Origin::none())?
            .clone();
        if !ready {
            stack.push((expression_id, true));
            expression.push_children_post_order(&mut stack, allow_surface_syntax)?;
        } else {
            let rewritten =
                rewriter.rewrite_node(graph, expression_id, expression, mapped.as_slice())?;
            if index < mapped.len() {
                mapped[index] = Some(rewritten);
            }
        }
    }

    require_mapped_expression(mapped.as_slice(), root, Origin::none())
}

/// Collects all `AttributeId` values referenced by an expression tree (iterative, bounded).
pub fn collect_referenced_attributes(
    graph: &PlanGraph,
    root: ExpressionId,
) -> PlanResult<Vec<AttributeId>> {
    let mut attributes = Vec::new();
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
        match &expression.kind {
            ExpressionKind::Column(column) => match column {
                ColumnReference::Resolved(attribute_id)
                | ColumnReference::Bound {
                    attribute: attribute_id,
                    ..
                } => {
                    push_unique_attribute(&mut attributes, *attribute_id);
                }
                ColumnReference::Unresolved(_) => {
                    return Err(PlanError::UnresolvedColumn {
                        origin: expression.origin,
                    });
                }
            },
            _ => expression.push_children(&mut stack),
        }
    }
    Ok(attributes)
}

/// Appends `id` to `attributes` if it is not already present.
pub fn push_unique_attribute(attributes: &mut Vec<AttributeId>, id: AttributeId) {
    if !attributes.contains(&id) {
        attributes.push(id);
    }
}

/// Appends all unique attribute IDs from `source` into `target`.
pub fn push_unique_attributes(target: &mut Vec<AttributeId>, source: &[AttributeId]) {
    for &id in source {
        push_unique_attribute(target, id);
    }
}
