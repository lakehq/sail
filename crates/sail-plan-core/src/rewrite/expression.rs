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
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId>;
}

/// Returns a remapped `ExpressionId` from a partial expression table.
pub fn require_mapped_expression(
    mapped: &[Option<ExpressionId>],
    id: ExpressionId,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let Some(&Some(mapped_id)) = mapped.get(id.0 as usize) else {
        return Err(PlanError::InvalidIndex { origin });
    };
    Ok(mapped_id)
}

/// Remaps all expression IDs inside a slice of function call arguments.
pub fn remap_call_arguments(
    arguments: &[CallArgument],
    mapped: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<CallArgument>> {
    let mut remapped = Vec::with_capacity(arguments.len());
    for argument in arguments {
        let expression = require_mapped_expression(mapped, argument.expression, origin)?;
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
                rewriter.rewrite(graph, expression_id, expression, mapped.as_slice())?;
            if index < mapped.len() {
                mapped[index] = Some(rewritten);
            }
        }
    }

    require_mapped_expression(mapped.as_slice(), root, Origin::none())
}

/// Control flow returned by graph visitors to continue, prune children, or stop early.
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(not(lean), derive(Debug))]
pub enum WalkControl {
    /// Continue descending into children of the current node.
    Continue,
    /// Skip descending into children of the current node, but continue walking siblings.
    SkipChildren,
    /// Stop the walk immediately.
    Stop,
}

/// Statically dispatched pre-order visitor over expression nodes.
pub trait ExpressionVisitor {
    fn visit(
        &mut self,
        graph: &PlanGraph,
        id: ExpressionId,
        expression: &Expression,
    ) -> PlanResult<WalkControl>;
}

/// Walks expressions starting from `roots` in depth-first pre-order, visiting each unique
/// `ExpressionId` at most once. Distinguishes active ancestors (`state == 1`) from previously
/// completed shared subtrees (`state == 2`) so diamond-shaped DAGs never hit a visit cap and
/// genuine cycles report `PlanError::InvalidGraph`.
///
/// Returns `Ok(true)` if the visitor terminated early with `WalkControl::Stop`.
pub fn walk_expressions_unique<V: ExpressionVisitor>(
    graph: &PlanGraph,
    roots: &[ExpressionId],
    visitor: &mut V,
) -> PlanResult<bool> {
    let count = graph.expressions().len();
    let mut state = vec![0u8; count];
    let mut stack: Vec<(ExpressionId, bool)> = Vec::new();
    let mut i = roots.len();
    while i > 0 {
        i -= 1;
        stack.push((roots[i], false));
    }
    let mut children = Vec::new();
    while let Some((expression_id, exiting)) = stack.pop() {
        let index = expression_id.0 as usize;
        if index >= state.len() {
            return Err(PlanError::InvalidIndex {
                origin: Origin::none(),
            });
        }
        if exiting {
            state[index] = 2;
            continue;
        }
        if state[index] == 2 {
            continue;
        }
        let expression = graph.require_expression(expression_id, Origin::none())?;
        if state[index] == 1 {
            return Err(PlanError::InvalidGraph {
                origin: expression.origin,
            });
        }
        state[index] = 1;
        stack.push((expression_id, true));
        match visitor.visit(graph, expression_id, expression)? {
            WalkControl::Stop => return Ok(true),
            WalkControl::SkipChildren => {}
            WalkControl::Continue => {
                children.clear();
                expression.push_children(&mut children);
                let mut c = children.len();
                while c > 0 {
                    c -= 1;
                    stack.push((children[c], false));
                }
            }
        }
    }
    Ok(false)
}

/// Convenience wrapper for walking a single root expression with `walk_expressions_unique`.
pub fn walk_expression_unique<V: ExpressionVisitor>(
    graph: &PlanGraph,
    root: ExpressionId,
    visitor: &mut V,
) -> PlanResult<bool> {
    walk_expressions_unique(graph, &[root], visitor)
}

struct CollectReferencedAttributesVisitor {
    attributes: Vec<AttributeId>,
}

impl ExpressionVisitor for CollectReferencedAttributesVisitor {
    fn visit(
        &mut self,
        _graph: &PlanGraph,
        _id: ExpressionId,
        expression: &Expression,
    ) -> PlanResult<WalkControl> {
        match &expression.kind {
            ExpressionKind::Column(column) => match column {
                ColumnReference::Resolved(attribute_id)
                | ColumnReference::Bound {
                    attribute: attribute_id,
                    ..
                } => {
                    push_unique_attribute(&mut self.attributes, *attribute_id);
                    Ok(WalkControl::SkipChildren)
                }
                ColumnReference::Unresolved(_) => Err(PlanError::UnresolvedColumn {
                    origin: expression.origin,
                }),
            },
            _ => Ok(WalkControl::Continue),
        }
    }
}

/// Collects all unique `AttributeId` values referenced by an expression DAG.
pub fn collect_referenced_attributes(
    graph: &PlanGraph,
    root: ExpressionId,
) -> PlanResult<Vec<AttributeId>> {
    let mut visitor = CollectReferencedAttributesVisitor {
        attributes: Vec::new(),
    };
    walk_expression_unique(graph, root, &mut visitor)?;
    Ok(visitor.attributes)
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
