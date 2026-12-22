// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use crate::error::{PlanError, PlanResult};
use crate::graph::data_type::Field;
use crate::graph::deferred::Deferred;
use crate::graph::expression::{
    BinaryOperator, CallArgument, ColumnReference, Expression, ExpressionKind, ExpressionProperties,
};
use crate::graph::id::{AttributeId, DataTypeId, ExpressionId, RelationId, SymbolId};
use crate::graph::origin::Origin;
use crate::graph::{PlanGraph, PlanRoot};

/// Looks up a remapped `RelationId` in a partial relation table.
pub fn lookup_mapped_relation(
    map: &[Option<RelationId>],
    id: RelationId,
    origin: Origin,
) -> PlanResult<RelationId> {
    let Some(entry) = map.get(id.0 as usize) else {
        return Err(PlanError::InvalidIndex { origin });
    };
    match *entry {
        Some(mapped) => Ok(mapped),
        None => Err(PlanError::InvalidIndex { origin }),
    }
}

/// Looks up a remapped `ExpressionId` in a partial expression table.
pub fn lookup_mapped_expression(
    map: &[Option<ExpressionId>],
    id: ExpressionId,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let Some(entry) = map.get(id.0 as usize) else {
        return Err(PlanError::InvalidIndex { origin });
    };
    match *entry {
        Some(mapped) => Ok(mapped),
        None => Err(PlanError::InvalidIndex { origin }),
    }
}

/// Selects the remapped relation root when `graph` is rooted at a relation.
pub fn select_mapped_relation_root(
    graph: &mut PlanGraph,
    relation_map: &[Option<RelationId>],
) -> PlanResult<()> {
    if let PlanRoot::Relation(root) = graph.root() {
        let mapped = lookup_mapped_relation(relation_map, root, Origin::none())?;
        graph.select_relation_root(mapped)?;
    }
    Ok(())
}

/// Remaps all expression IDs inside a slice of function call arguments.
pub fn remap_call_arguments(
    arguments: &[CallArgument],
    expression_map: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<CallArgument>> {
    let mut remapped = Vec::with_capacity(arguments.len());
    for argument in arguments {
        let expression = lookup_mapped_expression(expression_map, argument.expr, origin)?;
        remapped.push(CallArgument {
            name: argument.name,
            expr: expression,
        });
    }
    Ok(remapped)
}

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

/// Rewrites an expression tree bottom-up in post-order without recursion.
pub fn rewrite_expression<R: ExpressionRewriter>(
    graph: &mut PlanGraph,
    root: ExpressionId,
    allow_surface_syntax: bool,
    rewriter: &mut R,
) -> PlanResult<ExpressionId> {
    let original_count = graph.expressions().len();
    let mut mapped: Vec<Option<ExpressionId>> = vec![None; original_count];
    let mut stack: Vec<(ExpressionId, bool)> = Vec::new();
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

    lookup_mapped_expression(mapped.as_slice(), root, Origin::none())
}

/// Bottom-up relation rewriter used with `rewrite_reachable_relations`.
pub trait RelationRewriter {
    fn rewrite_relation(
        &mut self,
        graph: &mut PlanGraph,
        relation_id: RelationId,
        relation_map: &[Option<RelationId>],
    ) -> PlanResult<RelationId>;
}

fn rewrite_reachable_relations_loop<R: RelationRewriter>(
    graph: &mut PlanGraph,
    original_count: usize,
    reachable: &[bool],
    relation_map: &mut [Option<RelationId>],
    rewriter: &mut R,
) -> PlanResult<()> {
    for i in 0..original_count {
        if i < reachable.len() && reachable[i] {
            let rewritten = rewriter.rewrite_relation(graph, RelationId(i as u32), relation_map)?;
            relation_map[i] = Some(rewritten);
        }
    }
    Ok(())
}

/// Rewrites all reachable relations in topological order, updates the relation root, and compacts
/// the resulting graph.
pub fn rewrite_reachable_relations<R: RelationRewriter>(
    mut graph: PlanGraph,
    rewriter: &mut R,
) -> PlanResult<PlanGraph> {
    let original_count = graph.relations().len();
    let reachable = graph.reachable_relations();
    let mut relation_map: Vec<Option<RelationId>> = vec![None; original_count];
    rewrite_reachable_relations_loop(
        &mut graph,
        original_count,
        reachable.as_slice(),
        relation_map.as_mut_slice(),
        rewriter,
    )?;
    select_mapped_relation_root(&mut graph, relation_map.as_slice())?;
    graph.compact()
}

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
    graph.append_expression(Expression {
        kind: ExpressionKind::Binary {
            op: BinaryOperator::And,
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

/// Collects all `AttributeId` values referenced by an expression tree (iterative, bounded).
pub fn collect_referenced_attributes(
    graph: &PlanGraph,
    root: ExpressionId,
) -> PlanResult<Vec<AttributeId>> {
    let mut attributes: Vec<AttributeId> = Vec::new();
    let mut stack: Vec<ExpressionId> = Vec::new();
    stack.push(root);
    let max_visits = graph.expressions().len() + 1;
    let mut visits: usize = 0;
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

/// Splits a boolean expression into top-level `AND` conjuncts in left-to-right order.
pub fn split_conjuncts(graph: &PlanGraph, root: ExpressionId) -> PlanResult<Vec<ExpressionId>> {
    let mut conjuncts: Vec<ExpressionId> = Vec::new();
    let mut stack: Vec<ExpressionId> = Vec::new();
    stack.push(root);
    let max_visits = graph.expressions().len() + 1;
    let mut visits: usize = 0;
    while let Some(expression_id) = stack.pop() {
        if visits >= max_visits {
            return Err(PlanError::ResourceLimit {
                origin: Origin::none(),
            });
        }
        visits += 1;
        let expression = graph.require_expression(expression_id, Origin::none())?;
        if let ExpressionKind::Binary {
            op: BinaryOperator::And,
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
    let mut stack: Vec<ExpressionId> = Vec::new();
    stack.push(root);
    let max_visits = graph.expressions().len() + 1;
    let mut visits: usize = 0;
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

/// Compares two compacted graphs for structural equality, used to stop fixed-point optimization.
pub fn same_graph_structure(lhs: &PlanGraph, rhs: &PlanGraph) -> bool {
    lhs == rhs
}
