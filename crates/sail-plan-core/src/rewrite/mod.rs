// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::error::{PlanError, PlanResult};
use crate::graph::PlanGraph;
use crate::graph::expression::{BinaryOperator, CallArgument, ColumnReference, ExpressionKind};
use crate::graph::id::{AttributeId, ExpressionId};
use crate::graph::origin::Origin;

fn push_call_arg_exprs(args: &[CallArgument], stack: &mut Vec<ExpressionId>) {
    let mut i: usize = 0;
    while i < args.len() {
        stack.push(args[i].expr);
        i += 1;
    }
}

/// Collects all `AttributeId`s referenced by an expression tree (iterative, bounded).
pub fn collect_referenced_attributes(
    graph: &PlanGraph,
    root: ExpressionId,
) -> PlanResult<Vec<AttributeId>> {
    let mut result: Vec<AttributeId> = Vec::new();
    let mut stack: Vec<ExpressionId> = Vec::new();
    stack.push(root);
    let max_visits = graph.expressions().len() + 1;
    let mut visits: usize = 0;
    let mut err: Option<PlanError> = None;
    while err.is_none() {
        let Some(eid) = stack.pop() else {
            break;
        };
        if visits >= max_visits {
            err = Some(PlanError::ResourceLimit {
                origin: Origin::none(),
            });
            break;
        }
        visits += 1;
        match graph.expression(eid) {
            None => {
                err = Some(PlanError::InvalidIndex {
                    origin: Origin::none(),
                });
            }
            Some(expr) => match &expr.kind {
                ExpressionKind::Literal(_) => {}
                ExpressionKind::Column(col) => match col {
                    ColumnReference::Resolved(attr)
                    | ColumnReference::Bound {
                        attribute: attr, ..
                    } => {
                        push_unique_attribute(&mut result, *attr);
                    }
                    ColumnReference::Unresolved(_) => {
                        err = Some(PlanError::UnresolvedColumn {
                            origin: expr.origin,
                        });
                    }
                },
                ExpressionKind::Unary { expr: child, .. } => stack.push(*child),
                ExpressionKind::Binary { left, right, .. } => {
                    stack.push(*left);
                    stack.push(*right);
                }
                ExpressionKind::Cast(cast) => stack.push(cast.expr),
                ExpressionKind::FunctionCall(call) => {
                    push_call_arg_exprs(call.arguments.as_slice(), &mut stack);
                }
                ExpressionKind::Alias(alias) => stack.push(alias.expr),
                ExpressionKind::Between(between) => {
                    stack.push(between.expr);
                    stack.push(between.low);
                    stack.push(between.high);
                }
            },
        }
    }
    match err {
        Some(e) => Err(e),
        None => Ok(result),
    }
}

pub fn push_unique_attribute(list: &mut Vec<AttributeId>, id: AttributeId) {
    let mut i: usize = 0;
    let mut found = false;
    while i < list.len() && !found {
        if list[i] == id {
            found = true;
        }
        i += 1;
    }
    if !found {
        list.push(id);
    }
}

/// Splits a boolean expression into top-level `AND` conjuncts in left-to-right order.
pub fn split_conjuncts(graph: &PlanGraph, root: ExpressionId) -> PlanResult<Vec<ExpressionId>> {
    let mut out: Vec<ExpressionId> = Vec::new();
    let mut stack: Vec<ExpressionId> = Vec::new();
    stack.push(root);
    let max_visits = graph.expressions().len() + 1;
    let mut visits: usize = 0;
    let mut err: Option<PlanError> = None;
    while err.is_none() {
        let Some(eid) = stack.pop() else {
            break;
        };
        if visits >= max_visits {
            err = Some(PlanError::ResourceLimit {
                origin: Origin::none(),
            });
            break;
        }
        visits += 1;
        match graph.expression(eid) {
            None => {
                err = Some(PlanError::InvalidIndex {
                    origin: Origin::none(),
                });
            }
            Some(expr) => {
                if let ExpressionKind::Binary {
                    op: BinaryOperator::And,
                    left,
                    right,
                } = expr.kind
                {
                    stack.push(right);
                    stack.push(left);
                } else {
                    out.push(eid);
                }
            }
        }
    }
    match err {
        Some(e) => Err(e),
        None => Ok(out),
    }
}

/// Checks whether an expression tree is pure and total (non-volatile, non-fallible).
pub fn is_pure_total_expression(graph: &PlanGraph, root: ExpressionId) -> bool {
    let mut stack: Vec<ExpressionId> = Vec::new();
    stack.push(root);
    let max_visits = graph.expressions().len() + 1;
    let mut visits: usize = 0;
    let mut ok = true;
    while ok {
        let Some(eid) = stack.pop() else {
            break;
        };
        if visits >= max_visits {
            ok = false;
            break;
        }
        visits += 1;
        match graph.expression(eid) {
            None => {
                ok = false;
            }
            Some(expr) => match expr.properties.as_ready() {
                None => {
                    ok = false;
                }
                Some(props) => {
                    if props.volatile || props.fallible {
                        ok = false;
                    } else {
                        match &expr.kind {
                            ExpressionKind::Literal(_) | ExpressionKind::Column(_) => {}
                            ExpressionKind::Unary { expr: child, .. } => stack.push(*child),
                            ExpressionKind::Binary { left, right, .. } => {
                                stack.push(*left);
                                stack.push(*right);
                            }
                            ExpressionKind::Cast(cast) => stack.push(cast.expr),
                            ExpressionKind::FunctionCall(call) => {
                                push_call_arg_exprs(call.arguments.as_slice(), &mut stack);
                            }
                            ExpressionKind::Alias(_) | ExpressionKind::Between(_) => {
                                ok = false;
                            }
                        }
                    }
                }
            },
        }
    }
    ok
}

/// Compares two compacted graphs for structural equality, used to stop fixed-point optimization.
pub fn same_graph_structure(lhs: &PlanGraph, rhs: &PlanGraph) -> bool {
    lhs == rhs
}
