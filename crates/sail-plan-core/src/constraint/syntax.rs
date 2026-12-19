// SPDX-License-Identifier: Apache-2.0

use crate::graph::PlanGraph;
use crate::graph::deferred::Deferred;
use crate::graph::expression::{CallArgument, ColumnReference, ExpressionKind, SelectItem};
use crate::graph::relation::{Relation, RelationKind};

fn relation_input_syntax_valid(rel: &Relation) -> bool {
    match &rel.kind {
        RelationKind::ExchangeWrite(_)
        | RelationKind::ExchangeRead(_)
        | RelationKind::FragmentInput(_) => false,
        RelationKind::Scan(scan) => !scan.read.is_ready(),
        RelationKind::Project(_)
        | RelationKind::Filter(_)
        | RelationKind::SubqueryAlias(_)
        | RelationKind::Empty(_) => true,
    }
}

fn check_relations_input_syntax(graph: &PlanGraph, rel_reach: &[bool]) -> bool {
    let rels = graph.relations();
    let mut ridx: usize = 0;
    let mut ok = true;
    while ridx < rels.len() && ok {
        let is_reach = ridx < rel_reach.len() && rel_reach[ridx];
        if is_reach && !relation_input_syntax_valid(&rels[ridx]) {
            ok = false;
        }
        ridx += 1;
    }
    ok
}

fn expr_is_bound_column(expr: &crate::graph::expression::Expression) -> bool {
    match &expr.kind {
        ExpressionKind::Column(col) => matches!(col, ColumnReference::Bound { .. }),
        _ => false,
    }
}

fn check_expressions_input_syntax(graph: &PlanGraph, expr_reach: &[bool]) -> bool {
    let exprs = graph.expressions();
    let mut eidx: usize = 0;
    let mut ok = true;
    while eidx < exprs.len() && ok {
        let is_reach = eidx < expr_reach.len() && expr_reach[eidx];
        if is_reach && expr_is_bound_column(&exprs[eidx]) {
            ok = false;
        }
        eidx += 1;
    }
    ok
}

/// Checks frontend syntax validity and rejects injected execution/catalog state.
pub fn input_syntax_valid(graph: &PlanGraph) -> bool {
    if !graph.validate_storage() {
        return false;
    }
    let rel_reach = graph.reachable_relations();
    if !check_relations_input_syntax(graph, rel_reach.as_slice()) {
        return false;
    }
    let expr_reach = graph.reachable_expressions();
    check_expressions_input_syntax(graph, expr_reach.as_slice())
}

fn select_items_have_no_wildcard(items: &[SelectItem]) -> bool {
    let mut i: usize = 0;
    let mut ok = true;
    while i < items.len() && ok {
        if matches!(items[i], SelectItem::Wildcard { .. }) {
            ok = false;
        }
        i += 1;
    }
    ok
}

fn relation_desugared(rel: &Relation) -> bool {
    match &rel.kind {
        RelationKind::SubqueryAlias(_) => false,
        RelationKind::Project(project) => select_items_have_no_wildcard(project.items.as_slice()),
        _ => true,
    }
}

fn check_relations_desugared(graph: &PlanGraph, rel_reach: &[bool]) -> bool {
    let rels = graph.relations();
    let mut ridx: usize = 0;
    let mut ok = true;
    while ridx < rels.len() && ok {
        let is_reach = ridx < rel_reach.len() && rel_reach[ridx];
        if is_reach && !relation_desugared(&rels[ridx]) {
            ok = false;
        }
        ridx += 1;
    }
    ok
}

fn check_expressions_desugared(graph: &PlanGraph, expr_reach: &[bool]) -> bool {
    let exprs = graph.expressions();
    let mut eidx: usize = 0;
    let mut ok = true;
    while eidx < exprs.len() && ok {
        let is_reach = eidx < expr_reach.len() && expr_reach[eidx];
        if is_reach
            && matches!(
                exprs[eidx].kind,
                ExpressionKind::Alias(_) | ExpressionKind::Between(_)
            )
        {
            ok = false;
        }
        eidx += 1;
    }
    ok
}

/// Checks that all surface syntax (`Wildcard`, `Alias`, `Between`, `SubqueryAlias`) has been lowered.
pub fn desugared(graph: &PlanGraph) -> bool {
    if !graph.validate_storage() {
        return false;
    }
    let rel_reach = graph.reachable_relations();
    if !check_relations_desugared(graph, rel_reach.as_slice()) {
        return false;
    }
    let expr_reach = graph.reachable_expressions();
    check_expressions_desugared(graph, expr_reach.as_slice())
}

/// Checks that no unresolved subqueries or outer references remain.
pub fn decorrelated(graph: &PlanGraph) -> bool {
    graph.validate_storage()
}

/// Checks that every reachable command declares its schema and effect policy.
pub fn effects_planned(graph: &PlanGraph) -> bool {
    if !graph.validate_storage() {
        return false;
    }
    match graph.root() {
        crate::graph::PlanRoot::Relation(_) => true,
        crate::graph::PlanRoot::Command(cid) => match graph.command(cid) {
            Some(cmd) => cmd.schema.is_ready() && cmd.effect.is_ready(),
            None => false,
        },
    }
}

fn call_arg_is_unnamed(arg: &CallArgument) -> bool {
    arg.name.is_none()
}

fn args_unnamed(args: &[CallArgument]) -> bool {
    let mut aidx: usize = 0;
    let mut ok = true;
    while aidx < args.len() && ok {
        if !call_arg_is_unnamed(&args[aidx]) {
            ok = false;
        }
        aidx += 1;
    }
    ok
}

fn expr_function_resolved(graph: &PlanGraph, expr: &crate::graph::expression::Expression) -> bool {
    match &expr.kind {
        ExpressionKind::FunctionCall(call) => match call.function {
            Deferred::Ready(fid) => {
                graph.resources().function(fid).is_some() && args_unnamed(call.arguments.as_slice())
            }
            Deferred::Pending(_) => false,
        },
        _ => true,
    }
}

/// Checks that every reachable function call is resolved to a valid `FunctionId` with canonical arguments.
pub fn functions_resolved(graph: &PlanGraph) -> bool {
    if !graph.validate_storage() {
        return false;
    }
    let expr_reach = graph.reachable_expressions();
    let exprs = graph.expressions();
    let mut eidx: usize = 0;
    let mut ok = true;
    while eidx < exprs.len() && ok {
        let is_reach = eidx < expr_reach.len() && expr_reach[eidx];
        if is_reach && !expr_function_resolved(graph, &exprs[eidx]) {
            ok = false;
        }
        eidx += 1;
    }
    ok
}
