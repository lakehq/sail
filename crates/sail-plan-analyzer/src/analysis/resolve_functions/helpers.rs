// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::{
    Deferred, Expression, ExpressionId, ExpressionKind, FunctionCall, LambdaParameter, Origin,
    PlanGraph, RelationKind,
};
use sail_plan_core::rewrite::{ExpressionVisitor, WalkControl, walk_expressions_unique};

use crate::analysis::resolve_functions::discover::PendingFunctionItem;

pub(crate) fn any_child_blocked(
    graph: &PlanGraph,
    kind: &RelationKind,
    relation_has_pending: &[bool],
    relation_blocked: &[bool],
) -> bool {
    let mut inputs = Vec::new();
    kind.push_inputs(&mut inputs);
    for input in inputs {
        let idx = input.0 as usize;
        if idx < relation_has_pending.len() && (relation_has_pending[idx] || relation_blocked[idx])
        {
            return true;
        }
    }
    any_subquery_expression_blocked(graph, kind, relation_has_pending, relation_blocked)
}

pub(crate) fn any_expr_stack_subquery_blocked(
    graph: &PlanGraph,
    roots: Vec<ExpressionId>,
    relation_has_pending: &[bool],
    relation_blocked: &[bool],
) -> bool {
    let mut visitor = SubqueryBlockedVisitor {
        relation_has_pending,
        relation_blocked,
        blocked: false,
    };
    let _ = walk_expressions_unique(graph, roots.as_slice(), &mut visitor);
    visitor.blocked
}

pub(crate) fn relation_has_pending_function(graph: &PlanGraph, kind: &RelationKind) -> bool {
    let mut roots = Vec::new();
    kind.push_root_expressions(&mut roots);
    let mut visitor = HasPendingFunctionVisitor { found: false };
    let _ = walk_expressions_unique(graph, roots.as_slice(), &mut visitor);
    visitor.found
}

pub(crate) fn pending_function_from_expression(
    graph: &PlanGraph,
    id: ExpressionId,
    expr: &Expression,
) -> Option<PendingFunctionItem> {
    let ExpressionKind::FunctionCall(call) = &expr.kind else {
        return None;
    };
    let Deferred::Pending(syntax) = &call.function else {
        return None;
    };
    if !are_call_prerequisites_ready(graph, call) {
        return None;
    }
    Some(PendingFunctionItem {
        expression: id,
        site: call.site,
        syntax: syntax.clone(),
        arguments: call.arguments.clone(),
        is_distinct: call.is_distinct || syntax.is_distinct,
        ignore_nulls: call.ignore_nulls.or(syntax.ignore_nulls),
        has_filter: call.filter.is_some() || syntax.filter.is_some(),
        has_order_by: !call.order_by.is_empty() || !syntax.order_by.is_empty(),
    })
}

pub(crate) fn is_prereq_ready(
    graph: &PlanGraph,
    expr_id: ExpressionId,
    allow_wildcard: bool,
) -> bool {
    let Some(expr) = graph.expression(expr_id) else {
        return false;
    };
    if allow_wildcard && matches!(expr.kind, ExpressionKind::Wildcard { .. }) {
        return true;
    }
    if !expr.field.is_ready() {
        return false;
    }
    match &expr.kind {
        ExpressionKind::Lambda(lambda) => all_lambda_params_ready(lambda.parameters.as_slice()),
        _ => true,
    }
}

pub(crate) fn extract_function_call(
    graph: &PlanGraph,
    id: ExpressionId,
) -> Option<(FunctionCall, Origin)> {
    let expression = graph.expression(id)?;
    match &expression.kind {
        ExpressionKind::FunctionCall(call) => Some((call.clone(), expression.origin)),
        _ => None,
    }
}

fn any_subquery_expression_blocked(
    graph: &PlanGraph,
    kind: &RelationKind,
    relation_has_pending: &[bool],
    relation_blocked: &[bool],
) -> bool {
    let mut stack = Vec::new();
    kind.push_root_expressions(&mut stack);
    any_expr_stack_subquery_blocked(graph, stack, relation_has_pending, relation_blocked)
}

fn are_call_prerequisites_ready(graph: &PlanGraph, call: &FunctionCall) -> bool {
    let mut ready = true;
    let mut i = 0usize;
    while i < call.arguments.len() {
        if !is_prereq_ready(graph, call.arguments[i].expression, true) {
            ready = false;
        }
        i += 1;
    }
    let mut o = 0usize;
    while o < call.order_by.len() {
        if !is_prereq_ready(graph, call.order_by[o].expression, false) {
            ready = false;
        }
        o += 1;
    }
    if let Some(filter_id) = call.filter
        && !is_prereq_ready(graph, filter_id, false)
    {
        ready = false;
    }
    ready
}

fn all_lambda_params_ready(params: &[LambdaParameter]) -> bool {
    let mut i = 0usize;
    while i < params.len() {
        if !params[i].field.is_ready() {
            return false;
        }
        i += 1;
    }
    true
}

struct SubqueryBlockedVisitor<'a> {
    relation_has_pending: &'a [bool],
    relation_blocked: &'a [bool],
    blocked: bool,
}

impl ExpressionVisitor for SubqueryBlockedVisitor<'_> {
    fn visit(
        &mut self,
        _graph: &PlanGraph,
        _id: ExpressionId,
        expr: &Expression,
    ) -> PlanResult<WalkControl> {
        let sub_opt = match &expr.kind {
            ExpressionKind::ScalarSubquery { subquery } => Some(*subquery),
            ExpressionKind::Exists { subquery, .. } => Some(*subquery),
            ExpressionKind::InSubquery { subquery, .. } => Some(*subquery),
            _ => None,
        };
        if let Some(sub) = sub_opt {
            let sub_idx = sub.0 as usize;
            if sub_idx < self.relation_has_pending.len()
                && (self.relation_has_pending[sub_idx] || self.relation_blocked[sub_idx])
            {
                self.blocked = true;
                return Ok(WalkControl::Stop);
            }
        }
        Ok(WalkControl::Continue)
    }
}

struct HasPendingFunctionVisitor {
    found: bool,
}

impl ExpressionVisitor for HasPendingFunctionVisitor {
    fn visit(
        &mut self,
        _graph: &PlanGraph,
        _id: ExpressionId,
        expr: &Expression,
    ) -> PlanResult<WalkControl> {
        if let ExpressionKind::FunctionCall(call) = &expr.kind
            && call.function.is_pending()
        {
            self.found = true;
            return Ok(WalkControl::Stop);
        }
        Ok(WalkControl::Continue)
    }
}
