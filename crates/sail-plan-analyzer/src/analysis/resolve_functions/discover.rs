// SPDX-License-Identifier: Apache-2.0

use alloc::string::String;
use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    CallArgument, Command, Deferred, Expression, ExpressionId, ExpressionKind,
    FunctionInvocationCapabilities, FunctionSyntax, Origin, PlanGraph, RelationKind, SiteId,
    SymbolId,
};
use sail_plan_macro::rule;

use crate::analysis::command::push_analyzed_command_expressions;
use crate::analysis::resolve_functions::helpers::{
    any_child_blocked, any_expr_stack_subquery_blocked, pending_function_from_expression,
    relation_has_pending_function,
};

/// Pending function call awaiting invocation capability discovery before desugaring.
#[cfg_attr(not(lean), derive(Debug, Clone, PartialEq, Eq))]
pub struct PendingFunctionDiscoveryItem {
    pub expression: ExpressionId,
    pub site: SiteId,
    pub origin: Origin,
    pub syntax: FunctionSyntax,
}

/// Discovered invocation capabilities paired with the call site expression.
#[cfg_attr(not(lean), derive(Debug, Clone, PartialEq, Eq))]
pub struct DiscoveredFunctionEntry {
    pub expression: ExpressionId,
    pub site: SiteId,
    pub capabilities: FunctionInvocationCapabilities,
    pub output_field_names: Vec<String>,
}

/// Pending function call collected for external contract binding in `sail-plan-function`.
#[cfg_attr(not(lean), derive(Debug, Clone, PartialEq, Eq))]
pub struct PendingFunctionItem {
    pub expression: ExpressionId,
    pub site: SiteId,
    pub syntax: FunctionSyntax,
    pub arguments: Vec<CallArgument>,
    pub is_distinct: bool,
    pub ignore_nulls: Option<bool>,
    pub has_filter: bool,
    pub has_order_by: bool,
}

/// Imports discovered invocation capabilities into pending `FunctionSyntax` nodes before desugaring.
#[rule(
    method = run,
    requires(),
    ensures(),
    preserves(InputSyntaxValid, Desugared),
)]
pub struct ImportDiscoveredFunctions {
    pub discovered: Vec<DiscoveredFunctionEntry>,
}

impl ImportDiscoveredFunctions {
    fn run(&self, mut graph: PlanGraph) -> PlanResult<PlanGraph> {
        let mut i = 0usize;
        while i < self.discovered.len() {
            import_discovered_function(&mut graph, &self.discovered[i])?;
            i += 1;
        }
        Ok(graph)
    }
}

/// Collects all reachable pending function calls whose invocation capabilities have not yet been
/// discovered.
pub fn collect_pending_function_discoveries(
    graph: &PlanGraph,
) -> PlanResult<Vec<PendingFunctionDiscoveryItem>> {
    if !graph.is_valid_storage() {
        return Err(PlanError::InvalidStorage {
            origin: Origin::none(),
        });
    }
    let reachable_exprs = graph.reachable_analyzed_expressions();
    let expressions = graph.expressions();
    let mut pending = Vec::new();
    let mut i = 0usize;
    while i < expressions.len() {
        if i < reachable_exprs.len() && reachable_exprs[i] {
            maybe_push_pending_discovery(&expressions[i], ExpressionId(i as u32), &mut pending);
        }
        i += 1;
    }
    Ok(pending)
}

/// Returns the origin of the first reachable pending `FunctionCall` if any remains unresolved.
pub fn first_pending_function_origin(graph: &PlanGraph) -> Option<Origin> {
    let reachable_exprs = graph.reachable_analyzed_expressions();
    let expressions = graph.expressions();
    let mut i = 0usize;
    while i < expressions.len() {
        if i < reachable_exprs.len()
            && reachable_exprs[i]
            && let ExpressionKind::FunctionCall(call) = &expressions[i].kind
            && call.function.is_pending()
        {
            return Some(expressions[i].origin);
        }
        i += 1;
    }
    None
}

/// Returns `true` if any reachable expression in `graph` still contains a pending `FunctionCall`.
pub fn has_any_pending_function(graph: &PlanGraph) -> bool {
    first_pending_function_origin(graph).is_some()
}

/// Classifies why pending function binding cannot make progress.
/// Returns `PlanError::CycleDetected` when a pending expression depends cyclically on itself,
/// or `PlanError::UnresolvedFunction` when a prerequisite remains missing without a cycle.
pub fn classify_function_stall(graph: &PlanGraph, origin: Origin) -> PlanError {
    if has_pending_expression_cycle(graph) {
        PlanError::CycleDetected { origin }
    } else {
        PlanError::UnresolvedFunction { origin }
    }
}

/// Collects reachable pending function calls whose argument fields are ready for binding,
/// proceeding bottom-up by relation dependency so upstream relations (such as `Values` or inner
/// `Project`s) bind their functions and propagate output schemas before downstream relations bind.
pub fn collect_pending_functions(graph: &PlanGraph) -> PlanResult<Vec<PendingFunctionItem>> {
    if !graph.is_valid_storage() {
        return Err(PlanError::InvalidStorage {
            origin: Origin::none(),
        });
    }
    let reachable_relations = graph.reachable_relations();
    let relations = graph.relations();
    let mut relation_has_pending = vec![false; relations.len()];
    let mut relation_blocked = vec![false; relations.len()];
    let mut visited = vec![false; graph.expressions().len()];
    let mut pending = Vec::new();
    let mut i = 0;
    while i < relations.len() {
        if i < reachable_relations.len() && reachable_relations[i] {
            step_collect_pending_relation(
                graph,
                &relations[i].kind,
                i,
                relation_has_pending.as_mut_slice(),
                relation_blocked.as_mut_slice(),
                visited.as_mut_slice(),
                &mut pending,
            );
        }
        i += 1;
    }
    let reachable_commands = graph.reachable_commands();
    for (command_index, command) in graph.commands().iter().enumerate() {
        if command_index < reachable_commands.len() && reachable_commands[command_index] {
            collect_command_pending_functions(
                graph,
                command,
                relation_has_pending.as_slice(),
                relation_blocked.as_slice(),
                visited.as_mut_slice(),
                &mut pending,
            );
        }
    }
    Ok(pending)
}

fn maybe_push_pending_discovery(
    expr: &Expression,
    id: ExpressionId,
    pending: &mut Vec<PendingFunctionDiscoveryItem>,
) {
    if let ExpressionKind::FunctionCall(call) = &expr.kind
        && let Deferred::Pending(syntax) = &call.function
        && syntax.capabilities.is_pending()
    {
        pending.push(PendingFunctionDiscoveryItem {
            expression: id,
            site: call.site,
            origin: expr.origin,
            syntax: syntax.clone(),
        });
    }
}

fn intern_output_field_names(graph: &mut PlanGraph, names: &[String]) -> PlanResult<Vec<SymbolId>> {
    let mut out = Vec::with_capacity(names.len());
    let mut i = 0usize;
    while i < names.len() {
        out.push(graph.intern_symbol(names[i].as_str())?);
        i += 1;
    }
    Ok(out)
}

fn import_discovered_function(
    graph: &mut PlanGraph,
    entry: &DiscoveredFunctionEntry,
) -> PlanResult<()> {
    let output_field_names = intern_output_field_names(graph, entry.output_field_names.as_slice())?;
    let Some(expr) = graph.expression_mut(entry.expression) else {
        return Err(PlanError::InvalidResponse {
            origin: Origin::none(),
        });
    };
    let origin = expr.origin;
    let ExpressionKind::FunctionCall(call) = &mut expr.kind else {
        return Err(PlanError::InvalidResponse { origin });
    };
    if call.site != entry.site {
        return Err(PlanError::InvalidResponse { origin });
    }
    let Deferred::Pending(syntax) = &mut call.function else {
        return Err(PlanError::InvalidResponse { origin });
    };
    syntax.capabilities = Deferred::Ready(entry.capabilities);
    syntax.output_field_names = output_field_names;
    Ok(())
}

fn has_pending_expression_cycle(graph: &PlanGraph) -> bool {
    let count = graph.expressions().len();
    let reachable = graph.reachable_analyzed_expressions();
    let mut state = vec![0u8; count];
    let mut i = 0usize;
    while i < count {
        if i < reachable.len()
            && reachable[i]
            && state[i] == 0
            && is_pending_function_call_expr(graph, ExpressionId(i as u32))
            && has_cycle_from_expression(graph, ExpressionId(i as u32), state.as_mut_slice())
        {
            return true;
        }
        i += 1;
    }
    false
}

fn has_cycle_from_expression(graph: &PlanGraph, start: ExpressionId, state: &mut [u8]) -> bool {
    let count = state.len();
    let mut stack = vec![(start, false)];
    while let Some((expr_id, expanded)) = stack.pop() {
        let idx = expr_id.0 as usize;
        if idx >= count {
            continue;
        }
        if expanded {
            state[idx] = 2;
            continue;
        }
        if state[idx] == 1 {
            return true;
        }
        if state[idx] == 2 {
            continue;
        }
        state[idx] = 1;
        stack.push((expr_id, true));
        if let Some(expr) = graph.expression(expr_id) {
            let mut children = Vec::new();
            expr.push_children(&mut children);
            if push_cycle_children(children.as_slice(), state, &mut stack) {
                return true;
            }
        }
    }
    false
}

fn push_cycle_children(
    children: &[ExpressionId],
    state: &[u8],
    stack: &mut Vec<(ExpressionId, bool)>,
) -> bool {
    let count = state.len();
    let mut c = 0usize;
    while c < children.len() {
        let child_id = children[c];
        let c_idx = child_id.0 as usize;
        if c_idx < count {
            if state[c_idx] == 1 {
                return true;
            }
            if state[c_idx] == 0 {
                stack.push((child_id, false));
            }
        }
        c += 1;
    }
    false
}

fn is_pending_function_call_expr(graph: &PlanGraph, id: ExpressionId) -> bool {
    match graph.expression(id) {
        Some(expr) => match &expr.kind {
            ExpressionKind::FunctionCall(call) => matches!(call.function, Deferred::Pending(_)),
            _ => false,
        },
        None => false,
    }
}

fn step_collect_pending_relation(
    graph: &PlanGraph,
    kind: &RelationKind,
    index: usize,
    relation_has_pending: &mut [bool],
    relation_blocked: &mut [bool],
    visited: &mut [bool],
    pending: &mut Vec<PendingFunctionItem>,
) {
    let blocked = any_child_blocked(graph, kind, relation_has_pending, relation_blocked);
    relation_blocked[index] = blocked;
    if !blocked {
        let has_any = relation_has_pending_function(graph, kind);
        relation_has_pending[index] = has_any;
        if has_any {
            collect_relation_pending_functions(graph, kind, visited, pending);
        }
    }
}

fn collect_command_pending_functions(
    graph: &PlanGraph,
    command: &Command,
    relation_has_pending: &[bool],
    relation_blocked: &[bool],
    visited: &mut [bool],
    pending: &mut Vec<PendingFunctionItem>,
) {
    let mut inputs = Vec::new();
    command.push_input_relations(&mut inputs);
    for input in inputs {
        let idx = input.0 as usize;
        if idx < relation_has_pending.len() && (relation_has_pending[idx] || relation_blocked[idx])
        {
            return;
        }
    }
    let mut exprs = Vec::new();
    push_analyzed_command_expressions(command, &mut exprs);
    if exprs.is_empty() {
        return;
    }
    if any_expr_stack_subquery_blocked(graph, exprs.clone(), relation_has_pending, relation_blocked)
    {
        return;
    }
    collect_expr_stack_pending_functions(graph, exprs, visited, pending);
}

fn collect_relation_pending_functions(
    graph: &PlanGraph,
    kind: &RelationKind,
    visited: &mut [bool],
    pending: &mut Vec<PendingFunctionItem>,
) {
    let mut stack = Vec::new();
    kind.push_root_expressions(&mut stack);
    collect_expr_stack_pending_functions(graph, stack, visited, pending);
}

fn collect_expr_stack_pending_functions(
    graph: &PlanGraph,
    mut stack: Vec<ExpressionId>,
    visited: &mut [bool],
    pending: &mut Vec<PendingFunctionItem>,
) {
    while let Some(id) = stack.pop() {
        let idx = id.0 as usize;
        if idx >= visited.len() || visited[idx] {
            continue;
        }
        visited[idx] = true;
        let Some(expr) = graph.expression(id) else {
            continue;
        };
        if let Some(item) = pending_function_from_expression(graph, id, expr) {
            pending.push(item);
        }
        expr.push_children(&mut stack);
    }
}
