// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    ExpressionId, ExpressionKind, FunctionCall, Origin, PlanGraph, RelationId, RelationKind,
};

use crate::analysis::command::push_analyzed_command_expressions;
use crate::analysis::resolve_functions::discover::PendingFunctionItem;
use crate::analysis::resolve_functions::helpers::{
    any_child_blocked, any_expr_stack_subquery_blocked, is_prereq_ready,
    pending_function_from_expression, relation_has_pending_function,
};

/// Dependency-ordered local work queue for expression-level function binding chains.
/// Tracks direct expression consumers of pending calls so binding a leaf call wakes its parent
/// calls locally in O(1) without rescanning the graph or re-running global type propagation.
pub struct FunctionBindingQueue {
    expr_count: usize,
    parent_calls: Vec<Vec<ExpressionId>>,
    unmet_deps: Vec<u32>,
    is_pending_call: Vec<bool>,
    is_window_expr: Vec<bool>,
    is_generator_expr: Vec<bool>,
    ready_queue: Vec<ExpressionId>,
    remaining_pending: usize,
}

impl FunctionBindingQueue {
    /// Builds a fresh dependency queue from `graph` by indexing reachable pending calls whose
    /// enclosing relations are not blocked by upstream pending relations.
    pub fn build(graph: &PlanGraph) -> PlanResult<Self> {
        if !graph.is_valid_storage() {
            return Err(PlanError::InvalidStorage {
                origin: Origin::none(),
            });
        }
        let expr_count = graph.expressions().len();
        let is_window_expr = build_window_expr_flags(graph);
        let is_generator_expr = build_generator_expr_flags(graph);

        let reachable_relations = graph.reachable_relations();
        let relations = graph.relations();
        let mut relation_has_pending = vec![false; relations.len()];
        let mut relation_blocked = vec![false; relations.len()];
        let mut state = QueueIndexState {
            visited: vec![false; expr_count],
            parent_calls: vec![Vec::new(); expr_count],
            unmet_deps: vec![0u32; expr_count],
            is_pending_call: vec![false; expr_count],
            ready_queue: Vec::new(),
            remaining_pending: 0,
        };

        let mut i = 0usize;
        while i < relations.len() {
            index_relation_step(
                graph,
                i,
                reachable_relations.as_slice(),
                relation_has_pending.as_mut_slice(),
                relation_blocked.as_mut_slice(),
                &mut state,
            );
            i += 1;
        }
        let reachable_commands = graph.reachable_commands();
        for (command_index, command) in graph.commands().iter().enumerate() {
            if command_index >= reachable_commands.len() || !reachable_commands[command_index] {
                continue;
            }
            let mut inputs = Vec::new();
            command.push_input_relations(&mut inputs);
            let mut command_blocked = false;
            for input in inputs {
                let idx = input.0 as usize;
                if idx < relation_has_pending.len()
                    && (relation_has_pending[idx] || relation_blocked[idx])
                {
                    command_blocked = true;
                }
            }
            if !command_blocked {
                let mut exprs = Vec::new();
                push_analyzed_command_expressions(command, &mut exprs);
                if !exprs.is_empty()
                    && !any_expr_stack_subquery_blocked(
                        graph,
                        exprs.clone(),
                        relation_has_pending.as_slice(),
                        relation_blocked.as_slice(),
                    )
                {
                    index_pending_expr_stack(graph, exprs, &mut state);
                }
            }
        }

        Ok(Self {
            expr_count,
            parent_calls: state.parent_calls,
            unmet_deps: state.unmet_deps,
            is_pending_call: state.is_pending_call,
            is_window_expr,
            is_generator_expr,
            ready_queue: state.ready_queue,
            remaining_pending: state.remaining_pending,
        })
    }

    pub fn is_window(&self, id: ExpressionId) -> bool {
        let idx = id.0 as usize;
        idx < self.is_window_expr.len() && self.is_window_expr[idx]
    }

    pub fn is_generator(&self, id: ExpressionId) -> bool {
        let idx = id.0 as usize;
        idx < self.is_generator_expr.len() && self.is_generator_expr[idx]
    }

    pub fn remaining_pending(&self) -> usize {
        self.remaining_pending
    }

    /// Drains all currently ready pending calls from the local queue.
    pub fn take_ready_items(&mut self, graph: &PlanGraph) -> Vec<PendingFunctionItem> {
        let mut items = Vec::with_capacity(self.ready_queue.len());
        let mut i = 0usize;
        while i < self.ready_queue.len() {
            let id = self.ready_queue[i];
            if let Some(expr) = graph.expression(id)
                && let Some(item) = pending_function_from_expression(graph, id, expr)
            {
                items.push(item);
            }
            i += 1;
        }
        self.ready_queue.clear();
        items
    }

    /// Records completion of `bound_ids` and wakes any direct parent calls whose last unmet
    /// dependency just became ready. Returns `true` if local propagation produced at least one
    /// ready call without needing a full-graph propagation pass.
    pub fn wake_after_bound(&mut self, graph: &PlanGraph, bound_ids: &[ExpressionId]) -> bool {
        if graph.expressions().len() != self.expr_count {
            return false;
        }
        let mut i = 0usize;
        while i < bound_ids.len() {
            let id = bound_ids[i];
            let idx = id.0 as usize;
            if idx < self.is_pending_call.len() && self.is_pending_call[idx] {
                self.is_pending_call[idx] = false;
                self.remaining_pending = self.remaining_pending.saturating_sub(1);
            }
            if idx < self.parent_calls.len() {
                let mut p = 0usize;
                while p < self.parent_calls[idx].len() {
                    let parent = self.parent_calls[idx][p];
                    let p_idx = parent.0 as usize;
                    if p_idx < self.unmet_deps.len() && self.unmet_deps[p_idx] > 0 {
                        self.unmet_deps[p_idx] -= 1;
                        if self.unmet_deps[p_idx] == 0
                            && self.is_pending_call[p_idx]
                            && let Some(parent_expr) = graph.expression(parent)
                            && pending_function_from_expression(graph, parent, parent_expr)
                                .is_some()
                        {
                            self.ready_queue.push(parent);
                        }
                    }
                    p += 1;
                }
            }
            i += 1;
        }
        !self.ready_queue.is_empty()
    }
}

struct QueueIndexState {
    visited: Vec<bool>,
    parent_calls: Vec<Vec<ExpressionId>>,
    unmet_deps: Vec<u32>,
    is_pending_call: Vec<bool>,
    ready_queue: Vec<ExpressionId>,
    remaining_pending: usize,
}

fn build_window_expr_flags(graph: &PlanGraph) -> Vec<bool> {
    let mut flags = vec![false; graph.expressions().len()];
    for expr in graph.expressions() {
        if let ExpressionKind::Window(window) = &expr.kind {
            let idx = window.function.0 as usize;
            if idx < flags.len() {
                flags[idx] = true;
            }
        }
    }
    flags
}

fn build_generator_expr_flags(graph: &PlanGraph) -> Vec<bool> {
    let mut flags = vec![false; graph.expressions().len()];
    for relation in graph.relations() {
        if let RelationKind::Generate(generate) = &relation.kind {
            let idx = generate.generator.0 as usize;
            if idx < flags.len() {
                flags[idx] = true;
            }
        }
    }
    flags
}

fn index_relation_step(
    graph: &PlanGraph,
    i: usize,
    reachable_relations: &[bool],
    relation_has_pending: &mut [bool],
    relation_blocked: &mut [bool],
    state: &mut QueueIndexState,
) {
    if i >= reachable_relations.len() || !reachable_relations[i] {
        return;
    }
    let Some(relation) = graph.relation(RelationId(i as u32)) else {
        return;
    };
    let kind = &relation.kind;
    let blocked = any_child_blocked(graph, kind, relation_has_pending, relation_blocked);
    relation_blocked[i] = blocked;
    if !blocked {
        let has_any = relation_has_pending_function(graph, kind);
        relation_has_pending[i] = has_any;
        if has_any {
            let mut stack = Vec::new();
            kind.push_root_expressions(&mut stack);
            index_pending_expr_stack(graph, stack, state);
        }
    }
}

fn index_pending_expr_stack(
    graph: &PlanGraph,
    mut stack: Vec<ExpressionId>,
    state: &mut QueueIndexState,
) {
    while let Some(id) = stack.pop() {
        index_pending_expression(graph, id, &mut stack, state);
    }
}

fn index_pending_expression(
    graph: &PlanGraph,
    id: ExpressionId,
    stack: &mut Vec<ExpressionId>,
    state: &mut QueueIndexState,
) {
    let idx = id.0 as usize;
    if idx >= state.visited.len() || state.visited[idx] {
        return;
    }
    state.visited[idx] = true;
    if let Some(expr) = graph.expression(id) {
        expr.push_children(stack);
    }
    register_pending_call(graph, id, idx, state);
}

fn register_pending_call(
    graph: &PlanGraph,
    id: ExpressionId,
    idx: usize,
    state: &mut QueueIndexState,
) {
    let Some(expr) = graph.expression(id) else {
        return;
    };
    let ExpressionKind::FunctionCall(call) = &expr.kind else {
        return;
    };
    if !call.function.is_pending() {
        return;
    }
    state.is_pending_call[idx] = true;
    state.remaining_pending += 1;
    let unmet = register_call_prerequisites(graph, id, call, state.parent_calls.as_mut_slice());
    state.unmet_deps[idx] = unmet;
    if unmet == 0 {
        state.ready_queue.push(id);
    }
}

fn register_call_prerequisites(
    graph: &PlanGraph,
    call_id: ExpressionId,
    call: &FunctionCall,
    parent_calls: &mut [Vec<ExpressionId>],
) -> u32 {
    let mut unmet = 0u32;
    let mut i = 0usize;
    while i < call.arguments.len() {
        let arg_id = call.arguments[i].expression;
        if !is_prereq_ready(graph, arg_id, true) {
            unmet += 1;
            let a_idx = arg_id.0 as usize;
            if a_idx < parent_calls.len() {
                parent_calls[a_idx].push(call_id);
            }
        }
        i += 1;
    }
    let mut o = 0usize;
    while o < call.order_by.len() {
        let ord_id = call.order_by[o].expression;
        if !is_prereq_ready(graph, ord_id, false) {
            unmet += 1;
            let o_idx = ord_id.0 as usize;
            if o_idx < parent_calls.len() {
                parent_calls[o_idx].push(call_id);
            }
        }
        o += 1;
    }
    if let Some(filter_id) = call.filter
        && !is_prereq_ready(graph, filter_id, false)
    {
        unmet += 1;
        let f_idx = filter_id.0 as usize;
        if f_idx < parent_calls.len() {
            parent_calls[f_idx].push(call_id);
        }
    }
    unmet
}
