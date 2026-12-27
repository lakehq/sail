// SPDX-License-Identifier: Apache-2.0

use alloc::boxed::Box;
use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    CallArgument, CastExpression, CastNaming, DataType, DataTypeId, Deferred, Expression,
    ExpressionFragment, ExpressionId, ExpressionKind, ExpressionProperties, Field, FunctionCall,
    FunctionDefinition, FunctionInvocationCapabilities, FunctionKey, FunctionKind, FunctionOptions,
    FunctionPrimitiveKey, FunctionSyntax, Metadata, Origin, PlanGraph, PlanRoot, SiteId, SymbolId,
    SymbolTable, TypedValue, ValueStore,
};
use sail_plan_core::rewrite::{ExpressionVisitor, WalkControl, walk_expressions_unique};
use sail_plan_macro::rule;

use crate::analysis::source::{
    remap_data_type_table, remap_field, remap_symbol_table, remap_typed_value, remap_value_store,
    require_mapped_data_type, require_mapped_symbol,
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
    let reachable_exprs = graph.reachable_expressions();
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

/// Imports discovered invocation capabilities into pending `FunctionSyntax` nodes before desugaring.
#[rule(
    method = run,
    requires(InputSyntaxValid),
    ensures(InputSyntaxValid),
    preserves(),
)]
pub struct ImportDiscoveredFunctions {
    pub discovered: Vec<DiscoveredFunctionEntry>,
}

impl ImportDiscoveredFunctions {
    fn run(&self, mut graph: PlanGraph) -> PlanResult<PlanGraph> {
        let mut i = 0usize;
        while i < self.discovered.len() {
            import_one_discovered_function(&mut graph, &self.discovered[i])?;
            i += 1;
        }
        Ok(graph)
    }
}

fn import_one_discovered_function(
    graph: &mut PlanGraph,
    entry: &DiscoveredFunctionEntry,
) -> PlanResult<()> {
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
    Ok(())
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

/// Self-contained portable function binding result returned by the service.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct ExternalFunctionBinding {
    pub symbols: SymbolTable,
    pub data_types: Vec<DataType>,
    pub values: ValueStore,
    pub key_name: SymbolId,
    pub key_version: u32,
    pub primitive_name: SymbolId,
    pub primitive_version: u32,
    pub kind: FunctionKind,
    pub options: FunctionOptions,
    pub coercions: Vec<Option<DataTypeId>>,
    pub argument_constants: Vec<Option<TypedValue>>,
    pub return_field: Field,
    pub properties: ExpressionProperties,
    pub folded_literal: Option<TypedValue>,
    pub expansion: Option<Box<ExpressionFragment>>,
}

/// One resolved function binding paired with its expression and site.
#[cfg_attr(not(lean), derive(Debug, Clone, PartialEq, Eq))]
pub struct BoundFunctionEntry {
    pub expression: ExpressionId,
    pub site: SiteId,
    pub binding: ExternalFunctionBinding,
}

/// Returns the origin of the first reachable pending `FunctionCall` if any remains unresolved.
pub fn first_pending_function_origin(graph: &PlanGraph) -> Option<Origin> {
    let reachable_exprs = graph.reachable_expressions();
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

        let reachable_rels = graph.reachable_relations();
        let relations = graph.relations();
        let mut rel_has_pending = vec![false; relations.len()];
        let mut rel_blocked = vec![false; relations.len()];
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
                reachable_rels.as_slice(),
                &mut rel_has_pending,
                &mut rel_blocked,
                &mut state,
            );
            i += 1;
        }
        if let PlanRoot::Command(cmd_id) = graph.root()
            && let Some(cmd) = graph.command(cmd_id)
        {
            let mut inputs = Vec::new();
            cmd.push_input_relations(&mut inputs);
            let mut cmd_blocked = false;
            for input in inputs {
                let idx = input.0 as usize;
                if idx < rel_has_pending.len() && (rel_has_pending[idx] || rel_blocked[idx]) {
                    cmd_blocked = true;
                }
            }
            if !cmd_blocked {
                let mut exprs = Vec::new();
                cmd.push_expressions(&mut exprs);
                if !exprs.is_empty()
                    && !any_expr_stack_subquery_blocked(
                        graph,
                        exprs.clone(),
                        &rel_has_pending,
                        &rel_blocked,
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
                            && let Some(p_expr) = graph.expression(parent)
                            && pending_function_from_expression(graph, parent, p_expr).is_some()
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

fn build_window_expr_flags(graph: &PlanGraph) -> Vec<bool> {
    let mut flags = vec![false; graph.expressions().len()];
    for expr in graph.expressions() {
        if let ExpressionKind::Window(win) = &expr.kind {
            let idx = win.function.0 as usize;
            if idx < flags.len() {
                flags[idx] = true;
            }
        }
    }
    flags
}

fn build_generator_expr_flags(graph: &PlanGraph) -> Vec<bool> {
    let mut flags = vec![false; graph.expressions().len()];
    for rel in graph.relations() {
        if let sail_plan_core::graph::RelationKind::Generate(gen_node) = &rel.kind {
            let idx = gen_node.generator.0 as usize;
            if idx < flags.len() {
                flags[idx] = true;
            }
        }
    }
    flags
}

struct QueueIndexState {
    visited: Vec<bool>,
    parent_calls: Vec<Vec<ExpressionId>>,
    unmet_deps: Vec<u32>,
    is_pending_call: Vec<bool>,
    ready_queue: Vec<ExpressionId>,
    remaining_pending: usize,
}

fn index_relation_step(
    graph: &PlanGraph,
    i: usize,
    reachable_rels: &[bool],
    rel_has_pending: &mut Vec<bool>,
    rel_blocked: &mut Vec<bool>,
    state: &mut QueueIndexState,
) {
    if i >= reachable_rels.len() || !reachable_rels[i] {
        return;
    }
    let Some(rel) = graph.relation(sail_plan_core::graph::RelationId(i as u32)) else {
        return;
    };
    let kind = &rel.kind;
    let blocked = any_child_blocked(
        graph,
        kind,
        rel_has_pending.as_slice(),
        rel_blocked.as_slice(),
    );
    rel_blocked[i] = blocked;
    if !blocked {
        let has_any = relation_has_pending_function(graph, kind);
        rel_has_pending[i] = has_any;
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
        index_one_pending_expr(graph, id, &mut stack, state);
    }
}

fn register_one_pending_call(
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
    let unmet = register_call_prerequisites(graph, id, call, &mut state.parent_calls);
    state.unmet_deps[idx] = unmet;
    if unmet == 0 {
        state.ready_queue.push(id);
    }
}

fn index_one_pending_expr(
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
    register_one_pending_call(graph, id, idx, state);
}

#[expect(clippy::ptr_arg)]
fn register_call_prerequisites(
    graph: &PlanGraph,
    call_id: ExpressionId,
    call: &sail_plan_core::graph::FunctionCall,
    parent_calls: &mut Vec<Vec<ExpressionId>>,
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

fn is_prereq_ready(graph: &PlanGraph, expr_id: ExpressionId, allow_wildcard: bool) -> bool {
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

fn all_lambda_params_ready(params: &[sail_plan_core::graph::LambdaParam]) -> bool {
    let mut i = 0usize;
    while i < params.len() {
        if !params[i].field.is_ready() {
            return false;
        }
        i += 1;
    }
    true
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

fn has_pending_expression_cycle(graph: &PlanGraph) -> bool {
    let count = graph.expressions().len();
    let reachable = graph.reachable_expressions();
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
    let mut stack: Vec<(ExpressionId, bool)> = Vec::new();
    stack.push((start, false));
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

/// Collects reachable pending function calls whose argument fields are ready for binding,
/// proceeding bottom-up by relation dependency so upstream relations (such as `Values` or inner
/// `Project`s) bind their functions and propagate output schemas before downstream relations bind.
pub fn collect_pending_functions(graph: &PlanGraph) -> PlanResult<Vec<PendingFunctionItem>> {
    if !graph.is_valid_storage() {
        return Err(PlanError::InvalidStorage {
            origin: Origin::none(),
        });
    }
    let reachable_rels = graph.reachable_relations();
    let relations = graph.relations();
    let mut rel_has_pending = vec![false; relations.len()];
    let mut rel_blocked = vec![false; relations.len()];
    let mut visited = vec![false; graph.expressions().len()];
    let mut pending = Vec::new();
    let mut i = 0;
    while i < relations.len() {
        if i < reachable_rels.len() && reachable_rels[i] {
            step_collect_pending_relation(
                graph,
                &relations[i].kind,
                i,
                &mut rel_has_pending,
                &mut rel_blocked,
                visited.as_mut_slice(),
                &mut pending,
            );
        }
        i += 1;
    }
    if let PlanRoot::Command(cmd_id) = graph.root()
        && let Some(cmd) = graph.command(cmd_id)
    {
        collect_command_pending_functions(
            graph,
            cmd,
            rel_has_pending.as_slice(),
            rel_blocked.as_slice(),
            visited.as_mut_slice(),
            &mut pending,
        );
    }
    Ok(pending)
}

fn collect_command_pending_functions(
    graph: &PlanGraph,
    cmd: &sail_plan_core::graph::Command,
    rel_has_pending: &[bool],
    rel_blocked: &[bool],
    visited: &mut [bool],
    pending: &mut Vec<PendingFunctionItem>,
) {
    let mut inputs = Vec::new();
    cmd.push_input_relations(&mut inputs);
    for input in inputs {
        let idx = input.0 as usize;
        if idx < rel_has_pending.len() && (rel_has_pending[idx] || rel_blocked[idx]) {
            return;
        }
    }
    let mut exprs = Vec::new();
    cmd.push_expressions(&mut exprs);
    if exprs.is_empty() {
        return;
    }
    if any_expr_stack_subquery_blocked(graph, exprs.clone(), rel_has_pending, rel_blocked) {
        return;
    }
    collect_expr_stack_pending_functions(graph, exprs, visited, pending);
}

fn step_collect_pending_relation(
    graph: &PlanGraph,
    kind: &sail_plan_core::graph::RelationKind,
    index: usize,
    rel_has_pending: &mut [bool],
    rel_blocked: &mut [bool],
    visited: &mut [bool],
    pending: &mut Vec<PendingFunctionItem>,
) {
    let blocked = any_child_blocked(graph, kind, rel_has_pending, rel_blocked);
    rel_blocked[index] = blocked;
    if !blocked {
        let has_any = relation_has_pending_function(graph, kind);
        rel_has_pending[index] = has_any;
        if has_any {
            collect_relation_pending_functions(graph, kind, visited, pending);
        }
    }
}

fn any_child_blocked(
    graph: &PlanGraph,
    kind: &sail_plan_core::graph::RelationKind,
    rel_has_pending: &[bool],
    rel_blocked: &[bool],
) -> bool {
    let mut inputs = Vec::new();
    kind.push_inputs(&mut inputs);
    for input in inputs {
        let idx = input.0 as usize;
        if idx < rel_has_pending.len() && (rel_has_pending[idx] || rel_blocked[idx]) {
            return true;
        }
    }
    any_subquery_expression_blocked(graph, kind, rel_has_pending, rel_blocked)
}

fn any_subquery_expression_blocked(
    graph: &PlanGraph,
    kind: &sail_plan_core::graph::RelationKind,
    rel_has_pending: &[bool],
    rel_blocked: &[bool],
) -> bool {
    let mut stack = Vec::new();
    kind.push_root_expressions(&mut stack);
    any_expr_stack_subquery_blocked(graph, stack, rel_has_pending, rel_blocked)
}

struct SubqueryBlockedVisitor<'a> {
    rel_has_pending: &'a [bool],
    rel_blocked: &'a [bool],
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
            if sub_idx < self.rel_has_pending.len()
                && (self.rel_has_pending[sub_idx] || self.rel_blocked[sub_idx])
            {
                self.blocked = true;
                return Ok(WalkControl::Stop);
            }
        }
        Ok(WalkControl::Continue)
    }
}

fn any_expr_stack_subquery_blocked(
    graph: &PlanGraph,
    roots: Vec<ExpressionId>,
    rel_has_pending: &[bool],
    rel_blocked: &[bool],
) -> bool {
    let mut visitor = SubqueryBlockedVisitor {
        rel_has_pending,
        rel_blocked,
        blocked: false,
    };
    let _ = walk_expressions_unique(graph, roots.as_slice(), &mut visitor);
    visitor.blocked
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

fn relation_has_pending_function(
    graph: &PlanGraph,
    kind: &sail_plan_core::graph::RelationKind,
) -> bool {
    let mut roots = Vec::new();
    kind.push_root_expressions(&mut roots);
    let mut visitor = HasPendingFunctionVisitor { found: false };
    let _ = walk_expressions_unique(graph, roots.as_slice(), &mut visitor);
    visitor.found
}

fn collect_relation_pending_functions(
    graph: &PlanGraph,
    kind: &sail_plan_core::graph::RelationKind,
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

fn pending_function_from_expression(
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

fn are_call_prerequisites_ready(
    graph: &PlanGraph,
    call: &sail_plan_core::graph::FunctionCall,
) -> bool {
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

/// Imports validated function contract bindings into a `PlanGraph`.
#[rule(
    method = run,
    requires(Desugared, ColumnsResolved),
    ensures(Desugared, ColumnsResolved),
    preserves(WellTyped, Decorrelated),
)]
pub struct ImportBoundFunctions {
    pub bound: Vec<BoundFunctionEntry>,
}

impl ImportBoundFunctions {
    fn run(&self, mut graph: PlanGraph) -> PlanResult<PlanGraph> {
        let mut replacements = Vec::new();
        import_bound_functions(&mut graph, self.bound.as_slice(), &mut replacements)?;
        if replacements.is_empty() {
            Ok(graph)
        } else {
            graph.replace_expressions(replacements.as_slice())
        }
    }
}

fn import_bound_functions(
    graph: &mut PlanGraph,
    entries: &[BoundFunctionEntry],
    replacements: &mut Vec<(ExpressionId, ExpressionId)>,
) -> PlanResult<()> {
    for entry in entries {
        import_bound_function(graph, entry, replacements)?;
    }
    Ok(())
}

fn import_bound_function(
    graph: &mut PlanGraph,
    entry: &BoundFunctionEntry,
    replacements: &mut Vec<(ExpressionId, ExpressionId)>,
) -> PlanResult<()> {
    let binding = &entry.binding;
    let symbol_map = remap_symbol_table(graph, &binding.symbols)?;
    let type_map =
        remap_data_type_table(graph, binding.data_types.as_slice(), symbol_map.as_slice())?;

    let return_field = remap_field(
        &binding.return_field,
        symbol_map.as_slice(),
        type_map.as_slice(),
    )?;

    let Some((call, origin)) = extract_function_call(graph, entry.expression) else {
        return Err(PlanError::InvalidResponse {
            origin: Origin::none(),
        });
    };
    if call.site != entry.site {
        return Err(PlanError::InvalidResponse { origin });
    }

    if let Some(expansion) = &binding.expansion {
        let expanded_root = import_expanded_fragment(
            graph,
            entry,
            &call,
            expansion,
            origin,
            return_field,
            type_map.as_slice(),
        )?;
        replacements.push((entry.expression, expanded_root));
        return Ok(());
    }

    match binding.folded_literal {
        Some(folded_literal) => import_folded_literal(
            graph,
            entry,
            folded_literal,
            return_field,
            symbol_map.as_slice(),
            type_map.as_slice(),
        ),
        None => import_bound_call(
            graph,
            entry,
            call,
            origin,
            return_field,
            symbol_map.as_slice(),
            type_map.as_slice(),
            replacements,
        ),
    }
}

fn collect_call_arg_expr_ids(arguments: &[CallArgument]) -> Vec<ExpressionId> {
    let mut ids = Vec::with_capacity(arguments.len());
    let mut i = 0usize;
    while i < arguments.len() {
        ids.push(arguments[i].expression);
        i += 1;
    }
    ids
}

fn import_expanded_fragment(
    graph: &mut PlanGraph,
    entry: &BoundFunctionEntry,
    call: &FunctionCall,
    expansion: &ExpressionFragment,
    origin: Origin,
    return_field: Field,
    type_map: &[DataTypeId],
) -> PlanResult<ExpressionId> {
    let coerced_targets = remap_coercion_targets(entry.binding.coercions.as_slice(), type_map)?;
    let default_name = graph.intern_symbol("cast")?;
    let coerced_args = apply_argument_coercions(
        graph,
        call.arguments.as_slice(),
        coerced_targets.as_slice(),
        default_name,
        origin,
    )?;
    let combined_props = combine_call_properties(
        graph,
        entry.binding.properties,
        coerced_args.as_slice(),
        call.order_by.as_slice(),
        call.filter,
    );
    let arg_ids = collect_call_arg_expr_ids(coerced_args.as_slice());
    let roots = graph.import_expression_fragment(expansion, arg_ids.as_slice(), Some(origin))?;
    if roots.len() != 1 {
        return Err(PlanError::InvalidFragment { origin });
    }
    let root = roots[0];
    if let Some(expr) = graph.expression_mut(root) {
        expr.field = Deferred::Ready(return_field);
        expr.properties = Deferred::Ready(combined_props);
    }
    Ok(root)
}

fn import_folded_literal(
    graph: &mut PlanGraph,
    entry: &BoundFunctionEntry,
    folded_literal: TypedValue,
    return_field: Field,
    symbol_map: &[SymbolId],
    type_map: &[DataTypeId],
) -> PlanResult<()> {
    let binding = &entry.binding;
    let value_map = remap_value_store(graph, &binding.values, symbol_map)?;
    let remapped = remap_typed_value(folded_literal, type_map, value_map.as_slice())?;
    if let Some(expr) = graph.expression_mut(entry.expression) {
        expr.kind = ExpressionKind::Literal(remapped);
        expr.field = Deferred::Ready(return_field);
        expr.properties = Deferred::Ready(binding.properties);
    }
    Ok(())
}

fn import_bound_call(
    graph: &mut PlanGraph,
    entry: &BoundFunctionEntry,
    mut call: FunctionCall,
    origin: Origin,
    return_field: Field,
    symbol_map: &[SymbolId],
    type_map: &[DataTypeId],
    replacements: &mut Vec<(ExpressionId, ExpressionId)>,
) -> PlanResult<()> {
    let binding = &entry.binding;
    let key_name = require_mapped_symbol(binding.key_name, symbol_map)?;
    let primitive_name = require_mapped_symbol(binding.primitive_name, symbol_map)?;
    let coerced_targets = remap_coercion_targets(binding.coercions.as_slice(), type_map)?;

    let function_id = graph.resources_mut().add_function(FunctionDefinition {
        key: FunctionKey {
            name: key_name,
            version: binding.key_version,
        },
        primitive: FunctionPrimitiveKey {
            name: primitive_name,
            version: binding.primitive_version,
        },
        kind: binding.kind,
        options: binding.options,
    })?;

    let default_name = graph.intern_symbol("cast")?;
    let new_arguments = apply_argument_coercions(
        graph,
        call.arguments.as_slice(),
        coerced_targets.as_slice(),
        default_name,
        origin,
    )?;
    let argument_constants = remap_optional_typed_values(
        graph,
        binding.argument_constants.as_slice(),
        &binding.values,
        symbol_map,
        type_map,
    )?;
    let any_coerced = arguments_changed(call.arguments.as_slice(), new_arguments.as_slice());
    let combined_props = combine_call_properties(
        graph,
        binding.properties,
        new_arguments.as_slice(),
        call.order_by.as_slice(),
        call.filter,
    );

    if any_coerced {
        copy_pending_call_modifiers(&mut call);
        call.function = Deferred::Ready(function_id);
        call.arguments = new_arguments;
        call.argument_constants = argument_constants;
        let replacement = graph.add_expression(Expression {
            kind: ExpressionKind::FunctionCall(call),
            field: Deferred::Ready(return_field),
            properties: Deferred::Ready(combined_props),
            origin,
        })?;
        replacements.push((entry.expression, replacement));
    } else {
        apply_bound_call_to_expr(
            graph,
            entry.expression,
            function_id,
            new_arguments,
            argument_constants,
            return_field,
            combined_props,
        );
    }
    Ok(())
}

fn arguments_changed(before: &[CallArgument], after: &[CallArgument]) -> bool {
    if before.len() != after.len() {
        return true;
    }
    let mut i = 0usize;
    while i < before.len() {
        if before[i].expression != after[i].expression {
            return true;
        }
        i += 1;
    }
    false
}

fn combine_call_properties(
    graph: &PlanGraph,
    base: ExpressionProperties,
    arguments: &[CallArgument],
    order_by: &[sail_plan_core::graph::SortOrderExpr],
    filter: Option<ExpressionId>,
) -> ExpressionProperties {
    let mut volatile = base.volatile;
    let mut fallible = base.fallible;
    let mut constant = base.constant && !base.volatile;
    let mut i = 0usize;
    while i < arguments.len() {
        if let Some(expr) = graph.expression(arguments[i].expression)
            && let Deferred::Ready(p) = expr.properties
        {
            volatile = volatile || p.volatile;
            fallible = fallible || p.fallible;
            constant = constant && p.constant;
        }
        i += 1;
    }
    let mut o = 0usize;
    while o < order_by.len() {
        if let Some(expr) = graph.expression(order_by[o].expression)
            && let Deferred::Ready(p) = expr.properties
        {
            volatile = volatile || p.volatile;
            fallible = fallible || p.fallible;
            constant = constant && p.constant;
        }
        o += 1;
    }
    if let Some(f_id) = filter
        && let Some(expr) = graph.expression(f_id)
        && let Deferred::Ready(p) = expr.properties
    {
        volatile = volatile || p.volatile;
        fallible = fallible || p.fallible;
        constant = constant && p.constant;
    }
    ExpressionProperties {
        volatile,
        fallible,
        constant: constant && !volatile,
    }
}

fn copy_pending_call_modifiers(call_mut: &mut FunctionCall) {
    if let Deferred::Pending(syntax) = &call_mut.function {
        call_mut.is_distinct = call_mut.is_distinct || syntax.is_distinct;
        if call_mut.ignore_nulls.is_none() {
            call_mut.ignore_nulls = syntax.ignore_nulls;
        }
        if call_mut.filter.is_none() {
            call_mut.filter = syntax.filter;
        }
        if call_mut.order_by.is_empty() {
            call_mut.order_by = syntax.order_by.clone();
        }
    }
}

fn apply_bound_call_to_expr(
    graph: &mut PlanGraph,
    expr_id: ExpressionId,
    function_id: sail_plan_core::graph::FunctionId,
    new_arguments: Vec<CallArgument>,
    argument_constants: Vec<Option<TypedValue>>,
    return_field: Field,
    properties: ExpressionProperties,
) {
    if let Some(expr) = graph.expression_mut(expr_id)
        && let ExpressionKind::FunctionCall(call_mut) = &mut expr.kind
    {
        copy_pending_call_modifiers(call_mut);
        call_mut.function = Deferred::Ready(function_id);
        call_mut.arguments = new_arguments;
        call_mut.argument_constants = argument_constants;
        expr.field = Deferred::Ready(return_field);
        expr.properties = Deferred::Ready(properties);
    }
}

fn remap_optional_typed_value_entry(
    opt: &Option<TypedValue>,
    type_map: &[DataTypeId],
    value_map: &[sail_plan_core::graph::ValueId],
) -> PlanResult<Option<TypedValue>> {
    match opt {
        Some(tv) => Ok(Some(remap_typed_value(*tv, type_map, value_map)?)),
        None => Ok(None),
    }
}

fn remap_optional_typed_values(
    graph: &mut PlanGraph,
    values: &[Option<TypedValue>],
    source_values: &ValueStore,
    symbol_map: &[SymbolId],
    type_map: &[DataTypeId],
) -> PlanResult<Vec<Option<TypedValue>>> {
    let mut has_any = false;
    let mut i = 0usize;
    while i < values.len() && !has_any {
        if values[i].is_some() {
            has_any = true;
        }
        i += 1;
    }
    if !has_any {
        return Ok(Vec::new());
    }
    let value_map = remap_value_store(graph, source_values, symbol_map)?;
    let mut out = Vec::with_capacity(values.len());
    let mut j = 0usize;
    while j < values.len() {
        out.push(remap_optional_typed_value_entry(
            &values[j],
            type_map,
            value_map.as_slice(),
        )?);
        j += 1;
    }
    Ok(out)
}

fn remap_coercion_targets(
    coercions: &[Option<DataTypeId>],
    type_map: &[DataTypeId],
) -> PlanResult<Vec<Option<DataTypeId>>> {
    let mut out = Vec::with_capacity(coercions.len());
    for &target in coercions {
        match target {
            Some(id) => out.push(Some(require_mapped_data_type(id, type_map)?)),
            None => out.push(None),
        }
    }
    Ok(out)
}

fn apply_argument_coercions(
    graph: &mut PlanGraph,
    arguments: &[CallArgument],
    coercions: &[Option<DataTypeId>],
    default_name: SymbolId,
    origin: Origin,
) -> PlanResult<Vec<CallArgument>> {
    let mut out = Vec::with_capacity(arguments.len());
    for i in 0..arguments.len() {
        let target_type = if i < coercions.len() {
            coercions[i]
        } else {
            None
        };
        let coerced = coerce_single_call_argument(
            graph,
            arguments[i].expression,
            target_type,
            default_name,
            origin,
        )?;
        out.push(CallArgument {
            name: arguments[i].name,
            expression: coerced,
        });
    }
    Ok(out)
}

#[expect(clippy::manual_map)]
fn expression_data_type(graph: &PlanGraph, expr_id: ExpressionId) -> Option<DataTypeId> {
    match graph.expression_field(expr_id) {
        Some(field) => Some(field.data_type),
        None => None,
    }
}

fn coerce_single_call_argument(
    graph: &mut PlanGraph,
    expr_id: ExpressionId,
    target_type: Option<DataTypeId>,
    default_name: SymbolId,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let Some(target_type) = target_type else {
        return Ok(expr_id);
    };
    let Some(current_type) = expression_data_type(graph, expr_id) else {
        return Ok(expr_id);
    };
    if current_type == target_type {
        return Ok(expr_id);
    }
    let (child_field, child_props) =
        graph.require_expression_field_and_properties(expr_id, origin)?;
    let child_name = child_field.name;
    let child_nullable = child_field.nullable;
    let _ = default_name;
    let properties = sail_plan_core::graph::ExpressionProperties {
        volatile: child_props.volatile,
        fallible: child_props.fallible || graph.context().semantic.ansi_mode,
        constant: child_props.constant,
    };
    graph.add_expression(Expression {
        kind: ExpressionKind::Cast(CastExpression {
            expression: expr_id,
            target_type,
            naming: CastNaming::Cast,
            is_try: false,
        }),
        field: Deferred::Ready(Field {
            name: child_name,
            data_type: target_type,
            nullable: child_nullable,
            metadata: Metadata::empty(),
        }),
        properties: Deferred::Ready(properties),
        origin,
    })
}

/// Validates that every reachable function call has been resolved through the unified binder
/// to a valid `FunctionDefinition` in `graph.resources()`.
#[rule(
    method = run,
    requires(Desugared, ColumnsResolved),
    ensures(Desugared, ColumnsResolved, FunctionsResolved),
    preserves(WellTyped, Decorrelated),
)]
pub struct ResolveFunctions;

impl ResolveFunctions {
    fn run(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        validate_resolved_function_calls(&graph)?;
        Ok(graph)
    }
}

fn validate_resolved_function_calls(graph: &PlanGraph) -> PlanResult<()> {
    let reachable = graph.reachable_expressions();
    let count = graph.expressions().len();
    let mut i = 0usize;
    while i < count {
        if i < reachable.len() && reachable[i] {
            validate_resolved_function_call(graph, ExpressionId(i as u32))?;
        }
        i += 1;
    }
    Ok(())
}

fn validate_resolved_function_call(graph: &PlanGraph, id: ExpressionId) -> PlanResult<()> {
    let Some((call, origin)) = extract_function_call(graph, id) else {
        return Ok(());
    };
    match &call.function {
        Deferred::Ready(function_id) => {
            if graph.resources().function(*function_id).is_none() {
                Err(PlanError::UnresolvedFunction { origin })
            } else {
                Ok(())
            }
        }
        Deferred::Pending(_) => Err(PlanError::UnresolvedFunction { origin }),
    }
}

fn extract_function_call(graph: &PlanGraph, id: ExpressionId) -> Option<(FunctionCall, Origin)> {
    let expression = graph.expression(id)?;
    match &expression.kind {
        ExpressionKind::FunctionCall(call) => Some((call.clone(), expression.origin)),
        _ => None,
    }
}
