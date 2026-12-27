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

/// Returns `true` if any reachable expression in `graph` still contains a pending `FunctionCall`.
pub fn has_any_pending_function(graph: &PlanGraph) -> bool {
    let reachable_exprs = graph.reachable_expressions();
    let expressions = graph.expressions();
    let mut i = 0usize;
    while i < expressions.len() {
        if i < reachable_exprs.len()
            && reachable_exprs[i]
            && let ExpressionKind::FunctionCall(call) = &expressions[i].kind
            && call.function.is_pending()
        {
            return true;
        }
        i += 1;
    }
    false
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
    if !are_call_argument_types_ready(graph, call.arguments.as_slice()) {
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

fn are_call_argument_types_ready(graph: &PlanGraph, arguments: &[CallArgument]) -> bool {
    for arg in arguments {
        let Some(expr) = graph.expression(arg.expression) else {
            return false;
        };
        if matches!(expr.kind, ExpressionKind::Wildcard { .. }) {
            continue;
        }
        if !expr.field.is_ready() {
            return false;
        }
    }
    true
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
    let arg_ids = collect_call_arg_expr_ids(coerced_args.as_slice());
    let roots = graph.import_expression_fragment(expansion, arg_ids.as_slice(), Some(origin))?;
    if roots.len() != 1 {
        return Err(PlanError::InvalidFragment { origin });
    }
    let root = roots[0];
    if let Some(expr) = graph.expression_mut(root) {
        expr.field = Deferred::Ready(return_field);
        expr.properties = Deferred::Ready(entry.binding.properties);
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
    call: FunctionCall,
    origin: Origin,
    return_field: Field,
    symbol_map: &[SymbolId],
    type_map: &[DataTypeId],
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

    apply_bound_call_to_expr(
        graph,
        entry.expression,
        function_id,
        new_arguments,
        return_field,
        binding.properties,
    );
    Ok(())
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
    return_field: Field,
    properties: ExpressionProperties,
) {
    if let Some(expr) = graph.expression_mut(expr_id)
        && let ExpressionKind::FunctionCall(call_mut) = &mut expr.kind
    {
        copy_pending_call_modifiers(call_mut);
        call_mut.function = Deferred::Ready(function_id);
        call_mut.arguments = new_arguments;
        expr.field = Deferred::Ready(return_field);
        expr.properties = Deferred::Ready(properties);
    }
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
    let child_nullable = child_field.nullable;
    graph.add_expression(Expression {
        kind: ExpressionKind::Cast(CastExpression {
            expression: expr_id,
            target_type,
            naming: CastNaming::Cast,
            is_try: false,
        }),
        field: Deferred::Ready(Field {
            name: default_name,
            data_type: target_type,
            nullable: child_nullable,
            metadata: Metadata::empty(),
        }),
        properties: Deferred::Ready(child_props),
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
