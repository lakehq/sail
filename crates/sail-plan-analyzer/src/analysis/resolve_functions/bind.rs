// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    CallArgument, CastExpression, CastNaming, DataTypeId, Deferred, Expression, ExpressionFragment,
    ExpressionId, ExpressionKind, ExpressionProperties, ExternalFunctionBinding, Field,
    FunctionCall, FunctionDefinition, FunctionId, FunctionKey, FunctionOptions,
    FunctionPrimitiveKey, Metadata, Origin, PlanGraph, SiteId, SortOrderExpression, SymbolId,
    TypedValue, ValueId, ValueStore,
};
use sail_plan_macro::rule;

use crate::analysis::resolve_functions::helpers::extract_function_call;
use crate::analysis::source::{
    remap_data_type_table, remap_field, remap_symbol_table, remap_typed_value, remap_value_store,
    require_mapped_data_type, require_mapped_symbol,
};

/// One resolved function binding paired with its expression and site.
#[cfg_attr(not(lean), derive(Debug, Clone, PartialEq, Eq))]
pub struct BoundFunctionEntry {
    pub expression: ExpressionId,
    pub site: SiteId,
    pub binding: ExternalFunctionBinding,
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
        entry.binding.options,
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
    let coerced_arguments = apply_argument_coercions(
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
    let any_coerced = arguments_changed(call.arguments.as_slice(), coerced_arguments.as_slice());
    let combined_props = combine_call_properties(
        graph,
        binding.properties,
        binding.options,
        coerced_arguments.as_slice(),
        call.order_by.as_slice(),
        call.filter,
    );

    if any_coerced {
        copy_pending_call_modifiers(&mut call);
        call.function = Deferred::Ready(function_id);
        call.arguments = coerced_arguments;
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
            coerced_arguments,
            argument_constants,
            return_field,
            combined_props,
        );
    }
    Ok(())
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
    options: FunctionOptions,
    arguments: &[CallArgument],
    order_by: &[SortOrderExpression],
    filter: Option<ExpressionId>,
) -> ExpressionProperties {
    let mut volatile = base.volatile;
    if !options.deterministic {
        volatile = true;
    }
    let mut fallible = base.fallible || options.fallible;
    let mut constant = base.constant && options.foldable && options.deterministic;
    if volatile {
        constant = false;
    }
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
    function_id: FunctionId,
    bound_arguments: Vec<CallArgument>,
    argument_constants: Vec<Option<TypedValue>>,
    return_field: Field,
    properties: ExpressionProperties,
) {
    if let Some(expr) = graph.expression_mut(expr_id)
        && let ExpressionKind::FunctionCall(call_mut) = &mut expr.kind
    {
        copy_pending_call_modifiers(call_mut);
        call_mut.function = Deferred::Ready(function_id);
        call_mut.arguments = bound_arguments;
        call_mut.argument_constants = argument_constants;
        expr.field = Deferred::Ready(return_field);
        expr.properties = Deferred::Ready(properties);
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

fn remap_optional_typed_value_entry(
    opt: &Option<TypedValue>,
    type_map: &[DataTypeId],
    value_map: &[ValueId],
) -> PlanResult<Option<TypedValue>> {
    match opt {
        Some(tv) => Ok(Some(remap_typed_value(*tv, type_map, value_map)?)),
        None => Ok(None),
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
    let properties = ExpressionProperties {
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

#[expect(clippy::manual_map)]
fn expression_data_type(graph: &PlanGraph, expr_id: ExpressionId) -> Option<DataTypeId> {
    match graph.expression_field(expr_id) {
        Some(field) => Some(field.data_type),
        None => None,
    }
}

fn validate_resolved_function_calls(graph: &PlanGraph) -> PlanResult<()> {
    let reachable = graph.reachable_analyzed_expressions();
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
