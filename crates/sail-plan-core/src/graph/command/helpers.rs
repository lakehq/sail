// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::error::{PlanError, PlanResult};
use crate::graph::PlanGraph;
use crate::graph::command::catalog::is_partition_transform_valid;
use crate::graph::command::{
    ColumnPath, CommandOption, CommandPhysicalRequirements, CommandSortOrder, DynamicExpression,
    ExpressionScope, ObjectName, SchemaBinding, ScopeInput, WriteDistribution, WriteSortColumn,
};
use crate::graph::deferred::Deferred;
use crate::graph::id::{CommandId, DataTypeId, ExpressionId, RelationId, SymbolId};
use crate::graph::origin::Origin;
use crate::rewrite::{require_mapped_expression, require_mapped_relation};

pub(crate) fn map_command(
    command_map: Option<&[Option<CommandId>]>,
    command_id: CommandId,
    origin: Origin,
) -> PlanResult<CommandId> {
    match command_map {
        Some(map) => {
            let Some(&Some(mapped)) = map.get(command_id.0 as usize) else {
                return Err(PlanError::InvalidIndex { origin });
            };
            Ok(mapped)
        }
        None => Ok(command_id),
    }
}

pub(crate) fn map_relation(
    relation_map: Option<&[Option<RelationId>]>,
    id: RelationId,
    origin: Origin,
) -> PlanResult<RelationId> {
    match relation_map {
        Some(map) => require_mapped_relation(map, id, origin),
        None => Ok(id),
    }
}

pub(crate) fn map_optional_relation(
    relation_map: Option<&[Option<RelationId>]>,
    id: Option<RelationId>,
    origin: Origin,
) -> PlanResult<Option<RelationId>> {
    match id {
        Some(relation) => Ok(Some(map_relation(relation_map, relation, origin)?)),
        None => Ok(None),
    }
}

pub(crate) fn map_expression(
    expression_map: Option<&[Option<ExpressionId>]>,
    id: ExpressionId,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    match expression_map {
        Some(map) => require_mapped_expression(map, id, origin),
        None => Ok(id),
    }
}

pub(crate) fn map_optional_expression(
    expression_map: Option<&[Option<ExpressionId>]>,
    id: Option<ExpressionId>,
    origin: Origin,
) -> PlanResult<Option<ExpressionId>> {
    match id {
        Some(expression) => Ok(Some(map_expression(expression_map, expression, origin)?)),
        None => Ok(None),
    }
}

pub(crate) fn remap_expressions(
    expressions: &[ExpressionId],
    expression_map: Option<&[Option<ExpressionId>]>,
    origin: Origin,
) -> PlanResult<Vec<ExpressionId>> {
    let mut out = Vec::with_capacity(expressions.len());
    let mut i = 0usize;
    while i < expressions.len() {
        out.push(map_expression(expression_map, expressions[i], origin)?);
        i += 1;
    }
    Ok(out)
}

pub(crate) fn remap_named_expressions(
    expressions: &[(SymbolId, ExpressionId)],
    expression_map: Option<&[Option<ExpressionId>]>,
    origin: Origin,
) -> PlanResult<Vec<(SymbolId, ExpressionId)>> {
    let mut out = Vec::with_capacity(expressions.len());
    let mut i = 0usize;
    while i < expressions.len() {
        let (name, expression) = expressions[i];
        out.push((name, map_expression(expression_map, expression, origin)?));
        i += 1;
    }
    Ok(out)
}

pub(crate) fn remap_deferred_relations(
    inputs: &Deferred<Vec<RelationId>>,
    relation_map: Option<&[Option<RelationId>]>,
    origin: Origin,
) -> PlanResult<Deferred<Vec<RelationId>>> {
    match inputs {
        Deferred::Pending(()) => Ok(Deferred::pending()),
        Deferred::Ready(relations) => {
            let mut out = Vec::with_capacity(relations.len());
            let mut i = 0usize;
            while i < relations.len() {
                out.push(map_relation(relation_map, relations[i], origin)?);
                i += 1;
            }
            Ok(Deferred::Ready(out))
        }
    }
}

pub(crate) fn push_scope_relation_inputs(inputs: &[ScopeInput], out: &mut Vec<RelationId>) {
    let mut j = 0usize;
    while j < inputs.len() {
        let input = inputs[j];
        match input {
            ScopeInput::Relation(relation_id) => out.push(relation_id),
            ScopeInput::Schema { .. } => {}
        }
        j += 1;
    }
}

pub(crate) fn are_relations_valid(graph: &PlanGraph, inputs: &[RelationId]) -> bool {
    let mut ok = true;
    let mut i = 0usize;
    while i < inputs.len() {
        if !is_relation_valid(graph, inputs[i]) {
            ok = false;
        }
        i += 1;
    }
    ok
}

pub(crate) fn are_schema_bindings_valid(graph: &PlanGraph, bindings: &[SchemaBinding]) -> bool {
    let mut ok = true;
    let mut i = 0usize;
    while i < bindings.len() {
        if !is_schema_binding_valid(graph, &bindings[i]) {
            ok = false;
        }
        i += 1;
    }
    ok
}

pub(crate) fn are_dynamic_expressions_valid(
    graph: &PlanGraph,
    items: &[DynamicExpression],
    schema_binding_len: usize,
) -> bool {
    let mut ok = true;
    let mut i = 0usize;
    while i < items.len() {
        if !is_dynamic_expression_valid(graph, &items[i], schema_binding_len) {
            ok = false;
        }
        i += 1;
    }
    ok
}

pub(crate) fn remap_dynamic_expressions(
    items: &[DynamicExpression],
    relation_map: Option<&[Option<RelationId>]>,
    expression_map: Option<&[Option<ExpressionId>]>,
    origin: Origin,
) -> PlanResult<Vec<DynamicExpression>> {
    let mut out = Vec::with_capacity(items.len());
    let mut i = 0usize;
    while i < items.len() {
        let item = &items[i];
        let mapped_inputs = remap_scope_inputs(item.scope.inputs.as_slice(), relation_map, origin)?;
        out.push(DynamicExpression {
            expression: map_expression(expression_map, item.expression, origin)?,
            role: item.role,
            label: item.label,
            scope: ExpressionScope {
                inputs: mapped_inputs,
            },
            context: item.context,
            status: item.status,
        });
        i += 1;
    }
    Ok(out)
}

pub(crate) fn is_symbol_valid(graph: &PlanGraph, id: SymbolId) -> bool {
    graph.symbols().contains(id)
}

pub(crate) fn is_optional_symbol_valid(graph: &PlanGraph, id: Option<SymbolId>) -> bool {
    match id {
        Some(symbol) => is_symbol_valid(graph, symbol),
        None => true,
    }
}

pub(crate) fn are_symbols_valid(graph: &PlanGraph, ids: &[SymbolId]) -> bool {
    let mut valid = true;
    let mut i = 0usize;
    while i < ids.len() && valid {
        valid = is_symbol_valid(graph, ids[i]);
        i += 1;
    }
    valid
}

pub(crate) fn is_name_valid(graph: &PlanGraph, name: &ObjectName) -> bool {
    !name.0.is_empty() && are_symbols_valid(graph, name.0.as_slice())
}

pub(crate) fn is_optional_name_valid(graph: &PlanGraph, name: &Option<ObjectName>) -> bool {
    match name {
        Some(name) => is_name_valid(graph, name),
        None => true,
    }
}

pub(crate) fn is_column_path_valid(graph: &PlanGraph, path: &ColumnPath) -> bool {
    !path.0.is_empty() && are_symbols_valid(graph, path.0.as_slice())
}

pub(crate) fn is_optional_column_path_valid(graph: &PlanGraph, path: &Option<ColumnPath>) -> bool {
    match path {
        Some(path) => is_column_path_valid(graph, path),
        None => true,
    }
}

pub(crate) fn are_column_paths_valid(graph: &PlanGraph, paths: &[ColumnPath]) -> bool {
    let mut valid = true;
    let mut i = 0usize;
    while i < paths.len() && valid {
        valid = is_column_path_valid(graph, &paths[i]);
        i += 1;
    }
    valid
}

pub(crate) fn is_relation_valid(graph: &PlanGraph, id: RelationId) -> bool {
    (id.0 as usize) < graph.relations().len()
}

pub(crate) fn is_optional_relation_valid(graph: &PlanGraph, id: Option<RelationId>) -> bool {
    match id {
        Some(relation) => is_relation_valid(graph, relation),
        None => true,
    }
}

pub(crate) fn is_expression_valid(graph: &PlanGraph, id: ExpressionId) -> bool {
    (id.0 as usize) < graph.expressions().len()
}

pub(crate) fn is_optional_expression_valid(graph: &PlanGraph, id: Option<ExpressionId>) -> bool {
    match id {
        Some(expression) => is_expression_valid(graph, expression),
        None => true,
    }
}

pub(crate) fn is_data_type_valid(graph: &PlanGraph, id: DataTypeId) -> bool {
    (id.0 as usize) < graph.data_types().len()
}

pub(crate) fn are_options_valid(graph: &PlanGraph, options: &[CommandOption]) -> bool {
    let mut valid = true;
    let mut i = 0usize;
    while i < options.len() && valid {
        valid = is_symbol_valid(graph, options[i].key) && is_symbol_valid(graph, options[i].value);
        i += 1;
    }
    valid
}

pub(crate) fn are_physical_requirements_valid(
    graph: &PlanGraph,
    requirements: &CommandPhysicalRequirements,
) -> bool {
    let mut valid = true;
    let mut i = 0usize;
    while i < requirements.required_ordering.len() && valid {
        valid = is_symbol_valid(graph, requirements.required_ordering[i].column);
        i += 1;
    }
    if valid
        && let WriteDistribution::HashPartitioned(columns) = &requirements.required_distribution
    {
        let mut column_index = 0usize;
        while column_index < columns.len() && valid {
            valid = is_symbol_valid(graph, columns[column_index]);
            column_index += 1;
        }
    }
    valid
}

pub(crate) fn are_write_sorts_valid(graph: &PlanGraph, sorts: &[WriteSortColumn]) -> bool {
    let mut valid = true;
    let mut i = 0usize;
    while i < sorts.len() && valid {
        valid = is_column_path_valid(graph, &sorts[i].column);
        i += 1;
    }
    valid
}

pub(crate) fn are_command_sort_orders_valid(graph: &PlanGraph, order: &[CommandSortOrder]) -> bool {
    let mut valid = true;
    let mut i = 0usize;
    while i < order.len() && valid {
        valid = is_partition_transform_valid(graph, &order[i].field);
        i += 1;
    }
    valid
}

pub(crate) fn are_expressions_valid(graph: &PlanGraph, expressions: &[ExpressionId]) -> bool {
    let mut valid = true;
    let mut i = 0usize;
    while i < expressions.len() && valid {
        valid = is_expression_valid(graph, expressions[i]);
        i += 1;
    }
    valid
}

pub(crate) fn has_relation_id(relations: &[RelationId], needle: RelationId) -> bool {
    let mut i = 0usize;
    while i < relations.len() {
        if relations[i] == needle {
            return true;
        }
        i += 1;
    }
    false
}

pub(crate) fn are_named_expressions_valid(
    graph: &PlanGraph,
    expressions: &[(SymbolId, ExpressionId)],
) -> bool {
    let mut valid = true;
    let mut i = 0usize;
    while i < expressions.len() && valid {
        let (name, expression) = expressions[i];
        valid = is_symbol_valid(graph, name) && is_expression_valid(graph, expression);
        i += 1;
    }
    valid
}

fn is_schema_binding_valid(graph: &PlanGraph, binding: &SchemaBinding) -> bool {
    let schema_ok = graph.is_valid_relation_schema(&binding.schema);
    let qualifier_ok = is_optional_symbol_valid(graph, binding.qualifier);
    schema_ok && qualifier_ok
}

fn are_scope_inputs_valid(
    graph: &PlanGraph,
    inputs: &[ScopeInput],
    schema_binding_len: usize,
) -> bool {
    let mut ok = true;
    let mut i = 0usize;
    while i < inputs.len() {
        let input = inputs[i];
        let item_ok = match input {
            ScopeInput::Relation(relation_id) => is_relation_valid(graph, relation_id),
            ScopeInput::Schema { index, alias } => {
                (index as usize) < schema_binding_len && is_optional_symbol_valid(graph, alias)
            }
        };
        if !item_ok {
            ok = false;
        }
        i += 1;
    }
    ok
}

fn is_dynamic_expression_valid(
    graph: &PlanGraph,
    dynamic_expression: &DynamicExpression,
    schema_binding_len: usize,
) -> bool {
    let expression_ok = is_expression_valid(graph, dynamic_expression.expression);
    let label_ok = is_optional_symbol_valid(graph, dynamic_expression.label);
    let scope_ok = are_scope_inputs_valid(
        graph,
        dynamic_expression.scope.inputs.as_slice(),
        schema_binding_len,
    );
    expression_ok && label_ok && scope_ok
}

fn remap_scope_inputs(
    inputs: &[ScopeInput],
    relation_map: Option<&[Option<RelationId>]>,
    origin: Origin,
) -> PlanResult<Vec<ScopeInput>> {
    let mut mapped_inputs = Vec::with_capacity(inputs.len());
    let mut i = 0usize;
    while i < inputs.len() {
        let input = inputs[i];
        let mapped = match input {
            ScopeInput::Relation(relation_id) => {
                ScopeInput::Relation(map_relation(relation_map, relation_id, origin)?)
            }
            ScopeInput::Schema { index, alias } => ScopeInput::Schema { index, alias },
        };
        mapped_inputs.push(mapped);
        i += 1;
    }
    Ok(mapped_inputs)
}
