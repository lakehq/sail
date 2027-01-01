// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::graph::{
    Attribute, AttributeId, ColumnReference, DataType, DataTypeId, Deferred, Distinct, Expression,
    ExpressionId, ExpressionKind, ExpressionProperties, Field, Filter, Hint, LambdaParameter,
    Limit, PlanGraph, PlanIdScope, Relation, RelationId, RelationKind, Repartition, Sample,
    SelectItem, Sort, SubqueryAlias, Tail,
};

use crate::analysis::command::push_analyzed_command_expressions;
use crate::analysis::type_check::{
    collect_known_attributes, find_known_attribute, record_relation_attributes,
};

pub(crate) fn propagate_ready_in_place(graph: &mut PlanGraph) {
    let mut known_attributes = collect_known_attributes(graph);
    let mut visited = vec![false; graph.expressions().len()];
    let relation_count = graph.relations().len();
    let mut r = 0usize;
    while r < relation_count {
        propagate_relation_in_place(
            graph,
            RelationId(r as u32),
            &mut known_attributes,
            visited.as_mut_slice(),
        );
        r += 1;
    }
    let reachable_commands = graph.reachable_commands();
    let mut command_expressions = Vec::new();
    for (i, command) in graph.commands().iter().enumerate() {
        if i < reachable_commands.len() && reachable_commands[i] {
            push_analyzed_command_expressions(command, &mut command_expressions);
        }
    }
    if !command_expressions.is_empty() {
        propagate_exprs_in_place(
            graph,
            command_expressions.as_slice(),
            known_attributes.as_slice(),
            visited.as_mut_slice(),
        );
    }
}

pub(crate) fn needs_full_propagate_pass(graph: &PlanGraph) -> bool {
    any_reachable_expr_needs_full_propagate(graph)
        || any_reachable_relation_needs_full_propagate(graph)
}

fn propagate_relation_in_place(
    graph: &mut PlanGraph,
    relation_id: RelationId,
    known_attributes: &mut Vec<Option<Field>>,
    visited: &mut [bool],
) {
    let Some(relation) = graph.relation(relation_id) else {
        return;
    };
    let mut root_expressions = Vec::new();
    relation.kind.push_root_expressions(&mut root_expressions);
    propagate_exprs_in_place(
        graph,
        root_expressions.as_slice(),
        known_attributes.as_slice(),
        visited,
    );
    update_simple_relation_schema_in_place(graph, relation_id);
    record_relation_attributes(graph, relation_id, known_attributes);
}

fn inspect_expr_for_propagation(
    graph: &PlanGraph,
    id: ExpressionId,
    stack: &mut Vec<ExpressionId>,
) -> Option<AttributeId> {
    let expression = graph.expression(id)?;
    expression.push_children(stack);
    if !is_expr_field_unset_or_null(graph, expression) {
        return None;
    }
    match &expression.kind {
        ExpressionKind::Column(ColumnReference::Resolved(attribute_id)) => Some(*attribute_id),
        ExpressionKind::OuterReference { attribute, .. } => Some(*attribute),
        _ => None,
    }
}

fn propagate_exprs_in_place(
    graph: &mut PlanGraph,
    roots: &[ExpressionId],
    known_attributes: &[Option<Field>],
    visited: &mut [bool],
) {
    let mut stack = Vec::with_capacity(roots.len());
    push_expr_slice(&mut stack, roots);
    while let Some(id) = stack.pop() {
        let idx = id.0 as usize;
        if idx >= visited.len() || visited[idx] {
            continue;
        }
        visited[idx] = true;
        if let Some(attribute_id) = inspect_expr_for_propagation(graph, id, &mut stack)
            && let Some(field) = find_known_attribute(known_attributes, attribute_id)
            && let Some(expression_mut) = graph.expression_mut(id)
        {
            expression_mut.field = Deferred::Ready(field);
            expression_mut.properties = Deferred::Ready(ExpressionProperties {
                constant: false,
                volatile: false,
                fallible: false,
            });
        }
    }
}

fn push_expr_slice(stack: &mut Vec<ExpressionId>, roots: &[ExpressionId]) {
    let mut i = 0usize;
    while i < roots.len() {
        stack.push(roots[i]);
        i += 1;
    }
}

fn is_null_data_type(graph: &PlanGraph, data_type: DataTypeId) -> bool {
    matches!(graph.data_type(data_type), Some(DataType::Null))
}

fn is_expr_field_unset_or_null(graph: &PlanGraph, expression: &Expression) -> bool {
    match &expression.field {
        Deferred::Pending(_) => true,
        Deferred::Ready(field) => is_null_data_type(graph, field.data_type),
    }
}

fn update_simple_relation_schema_in_place(graph: &mut PlanGraph, relation_id: RelationId) {
    let Some(relation) = graph.relation(relation_id) else {
        return;
    };
    let updates = match (&relation.kind, &relation.schema) {
        (RelationKind::Project(project), Deferred::Ready(schema)) => {
            collect_project_schema_updates(
                graph,
                project.items.as_slice(),
                schema.attributes.as_slice(),
            )
        }
        (
            RelationKind::Filter(Filter { input, .. })
            | RelationKind::Sort(Sort { input, .. })
            | RelationKind::Limit(Limit { input, .. })
            | RelationKind::Tail(Tail { input, .. })
            | RelationKind::Distinct(Distinct { input, .. })
            | RelationKind::Repartition(Repartition { input, .. })
            | RelationKind::Sample(Sample { input, .. })
            | RelationKind::SubqueryAlias(SubqueryAlias { input, .. })
            | RelationKind::PlanIdScope(PlanIdScope { input, .. })
            | RelationKind::Hint(Hint { input, .. }),
            Deferred::Ready(schema),
        ) => collect_passthrough_schema_updates(graph, *input, schema.attributes.as_slice()),
        _ => None,
    };
    if let Some(updates) = updates
        && !updates.is_empty()
        && let Some(relation_mut) = graph.relation_mut(relation_id)
        && let Deferred::Ready(schema) = &mut relation_mut.schema
    {
        apply_schema_attr_updates(schema.attributes.as_mut_slice(), updates.as_slice());
    }
}

fn apply_schema_attr_updates(attributes: &mut [Attribute], updates: &[(usize, DataTypeId, bool)]) {
    let mut u = 0usize;
    while u < updates.len() {
        let (idx, data_type, nullable) = updates[u];
        if idx < attributes.len() {
            attributes[idx].field.data_type = data_type;
            attributes[idx].field.nullable = nullable;
        }
        u += 1;
    }
}

fn project_item_schema_update(
    graph: &PlanGraph,
    item: &SelectItem,
    attribute: &Attribute,
) -> Option<(DataTypeId, bool)> {
    let SelectItem::Expression { expression, .. } = item else {
        return None;
    };
    let field = graph.expression_field(*expression)?;
    if is_null_data_type(graph, field.data_type) {
        return None;
    }
    if attribute.field.data_type != field.data_type || attribute.field.nullable != field.nullable {
        Some((field.data_type, field.nullable))
    } else {
        None
    }
}

fn collect_project_schema_updates(
    graph: &PlanGraph,
    items: &[SelectItem],
    attributes: &[Attribute],
) -> Option<Vec<(usize, DataTypeId, bool)>> {
    if items.len() != attributes.len() {
        return None;
    }
    let mut updates = Vec::new();
    let mut i = 0usize;
    while i < items.len() {
        if let Some((data_type, nullable)) =
            project_item_schema_update(graph, &items[i], &attributes[i])
        {
            updates.push((i, data_type, nullable));
        }
        i += 1;
    }
    Some(updates)
}

fn passthrough_attr_update(
    graph: &PlanGraph,
    child_attribute: &Attribute,
    attribute: &Attribute,
) -> Option<(DataTypeId, bool)> {
    let data_type = child_attribute.field.data_type;
    let nullable = child_attribute.field.nullable;
    if is_null_data_type(graph, data_type) {
        return None;
    }
    if attribute.field.data_type != data_type || attribute.field.nullable != nullable {
        Some((data_type, nullable))
    } else {
        None
    }
}

fn collect_passthrough_schema_updates(
    graph: &PlanGraph,
    input: RelationId,
    attributes: &[Attribute],
) -> Option<Vec<(usize, DataTypeId, bool)>> {
    let child_schema = graph.relation_schema(input)?;
    if child_schema.attributes.len() != attributes.len() {
        return None;
    }
    let mut updates = Vec::new();
    let mut i = 0usize;
    while i < attributes.len() {
        if let Some((data_type, nullable)) =
            passthrough_attr_update(graph, &child_schema.attributes[i], &attributes[i])
        {
            updates.push((i, data_type, nullable));
        }
        i += 1;
    }
    Some(updates)
}

fn any_reachable_expr_needs_full_propagate(graph: &PlanGraph) -> bool {
    let reachable_expressions = graph.reachable_analyzed_expressions();
    let expressions = graph.expressions();
    let mut i = 0usize;
    while i < expressions.len() {
        if i < reachable_expressions.len()
            && reachable_expressions[i]
            && expr_needs_full_propagate(graph, &expressions[i])
        {
            return true;
        }
        i += 1;
    }
    false
}

fn any_reachable_relation_needs_full_propagate(graph: &PlanGraph) -> bool {
    let reachable_relations = graph.reachable_relations();
    let relations = graph.relations();
    let mut r = 0usize;
    while r < relations.len() {
        if r < reachable_relations.len()
            && reachable_relations[r]
            && relation_needs_full_propagate(graph, &relations[r])
        {
            return true;
        }
        r += 1;
    }
    false
}

fn is_lambda_param_pending_or_null(graph: &PlanGraph, param: &LambdaParameter) -> bool {
    match &param.field {
        Deferred::Pending(_) => true,
        Deferred::Ready(field) => is_null_data_type(graph, field.data_type),
    }
}

fn has_pending_lambda_param(graph: &PlanGraph, params: &[LambdaParameter]) -> bool {
    let mut p = 0usize;
    let mut found = false;
    while p < params.len() && !found {
        if is_lambda_param_pending_or_null(graph, &params[p]) {
            found = true;
        }
        p += 1;
    }
    found
}

fn expr_needs_full_propagate(graph: &PlanGraph, expression: &Expression) -> bool {
    match &expression.kind {
        ExpressionKind::Lambda(lambda) => {
            has_pending_lambda_param(graph, lambda.parameters.as_slice())
                || expression.field.is_pending()
        }
        ExpressionKind::FunctionCall(call) => {
            if call.function.is_pending() {
                false
            } else {
                expression.field.is_pending()
            }
        }
        ExpressionKind::Column(_) => expression.field.is_pending(),
        ExpressionKind::OuterReference { .. } => false,
        ExpressionKind::Wildcard { .. } | ExpressionKind::UnresolvedRegex { .. } => false,
        _ => expression.field.is_pending() && all_expr_children_have_ready_field(graph, expression),
    }
}

fn all_expr_children_have_ready_field(graph: &PlanGraph, expression: &Expression) -> bool {
    let mut children = Vec::new();
    expression.push_children(&mut children);
    let mut i = 0usize;
    while i < children.len() {
        let Some(child) = graph.expression(children[i]) else {
            return false;
        };
        if child.field.is_pending() {
            return false;
        }
        i += 1;
    }
    true
}

fn relation_needs_full_propagate(graph: &PlanGraph, relation: &Relation) -> bool {
    if relation.schema.is_pending() {
        return true;
    }
    match &relation.kind {
        RelationKind::Values(_)
        | RelationKind::Join(_)
        | RelationKind::LateralJoin(_)
        | RelationKind::Aggregate(_)
        | RelationKind::Window(_)
        | RelationKind::SetOperation(_)
        | RelationKind::Generate(_)
        | RelationKind::SchemaPivot(_) => relation_schema_has_null_attr(graph, relation),
        _ => false,
    }
}

fn relation_schema_has_null_attr(graph: &PlanGraph, relation: &Relation) -> bool {
    let Deferred::Ready(schema) = &relation.schema else {
        return true;
    };
    let mut i = 0usize;
    while i < schema.attributes.len() {
        if is_null_data_type(graph, schema.attributes[i].field.data_type) {
            return true;
        }
        i += 1;
    }
    false
}
