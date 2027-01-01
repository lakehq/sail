// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    AttributeId, ColumnReference, DataTypeId, Deferred, Expression, ExpressionId, ExpressionKind,
    Field, GetStructField, JoinCondition, LambdaId, LambdaParameter, Origin, PlanGraph, RelationId,
    RelationKind, RelationSchema, SelectItem, SortOrderExpression, SymbolId, UnresolvedColumn,
    WindowItem,
};
use sail_plan_core::rewrite::{
    ExpressionRewriter, ExpressionVisitor, WalkControl, rewrite_expression, walk_expression_unique,
};

use crate::analysis::command::push_analyzed_command_expressions;
use crate::analysis::helpers::rebuild_expression_with_mapped_children;
use crate::analysis::resolve_columns::expression::{
    build_extract_value_chain, find_visible_column_optional, is_null_or_map_data_type,
    is_unbound_project_metadata_field, resolve_struct_field_steps, symbol_equals_bytes,
};

#[derive(Clone, Copy)]
pub(crate) struct OuterBindContext<'a> {
    pub(crate) outer_schema: &'a RelationSchema,
    pub(crate) case_sensitive: bool,
    pub(crate) placeholder_null_type: DataTypeId,
}

#[expect(clippy::collapsible_if)]
fn has_duplicate_lambda_param_from(
    graph: &PlanGraph,
    params: &[LambdaParameter],
    sym_i: SymbolId,
    start: usize,
) -> bool {
    let mut j = start;
    while j < params.len() {
        if let Some(sym_j) = slice_last_symbol(params[j].name.as_slice()) {
            if graph.symbols().matches(sym_i, sym_j, false) {
                return true;
            }
        }
        j += 1;
    }
    false
}

#[expect(clippy::collapsible_if)]
fn lambda_has_duplicate_param_names(graph: &PlanGraph, params: &[LambdaParameter]) -> bool {
    let mut i = 0usize;
    while i < params.len() {
        if let Some(sym_i) = slice_last_symbol(params[i].name.as_slice()) {
            if has_duplicate_lambda_param_from(graph, params, sym_i, i + 1) {
                return true;
            }
        }
        i += 1;
    }
    false
}

#[expect(clippy::collapsible_if)]
pub(crate) fn validate_lambda_param_names(graph: &PlanGraph) -> PlanResult<()> {
    let expressions = graph.expressions();
    let mut e = 0usize;
    while e < expressions.len() {
        if let ExpressionKind::Lambda(lambda) = &expressions[e].kind {
            if lambda_has_duplicate_param_names(graph, lambda.parameters.as_slice()) {
                return Err(PlanError::AmbiguousColumn {
                    origin: expressions[e].origin,
                });
            }
        }
        e += 1;
    }
    Ok(())
}

pub(crate) fn bind_lambda_vars_in_graph(graph: &mut PlanGraph, case_sensitive: bool) {
    if !graph_has_lambda(graph) {
        return;
    }
    let roots = collect_all_root_expressions(graph);
    let mut scope = Vec::new();
    let mut active = vec![false; graph.expressions().len()];
    let mut stack = Vec::new();
    let mut i = 0;
    while i < roots.len() {
        stack.push((roots[i], 0, false));
        i += 1;
    }
    while let Some((expression_id, restore_len, is_exit)) = stack.pop() {
        let idx = expression_id.0 as usize;
        if is_exit {
            if idx < active.len() {
                active[idx] = false;
            }
            while scope.len() > restore_len {
                scope.pop();
            }
        } else if idx < active.len() && !active[idx] {
            active[idx] = true;
            let saved = scope.len();
            stack.push((expression_id, saved, true));
            step_bind_lambda_expr(graph, expression_id, case_sensitive, &mut scope, &mut stack);
        }
    }
}

pub(crate) fn graph_contains_subqueries(graph: &PlanGraph) -> bool {
    if has_reachable_lateral_join(graph) {
        return true;
    }
    has_reachable_subquery_expression(graph)
}

pub(crate) fn verify_no_unresolved_columns(graph: &PlanGraph) -> PlanResult<()> {
    let reachable = graph.reachable_analyzed_expressions();
    for (i, expression) in graph.expressions().iter().enumerate() {
        if i < reachable.len()
            && reachable[i]
            && matches!(
                expression.kind,
                ExpressionKind::Column(ColumnReference::Unresolved(_))
            )
        {
            return Err(PlanError::UnresolvedColumn {
                origin: expression.origin,
            });
        }
    }
    Ok(())
}

pub(crate) fn is_outer_index_sentinel(graph: &PlanGraph, qualifier: &[SymbolId]) -> bool {
    if qualifier.is_empty() {
        return false;
    }
    match graph.symbols().get(qualifier[0]) {
        Some(text) => text == "__sail_outer_index",
        None => false,
    }
}

pub(crate) fn bind_outer_refs_in_expr_list(
    graph: &mut PlanGraph,
    expressions: &[ExpressionId],
    context: OuterBindContext<'_>,
) -> PlanResult<()> {
    for &expression in expressions {
        bind_outer_refs_in_expression_subqueries(graph, expression, context)?;
    }
    Ok(())
}

pub(crate) fn bind_outer_refs_in_sort_orders(
    graph: &mut PlanGraph,
    orders: &[SortOrderExpression],
    context: OuterBindContext<'_>,
) -> PlanResult<()> {
    for order in orders {
        bind_outer_refs_in_expression_subqueries(graph, order.expression, context)?;
    }
    Ok(())
}

pub(crate) fn bind_outer_refs_in_window_items(
    graph: &mut PlanGraph,
    items: &[WindowItem],
    context: OuterBindContext<'_>,
) -> PlanResult<()> {
    for item in items {
        bind_outer_refs_in_expression_subqueries(graph, item.expression, context)?;
    }
    Ok(())
}

pub(crate) fn bind_outer_refs_in_project_items(
    graph: &mut PlanGraph,
    items: &[SelectItem],
    context: OuterBindContext<'_>,
) -> PlanResult<()> {
    for item in items {
        if let SelectItem::Expression { expression, .. } = item {
            bind_outer_refs_in_expression_subqueries(graph, *expression, context)?;
        }
    }
    Ok(())
}

pub(crate) fn bind_outer_refs_in_expression_subqueries(
    graph: &mut PlanGraph,
    root: ExpressionId,
    context: OuterBindContext<'_>,
) -> PlanResult<()> {
    let mut collector = OuterSubqueryCollector {
        subqueries: Vec::new(),
    };
    let _ = walk_expression_unique(graph, root, &mut collector);
    let subqueries = collector.subqueries;
    for subquery in subqueries {
        bind_outer_refs_in_relation_tree(graph, subquery, context)?;
    }
    Ok(())
}

pub(crate) fn bind_outer_refs_in_relation_tree(
    graph: &mut PlanGraph,
    root_relation: RelationId,
    context: OuterBindContext<'_>,
) -> PlanResult<()> {
    let has_local_input = subquery_has_local_input(graph, root_relation);
    let sub_context = SubqueryOuterContext {
        bind: context,
        has_local_input,
    };
    let mut relation_stack = vec![root_relation];
    let mut expression_stack = Vec::new();
    let mut visited_relations = Vec::new();
    let mut relation_visited = vec![false; graph.relations().len()];
    let mut expression_visited = vec![false; graph.expressions().len()];
    let mut has_outer_struct = false;
    while !relation_stack.is_empty() || !expression_stack.is_empty() {
        drain_subquery_relations(
            graph,
            &mut relation_stack,
            &mut expression_stack,
            &mut visited_relations,
            relation_visited.as_mut_slice(),
        );
        drain_subquery_expressions(
            graph,
            &mut relation_stack,
            &mut expression_stack,
            expression_visited.as_mut_slice(),
            sub_context,
            &mut has_outer_struct,
        )?;
    }
    if has_outer_struct {
        rewrite_outer_struct_in_relations(graph, visited_relations.as_slice(), sub_context)?;
    }
    Ok(())
}

#[derive(Clone, Copy)]
struct SubqueryOuterContext<'a> {
    bind: OuterBindContext<'a>,
    has_local_input: bool,
}

fn is_non_one_row_empty_child(graph: &PlanGraph, id: RelationId) -> bool {
    let Some(child) = graph.relation(id) else {
        return false;
    };
    match &child.kind {
        RelationKind::Empty(e) => !e.produce_one_row,
        _ => true,
    }
}

fn subquery_has_local_input(graph: &PlanGraph, root_relation: RelationId) -> bool {
    let mut stack = vec![root_relation];
    let mut visited = vec![false; graph.relations().len()];
    while let Some(relation_id) = stack.pop() {
        let idx = relation_id.0 as usize;
        if idx >= visited.len() || visited[idx] {
            continue;
        }
        visited[idx] = true;
        let Some(relation) = graph.relation(relation_id) else {
            continue;
        };
        match &relation.kind {
            RelationKind::Scan(_)
            | RelationKind::Range(_)
            | RelationKind::Values(_)
            | RelationKind::LocalRelation(_)
            | RelationKind::FragmentInput(_)
            | RelationKind::SharedCteRef(_) => return true,
            RelationKind::Filter(filter) => {
                if is_non_one_row_empty_child(graph, filter.input) {
                    return true;
                }
                stack.push(filter.input);
            }
            RelationKind::Empty(empty) if !empty.produce_one_row => return true,
            _ => relation.kind.push_inputs(&mut stack),
        }
    }
    false
}

enum LambdaBindAction {
    RewriteVar(SymbolId, LambdaId),
    RewriteStructPath(SymbolId, LambdaId, Vec<SymbolId>, Origin),
    EnterLambda(Vec<(SymbolId, LambdaId)>, ExpressionId),
    VisitChildren(Vec<ExpressionId>),
}

fn graph_has_lambda(graph: &PlanGraph) -> bool {
    let mut has_lambda = false;
    let expressions = graph.expressions();
    let mut e = 0;
    while e < expressions.len() {
        if matches!(expressions[e].kind, ExpressionKind::Lambda(_)) {
            has_lambda = true;
        }
        e += 1;
    }
    has_lambda
}

fn collect_all_root_expressions(graph: &PlanGraph) -> Vec<ExpressionId> {
    let mut roots = Vec::new();
    let reachable_commands = graph.reachable_commands();
    for (i, command) in graph.commands().iter().enumerate() {
        if i < reachable_commands.len() && reachable_commands[i] {
            push_analyzed_command_expressions(command, &mut roots);
        }
    }
    let relations = graph.relations();
    let mut r = 0;
    while r < relations.len() {
        relations[r].kind.push_root_expressions(&mut roots);
        r += 1;
    }
    roots
}

fn slice_last_symbol(symbols: &[SymbolId]) -> Option<SymbolId> {
    if symbols.is_empty() {
        None
    } else {
        Some(symbols[symbols.len() - 1])
    }
}

fn push_lambda_param(
    params: &mut Vec<(SymbolId, LambdaId)>,
    param_symbol: Option<SymbolId>,
    param_id: LambdaId,
) {
    if let Some(symbol) = param_symbol {
        params.push((symbol, param_id));
    }
}

fn classify_lambda_expr(
    graph: &PlanGraph,
    expression_id: ExpressionId,
    scope: &[(SymbolId, LambdaId)],
    case_sensitive: bool,
) -> LambdaBindAction {
    let Some(expression) = graph.expression(expression_id) else {
        return LambdaBindAction::VisitChildren(Vec::new());
    };
    let expression_origin = expression.origin;
    match &expression.kind {
        ExpressionKind::Lambda(lambda) => {
            let mut params = Vec::new();
            let mut p = 0;
            while p < lambda.parameters.len() {
                let param_symbol = slice_last_symbol(lambda.parameters[p].name.as_slice());
                let param_id = lambda.parameters[p].id;
                push_lambda_param(&mut params, param_symbol, param_id);
                p += 1;
            }
            LambdaBindAction::EnterLambda(params, lambda.body)
        }
        ExpressionKind::Column(ColumnReference::Unresolved(unresolved)) => {
            if scope.is_empty() {
                LambdaBindAction::VisitChildren(Vec::new())
            } else if unresolved.qualifier.is_empty() {
                if let Some(lambda_id) =
                    find_lambda_param(graph, scope, unresolved.name, case_sensitive)
                {
                    LambdaBindAction::RewriteVar(unresolved.name, lambda_id)
                } else {
                    LambdaBindAction::VisitChildren(Vec::new())
                }
            } else if let Some(&head) = unresolved.qualifier.first()
                && let Some(lambda_id) = find_lambda_param(graph, scope, head, case_sensitive)
            {
                let mut fields = Vec::with_capacity(unresolved.qualifier.len());
                let mut q = 1;
                while q < unresolved.qualifier.len() {
                    fields.push(unresolved.qualifier[q]);
                    q += 1;
                }
                fields.push(unresolved.name);
                LambdaBindAction::RewriteStructPath(head, lambda_id, fields, expression_origin)
            } else {
                LambdaBindAction::VisitChildren(Vec::new())
            }
        }
        ExpressionKind::LambdaVariable { name, id: None } => {
            if !scope.is_empty()
                && let Some(&symbol) = name.last()
                && let Some(lambda_id) = find_lambda_param(graph, scope, symbol, case_sensitive)
            {
                LambdaBindAction::RewriteVar(symbol, lambda_id)
            } else {
                LambdaBindAction::VisitChildren(Vec::new())
            }
        }
        _ => {
            let mut children = Vec::new();
            expression.push_children(&mut children);
            LambdaBindAction::VisitChildren(children)
        }
    }
}

fn step_bind_lambda_expr(
    graph: &mut PlanGraph,
    expression_id: ExpressionId,
    case_sensitive: bool,
    scope: &mut Vec<(SymbolId, LambdaId)>,
    stack: &mut Vec<(ExpressionId, usize, bool)>,
) {
    match classify_lambda_expr(graph, expression_id, scope.as_slice(), case_sensitive) {
        LambdaBindAction::RewriteVar(symbol, lambda_id) => {
            if let Some(slot) = graph.expression_mut(expression_id) {
                slot.kind = ExpressionKind::LambdaVariable {
                    name: vec![symbol],
                    id: Some(lambda_id),
                };
            }
        }
        LambdaBindAction::RewriteStructPath(head, lambda_id, fields, _expression_origin) => {
            rewrite_lambda_struct_path(graph, expression_id, head, lambda_id, fields.as_slice());
        }
        LambdaBindAction::EnterLambda(params, body) => {
            let saved = scope.len();
            let mut p = 0;
            while p < params.len() {
                scope.push(params[p]);
                p += 1;
            }
            stack.push((body, saved, false));
        }
        LambdaBindAction::VisitChildren(children) => {
            let current_len = scope.len();
            let mut c = 0;
            while c < children.len() {
                stack.push((children[c], current_len, false));
                c += 1;
            }
        }
    }
}

fn rewrite_lambda_struct_path(
    graph: &mut PlanGraph,
    expression_id: ExpressionId,
    head: SymbolId,
    lambda_id: LambdaId,
    fields: &[SymbolId],
) {
    let mut full_path = Vec::with_capacity(fields.len() + 1);
    full_path.push(head);
    let mut f = 0;
    while f < fields.len() {
        full_path.push(fields[f]);
        f += 1;
    }
    if let Some(slot) = graph.expression_mut(expression_id) {
        slot.kind = ExpressionKind::LambdaVariable {
            name: full_path,
            id: Some(lambda_id),
        };
    }
}

fn find_lambda_param(
    graph: &PlanGraph,
    scope: &[(SymbolId, LambdaId)],
    name: SymbolId,
    case_sensitive: bool,
) -> Option<LambdaId> {
    let mut i = scope.len();
    let mut found = None;
    while i > 0 && found.is_none() {
        i -= 1;
        let (param_symbol, param_id) = scope[i];
        if graph.symbols().matches(param_symbol, name, case_sensitive) {
            found = Some(param_id);
        }
    }
    found
}

fn has_reachable_lateral_join(graph: &PlanGraph) -> bool {
    let reachable_relations = graph.reachable_relations();
    let relations = graph.relations();
    let mut found = false;
    let mut i = 0;
    while i < relations.len() && !found {
        if i < reachable_relations.len()
            && reachable_relations[i]
            && matches!(relations[i].kind, RelationKind::LateralJoin(_))
        {
            found = true;
        }
        i += 1;
    }
    found
}

fn has_reachable_subquery_expression(graph: &PlanGraph) -> bool {
    let reachable_expressions = graph.reachable_analyzed_expressions();
    let expressions = graph.expressions();
    let mut found = false;
    let mut i = 0;
    while i < expressions.len() && !found {
        if i < reachable_expressions.len()
            && reachable_expressions[i]
            && matches!(
                expressions[i].kind,
                ExpressionKind::ScalarSubquery { .. }
                    | ExpressionKind::Exists { .. }
                    | ExpressionKind::InSubquery { .. }
            )
        {
            found = true;
        }
        i += 1;
    }
    found
}

struct OuterSubqueryCollector {
    subqueries: Vec<RelationId>,
}

impl ExpressionVisitor for OuterSubqueryCollector {
    fn visit(
        &mut self,
        _graph: &PlanGraph,
        _id: ExpressionId,
        expression: &Expression,
    ) -> PlanResult<WalkControl> {
        match expression.kind {
            ExpressionKind::ScalarSubquery { subquery }
            | ExpressionKind::Exists { subquery, .. }
            | ExpressionKind::InSubquery { subquery, .. } => {
                self.subqueries.push(subquery);
            }
            _ => {}
        }
        Ok(WalkControl::Continue)
    }
}

fn drain_subquery_relations(
    graph: &PlanGraph,
    relation_stack: &mut Vec<RelationId>,
    expression_stack: &mut Vec<ExpressionId>,
    visited_relations: &mut Vec<RelationId>,
    relation_visited: &mut [bool],
) {
    while let Some(relation_id) = relation_stack.pop() {
        let idx = relation_id.0 as usize;
        if idx >= relation_visited.len() || relation_visited[idx] {
            continue;
        }
        relation_visited[idx] = true;
        visited_relations.push(relation_id);
        if let Some(relation) = graph.relation(relation_id) {
            relation.kind.push_inputs(relation_stack);
            relation.kind.push_root_expressions(expression_stack);
        }
    }
}

fn inspect_subquery_expression(
    graph: &PlanGraph,
    expression_id: ExpressionId,
    relation_stack: &mut Vec<RelationId>,
    expression_stack: &mut Vec<ExpressionId>,
) -> Option<(Vec<SymbolId>, SymbolId, Option<i64>, Origin)> {
    let expression = graph.expression(expression_id)?;
    match &expression.kind {
        ExpressionKind::Column(ColumnReference::Unresolved(unresolved)) => Some((
            unresolved.qualifier.clone(),
            unresolved.name,
            unresolved.plan_id,
            expression.origin,
        )),
        ExpressionKind::ScalarSubquery { subquery }
        | ExpressionKind::Exists { subquery, .. }
        | ExpressionKind::InSubquery { subquery, .. } => {
            relation_stack.push(*subquery);
            expression.push_children(expression_stack);
            None
        }
        _ => {
            expression.push_children(expression_stack);
            None
        }
    }
}

fn copy_symbol_suffix(qualifier: &[SymbolId], start_next: usize, leaf: SymbolId) -> Vec<SymbolId> {
    let mut path = Vec::with_capacity(qualifier.len() - start_next + 1);
    let mut j = start_next;
    while j < qualifier.len() {
        path.push(qualifier[j]);
        j += 1;
    }
    path.push(leaf);
    path
}

type OuterStructPath = (AttributeId, OuterStructSteps);

enum OuterStructSteps {
    StructFields(Vec<(u32, SymbolId)>),
    ExtractPath(Vec<SymbolId>),
}

fn find_outer_column_preferring_visible(
    graph: &PlanGraph,
    outer_schema: &RelationSchema,
    name: SymbolId,
    case_sensitive: bool,
    has_local_input: bool,
    origin: Origin,
) -> PlanResult<Option<AttributeId>> {
    if let Some(attribute_id) =
        find_visible_column_optional(graph, outer_schema, name, case_sensitive, origin)?
    {
        return Ok(Some(attribute_id));
    }
    let mut found: Option<AttributeId> = None;
    for attribute in &outer_schema.attributes {
        if !has_local_input && is_unbound_project_metadata_field(graph, &attribute.field) {
            continue;
        }
        if graph
            .symbols()
            .matches(attribute.field.name, name, case_sensitive)
        {
            if found.is_some() {
                return Err(PlanError::AmbiguousColumn { origin });
            }
            found = Some(attribute.id);
        }
    }
    Ok(found)
}

fn try_outer_struct_path_at(
    graph: &mut PlanGraph,
    qualifier: &[SymbolId],
    start: usize,
    leaf: SymbolId,
    context: SubqueryOuterContext<'_>,
    origin: Origin,
) -> PlanResult<Option<OuterStructPath>> {
    let root_name = qualifier[start];
    let Some(root_attribute_id) = find_outer_column_preferring_visible(
        graph,
        context.bind.outer_schema,
        root_name,
        context.bind.case_sensitive,
        context.has_local_input,
        origin,
    )?
    else {
        return Ok(None);
    };
    let Some(root_attribute) = context.bind.outer_schema.find_attribute(root_attribute_id) else {
        return Ok(None);
    };
    let root_type = root_attribute.field.data_type;
    let path = copy_symbol_suffix(qualifier, start + 1, leaf);
    if let Some(steps) = resolve_struct_field_steps(
        graph,
        root_type,
        path.as_slice(),
        context.bind.case_sensitive,
    ) {
        return Ok(Some((
            root_attribute_id,
            OuterStructSteps::StructFields(steps),
        )));
    }
    if is_null_or_map_data_type(graph, root_type) {
        return Ok(Some((
            root_attribute_id,
            OuterStructSteps::ExtractPath(path),
        )));
    }
    Ok(None)
}

fn find_outer_struct_path_steps(
    graph: &mut PlanGraph,
    qualifier: &[SymbolId],
    leaf: SymbolId,
    context: SubqueryOuterContext<'_>,
    origin: Origin,
) -> PlanResult<Option<OuterStructPath>> {
    if qualifier.is_empty() {
        return Ok(None);
    }
    let mut start = 0usize;
    let mut found = None;
    while start < qualifier.len() && found.is_none() {
        found = try_outer_struct_path_at(graph, qualifier, start, leaf, context, origin)?;
        start += 1;
    }
    Ok(found)
}

fn try_sentinel_outer_struct_path(
    graph: &PlanGraph,
    unresolved: &UnresolvedColumn,
    outer_schema: &RelationSchema,
    case_sensitive: bool,
) -> Option<OuterStructPath> {
    if unresolved.qualifier.is_empty()
        || !symbol_equals_bytes(graph, unresolved.qualifier[0], b"__sail_outer_index")
    {
        return None;
    }
    let idx_i64 = unresolved.plan_id?;
    if idx_i64 < 0 {
        return None;
    }
    let idx = idx_i64 as usize;
    if idx >= outer_schema.attributes.len() {
        return None;
    }
    let root_attr = &outer_schema.attributes[idx];
    let path = copy_symbol_suffix(unresolved.qualifier.as_slice(), 1, unresolved.name);
    let root_type = root_attr.field.data_type;
    if let Some(steps) =
        resolve_struct_field_steps(graph, root_type, path.as_slice(), case_sensitive)
    {
        return Some((root_attr.id, OuterStructSteps::StructFields(steps)));
    }
    if is_null_or_map_data_type(graph, root_type) {
        return Some((root_attr.id, OuterStructSteps::ExtractPath(path)));
    }
    None
}

struct OuterStructRefRewriter<'a> {
    context: SubqueryOuterContext<'a>,
}

impl ExpressionRewriter for OuterStructRefRewriter<'_> {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        _id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        if let Some(unresolved) = expression.kind.as_unresolved_column()
            && !unresolved.qualifier.is_empty()
        {
            if let Some((root_attribute_id, steps)) = try_sentinel_outer_struct_path(
                graph,
                unresolved,
                self.context.bind.outer_schema,
                self.context.bind.case_sensitive,
            ) {
                return build_outer_struct_chain(
                    graph,
                    root_attribute_id,
                    steps,
                    self.context.bind,
                    origin,
                );
            }
            if let Some((root_attribute_id, steps)) = find_outer_struct_path_steps(
                graph,
                unresolved.qualifier.as_slice(),
                unresolved.name,
                self.context,
                origin,
            )? {
                return build_outer_struct_chain(
                    graph,
                    root_attribute_id,
                    steps,
                    self.context.bind,
                    origin,
                );
            }
        }
        rebuild_expression_with_mapped_children(graph, expression.kind, mapped, origin)
    }
}

fn build_outer_struct_chain(
    graph: &mut PlanGraph,
    root_attribute_id: AttributeId,
    steps: OuterStructSteps,
    context: OuterBindContext<'_>,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let root_field = find_outer_attribute_field(
        context.outer_schema,
        root_attribute_id,
        context.placeholder_null_type,
    );
    let mut current = graph.add_expression(Expression {
        kind: ExpressionKind::OuterReference {
            attribute: root_attribute_id,
        },
        field: match root_field {
            Some(field) => Deferred::Ready(field),
            None => Deferred::pending(),
        },
        properties: Deferred::pending(),
        origin,
    })?;
    match steps {
        OuterStructSteps::StructFields(field_steps) => {
            for (idx, field_name) in field_steps {
                current = graph.add_expression(Expression::new(
                    ExpressionKind::GetStructField(GetStructField {
                        expression: current,
                        field_index: idx,
                        field_name,
                    }),
                    origin,
                ))?;
            }
            Ok(current)
        }
        OuterStructSteps::ExtractPath(path) => {
            build_extract_value_chain(graph, current, path.as_slice(), origin)
        }
    }
}

fn rewrite_outer_struct_expr(
    graph: &mut PlanGraph,
    expression_id: ExpressionId,
    context: SubqueryOuterContext<'_>,
) -> PlanResult<ExpressionId> {
    let mut rewriter = OuterStructRefRewriter { context };
    rewrite_expression(graph, expression_id, false, &mut rewriter)
}

fn rewrite_outer_struct_expr_list(
    graph: &mut PlanGraph,
    expressions: &mut [ExpressionId],
    context: SubqueryOuterContext<'_>,
) -> PlanResult<()> {
    let mut i = 0usize;
    while i < expressions.len() {
        expressions[i] = rewrite_outer_struct_expr(graph, expressions[i], context)?;
        i += 1;
    }
    Ok(())
}

fn rewrite_outer_struct_select_items(
    graph: &mut PlanGraph,
    items: &mut [SelectItem],
    context: SubqueryOuterContext<'_>,
) -> PlanResult<()> {
    let mut i = 0usize;
    while i < items.len() {
        if let SelectItem::Expression { expression, .. } = &mut items[i] {
            *expression = rewrite_outer_struct_expr(graph, *expression, context)?;
        }
        i += 1;
    }
    Ok(())
}

fn rewrite_outer_struct_join_condition(
    graph: &mut PlanGraph,
    condition: &mut JoinCondition,
    context: SubqueryOuterContext<'_>,
) -> PlanResult<()> {
    let mut i = 0usize;
    while i < condition.equi_keys.len() {
        condition.equi_keys[i].left =
            rewrite_outer_struct_expr(graph, condition.equi_keys[i].left, context)?;
        condition.equi_keys[i].right =
            rewrite_outer_struct_expr(graph, condition.equi_keys[i].right, context)?;
        i += 1;
    }
    if let Some(predicate) = condition.filter {
        condition.filter = Some(rewrite_outer_struct_expr(graph, predicate, context)?);
    }
    Ok(())
}

fn rewrite_outer_struct_sort_orders(
    graph: &mut PlanGraph,
    orders: &mut [SortOrderExpression],
    context: SubqueryOuterContext<'_>,
) -> PlanResult<()> {
    let mut i = 0usize;
    while i < orders.len() {
        orders[i].expression = rewrite_outer_struct_expr(graph, orders[i].expression, context)?;
        i += 1;
    }
    Ok(())
}

fn rewrite_outer_struct_window_items(
    graph: &mut PlanGraph,
    items: &mut [WindowItem],
    context: SubqueryOuterContext<'_>,
) -> PlanResult<()> {
    let mut i = 0usize;
    while i < items.len() {
        items[i].expression = rewrite_outer_struct_expr(graph, items[i].expression, context)?;
        i += 1;
    }
    Ok(())
}

fn rewrite_outer_struct_kind(
    graph: &mut PlanGraph,
    kind: &mut RelationKind,
    context: SubqueryOuterContext<'_>,
) -> PlanResult<bool> {
    match kind {
        RelationKind::Filter(filter) => {
            filter.predicate = rewrite_outer_struct_expr(graph, filter.predicate, context)?;
            Ok(true)
        }
        RelationKind::Project(project) => {
            rewrite_outer_struct_select_items(graph, project.items.as_mut_slice(), context)?;
            Ok(true)
        }
        RelationKind::Join(join) => {
            if let Deferred::Ready(condition) = &mut join.condition {
                rewrite_outer_struct_join_condition(graph, condition, context)?;
                Ok(true)
            } else {
                Ok(false)
            }
        }
        RelationKind::Aggregate(aggregate) => {
            rewrite_outer_struct_expr_list(graph, aggregate.grouping.as_mut_slice(), context)?;
            rewrite_outer_struct_expr_list(graph, aggregate.aggregates.as_mut_slice(), context)?;
            Ok(true)
        }
        RelationKind::Sort(sort) => {
            rewrite_outer_struct_sort_orders(graph, sort.order.as_mut_slice(), context)?;
            Ok(true)
        }
        RelationKind::Window(window) => {
            rewrite_outer_struct_window_items(graph, window.items.as_mut_slice(), context)?;
            Ok(true)
        }
        _ => Ok(false),
    }
}

fn rewrite_outer_struct_in_relation(
    graph: &mut PlanGraph,
    relation_id: RelationId,
    context: SubqueryOuterContext<'_>,
) -> PlanResult<()> {
    let Some(relation) = graph.relation(relation_id) else {
        return Ok(());
    };
    let mut kind = relation.kind.clone();
    let changed = rewrite_outer_struct_kind(graph, &mut kind, context)?;
    if changed && let Some(relation_mut) = graph.relation_mut(relation_id) {
        relation_mut.kind = kind;
    }
    Ok(())
}

fn bind_expression_to_outer_attribute(
    graph: &mut PlanGraph,
    expression_id: ExpressionId,
    attribute_id: AttributeId,
    context: OuterBindContext<'_>,
) {
    let field_opt = find_outer_attribute_field(
        context.outer_schema,
        attribute_id,
        context.placeholder_null_type,
    );
    if let Some(slot) = graph.expression_mut(expression_id) {
        slot.kind = ExpressionKind::OuterReference {
            attribute: attribute_id,
        };
        if let Some(field) = field_opt {
            slot.field = Deferred::Ready(field);
        }
    }
}

fn has_outer_struct_path(
    graph: &mut PlanGraph,
    qualifier: &[SymbolId],
    column_name: SymbolId,
    context: SubqueryOuterContext<'_>,
    origin: Origin,
) -> PlanResult<bool> {
    if qualifier.is_empty() {
        return Ok(false);
    }
    Ok(find_outer_struct_path_steps(graph, qualifier, column_name, context, origin)?.is_some())
}

fn bind_unresolved_subquery_expression(
    graph: &mut PlanGraph,
    expression_id: ExpressionId,
    qualifier: &[SymbolId],
    column_name: SymbolId,
    plan_id: Option<i64>,
    origin: Origin,
    context: SubqueryOuterContext<'_>,
    has_outer_struct: &mut bool,
) -> PlanResult<()> {
    if !qualifier.is_empty()
        && symbol_equals_bytes(graph, qualifier[0], b"__sail_outer_index")
        && let Some(idx_i64) = plan_id
        && idx_i64 >= 0
    {
        let idx = idx_i64 as usize;
        if idx < context.bind.outer_schema.attributes.len() {
            if qualifier.len() == 1
                && graph.symbols().matches(
                    context.bind.outer_schema.attributes[idx].field.name,
                    column_name,
                    context.bind.case_sensitive,
                )
            {
                let attribute_id = context.bind.outer_schema.attributes[idx].id;
                bind_expression_to_outer_attribute(
                    graph,
                    expression_id,
                    attribute_id,
                    context.bind,
                );
                return Ok(());
            }
            *has_outer_struct = true;
            return Ok(());
        }
    }
    if has_outer_struct_path(graph, qualifier, column_name, context, origin)? {
        *has_outer_struct = true;
        return Ok(());
    }
    if let Some(attribute_id) = find_outer_column_preferring_visible(
        graph,
        context.bind.outer_schema,
        column_name,
        context.bind.case_sensitive,
        context.has_local_input,
        origin,
    )? {
        bind_expression_to_outer_attribute(graph, expression_id, attribute_id, context.bind);
    }
    Ok(())
}

fn drain_subquery_expressions(
    graph: &mut PlanGraph,
    relation_stack: &mut Vec<RelationId>,
    expression_stack: &mut Vec<ExpressionId>,
    expression_visited: &mut [bool],
    context: SubqueryOuterContext<'_>,
    has_outer_struct: &mut bool,
) -> PlanResult<()> {
    while let Some(expression_id) = expression_stack.pop() {
        let idx = expression_id.0 as usize;
        let skip = idx >= expression_visited.len() || expression_visited[idx];
        if skip {
            continue;
        }
        expression_visited[idx] = true;
        let unresolved_opt =
            inspect_subquery_expression(graph, expression_id, relation_stack, expression_stack);
        if let Some((qualifier, column_name, plan_id, origin)) = unresolved_opt {
            bind_unresolved_subquery_expression(
                graph,
                expression_id,
                qualifier.as_slice(),
                column_name,
                plan_id,
                origin,
                context,
                has_outer_struct,
            )?;
        }
    }
    Ok(())
}

fn rewrite_outer_struct_in_relations(
    graph: &mut PlanGraph,
    visited_relations: &[RelationId],
    context: SubqueryOuterContext<'_>,
) -> PlanResult<()> {
    let mut i = 0usize;
    while i < visited_relations.len() {
        rewrite_outer_struct_in_relation(graph, visited_relations[i], context)?;
        i += 1;
    }
    Ok(())
}

fn find_outer_attribute_field(
    outer_schema: &RelationSchema,
    attribute_id: AttributeId,
    placeholder_null_type: DataTypeId,
) -> Option<Field> {
    let attribute = outer_schema.find_attribute(attribute_id)?;
    if attribute.field.data_type == placeholder_null_type {
        None
    } else {
        Some(attribute.field.clone())
    }
}
