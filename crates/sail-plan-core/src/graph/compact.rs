// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use crate::error::{PlanError, PlanResult};
use crate::graph::command::{
    Command, CommandKind, DmlAssignment, DmlCommand, MergeActionKind, MergeClause, ScopedDmlExpr,
};
use crate::graph::deferred::Deferred;
use crate::graph::expression::{
    AliasSyntax, BetweenSyntax, CaseExpression, CastExpression, Expression, ExpressionKind,
    FunctionCall, FunctionSyntax, GetStructField, GroupingSetExpr, InListExpression,
    LambdaExpression, LikeExpression, MultiAliasSyntax, SelectItem, SortOrderExpr, UpdateFields,
    WildcardOptions, WildcardReplaceColumn, WindowExpression, WindowFrame, WindowFrameBoundary,
    WindowSpec,
};
use crate::graph::id::{CommandId, ExpressionId, RelationId, SnapshotId, SourceId};
use crate::graph::origin::Origin;
use crate::graph::relation::{
    Aggregate, Distinct, ExchangeDistribution, ExchangeRead, ExchangeWrite, Filter, Generate, Hint,
    Join, JoinCondition, JoinCriteriaSyntax, JoinKeyPair, LateralJoin, Limit, MonotonicId,
    NamedWindows, PivotSyntax, PivotValueSyntax, PlanIdScope, Project, PushedFilter, Relation,
    RelationExtension, RelationKind, Repartition, RepartitionKind, Sample, Scan, ScanRead,
    SchemaPivot, SeededRandom, SetOperation, SnapshotSelector, Sort, SourceSyntax,
    SparkPartitionId, SubqueryAlias, SurfaceRelationOp, TableSampleMethod, Tail, UnpivotSyntax,
    UnpivotValueSyntax, Values, WindowItem, WindowRelation, WithCtes, WithParameters,
    WithRelations,
};
use crate::graph::{PlanGraph, PlanRoot};
use crate::rewrite::{remap_call_arguments, require_mapped_expression, require_mapped_relation};

impl PlanGraph {
    /// Marks relations reachable from the graph root, including subquery and command inputs.
    pub fn reachable_relations(&self) -> Vec<bool> {
        let mut reachable_rel = vec![false; self.relations.len()];
        let mut reachable_expr = vec![false; self.expressions.len()];
        let mut rel_stack = Vec::new();
        let mut expr_stack = Vec::new();
        match self.root {
            PlanRoot::Relation(relation_id) => rel_stack.push(relation_id),
            PlanRoot::Command(command_id) => {
                if let Some(command) = self.command(command_id) {
                    command.push_input_relations(&mut rel_stack);
                    command.push_expressions(&mut expr_stack);
                }
            }
        }
        while !rel_stack.is_empty() || !expr_stack.is_empty() {
            while let Some(relation_id) = rel_stack.pop() {
                let index = relation_id.0 as usize;
                if index < reachable_rel.len() && !reachable_rel[index] {
                    reachable_rel[index] = true;
                    if let Some(relation) = self.relation(relation_id) {
                        relation.kind.push_inputs(&mut rel_stack);
                        relation.kind.push_root_expressions(&mut expr_stack);
                    }
                }
            }
            while let Some(expression_id) = expr_stack.pop() {
                let index = expression_id.0 as usize;
                if index < reachable_expr.len() && !reachable_expr[index] {
                    reachable_expr[index] = true;
                    if let Some(expression) = self.expression(expression_id) {
                        expression.push_children(&mut expr_stack);
                        expression.push_subquery_relations(&mut rel_stack);
                    }
                }
            }
        }
        reachable_rel
    }

    /// Marks expressions reachable from the reachable relations (including pushed filters, routing
    /// keys, and expressions inside subqueries).
    pub fn reachable_expressions(&self) -> Vec<bool> {
        let reachable_relations = self.reachable_relations();
        let mut reachable_expressions = vec![false; self.expressions.len()];
        let mut stack = Vec::new();
        if let PlanRoot::Command(command_id) = self.root
            && let Some(command) = self.command(command_id)
        {
            command.push_expressions(&mut stack);
        }
        for (i, relation) in self.relations.iter().enumerate() {
            if i < reachable_relations.len() && reachable_relations[i] {
                relation.kind.push_root_expressions(&mut stack);
            }
        }
        while let Some(expression_id) = stack.pop() {
            let index = expression_id.0 as usize;
            if index < reachable_expressions.len() && !reachable_expressions[index] {
                reachable_expressions[index] = true;
                if let Some(expression) = self.expression(expression_id) {
                    expression.push_children(&mut stack);
                }
            }
        }
        reachable_expressions
    }

    /// Compacts the graph from its root, dropping unreachable relations and expressions while
    /// preserving all reachable indices, schemas, resources, and contracts.
    pub fn compact(&self) -> PlanResult<PlanGraph> {
        if !self.is_valid_storage() {
            return Err(PlanError::InvalidStorage {
                origin: Origin::none(),
            });
        }
        let reachable_relations = self.reachable_relations();
        let reachable_expressions = self.reachable_expressions();

        let (relation_map, next_rel) = build_relation_index_map(reachable_relations.as_slice());
        let (expression_map, next_expr) =
            build_expression_index_map(reachable_expressions.as_slice());

        let expressions = compact_expressions_slice(
            self.expressions.as_slice(),
            reachable_expressions.as_slice(),
            expression_map.as_slice(),
            relation_map.as_slice(),
            next_expr as usize,
        )?;
        let relations = compact_relations_slice(
            self.relations.as_slice(),
            reachable_relations.as_slice(),
            relation_map.as_slice(),
            expression_map.as_slice(),
            next_rel as usize,
        )?;

        let mut commands = Vec::new();
        let root = match self.root {
            PlanRoot::Relation(relation_id) => {
                let mapped =
                    require_mapped_relation(relation_map.as_slice(), relation_id, Origin::none())?;
                PlanRoot::Relation(mapped)
            }
            PlanRoot::Command(command_id) => {
                let Some(command) = self.command(command_id) else {
                    return Err(PlanError::InvalidStorage {
                        origin: Origin::none(),
                    });
                };
                let kind = match &command.kind {
                    CommandKind::Noop => CommandKind::Noop,
                    CommandKind::Explain {
                        target: PlanRoot::Relation(relation_id),
                    } => {
                        let mapped = require_mapped_relation(
                            relation_map.as_slice(),
                            *relation_id,
                            Origin::none(),
                        )?;
                        CommandKind::Explain {
                            target: PlanRoot::Relation(mapped),
                        }
                    }
                    CommandKind::Explain {
                        target: PlanRoot::Command(_),
                    } => {
                        return Err(PlanError::NotImplemented {
                            origin: command.origin,
                        });
                    }
                    CommandKind::ShowString {
                        input,
                        num_rows,
                        truncate,
                        vertical,
                    } => CommandKind::ShowString {
                        input: require_mapped_relation(
                            relation_map.as_slice(),
                            *input,
                            Origin::none(),
                        )?,
                        num_rows: *num_rows,
                        truncate: *truncate,
                        vertical: *vertical,
                    },
                    CommandKind::HtmlString {
                        input,
                        num_rows,
                        truncate,
                    } => CommandKind::HtmlString {
                        input: require_mapped_relation(
                            relation_map.as_slice(),
                            *input,
                            Origin::none(),
                        )?,
                        num_rows: *num_rows,
                        truncate: *truncate,
                    },
                    CommandKind::Action {
                        site,
                        kind,
                        payload_id,
                        inputs,
                        declared_effect,
                    } => CommandKind::Action {
                        site: *site,
                        kind: *kind,
                        payload_id: *payload_id,
                        inputs: remap_relation_list(inputs.as_slice(), relation_map.as_slice())?,
                        declared_effect: *declared_effect,
                    },
                    CommandKind::Dml(dml) => CommandKind::Dml(remap_dml_command(
                        dml,
                        relation_map.as_slice(),
                        expression_map.as_slice(),
                        command.origin,
                    )?),
                };
                commands.push(Command {
                    kind,
                    schema: command.schema.clone(),
                    effect: command.effect,
                    placement: command.placement,
                    requires_driver_handle: command.requires_driver_handle,
                    origin: command.origin,
                });
                PlanRoot::Command(CommandId(0))
            }
        };

        Ok(PlanGraph {
            root,
            context: self.context.clone(),
            symbols: self.symbols.clone(),
            data_types: self.data_types.clone(),
            values: self.values.clone(),
            expressions,
            relations,
            commands,
            resources: self.resources.clone(),
            next_attribute_id: self.next_attribute_id,
            next_site_id: self.next_site_id,
        })
    }

    /// Replaces each `(old_expr, new_expr)` pair across the entire graph while preserving strict
    /// topological expression rank, and compacts the resulting graph.
    pub fn replace_expressions(
        &self,
        replacements: &[(ExpressionId, ExpressionId)],
    ) -> PlanResult<Self> {
        if replacements.is_empty() {
            return Ok(self.clone());
        }
        let expr_count = self.expressions.len();
        let (emit_order, mut expr_map) =
            compute_replaced_expr_order(self.expressions.as_slice(), replacements);
        apply_replacement_aliases(replacements, expr_map.as_mut_slice());
        let rel_map = build_identity_relation_map(self.relations.len());
        let expressions = emit_ordered_expressions(
            self.expressions.as_slice(),
            emit_order.as_slice(),
            expr_map.as_slice(),
            rel_map.as_slice(),
        )?;
        let relations = remap_all_relations(
            self.relations.as_slice(),
            expr_map.as_slice(),
            rel_map.as_slice(),
        )?;
        let commands = remap_all_commands(
            self.commands.as_slice(),
            rel_map.as_slice(),
            expr_map.as_slice(),
        )?;
        let rebuilt = PlanGraph {
            root: self.root,
            context: self.context.clone(),
            symbols: self.symbols.clone(),
            data_types: self.data_types.clone(),
            values: self.values.clone(),
            expressions,
            relations,
            commands,
            resources: self.resources.clone(),
            next_attribute_id: self.next_attribute_id,
            next_site_id: self.next_site_id,
        };
        if expr_count > 0 {
            rebuilt.compact()
        } else {
            Ok(rebuilt)
        }
    }
}

fn find_expr_replacement(
    replacements: &[(ExpressionId, ExpressionId)],
    id: ExpressionId,
) -> Option<ExpressionId> {
    let mut i = 0usize;
    while i < replacements.len() {
        if replacements[i].0 == id {
            return Some(replacements[i].1);
        }
        i += 1;
    }
    None
}

fn resolve_expr_target(
    replacements: &[(ExpressionId, ExpressionId)],
    mut id: ExpressionId,
) -> ExpressionId {
    let mut hops = 0usize;
    let max_hops = replacements.len();
    let mut done = false;
    while hops < max_hops && !done {
        hops += 1;
        match find_expr_replacement(replacements, id) {
            Some(next) => id = next,
            None => done = true,
        }
    }
    id
}

fn compute_replaced_expr_order(
    expressions: &[Expression],
    replacements: &[(ExpressionId, ExpressionId)],
) -> (Vec<ExpressionId>, Vec<Option<ExpressionId>>) {
    let count = expressions.len();
    let mut state = vec![0u8; count];
    let mut emit_order = Vec::with_capacity(count);
    let mut expr_map = vec![None; count];
    let mut i = 0usize;
    while i < count {
        let id = resolve_expr_target(replacements, ExpressionId(i as u32));
        visit_expr_postorder(
            expressions,
            replacements,
            id,
            state.as_mut_slice(),
            &mut emit_order,
            expr_map.as_mut_slice(),
        );
        i += 1;
    }
    (emit_order, expr_map)
}

fn visit_expr_postorder(
    expressions: &[Expression],
    replacements: &[(ExpressionId, ExpressionId)],
    start: ExpressionId,
    state: &mut [u8],
    emit_order: &mut Vec<ExpressionId>,
    expr_map: &mut [Option<ExpressionId>],
) {
    let start_idx = start.0 as usize;
    if start_idx >= state.len() || state[start_idx] != 0 {
        return;
    }
    let mut stack: Vec<(ExpressionId, bool)> = Vec::new();
    stack.push((start, false));
    while let Some((id, expanded)) = stack.pop() {
        step_visit_expr_postorder(
            expressions,
            replacements,
            id,
            expanded,
            state,
            emit_order,
            expr_map,
            &mut stack,
        );
    }
}

fn step_visit_expr_postorder(
    expressions: &[Expression],
    replacements: &[(ExpressionId, ExpressionId)],
    id: ExpressionId,
    expanded: bool,
    state: &mut [u8],
    emit_order: &mut Vec<ExpressionId>,
    expr_map: &mut [Option<ExpressionId>],
    stack: &mut Vec<(ExpressionId, bool)>,
) {
    let idx = id.0 as usize;
    if idx >= state.len() {
        return;
    }
    if expanded {
        if state[idx] != 2 {
            state[idx] = 2;
            let new_id = ExpressionId(emit_order.len() as u32);
            emit_order.push(id);
            expr_map[idx] = Some(new_id);
        }
    } else if state[idx] == 0 {
        state[idx] = 1;
        stack.push((id, true));
        let mut children = Vec::new();
        expressions[idx].push_children(&mut children);
        push_unresolved_expr_children(children.as_slice(), replacements, state, stack);
    }
}

fn push_unresolved_expr_children(
    children: &[ExpressionId],
    replacements: &[(ExpressionId, ExpressionId)],
    state: &[u8],
    stack: &mut Vec<(ExpressionId, bool)>,
) {
    let mut i = children.len();
    while i > 0 {
        i -= 1;
        let child = resolve_expr_target(replacements, children[i]);
        let c_idx = child.0 as usize;
        if c_idx < state.len() && state[c_idx] == 0 {
            stack.push((child, false));
        }
    }
}

fn apply_replacement_aliases(
    replacements: &[(ExpressionId, ExpressionId)],
    expr_map: &mut [Option<ExpressionId>],
) {
    let mut i = 0usize;
    while i < replacements.len() {
        let old_idx = replacements[i].0.0 as usize;
        let target = resolve_expr_target(replacements, replacements[i].1);
        let t_idx = target.0 as usize;
        if old_idx < expr_map.len() && t_idx < expr_map.len() {
            expr_map[old_idx] = expr_map[t_idx];
        }
        i += 1;
    }
}

fn build_identity_relation_map(count: usize) -> Vec<Option<RelationId>> {
    let mut map = Vec::with_capacity(count);
    let mut i = 0usize;
    while i < count {
        map.push(Some(RelationId(i as u32)));
        i += 1;
    }
    map
}

fn emit_ordered_expressions(
    expressions: &[Expression],
    emit_order: &[ExpressionId],
    expr_map: &[Option<ExpressionId>],
    rel_map: &[Option<RelationId>],
) -> PlanResult<Vec<Expression>> {
    let mut out = Vec::with_capacity(emit_order.len());
    let mut i = 0usize;
    while i < emit_order.len() {
        let idx = emit_order[i].0 as usize;
        if idx >= expressions.len() {
            return Err(PlanError::InvalidIndex {
                origin: Origin::none(),
            });
        }
        out.push(remap_expression(&expressions[idx], expr_map, rel_map)?);
        i += 1;
    }
    Ok(out)
}

fn remap_all_relations(
    relations: &[Relation],
    expr_map: &[Option<ExpressionId>],
    rel_map: &[Option<RelationId>],
) -> PlanResult<Vec<Relation>> {
    let mut out = Vec::with_capacity(relations.len());
    let mut i = 0usize;
    while i < relations.len() {
        out.push(remap_relation(&relations[i], rel_map, expr_map)?);
        i += 1;
    }
    Ok(out)
}

fn build_relation_index_map(reachable: &[bool]) -> (Vec<Option<RelationId>>, u32) {
    let mut map = vec![None; reachable.len()];
    let mut next: u32 = 0;
    for (i, &is_reachable) in reachable.iter().enumerate() {
        if is_reachable {
            map[i] = Some(RelationId(next));
            next += 1;
        }
    }
    (map, next)
}

fn build_expression_index_map(reachable: &[bool]) -> (Vec<Option<ExpressionId>>, u32) {
    let mut map = vec![None; reachable.len()];
    let mut next: u32 = 0;
    for (i, &is_reachable) in reachable.iter().enumerate() {
        if is_reachable {
            map[i] = Some(ExpressionId(next));
            next += 1;
        }
    }
    (map, next)
}

fn compact_expressions_slice(
    expressions: &[Expression],
    reachable: &[bool],
    expression_map: &[Option<ExpressionId>],
    relation_map: &[Option<RelationId>],
    capacity: usize,
) -> PlanResult<Vec<Expression>> {
    let mut compacted = Vec::with_capacity(capacity);
    for (i, expression) in expressions.iter().enumerate() {
        if i < reachable.len() && reachable[i] {
            compacted.push(remap_expression(expression, expression_map, relation_map)?);
        }
    }
    Ok(compacted)
}

fn compact_relations_slice(
    relations: &[Relation],
    reachable: &[bool],
    relation_map: &[Option<RelationId>],
    expression_map: &[Option<ExpressionId>],
    capacity: usize,
) -> PlanResult<Vec<Relation>> {
    let mut compacted = Vec::with_capacity(capacity);
    for (i, relation) in relations.iter().enumerate() {
        if i < reachable.len() && reachable[i] {
            compacted.push(remap_relation(relation, relation_map, expression_map)?);
        }
    }
    Ok(compacted)
}

fn remap_case_branches(
    branches: &[(ExpressionId, ExpressionId)],
    expression_map: &[Option<ExpressionId>],
) -> PlanResult<Vec<(ExpressionId, ExpressionId)>> {
    let mut remapped = Vec::with_capacity(branches.len());
    for &(when_expr, then_expr) in branches {
        remapped.push((
            require_mapped_expression(expression_map, when_expr, Origin::none())?,
            require_mapped_expression(expression_map, then_expr, Origin::none())?,
        ));
    }
    Ok(remapped)
}

fn remap_grouping_sets(
    sets: &[Vec<ExpressionId>],
    expression_map: &[Option<ExpressionId>],
) -> PlanResult<Vec<Vec<ExpressionId>>> {
    let mut remapped = Vec::with_capacity(sets.len());
    for set in sets {
        remapped.push(remap_expression_list(set.as_slice(), expression_map)?);
    }
    Ok(remapped)
}

fn remap_wildcard_replaces(
    replaces: &[WildcardReplaceColumn],
    expression_map: &[Option<ExpressionId>],
) -> PlanResult<Vec<WildcardReplaceColumn>> {
    let mut remapped = Vec::with_capacity(replaces.len());
    for replace in replaces {
        remapped.push(WildcardReplaceColumn {
            expression: require_mapped_expression(
                expression_map,
                replace.expression,
                Origin::none(),
            )?,
            column_name: replace.column_name,
            as_keyword: replace.as_keyword,
        });
    }
    Ok(remapped)
}

fn remap_pivot_values(
    values: &[PivotValueSyntax],
    expression_map: &[Option<ExpressionId>],
) -> PlanResult<Vec<PivotValueSyntax>> {
    let mut remapped = Vec::with_capacity(values.len());
    for value in values {
        remapped.push(PivotValueSyntax {
            values: remap_expression_list(value.values.as_slice(), expression_map)?,
            alias: value.alias,
        });
    }
    Ok(remapped)
}

fn remap_unpivot_values(
    values: &[UnpivotValueSyntax],
    expression_map: &[Option<ExpressionId>],
) -> PlanResult<Vec<UnpivotValueSyntax>> {
    let mut remapped = Vec::with_capacity(values.len());
    for value in values {
        remapped.push(UnpivotValueSyntax {
            columns: remap_expression_list(value.columns.as_slice(), expression_map)?,
            alias: value.alias,
        });
    }
    Ok(remapped)
}

fn remap_join_keys(
    keys: &[JoinKeyPair],
    expression_map: &[Option<ExpressionId>],
) -> PlanResult<Vec<JoinKeyPair>> {
    let mut remapped = Vec::with_capacity(keys.len());
    for pair in keys {
        remapped.push(JoinKeyPair {
            left: require_mapped_expression(expression_map, pair.left, Origin::none())?,
            right: require_mapped_expression(expression_map, pair.right, Origin::none())?,
            null_safe: pair.null_safe,
        });
    }
    Ok(remapped)
}

fn remap_window_items(
    items: &[WindowItem],
    expression_map: &[Option<ExpressionId>],
) -> PlanResult<Vec<WindowItem>> {
    let mut remapped = Vec::with_capacity(items.len());
    for item in items {
        remapped.push(WindowItem {
            expression: require_mapped_expression(expression_map, item.expression, Origin::none())?,
            alias: item.alias,
        });
    }
    Ok(remapped)
}

fn remap_value_rows(
    rows: &[Vec<ExpressionId>],
    expression_map: &[Option<ExpressionId>],
) -> PlanResult<Vec<Vec<ExpressionId>>> {
    let mut remapped = Vec::with_capacity(rows.len());
    for row in rows {
        remapped.push(remap_expression_list(row.as_slice(), expression_map)?);
    }
    Ok(remapped)
}

fn remap_cte_entries(
    ctes: &[(crate::graph::SymbolId, RelationId)],
    relation_map: &[Option<RelationId>],
) -> PlanResult<Vec<(crate::graph::SymbolId, RelationId)>> {
    let mut remapped = Vec::with_capacity(ctes.len());
    for &(name, rel) in ctes {
        remapped.push((
            name,
            require_mapped_relation(relation_map, rel, Origin::none())?,
        ));
    }
    Ok(remapped)
}

fn remap_with_relation_entries(
    references: &[(Option<i64>, RelationId)],
    relation_map: &[Option<RelationId>],
) -> PlanResult<Vec<(Option<i64>, RelationId)>> {
    let mut remapped = Vec::with_capacity(references.len());
    for &(plan_id, rel) in references {
        remapped.push((
            plan_id,
            require_mapped_relation(relation_map, rel, Origin::none())?,
        ));
    }
    Ok(remapped)
}

fn remap_named_param_entries(
    named: &[(crate::graph::SymbolId, ExpressionId)],
    expression_map: &[Option<ExpressionId>],
) -> PlanResult<Vec<(crate::graph::SymbolId, ExpressionId)>> {
    let mut remapped = Vec::with_capacity(named.len());
    for &(name, expr) in named {
        remapped.push((
            name,
            require_mapped_expression(expression_map, expr, Origin::none())?,
        ));
    }
    Ok(remapped)
}

fn remap_named_window_entries(
    windows: &[(crate::graph::SymbolId, WindowSpec)],
    expression_map: &[Option<ExpressionId>],
) -> PlanResult<Vec<(crate::graph::SymbolId, WindowSpec)>> {
    let mut remapped = Vec::with_capacity(windows.len());
    for (name, spec) in windows {
        remapped.push((*name, remap_window_spec(spec, expression_map)?));
    }
    Ok(remapped)
}

fn remap_optional_expression(
    expr: Option<ExpressionId>,
    expression_map: &[Option<ExpressionId>],
) -> PlanResult<Option<ExpressionId>> {
    match expr {
        Some(id) => Ok(Some(require_mapped_expression(
            expression_map,
            id,
            Origin::none(),
        )?)),
        None => Ok(None),
    }
}

fn remap_aggregate_slot_mapping(
    mapping: &Option<crate::graph::AggregateSlotMapping>,
    expression_map: &[Option<ExpressionId>],
) -> PlanResult<Option<crate::graph::AggregateSlotMapping>> {
    match mapping {
        Some(m) => Ok(Some(crate::graph::AggregateSlotMapping {
            flat_group_exprs: remap_expression_list(m.flat_group_exprs.as_slice(), expression_map)?,
            grouping_set_masks: m.grouping_set_masks.clone(),
            has_grouping_sets: m.has_grouping_sets,
            grouping_fn_arg_slots: m.grouping_fn_arg_slots.clone(),
            output_slots: m.output_slots.clone(),
        })),
        None => Ok(None),
    }
}

fn remap_expression_list(
    keys: &[ExpressionId],
    expression_map: &[Option<ExpressionId>],
) -> PlanResult<Vec<ExpressionId>> {
    let mut remapped = Vec::with_capacity(keys.len());
    for &key in keys {
        remapped.push(require_mapped_expression(
            expression_map,
            key,
            Origin::none(),
        )?);
    }
    Ok(remapped)
}

fn remap_relation_list(
    ids: &[RelationId],
    relation_map: &[Option<RelationId>],
) -> PlanResult<Vec<RelationId>> {
    let mut remapped = Vec::with_capacity(ids.len());
    for &id in ids {
        remapped.push(require_mapped_relation(relation_map, id, Origin::none())?);
    }
    Ok(remapped)
}

fn remap_sort_orders(
    orders: &[SortOrderExpr],
    expression_map: &[Option<ExpressionId>],
) -> PlanResult<Vec<SortOrderExpr>> {
    let mut remapped = Vec::with_capacity(orders.len());
    for order in orders {
        remapped.push(SortOrderExpr {
            expression: require_mapped_expression(
                expression_map,
                order.expression,
                Origin::none(),
            )?,
            ascending: order.ascending,
            nulls_first: order.nulls_first,
            explicit_direction: order.explicit_direction,
            explicit_nulls: order.explicit_nulls,
        });
    }
    Ok(remapped)
}

fn remap_window_boundary(
    boundary: WindowFrameBoundary,
    expression_map: &[Option<ExpressionId>],
) -> PlanResult<WindowFrameBoundary> {
    match boundary {
        WindowFrameBoundary::UnboundedPreceding => Ok(WindowFrameBoundary::UnboundedPreceding),
        WindowFrameBoundary::CurrentRow => Ok(WindowFrameBoundary::CurrentRow),
        WindowFrameBoundary::UnboundedFollowing => Ok(WindowFrameBoundary::UnboundedFollowing),
        WindowFrameBoundary::Preceding(id) => Ok(WindowFrameBoundary::Preceding(
            require_mapped_expression(expression_map, id, Origin::none())?,
        )),
        WindowFrameBoundary::Following(id) => Ok(WindowFrameBoundary::Following(
            require_mapped_expression(expression_map, id, Origin::none())?,
        )),
        WindowFrameBoundary::Value(id) => Ok(WindowFrameBoundary::Value(
            require_mapped_expression(expression_map, id, Origin::none())?,
        )),
    }
}

fn remap_window_spec(
    spec: &WindowSpec,
    expression_map: &[Option<ExpressionId>],
) -> PlanResult<WindowSpec> {
    match spec {
        WindowSpec::Named(symbol) => Ok(WindowSpec::Named(*symbol)),
        WindowSpec::Inline {
            cluster_by,
            partition_by,
            order_by,
            frame,
        } => {
            let frame = match frame {
                Some(frame) => Some(WindowFrame {
                    kind: frame.kind,
                    lower: remap_window_boundary(frame.lower, expression_map)?,
                    upper: remap_window_boundary(frame.upper, expression_map)?,
                }),
                None => None,
            };
            Ok(WindowSpec::Inline {
                cluster_by: remap_expression_list(cluster_by.as_slice(), expression_map)?,
                partition_by: remap_expression_list(partition_by.as_slice(), expression_map)?,
                order_by: remap_sort_orders(order_by.as_slice(), expression_map)?,
                frame,
            })
        }
    }
}

fn remap_expression(
    expression: &Expression,
    expression_map: &[Option<ExpressionId>],
    relation_map: &[Option<RelationId>],
) -> PlanResult<Expression> {
    let origin = Origin::none();
    let kind = match &expression.kind {
        ExpressionKind::Literal(typed_value) => ExpressionKind::Literal(*typed_value),
        ExpressionKind::Column(column) => ExpressionKind::Column(column.clone()),
        ExpressionKind::OuterReference { attribute } => ExpressionKind::OuterReference {
            attribute: *attribute,
        },
        ExpressionKind::Unary {
            operator,
            expression: child,
        } => ExpressionKind::Unary {
            operator: *operator,
            expression: require_mapped_expression(expression_map, *child, origin)?,
        },
        ExpressionKind::Binary {
            operator,
            left,
            right,
        } => ExpressionKind::Binary {
            operator: *operator,
            left: require_mapped_expression(expression_map, *left, origin)?,
            right: require_mapped_expression(expression_map, *right, origin)?,
        },
        ExpressionKind::Cast(cast) => ExpressionKind::Cast(CastExpression {
            expression: require_mapped_expression(expression_map, cast.expression, origin)?,
            target_type: cast.target_type,
            naming: cast.naming,
            is_try: cast.is_try,
        }),
        ExpressionKind::Case(case) => ExpressionKind::Case(CaseExpression {
            operand: remap_optional_expression(case.operand, expression_map)?,
            when_then: remap_case_branches(case.when_then.as_slice(), expression_map)?,
            else_expr: remap_optional_expression(case.else_expr, expression_map)?,
        }),
        ExpressionKind::InList(in_list) => ExpressionKind::InList(InListExpression {
            expression: require_mapped_expression(expression_map, in_list.expression, origin)?,
            list: remap_expression_list(in_list.list.as_slice(), expression_map)?,
            negated: in_list.negated,
        }),
        ExpressionKind::Like(like) => ExpressionKind::Like(LikeExpression {
            expression: require_mapped_expression(expression_map, like.expression, origin)?,
            pattern: require_mapped_expression(expression_map, like.pattern, origin)?,
            negated: like.negated,
            escape_char: like.escape_char,
            case_insensitive: like.case_insensitive,
            is_similar_to: like.is_similar_to,
        }),
        ExpressionKind::GetStructField(get) => ExpressionKind::GetStructField(GetStructField {
            expression: require_mapped_expression(expression_map, get.expression, origin)?,
            field_index: get.field_index,
            field_name: get.field_name,
        }),
        ExpressionKind::ExtractValue { child, extraction } => ExpressionKind::ExtractValue {
            child: require_mapped_expression(expression_map, *child, origin)?,
            extraction: require_mapped_expression(expression_map, *extraction, origin)?,
        },
        ExpressionKind::UpdateFields(update) => ExpressionKind::UpdateFields(UpdateFields {
            struct_expr: require_mapped_expression(expression_map, update.struct_expr, origin)?,
            field_path: update.field_path.clone(),
            value_expr: remap_optional_expression(update.value_expr, expression_map)?,
        }),
        ExpressionKind::FunctionCall(call) => {
            let function = match &call.function {
                Deferred::Ready(id) => Deferred::Ready(*id),
                Deferred::Pending(syntax) => Deferred::Pending(FunctionSyntax {
                    name: syntax.name.clone(),
                    inline_id: syntax.inline_id,
                    inline_is_aggregate: syntax.inline_is_aggregate,
                    is_distinct: syntax.is_distinct,
                    is_user_defined: syntax.is_user_defined,
                    is_internal: syntax.is_internal,
                    ignore_nulls: syntax.ignore_nulls,
                    filter: remap_optional_expression(syntax.filter, expression_map)?,
                    order_by: remap_sort_orders(syntax.order_by.as_slice(), expression_map)?,
                    capabilities: syntax.capabilities,
                }),
            };
            let arguments =
                remap_call_arguments(call.arguments.as_slice(), expression_map, origin)?;
            ExpressionKind::FunctionCall(FunctionCall {
                site: call.site,
                function,
                arguments,
                argument_constants: call.argument_constants.clone(),
                is_distinct: call.is_distinct,
                ignore_nulls: call.ignore_nulls,
                filter: remap_optional_expression(call.filter, expression_map)?,
                order_by: remap_sort_orders(call.order_by.as_slice(), expression_map)?,
            })
        }
        ExpressionKind::Window(window) => ExpressionKind::Window(WindowExpression {
            function: require_mapped_expression(expression_map, window.function, origin)?,
            spec: remap_window_spec(&window.spec, expression_map)?,
        }),
        ExpressionKind::Lambda(lambda) => ExpressionKind::Lambda(LambdaExpression {
            parameters: lambda.parameters.clone(),
            body: require_mapped_expression(expression_map, lambda.body, origin)?,
        }),
        ExpressionKind::LambdaVariable { name, id } => ExpressionKind::LambdaVariable {
            name: name.clone(),
            id: *id,
        },
        ExpressionKind::GroupingSet(grouping) => {
            let remapped = match grouping {
                GroupingSetExpr::Rollup(items) => GroupingSetExpr::Rollup(remap_expression_list(
                    items.as_slice(),
                    expression_map,
                )?),
                GroupingSetExpr::Cube(items) => {
                    GroupingSetExpr::Cube(remap_expression_list(items.as_slice(), expression_map)?)
                }
                GroupingSetExpr::GroupingSets(sets) => GroupingSetExpr::GroupingSets(
                    remap_grouping_sets(sets.as_slice(), expression_map)?,
                ),
            };
            ExpressionKind::GroupingSet(remapped)
        }
        ExpressionKind::ScalarSubquery { subquery } => ExpressionKind::ScalarSubquery {
            subquery: require_mapped_relation(relation_map, *subquery, origin)?,
        },
        ExpressionKind::Exists { subquery, negated } => ExpressionKind::Exists {
            subquery: require_mapped_relation(relation_map, *subquery, origin)?,
            negated: *negated,
        },
        ExpressionKind::InSubquery {
            expression: child,
            subquery,
            negated,
        } => ExpressionKind::InSubquery {
            expression: require_mapped_expression(expression_map, *child, origin)?,
            subquery: require_mapped_relation(relation_map, *subquery, origin)?,
            negated: *negated,
        },
        ExpressionKind::Wildcard { qualifier } => ExpressionKind::Wildcard {
            qualifier: qualifier.clone(),
        },
        ExpressionKind::TableArgument { relation } => ExpressionKind::TableArgument {
            relation: require_mapped_relation(relation_map, *relation, origin)?,
        },
        ExpressionKind::ArgumentSlot(index) => ExpressionKind::ArgumentSlot(*index),
        ExpressionKind::Alias(alias) => ExpressionKind::Alias(AliasSyntax {
            expression: require_mapped_expression(expression_map, alias.expression, origin)?,
            name: alias.name,
            metadata: alias.metadata.clone(),
        }),
        ExpressionKind::MultiAlias(alias) => ExpressionKind::MultiAlias(MultiAliasSyntax {
            expression: require_mapped_expression(expression_map, alias.expression, origin)?,
            names: alias.names.clone(),
            metadata: alias.metadata.clone(),
        }),
        ExpressionKind::Between(between) => ExpressionKind::Between(BetweenSyntax {
            expression: require_mapped_expression(expression_map, between.expression, origin)?,
            low: require_mapped_expression(expression_map, between.low, origin)?,
            high: require_mapped_expression(expression_map, between.high, origin)?,
            negated: between.negated,
        }),
        ExpressionKind::SubqueryRef {
            plan_id,
            kind,
            in_values,
            negated,
        } => ExpressionKind::SubqueryRef {
            plan_id: *plan_id,
            kind: *kind,
            in_values: remap_expression_list(in_values.as_slice(), expression_map)?,
            negated: *negated,
        },
        ExpressionKind::UnresolvedRegex { pattern, plan_id } => ExpressionKind::UnresolvedRegex {
            pattern: *pattern,
            plan_id: *plan_id,
        },
        ExpressionKind::Placeholder { name } => ExpressionKind::Placeholder { name: *name },
        ExpressionKind::DefaultColumnValue => ExpressionKind::DefaultColumnValue,
        ExpressionKind::IdentifierClause { expression: child } => {
            ExpressionKind::IdentifierClause {
                expression: require_mapped_expression(expression_map, *child, origin)?,
            }
        }
        ExpressionKind::UnresolvedTemporal { kind, value } => ExpressionKind::UnresolvedTemporal {
            kind: *kind,
            value: *value,
        },
        ExpressionKind::SortOrder(order) => ExpressionKind::SortOrder(SortOrderExpr {
            expression: require_mapped_expression(expression_map, order.expression, origin)?,
            ascending: order.ascending,
            nulls_first: order.nulls_first,
            explicit_direction: order.explicit_direction,
            explicit_nulls: order.explicit_nulls,
        }),
    };
    Ok(Expression {
        kind,
        field: expression.field.clone(),
        properties: expression.properties,
        origin: expression.origin,
    })
}

fn remap_pushed_filters(
    filters: &[PushedFilter],
    expression_map: &[Option<ExpressionId>],
) -> PlanResult<Vec<PushedFilter>> {
    let mut pushed = Vec::with_capacity(filters.len());
    for filter in filters {
        let mapped = require_mapped_expression(expression_map, filter.expression, Origin::none())?;
        pushed.push(PushedFilter {
            expression: mapped,
            exact: filter.exact,
        });
    }
    Ok(pushed)
}

fn remap_wildcard_options(
    options: &WildcardOptions,
    expression_map: &[Option<ExpressionId>],
) -> PlanResult<WildcardOptions> {
    let replace_columns = match &options.replace_columns {
        Some(replaces) => Some(remap_wildcard_replaces(
            replaces.as_slice(),
            expression_map,
        )?),
        None => None,
    };
    Ok(WildcardOptions {
        ilike_pattern: options.ilike_pattern,
        exclude_columns: options.exclude_columns.clone(),
        except_columns: options.except_columns.clone(),
        replace_columns,
        rename_columns: options.rename_columns.clone(),
    })
}

fn remap_select_item(
    item: &SelectItem,
    expression_map: &[Option<ExpressionId>],
) -> PlanResult<SelectItem> {
    match item {
        SelectItem::Expression {
            expression,
            alias,
            metadata,
        } => {
            let mapped = require_mapped_expression(expression_map, *expression, Origin::none())?;
            Ok(SelectItem::Expression {
                expression: mapped,
                alias: *alias,
                metadata: metadata.clone(),
            })
        }
        SelectItem::Wildcard {
            qualifier,
            plan_id,
            options,
        } => Ok(SelectItem::Wildcard {
            qualifier: qualifier.clone(),
            plan_id: *plan_id,
            options: remap_wildcard_options(options, expression_map)?,
        }),
        SelectItem::Regex { pattern, plan_id } => Ok(SelectItem::Regex {
            pattern: *pattern,
            plan_id: *plan_id,
        }),
    }
}

fn remap_select_items(
    items: &[SelectItem],
    expression_map: &[Option<ExpressionId>],
) -> PlanResult<Vec<SelectItem>> {
    let mut remapped = Vec::with_capacity(items.len());
    for item in items {
        remapped.push(remap_select_item(item, expression_map)?);
    }
    Ok(remapped)
}

fn remap_source_syntax(
    syntax: &SourceSyntax,
    expression_map: &[Option<ExpressionId>],
) -> PlanResult<SourceSyntax> {
    match syntax {
        SourceSyntax::NamedTable { name, options } => Ok(SourceSyntax::NamedTable {
            name: name.clone(),
            options: options.clone(),
        }),
        SourceSyntax::DataSource {
            format,
            schema,
            paths,
            options,
            predicates,
            is_streaming,
        } => Ok(SourceSyntax::DataSource {
            format: *format,
            schema: schema.clone(),
            paths: paths.clone(),
            options: options.clone(),
            predicates: remap_expression_list(predicates.as_slice(), expression_map)?,
            is_streaming: *is_streaming,
        }),
        SourceSyntax::TableFunction {
            name,
            arguments,
            options,
            payload_id,
        } => Ok(SourceSyntax::TableFunction {
            name: name.clone(),
            arguments: remap_call_arguments(arguments.as_slice(), expression_map, Origin::none())?,
            options: options.clone(),
            payload_id: *payload_id,
        }),
        SourceSyntax::DynamicTable {
            name_expression,
            options,
        } => Ok(SourceSyntax::DynamicTable {
            name_expression: require_mapped_expression(
                expression_map,
                *name_expression,
                Origin::none(),
            )?,
            options: options.clone(),
        }),
    }
}

fn remap_snapshot_selector(
    selector: &SnapshotSelector,
    expression_map: &[Option<ExpressionId>],
) -> PlanResult<SnapshotSelector> {
    match selector {
        SnapshotSelector::Latest => Ok(SnapshotSelector::Latest),
        SnapshotSelector::Version(v) => Ok(SnapshotSelector::Version(*v)),
        SnapshotSelector::VersionExpression(id) => Ok(SnapshotSelector::VersionExpression(
            require_mapped_expression(expression_map, *id, Origin::none())?,
        )),
        SnapshotSelector::TimestampMicroseconds(ts) => {
            Ok(SnapshotSelector::TimestampMicroseconds(*ts))
        }
        SnapshotSelector::TimestampExpression(id) => Ok(SnapshotSelector::TimestampExpression(
            require_mapped_expression(expression_map, *id, Origin::none())?,
        )),
        SnapshotSelector::BranchOrTag(sym) => Ok(SnapshotSelector::BranchOrTag(*sym)),
    }
}

fn remap_surface_op(
    op: &SurfaceRelationOp,
    relation_map: &[Option<RelationId>],
    expression_map: &[Option<ExpressionId>],
) -> PlanResult<SurfaceRelationOp> {
    let origin = Origin::none();
    match op {
        SurfaceRelationOp::ToDf {
            input,
            column_names,
        } => Ok(SurfaceRelationOp::ToDf {
            input: require_mapped_relation(relation_map, *input, origin)?,
            column_names: column_names.clone(),
        }),
        SurfaceRelationOp::WithColumnsRenamed { input, renames } => {
            Ok(SurfaceRelationOp::WithColumnsRenamed {
                input: require_mapped_relation(relation_map, *input, origin)?,
                renames: renames.clone(),
            })
        }
        SurfaceRelationOp::Drop {
            input,
            columns,
            column_names,
        } => Ok(SurfaceRelationOp::Drop {
            input: require_mapped_relation(relation_map, *input, origin)?,
            columns: remap_expression_list(columns.as_slice(), expression_map)?,
            column_names: column_names.clone(),
        }),
        SurfaceRelationOp::WithColumns { input, aliases } => Ok(SurfaceRelationOp::WithColumns {
            input: require_mapped_relation(relation_map, *input, origin)?,
            aliases: remap_expression_list(aliases.as_slice(), expression_map)?,
        }),
        SurfaceRelationOp::ToSchema {
            input,
            target_schema,
        } => Ok(SurfaceRelationOp::ToSchema {
            input: require_mapped_relation(relation_map, *input, origin)?,
            target_schema: target_schema.clone(),
        }),
        SurfaceRelationOp::FillNa {
            input,
            columns,
            values,
        } => Ok(SurfaceRelationOp::FillNa {
            input: require_mapped_relation(relation_map, *input, origin)?,
            columns: columns.clone(),
            values: remap_expression_list(values.as_slice(), expression_map)?,
        }),
        SurfaceRelationOp::DropNa {
            input,
            columns,
            min_non_nulls,
        } => Ok(SurfaceRelationOp::DropNa {
            input: require_mapped_relation(relation_map, *input, origin)?,
            columns: columns.clone(),
            min_non_nulls: *min_non_nulls,
        }),
        SurfaceRelationOp::Replace {
            input,
            columns,
            replacements,
        } => Ok(SurfaceRelationOp::Replace {
            input: require_mapped_relation(relation_map, *input, origin)?,
            columns: columns.clone(),
            replacements: replacements.clone(),
        }),
        SurfaceRelationOp::Pivot(pivot) => {
            let grouping = match &pivot.grouping {
                Some(grouping) => Some(remap_expression_list(grouping.as_slice(), expression_map)?),
                None => None,
            };
            Ok(SurfaceRelationOp::Pivot(PivotSyntax {
                site: pivot.site,
                input: require_mapped_relation(relation_map, pivot.input, origin)?,
                grouping,
                aggregate: remap_expression_list(pivot.aggregate.as_slice(), expression_map)?,
                columns: remap_expression_list(pivot.columns.as_slice(), expression_map)?,
                values: remap_pivot_values(pivot.values.as_slice(), expression_map)?,
                resolved: pivot.resolved.clone(),
            }))
        }
        SurfaceRelationOp::Unpivot(unpivot) => {
            let ids = match &unpivot.ids {
                Some(ids) => Some(remap_expression_list(ids.as_slice(), expression_map)?),
                None => None,
            };
            let values = match &unpivot.values {
                Some(values) => Some(remap_unpivot_values(values.as_slice(), expression_map)?),
                None => None,
            };
            Ok(SurfaceRelationOp::Unpivot(UnpivotSyntax {
                input: require_mapped_relation(relation_map, unpivot.input, origin)?,
                ids,
                values,
                variable_column_name: unpivot.variable_column_name,
                value_column_names: unpivot.value_column_names.clone(),
                include_nulls: unpivot.include_nulls,
            }))
        }
        SurfaceRelationOp::TableSample {
            input,
            method,
            seed,
        } => {
            let method = match method {
                TableSampleMethod::Percent(id) => TableSampleMethod::Percent(
                    require_mapped_expression(expression_map, *id, origin)?,
                ),
                TableSampleMethod::Rows(id) => {
                    TableSampleMethod::Rows(require_mapped_expression(expression_map, *id, origin)?)
                }
                TableSampleMethod::Bucket {
                    numerator,
                    denominator,
                } => TableSampleMethod::Bucket {
                    numerator: *numerator,
                    denominator: *denominator,
                },
            };
            Ok(SurfaceRelationOp::TableSample {
                input: require_mapped_relation(relation_map, *input, origin)?,
                method,
                seed: *seed,
            })
        }
        SurfaceRelationOp::StatSummary { input, statistics } => {
            Ok(SurfaceRelationOp::StatSummary {
                input: require_mapped_relation(relation_map, *input, origin)?,
                statistics: statistics.clone(),
            })
        }
        SurfaceRelationOp::StatDescribe { input, columns } => Ok(SurfaceRelationOp::StatDescribe {
            input: require_mapped_relation(relation_map, *input, origin)?,
            columns: columns.clone(),
        }),
        SurfaceRelationOp::StatCrosstab {
            input,
            left_column,
            right_column,
        } => Ok(SurfaceRelationOp::StatCrosstab {
            input: require_mapped_relation(relation_map, *input, origin)?,
            left_column: *left_column,
            right_column: *right_column,
        }),
        SurfaceRelationOp::StatCov {
            input,
            left_column,
            right_column,
        } => Ok(SurfaceRelationOp::StatCov {
            input: require_mapped_relation(relation_map, *input, origin)?,
            left_column: *left_column,
            right_column: *right_column,
        }),
        SurfaceRelationOp::StatCorr {
            input,
            left_column,
            right_column,
            method,
        } => Ok(SurfaceRelationOp::StatCorr {
            input: require_mapped_relation(relation_map, *input, origin)?,
            left_column: *left_column,
            right_column: *right_column,
            method: *method,
        }),
        SurfaceRelationOp::StatSampleBy {
            input,
            column,
            fractions,
            seed,
        } => Ok(SurfaceRelationOp::StatSampleBy {
            input: require_mapped_relation(relation_map, *input, origin)?,
            column: require_mapped_expression(expression_map, *column, origin)?,
            fractions: fractions.clone(),
            seed: *seed,
        }),
        SurfaceRelationOp::LateralView {
            input,
            function,
            arguments,
            table_alias,
            column_aliases,
            outer,
        } => {
            let input = match input {
                Some(id) => Some(require_mapped_relation(relation_map, *id, origin)?),
                None => None,
            };
            Ok(SurfaceRelationOp::LateralView {
                input,
                function: function.clone(),
                arguments: remap_call_arguments(arguments.as_slice(), expression_map, origin)?,
                table_alias: table_alias.clone(),
                column_aliases: column_aliases.clone(),
                outer: *outer,
            })
        }
        SurfaceRelationOp::Deduplicate {
            input,
            column_names,
            all_columns_as_keys,
            within_watermark,
        } => Ok(SurfaceRelationOp::Deduplicate {
            input: require_mapped_relation(relation_map, *input, origin)?,
            column_names: column_names.clone(),
            all_columns_as_keys: *all_columns_as_keys,
            within_watermark: *within_watermark,
        }),
    }
}

fn remap_scan_source(
    source: &Deferred<SourceId, SourceSyntax>,
    expression_map: &[Option<ExpressionId>],
) -> PlanResult<Deferred<SourceId, SourceSyntax>> {
    match source {
        Deferred::Ready(id) => Ok(Deferred::Ready(*id)),
        Deferred::Pending(syntax) => Ok(Deferred::Pending(remap_source_syntax(
            syntax,
            expression_map,
        )?)),
    }
}

fn remap_scan_snapshot(
    snapshot: &Deferred<Option<SnapshotId>, SnapshotSelector>,
    expression_map: &[Option<ExpressionId>],
) -> PlanResult<Deferred<Option<SnapshotId>, SnapshotSelector>> {
    match snapshot {
        Deferred::Ready(id) => Ok(Deferred::Ready(*id)),
        Deferred::Pending(selector) => Ok(Deferred::Pending(remap_snapshot_selector(
            selector,
            expression_map,
        )?)),
    }
}

fn remap_scan_read(
    read: &Deferred<ScanRead>,
    expression_map: &[Option<ExpressionId>],
) -> PlanResult<Deferred<ScanRead>> {
    match read {
        Deferred::Pending(_) => Ok(Deferred::pending()),
        Deferred::Ready(read) => {
            let pushed_filters =
                remap_pushed_filters(read.pushed_filters.as_slice(), expression_map)?;
            Ok(Deferred::Ready(ScanRead {
                projection: read.projection.clone(),
                pushed_filters,
                partition_count: read.partition_count,
            }))
        }
    }
}

fn remap_join_condition(
    condition: &Deferred<JoinCondition, JoinCriteriaSyntax>,
    expression_map: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Deferred<JoinCondition, JoinCriteriaSyntax>> {
    match condition {
        Deferred::Pending(JoinCriteriaSyntax::Natural) => {
            Ok(Deferred::Pending(JoinCriteriaSyntax::Natural))
        }
        Deferred::Pending(JoinCriteriaSyntax::None) => {
            Ok(Deferred::Pending(JoinCriteriaSyntax::None))
        }
        Deferred::Pending(JoinCriteriaSyntax::Using(names)) => {
            Ok(Deferred::Pending(JoinCriteriaSyntax::Using(names.clone())))
        }
        Deferred::Pending(JoinCriteriaSyntax::On(expr)) => Ok(Deferred::Pending(
            JoinCriteriaSyntax::On(require_mapped_expression(expression_map, *expr, origin)?),
        )),
        Deferred::Ready(cond) => Ok(Deferred::Ready(JoinCondition {
            equi_keys: remap_join_keys(cond.equi_keys.as_slice(), expression_map)?,
            filter: remap_optional_expression(cond.filter, expression_map)?,
            null_aware: cond.null_aware,
        })),
    }
}

fn remap_optional_expression_list(
    exprs: &Option<Vec<ExpressionId>>,
    expression_map: &[Option<ExpressionId>],
) -> PlanResult<Option<Vec<ExpressionId>>> {
    match exprs {
        Some(exprs) => Ok(Some(remap_expression_list(
            exprs.as_slice(),
            expression_map,
        )?)),
        None => Ok(None),
    }
}

fn remap_repartition_kind(
    kind: &RepartitionKind,
    expression_map: &[Option<ExpressionId>],
) -> PlanResult<RepartitionKind> {
    match kind {
        RepartitionKind::RoundRobin => Ok(RepartitionKind::RoundRobin),
        RepartitionKind::Coalesce => Ok(RepartitionKind::Coalesce),
        RepartitionKind::Hash(exprs) => Ok(RepartitionKind::Hash(remap_expression_list(
            exprs.as_slice(),
            expression_map,
        )?)),
    }
}

fn remap_exchange_distribution(
    distribution: &ExchangeDistribution,
    expression_map: &[Option<ExpressionId>],
) -> PlanResult<ExchangeDistribution> {
    match distribution {
        ExchangeDistribution::Single => Ok(ExchangeDistribution::Single),
        ExchangeDistribution::RoundRobin { partitions } => Ok(ExchangeDistribution::RoundRobin {
            partitions: *partitions,
        }),
        ExchangeDistribution::Hash { keys, partitions } => {
            let keys = remap_expression_list(keys.as_slice(), expression_map)?;
            Ok(ExchangeDistribution::Hash {
                keys,
                partitions: *partitions,
            })
        }
    }
}

fn remap_relation_kind(
    kind: &RelationKind,
    relation_map: &[Option<RelationId>],
    expression_map: &[Option<ExpressionId>],
) -> PlanResult<RelationKind> {
    let origin = Origin::none();
    match kind {
        RelationKind::Scan(scan) => Ok(RelationKind::Scan(Scan {
            site: scan.site,
            source: remap_scan_source(&scan.source, expression_map)?,
            snapshot: remap_scan_snapshot(&scan.snapshot, expression_map)?,
            read: remap_scan_read(&scan.read, expression_map)?,
        })),
        RelationKind::Project(project) => Ok(RelationKind::Project(Project {
            input: require_mapped_relation(relation_map, project.input, origin)?,
            items: remap_select_items(project.items.as_slice(), expression_map)?,
        })),
        RelationKind::Filter(filter) => Ok(RelationKind::Filter(Filter {
            input: require_mapped_relation(relation_map, filter.input, origin)?,
            predicate: require_mapped_expression(expression_map, filter.predicate, origin)?,
        })),
        RelationKind::Join(join) => Ok(RelationKind::Join(Join {
            left: require_mapped_relation(relation_map, join.left, origin)?,
            right: require_mapped_relation(relation_map, join.right, origin)?,
            kind: join.kind,
            condition: remap_join_condition(&join.condition, expression_map, origin)?,
            join_data_type: join.join_data_type,
            strategy: join.strategy,
        })),
        RelationKind::Aggregate(agg) => Ok(RelationKind::Aggregate(Aggregate {
            input: require_mapped_relation(relation_map, agg.input, origin)?,
            grouping: remap_expression_list(agg.grouping.as_slice(), expression_map)?,
            aggregates: remap_expression_list(agg.aggregates.as_slice(), expression_map)?,
            aggregate_aliases: agg.aggregate_aliases.clone(),
            having: remap_optional_expression(agg.having, expression_map)?,
            with_grouping_expressions: agg.with_grouping_expressions,
            mode: agg.mode,
            slot_mapping: remap_aggregate_slot_mapping(&agg.slot_mapping, expression_map)?,
        })),
        RelationKind::Window(window) => Ok(RelationKind::Window(WindowRelation {
            input: require_mapped_relation(relation_map, window.input, origin)?,
            items: remap_window_items(window.items.as_slice(), expression_map)?,
        })),
        RelationKind::Sort(sort) => Ok(RelationKind::Sort(Sort {
            input: require_mapped_relation(relation_map, sort.input, origin)?,
            order: remap_sort_orders(sort.order.as_slice(), expression_map)?,
            is_global: sort.is_global,
            fetch: sort.fetch,
        })),
        RelationKind::Limit(limit) => Ok(RelationKind::Limit(Limit {
            input: require_mapped_relation(relation_map, limit.input, origin)?,
            skip: remap_optional_expression(limit.skip, expression_map)?,
            fetch: remap_optional_expression(limit.fetch, expression_map)?,
            resolved_skip: limit.resolved_skip,
            resolved_fetch: limit.resolved_fetch,
        })),
        RelationKind::Distinct(distinct) => Ok(RelationKind::Distinct(Distinct {
            input: require_mapped_relation(relation_map, distinct.input, origin)?,
            on_exprs: remap_optional_expression_list(&distinct.on_exprs, expression_map)?,
        })),
        RelationKind::SetOperation(op) => Ok(RelationKind::SetOperation(SetOperation {
            left: require_mapped_relation(relation_map, op.left, origin)?,
            right: require_mapped_relation(relation_map, op.right, origin)?,
            kind: op.kind,
            is_all: op.is_all,
            by_name: op.by_name,
            allow_missing_columns: op.allow_missing_columns,
        })),
        RelationKind::Values(values) => Ok(RelationKind::Values(Values {
            rows: remap_value_rows(values.rows.as_slice(), expression_map)?,
        })),
        RelationKind::Range(range) => Ok(RelationKind::Range(*range)),
        RelationKind::LocalRelation(local) => Ok(RelationKind::LocalRelation(*local)),
        RelationKind::Empty(empty) => Ok(RelationKind::Empty(*empty)),
        RelationKind::Generate(generate) => Ok(RelationKind::Generate(Generate {
            input: require_mapped_relation(relation_map, generate.input, origin)?,
            generator: require_mapped_expression(expression_map, generate.generator, origin)?,
            outer: generate.outer,
            qualifier: generate.qualifier,
            column_names: generate.column_names.clone(),
        })),
        RelationKind::LateralJoin(join) => Ok(RelationKind::LateralJoin(LateralJoin {
            left: require_mapped_relation(relation_map, join.left, origin)?,
            right: require_mapped_relation(relation_map, join.right, origin)?,
            kind: join.kind,
            condition: remap_optional_expression(join.condition, expression_map)?,
        })),
        RelationKind::Repartition(repartition) => Ok(RelationKind::Repartition(Repartition {
            input: require_mapped_relation(relation_map, repartition.input, origin)?,
            kind: remap_repartition_kind(&repartition.kind, expression_map)?,
            num_partitions: repartition.num_partitions,
        })),
        RelationKind::Sample(sample) => Ok(RelationKind::Sample(Sample {
            input: require_mapped_relation(relation_map, sample.input, origin)?,
            lower_bound_bits: sample.lower_bound_bits,
            upper_bound_bits: sample.upper_bound_bits,
            with_replacement: sample.with_replacement,
            seed: sample.seed,
            deterministic_order: sample.deterministic_order,
        })),
        RelationKind::Tail(tail) => Ok(RelationKind::Tail(Tail {
            input: require_mapped_relation(relation_map, tail.input, origin)?,
            limit: require_mapped_expression(expression_map, tail.limit, origin)?,
            resolved_limit: tail.resolved_limit,
        })),
        RelationKind::MonotonicId(node) => Ok(RelationKind::MonotonicId(MonotonicId {
            input: require_mapped_relation(relation_map, node.input, origin)?,
            column_name: node.column_name,
        })),
        RelationKind::SparkPartitionId(node) => {
            Ok(RelationKind::SparkPartitionId(SparkPartitionId {
                input: require_mapped_relation(relation_map, node.input, origin)?,
                column_name: node.column_name,
            }))
        }
        RelationKind::SeededRandom(node) => Ok(RelationKind::SeededRandom(SeededRandom {
            input: require_mapped_relation(relation_map, node.input, origin)?,
            column_name: node.column_name,
            seed: node.seed,
        })),
        RelationKind::SchemaPivot(node) => Ok(RelationKind::SchemaPivot(SchemaPivot {
            input: require_mapped_relation(relation_map, node.input, origin)?,
            names: node.names.clone(),
            values: node.values.clone(),
        })),
        RelationKind::Extension(ext) => Ok(RelationKind::Extension(RelationExtension {
            site: ext.site,
            kind: ext.kind,
            payload_id: ext.payload_id,
            inputs: remap_relation_list(ext.inputs.as_slice(), relation_map)?,
            effect: ext.effect,
        })),
        RelationKind::ExchangeWrite(write) => Ok(RelationKind::ExchangeWrite(ExchangeWrite {
            input: require_mapped_relation(relation_map, write.input, origin)?,
            distribution: remap_exchange_distribution(&write.distribution, expression_map)?,
            mode: write.mode,
            placement: write.placement,
        })),
        RelationKind::ExchangeRead(read) => Ok(RelationKind::ExchangeRead(ExchangeRead {
            producer: require_mapped_relation(relation_map, read.producer, origin)?,
            mode: read.mode,
        })),
        RelationKind::FragmentInput(input_id) => Ok(RelationKind::FragmentInput(*input_id)),
        RelationKind::SubqueryAlias(alias) => Ok(RelationKind::SubqueryAlias(SubqueryAlias {
            input: require_mapped_relation(relation_map, alias.input, origin)?,
            alias: alias.alias,
            qualifier: alias.qualifier.clone(),
            columns: alias.columns.clone(),
        })),
        RelationKind::WithCtes(with_ctes) => Ok(RelationKind::WithCtes(WithCtes {
            input: require_mapped_relation(relation_map, with_ctes.input, origin)?,
            recursive: with_ctes.recursive,
            ctes: remap_cte_entries(with_ctes.ctes.as_slice(), relation_map)?,
        })),
        RelationKind::WithRelations(with_relations) => {
            Ok(RelationKind::WithRelations(WithRelations {
                root: require_mapped_relation(relation_map, with_relations.root, origin)?,
                references: remap_with_relation_entries(
                    with_relations.references.as_slice(),
                    relation_map,
                )?,
            }))
        }
        RelationKind::WithParameters(params) => Ok(RelationKind::WithParameters(WithParameters {
            input: require_mapped_relation(relation_map, params.input, origin)?,
            positional: remap_expression_list(params.positional.as_slice(), expression_map)?,
            named: remap_named_param_entries(params.named.as_slice(), expression_map)?,
        })),
        RelationKind::NamedWindows(windows) => Ok(RelationKind::NamedWindows(NamedWindows {
            input: require_mapped_relation(relation_map, windows.input, origin)?,
            windows: remap_named_window_entries(windows.windows.as_slice(), expression_map)?,
        })),
        RelationKind::PlanIdScope(scope) => Ok(RelationKind::PlanIdScope(PlanIdScope {
            input: require_mapped_relation(relation_map, scope.input, origin)?,
            plan_id: scope.plan_id,
        })),
        RelationKind::Hint(hint) => Ok(RelationKind::Hint(Hint {
            input: require_mapped_relation(relation_map, hint.input, origin)?,
            name: hint.name,
            parameters: remap_expression_list(hint.parameters.as_slice(), expression_map)?,
        })),
        RelationKind::SurfaceOp(op) => Ok(RelationKind::SurfaceOp(remap_surface_op(
            op,
            relation_map,
            expression_map,
        )?)),
    }
}

fn remap_relation(
    relation: &Relation,
    relation_map: &[Option<RelationId>],
    expression_map: &[Option<ExpressionId>],
) -> PlanResult<Relation> {
    let kind = remap_relation_kind(&relation.kind, relation_map, expression_map)?;
    Ok(Relation {
        kind,
        schema: relation.schema.clone(),
        origin: relation.origin,
    })
}

fn remap_all_commands(
    commands: &[Command],
    relation_map: &[Option<RelationId>],
    expression_map: &[Option<ExpressionId>],
) -> PlanResult<Vec<Command>> {
    let mut out = Vec::with_capacity(commands.len());
    for command in commands {
        let kind = match &command.kind {
            CommandKind::Dml(dml) => CommandKind::Dml(remap_dml_command(
                dml,
                relation_map,
                expression_map,
                command.origin,
            )?),
            other => other.clone(),
        };
        out.push(Command {
            kind,
            schema: command.schema.clone(),
            effect: command.effect,
            placement: command.placement,
            requires_driver_handle: command.requires_driver_handle,
            origin: command.origin,
        });
    }
    Ok(out)
}

fn remap_opt_expression(
    expr: Option<ExpressionId>,
    expression_map: &[Option<ExpressionId>],
) -> PlanResult<Option<ExpressionId>> {
    match expr {
        Some(id) => Ok(Some(require_mapped_expression(
            expression_map,
            id,
            Origin::none(),
        )?)),
        None => Ok(None),
    }
}

fn remap_dml_command(
    dml: &DmlCommand,
    relation_map: &[Option<RelationId>],
    expression_map: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<DmlCommand> {
    match dml {
        DmlCommand::Delete {
            site,
            payload_id,
            target,
            condition,
        } => Ok(DmlCommand::Delete {
            site: *site,
            payload_id: *payload_id,
            target: require_mapped_relation(relation_map, *target, origin)?,
            condition: remap_opt_expression(*condition, expression_map)?,
        }),
        DmlCommand::Update {
            site,
            payload_id,
            target,
            condition,
            assignments,
        } => Ok(DmlCommand::Update {
            site: *site,
            payload_id: *payload_id,
            target: require_mapped_relation(relation_map, *target, origin)?,
            condition: remap_opt_expression(*condition, expression_map)?,
            assignments: remap_dml_assignments(assignments.as_slice(), expression_map, origin)?,
        }),
        DmlCommand::Merge {
            site,
            payload_id,
            target,
            source,
            match_condition,
            clauses,
        } => Ok(DmlCommand::Merge {
            site: *site,
            payload_id: *payload_id,
            target: require_mapped_relation(relation_map, *target, origin)?,
            source: require_mapped_relation(relation_map, *source, origin)?,
            match_condition: require_mapped_expression(expression_map, *match_condition, origin)?,
            clauses: remap_merge_clauses(clauses.as_slice(), expression_map, origin)?,
        }),
        DmlCommand::ScopedExpressions {
            target,
            source,
            items,
        } => {
            let mapped_source = match source {
                Some(src) => Some(require_mapped_relation(relation_map, *src, origin)?),
                None => None,
            };
            Ok(DmlCommand::ScopedExpressions {
                target: require_mapped_relation(relation_map, *target, origin)?,
                source: mapped_source,
                items: remap_scoped_dml_exprs(items.as_slice(), expression_map, origin)?,
            })
        }
    }
}

fn remap_dml_assignments(
    assignments: &[DmlAssignment],
    expression_map: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<DmlAssignment>> {
    let mut out = Vec::with_capacity(assignments.len());
    for assignment in assignments {
        out.push(DmlAssignment {
            target_column: assignment.target_column.clone(),
            value: require_mapped_expression(expression_map, assignment.value, origin)?,
        });
    }
    Ok(out)
}

fn remap_merge_clauses(
    clauses: &[MergeClause],
    expression_map: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<MergeClause>> {
    let mut out = Vec::with_capacity(clauses.len());
    for clause in clauses {
        let condition = remap_opt_expression(clause.condition, expression_map)?;
        let action = remap_merge_action(&clause.action, expression_map, origin)?;
        out.push(MergeClause {
            kind: clause.kind,
            condition,
            action,
        });
    }
    Ok(out)
}

fn remap_merge_action(
    action: &MergeActionKind,
    expression_map: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<MergeActionKind> {
    match action {
        MergeActionKind::Delete => Ok(MergeActionKind::Delete),
        MergeActionKind::UpdateAll => Ok(MergeActionKind::UpdateAll),
        MergeActionKind::InsertAll => Ok(MergeActionKind::InsertAll),
        MergeActionKind::UpdateSet(assignments) => Ok(MergeActionKind::UpdateSet(
            remap_dml_assignments(assignments.as_slice(), expression_map, origin)?,
        )),
        MergeActionKind::InsertColumns { columns, values } => Ok(MergeActionKind::InsertColumns {
            columns: columns.clone(),
            values: remap_expression_list(values.as_slice(), expression_map)?,
        }),
    }
}

fn remap_scoped_dml_exprs(
    items: &[ScopedDmlExpr],
    expression_map: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<ScopedDmlExpr>> {
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        out.push(ScopedDmlExpr {
            expression: require_mapped_expression(expression_map, item.expression, origin)?,
            scope: item.scope,
        });
    }
    Ok(out)
}
