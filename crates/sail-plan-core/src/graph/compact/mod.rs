// SPDX-License-Identifier: Apache-2.0

mod reachability;

use alloc::vec;
use alloc::vec::Vec;

use crate::error::{PlanError, PlanResult};
use crate::graph::command::Command;
use crate::graph::expression::Expression;
use crate::graph::id::{CommandId, ExpressionId, RelationId};
use crate::graph::origin::Origin;
use crate::graph::relation::Relation;
use crate::graph::remap::{GraphIdMaps, remap_expression_kind, remap_relation_kind};
use crate::graph::{PlanGraph, PlanRoot};
use crate::rewrite::require_mapped_relation;

impl PlanGraph {
    /// Compacts the graph starting from an arbitrary `root`, extracting only its reachable
    /// closure without cloning unreachable commands, relations, or expressions.
    pub fn compact_from_root(&self, target_root: PlanRoot) -> PlanResult<PlanGraph> {
        if !self.is_valid_storage() {
            return Err(PlanError::InvalidStorage {
                origin: Origin::none(),
            });
        }
        let reachable_commands = self.reachable_commands_from(target_root);
        let reachable_relations =
            self.reachable_relations_from(target_root, reachable_commands.as_slice());
        let reachable_expressions = self.reachable_expressions_from(
            reachable_commands.as_slice(),
            reachable_relations.as_slice(),
        );

        let (relation_map, next_relation) =
            build_relation_index_map(reachable_relations.as_slice());
        let (expression_map, next_expression) =
            build_expression_index_map(reachable_expressions.as_slice());
        let maps = GraphIdMaps::expressions_and_relations(
            expression_map.as_slice(),
            relation_map.as_slice(),
        );

        let expressions = compact_expressions_slice(
            self.expressions.as_slice(),
            reachable_expressions.as_slice(),
            maps,
            next_expression as usize,
        )?;
        let relations = compact_relations_slice(
            self.relations.as_slice(),
            reachable_relations.as_slice(),
            maps,
            next_relation as usize,
        )?;
        let (commands, command_map) = compact_commands_slice(
            self.commands.as_slice(),
            reachable_commands.as_slice(),
            relation_map.as_slice(),
            expression_map.as_slice(),
        )?;
        let root = match target_root {
            PlanRoot::Relation(relation_id) => {
                let mapped =
                    require_mapped_relation(relation_map.as_slice(), relation_id, Origin::none())?;
                PlanRoot::Relation(mapped)
            }
            PlanRoot::Command(command_id) => {
                let Some(&Some(mapped)) = command_map.get(command_id.0 as usize) else {
                    return Err(PlanError::InvalidStorage {
                        origin: Origin::none(),
                    });
                };
                PlanRoot::Command(mapped)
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

    /// Compacts the graph from its root, dropping unreachable commands, relations, and
    /// expressions while preserving all reachable indices, schemas, resources, and contracts.
    pub fn compact(&self) -> PlanResult<PlanGraph> {
        self.compact_from_root(self.root)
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
        let expression_count = self.expressions.len();
        let (emit_order, mut expression_map) =
            compute_replaced_expression_order(self.expressions.as_slice(), replacements);
        apply_replacement_aliases(replacements, expression_map.as_mut_slice());
        let relation_map = build_identity_relation_map(self.relations.len());
        let maps = GraphIdMaps::expressions_and_relations(
            expression_map.as_slice(),
            relation_map.as_slice(),
        );
        let expressions =
            emit_ordered_expressions(self.expressions.as_slice(), emit_order.as_slice(), maps)?;
        let relations = remap_all_relations(self.relations.as_slice(), maps)?;
        let commands = remap_all_commands(
            self.commands.as_slice(),
            relation_map.as_slice(),
            expression_map.as_slice(),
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
        if expression_count > 0 {
            rebuilt.compact()
        } else {
            Ok(rebuilt)
        }
    }
}

#[derive(Clone, Copy)]
struct ExpressionReplacementContext<'a> {
    expressions: &'a [Expression],
    replacements: &'a [(ExpressionId, ExpressionId)],
}

impl<'a> ExpressionReplacementContext<'a> {
    fn visit_postorder(
        self,
        start: ExpressionId,
        state: &mut [u8],
        emit_order: &mut Vec<ExpressionId>,
        expression_map: &mut [Option<ExpressionId>],
    ) {
        let start_index = start.0 as usize;
        if start_index >= state.len() || state[start_index] != 0 {
            return;
        }
        let mut stack: Vec<(ExpressionId, bool)> = Vec::new();
        stack.push((start, false));
        while let Some((id, expanded)) = stack.pop() {
            self.step_postorder(id, expanded, state, emit_order, expression_map, &mut stack);
        }
    }

    fn step_postorder(
        self,
        id: ExpressionId,
        expanded: bool,
        state: &mut [u8],
        emit_order: &mut Vec<ExpressionId>,
        expression_map: &mut [Option<ExpressionId>],
        stack: &mut Vec<(ExpressionId, bool)>,
    ) {
        let index = id.0 as usize;
        if index >= state.len() {
            return;
        }
        if expanded {
            if state[index] != 2 {
                state[index] = 2;
                let mapped = ExpressionId(emit_order.len() as u32);
                emit_order.push(id);
                expression_map[index] = Some(mapped);
            }
        } else if state[index] == 0 {
            state[index] = 1;
            stack.push((id, true));
            let mut children = Vec::new();
            self.expressions[index].push_children(&mut children);
            push_unresolved_expression_children(
                children.as_slice(),
                self.replacements,
                state,
                stack,
            );
        }
    }
}

fn find_expression_replacement(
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

fn resolve_expression_target(
    replacements: &[(ExpressionId, ExpressionId)],
    mut id: ExpressionId,
) -> ExpressionId {
    let mut hops = 0usize;
    let max_hops = replacements.len();
    let mut done = false;
    while hops < max_hops && !done {
        hops += 1;
        match find_expression_replacement(replacements, id) {
            Some(next) => id = next,
            None => done = true,
        }
    }
    id
}

fn compute_replaced_expression_order(
    expressions: &[Expression],
    replacements: &[(ExpressionId, ExpressionId)],
) -> (Vec<ExpressionId>, Vec<Option<ExpressionId>>) {
    let count = expressions.len();
    let mut state = vec![0u8; count];
    let mut emit_order = Vec::with_capacity(count);
    let mut expression_map = vec![None; count];
    let context = ExpressionReplacementContext {
        expressions,
        replacements,
    };
    let mut i = 0usize;
    while i < count {
        let id = resolve_expression_target(replacements, ExpressionId(i as u32));
        context.visit_postorder(
            id,
            state.as_mut_slice(),
            &mut emit_order,
            expression_map.as_mut_slice(),
        );
        i += 1;
    }
    (emit_order, expression_map)
}

fn push_unresolved_expression_children(
    children: &[ExpressionId],
    replacements: &[(ExpressionId, ExpressionId)],
    state: &[u8],
    stack: &mut Vec<(ExpressionId, bool)>,
) {
    let mut i = children.len();
    while i > 0 {
        i -= 1;
        let child = resolve_expression_target(replacements, children[i]);
        let child_index = child.0 as usize;
        if child_index < state.len() && state[child_index] == 0 {
            stack.push((child, false));
        }
    }
}

fn apply_replacement_aliases(
    replacements: &[(ExpressionId, ExpressionId)],
    expression_map: &mut [Option<ExpressionId>],
) {
    let mut i = 0usize;
    while i < replacements.len() {
        let old_index = replacements[i].0.0 as usize;
        let target = resolve_expression_target(replacements, replacements[i].1);
        let target_index = target.0 as usize;
        if old_index < expression_map.len() && target_index < expression_map.len() {
            expression_map[old_index] = expression_map[target_index];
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

fn remap_compacted_expression(
    expression: &Expression,
    maps: GraphIdMaps<'_>,
) -> PlanResult<Expression> {
    let kind = remap_expression_kind(&expression.kind, maps, Origin::none())?;
    Ok(Expression {
        kind,
        field: expression.field.clone(),
        properties: expression.properties,
        origin: expression.origin,
    })
}

fn remap_compacted_relation(relation: &Relation, maps: GraphIdMaps<'_>) -> PlanResult<Relation> {
    let kind = remap_relation_kind(&relation.kind, maps, Origin::none())?;
    Ok(Relation {
        kind,
        schema: relation.schema.clone(),
        origin: relation.origin,
    })
}

fn emit_ordered_expressions(
    expressions: &[Expression],
    emit_order: &[ExpressionId],
    maps: GraphIdMaps<'_>,
) -> PlanResult<Vec<Expression>> {
    let mut out = Vec::with_capacity(emit_order.len());
    let mut i = 0usize;
    while i < emit_order.len() {
        let index = emit_order[i].0 as usize;
        if index >= expressions.len() {
            return Err(PlanError::InvalidIndex {
                origin: Origin::none(),
            });
        }
        out.push(remap_compacted_expression(&expressions[index], maps)?);
        i += 1;
    }
    Ok(out)
}

fn remap_all_relations(relations: &[Relation], maps: GraphIdMaps<'_>) -> PlanResult<Vec<Relation>> {
    let mut out = Vec::with_capacity(relations.len());
    let mut i = 0usize;
    while i < relations.len() {
        out.push(remap_compacted_relation(&relations[i], maps)?);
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
    maps: GraphIdMaps<'_>,
    capacity: usize,
) -> PlanResult<Vec<Expression>> {
    let mut compacted = Vec::with_capacity(capacity);
    for (i, expression) in expressions.iter().enumerate() {
        if i < reachable.len() && reachable[i] {
            compacted.push(remap_compacted_expression(expression, maps)?);
        }
    }
    Ok(compacted)
}

fn compact_relations_slice(
    relations: &[Relation],
    reachable: &[bool],
    maps: GraphIdMaps<'_>,
    capacity: usize,
) -> PlanResult<Vec<Relation>> {
    let mut compacted = Vec::with_capacity(capacity);
    for (i, relation) in relations.iter().enumerate() {
        if i < reachable.len() && reachable[i] {
            compacted.push(remap_compacted_relation(relation, maps)?);
        }
    }
    Ok(compacted)
}

fn compact_commands_slice(
    commands: &[Command],
    reachable: &[bool],
    relation_map: &[Option<RelationId>],
    expression_map: &[Option<ExpressionId>],
) -> PlanResult<(Vec<Command>, Vec<Option<CommandId>>)> {
    let mut command_map = vec![None; commands.len()];
    let mut compacted = Vec::new();
    let mut i = 0usize;
    while i < commands.len() {
        if i < reachable.len() && reachable[i] {
            let remapped =
                commands[i].remap_ids(relation_map, expression_map, command_map.as_slice())?;
            command_map[i] = Some(CommandId(compacted.len() as u32));
            compacted.push(remapped);
        }
        i += 1;
    }
    Ok((compacted, command_map))
}

fn remap_all_commands(
    commands: &[Command],
    relation_map: &[Option<RelationId>],
    expression_map: &[Option<ExpressionId>],
) -> PlanResult<Vec<Command>> {
    let mut command_map = Vec::with_capacity(commands.len());
    for i in 0..commands.len() {
        command_map.push(Some(CommandId(i as u32)));
    }
    let mut out = Vec::with_capacity(commands.len());
    for command in commands {
        out.push(command.remap_ids(relation_map, expression_map, command_map.as_slice())?);
    }
    Ok(out)
}
