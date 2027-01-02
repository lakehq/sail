// SPDX-License-Identifier: Apache-2.0

mod helpers;
mod rewrite;
mod worklist;

use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    CommandId, Origin, PlanGraph, PlanRoot, Relation, RelationId, RelationKind,
};
use sail_plan_macro::rule;

use crate::analysis::bind_scopes::worklist::{LexicalScope, bind_relation_iterative};

/// Binds top-down lexical scopes (`WithParameters`, `WithRelations`, `NamedWindows`, `WithCtes`)
/// before asynchronous source resolution and surface desugaring.
#[rule(
    method = run,
    requires(InputSyntaxValid),
    ensures(InputSyntaxValid),
    preserves(),
)]
pub struct BindScopes;

impl BindScopes {
    fn run(&self, mut graph: PlanGraph) -> PlanResult<PlanGraph> {
        let case_sensitive = graph.context().semantic.case_sensitive;
        if !has_any_scope_node(&graph) {
            return Ok(graph);
        }
        let scope = LexicalScope::empty(case_sensitive);
        match graph.root() {
            PlanRoot::Relation(root) => {
                let bound = bind_relation_iterative(&mut graph, root, scope)?;
                graph.set_relation_root(bound)?;
            }
            PlanRoot::Command(_) => {
                let reachable_commands = graph.reachable_commands();
                bind_reachable_command_inputs(&mut graph, reachable_commands.as_slice(), &scope)?;
            }
        }
        graph.compact()
    }
}

fn bind_reachable_command_inputs(
    graph: &mut PlanGraph,
    reachable_commands: &[bool],
    scope: &LexicalScope,
) -> PlanResult<()> {
    let command_count = graph.commands().len();
    let mut command_index = 0usize;
    while command_index < command_count {
        if command_index < reachable_commands.len() && reachable_commands[command_index] {
            let command_id = CommandId(command_index as u32);
            let Some(command) = graph.command(command_id).cloned() else {
                return Err(PlanError::InvalidIndex {
                    origin: Origin::none(),
                });
            };
            let mut inputs = Vec::new();
            command.push_input_relations(&mut inputs);
            if !inputs.is_empty() {
                let bound_inputs = bind_command_inputs(graph, inputs.as_slice(), scope)?;
                apply_bound_command_inputs(
                    graph,
                    command_id,
                    inputs.as_slice(),
                    bound_inputs.as_slice(),
                )?;
            }
        }
        command_index += 1;
    }
    Ok(())
}

fn bind_command_inputs(
    graph: &mut PlanGraph,
    inputs: &[RelationId],
    scope: &LexicalScope,
) -> PlanResult<Vec<RelationId>> {
    let mut out = Vec::with_capacity(inputs.len());
    for &input in inputs {
        out.push(bind_relation_iterative(graph, input, scope.clone())?);
    }
    Ok(out)
}

fn apply_bound_command_inputs(
    graph: &mut PlanGraph,
    command_id: CommandId,
    original: &[RelationId],
    bound: &[RelationId],
) -> PlanResult<()> {
    let Some(command) = graph.command(command_id).cloned() else {
        return Err(PlanError::InvalidIndex {
            origin: Origin::none(),
        });
    };
    let relation_count = graph.relations().len();
    let mut relation_map = Vec::with_capacity(relation_count);
    let mut i = 0usize;
    while i < relation_count {
        relation_map.push(Some(RelationId(i as u32)));
        i += 1;
    }
    let mut k = 0usize;
    while k < original.len() && k < bound.len() {
        let idx = original[k].0 as usize;
        if idx < relation_map.len() {
            relation_map[idx] = Some(bound[k]);
        }
        k += 1;
    }
    let remapped = command.remap_relations(relation_map.as_slice())?;
    if let Some(slot) = graph.command_mut(command_id) {
        *slot = remapped;
    }
    Ok(())
}

fn has_any_scope_node(graph: &PlanGraph) -> bool {
    let reachable = graph.reachable_relations();
    let relations = graph.relations();
    let mut found = false;
    let mut i = 0;
    while i < relations.len() {
        if is_reachable_scope_node(relations, reachable.as_slice(), i) {
            found = true;
        }
        i += 1;
    }
    found
}

fn is_reachable_scope_node(relations: &[Relation], reachable: &[bool], i: usize) -> bool {
    if i < reachable.len() && reachable[i] {
        is_scope_relation_kind(&relations[i].kind)
    } else {
        false
    }
}

fn is_scope_relation_kind(kind: &RelationKind) -> bool {
    matches!(
        kind,
        RelationKind::WithCtes(_)
            | RelationKind::WithRelations(_)
            | RelationKind::WithParameters(_)
            | RelationKind::NamedWindows(_)
    )
}
