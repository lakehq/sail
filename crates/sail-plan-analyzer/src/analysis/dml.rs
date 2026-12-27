// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    CommandExprItem, CommandId, CommandKind, DmlCommand, ExpressionId, MergeActionKind,
    MergeClause, Origin, PlanGraph, RelationId, RelationSchema,
};
pub(crate) use sail_plan_core::rewrite::CommandExprRewriter;

/// Returns true when `command` is an `ALTER TABLE IF EXISTS ... ADD CONSTRAINT` whose target
/// table does not exist (no-op command), so its CHECK expression must not be analyzed against
/// an empty schema.
pub(crate) fn is_skipped_if_exists_check_constraint(
    command: &sail_plan_core::graph::Command,
) -> bool {
    matches!(
        &command.kind,
        CommandKind::Catalog(sail_plan_core::graph::CatalogCommand::AlterTable {
            if_exists: true,
            operation: sail_plan_core::graph::AlterTableOpCmd::AddCheckConstraint { .. },
            ..
        })
    ) && command.expression_target_schema.is_none()
}

/// Pushes the analyzer-scoped root expressions of `command`, respecting the `if_exists` no-op
/// guard for `AddCheckConstraint`.
pub(crate) fn push_analyzed_command_expressions(
    command: &sail_plan_core::graph::Command,
    out: &mut Vec<ExpressionId>,
) {
    if is_skipped_if_exists_check_constraint(command) {
        return;
    }
    let mut items = Vec::new();
    command.push_scoped_expressions(&mut items);
    let mut i = 0usize;
    while i < items.len() {
        out.push(items[i].expression);
        i += 1;
    }
}

/// Returns every reachable `CommandId` that owns one or more direct root expressions.
pub(crate) fn reachable_commands_with_expressions(graph: &PlanGraph) -> Vec<CommandId> {
    let reachable = graph.reachable_commands();
    let mut out = Vec::new();
    let mut i = 0usize;
    while i < graph.commands().len() {
        if i < reachable.len() && reachable[i] {
            let cmd = &graph.commands()[i];
            if !is_skipped_if_exists_check_constraint(cmd) {
                let mut exprs = Vec::new();
                cmd.push_scoped_expressions(&mut exprs);
                if !exprs.is_empty() {
                    out.push(CommandId(i as u32));
                }
            }
        }
        i += 1;
    }
    out
}

/// Returns `(target, optional_source)` when `command_id` is a `CommandKind::Dml`.
pub(crate) fn command_dml_relations(
    graph: &PlanGraph,
    command_id: CommandId,
) -> Option<(RelationId, Option<RelationId>)> {
    let command = graph.command(command_id)?;
    let CommandKind::Dml(dml) = &command.kind else {
        return None;
    };
    match dml {
        DmlCommand::Delete { target, .. } | DmlCommand::Update { target, .. } => {
            Some((*target, None))
        }
        DmlCommand::Merge { target, source, .. } => Some((*target, Some(*source))),
        DmlCommand::ScopedExpressions { target, source, .. } => Some((*target, *source)),
    }
}

/// Returns the primary input relation of `command_id`, if any (e.g. `WriteTo.input` or
/// `InsertInto.input`).
pub(crate) fn command_primary_input(
    graph: &PlanGraph,
    command_id: CommandId,
) -> Option<RelationId> {
    let command = graph.command(command_id)?;
    let mut inputs = Vec::new();
    command.push_input_relations(&mut inputs);
    if inputs.is_empty() {
        None
    } else {
        Some(inputs[0])
    }
}

/// Builds a combined `RelationSchema` containing target attributes followed by source attributes.
pub(crate) fn combine_relation_schemas(
    target: &RelationSchema,
    source: &RelationSchema,
) -> RelationSchema {
    let mut attributes = Vec::with_capacity(target.attributes.len() + source.attributes.len());
    for attr in &target.attributes {
        attributes.push(attr.clone());
    }
    for attr in &source.attributes {
        attributes.push(attr.clone());
    }
    RelationSchema::new(attributes)
}

fn rewrite_command_expr_items<R: CommandExprRewriter>(
    graph: &mut PlanGraph,
    command_id: CommandId,
    items: &[CommandExprItem],
    allow_default_flags: &[bool],
    expr_map: &mut [Option<ExpressionId>],
    rewriter: &mut R,
) -> PlanResult<()> {
    let mut idx = 0usize;
    while idx < items.len() {
        let item = items[idx];
        let allow_default = idx < allow_default_flags.len() && allow_default_flags[idx];
        let rewritten = rewriter.rewrite_expr(
            graph,
            command_id,
            item.expression,
            item.scope,
            allow_default,
        )?;
        let slot_idx = item.expression.0 as usize;
        if slot_idx < expr_map.len() {
            expr_map[slot_idx] = Some(rewritten);
        }
        idx += 1;
    }
    Ok(())
}

/// Rewrites every root expression attached to `command_id` using `rewriter`, preserving explicit
/// visibility scopes and remapping all expression references cleanly in place.
pub(crate) fn rewrite_command_expressions<R: CommandExprRewriter>(
    graph: &mut PlanGraph,
    command_id: CommandId,
    rewriter: &mut R,
) -> PlanResult<()> {
    let Some(command) = graph.command(command_id).cloned() else {
        return Err(PlanError::InvalidIndex {
            origin: Origin::none(),
        });
    };
    let mut items: Vec<CommandExprItem> = Vec::new();
    command.push_scoped_expressions(&mut items);
    if items.is_empty() {
        return Ok(());
    }
    let allow_default_flags = collect_default_keyword_flags(&command.kind, items.len());
    let orig_expr_len = graph.expressions().len();
    let mut expr_map: Vec<Option<ExpressionId>> = Vec::with_capacity(orig_expr_len);
    let mut i = 0usize;
    while i < orig_expr_len {
        expr_map.push(Some(ExpressionId(i as u32)));
        i += 1;
    }
    rewrite_command_expr_items(
        graph,
        command_id,
        items.as_slice(),
        allow_default_flags.as_slice(),
        expr_map.as_mut_slice(),
        rewriter,
    )?;
    let remapped = command.remap_expressions(expr_map.as_slice())?;
    if let Some(slot) = graph.command_mut(command_id) {
        slot.kind = remapped;
    }
    Ok(())
}

fn push_merge_clause_default_flags(clause: &MergeClause, flags: &mut Vec<bool>) {
    if clause.condition.is_some() {
        flags.push(false);
    }
    match &clause.action {
        MergeActionKind::Delete | MergeActionKind::UpdateAll | MergeActionKind::InsertAll => {}
        MergeActionKind::UpdateSet(assignments) => {
            let mut i = 0usize;
            while i < assignments.len() {
                flags.push(true);
                i += 1;
            }
        }
        MergeActionKind::InsertColumns { values, .. } => {
            let mut i = 0usize;
            while i < values.len() {
                flags.push(true);
                i += 1;
            }
        }
    }
}

/// Computes per-expression `allow_default_keyword` flags matching the order produced by
/// `Command::push_scoped_expressions`. Only DML assignment / insert values allow unshadowed
/// `DEFAULT`.
fn collect_default_keyword_flags(kind: &CommandKind, expected_len: usize) -> Vec<bool> {
    let CommandKind::Dml(dml) = kind else {
        return vec![false; expected_len];
    };
    let mut flags = Vec::with_capacity(expected_len);
    match dml {
        DmlCommand::Delete { condition, .. } => {
            if condition.is_some() {
                flags.push(false);
            }
        }
        DmlCommand::Update {
            condition,
            assignments,
            ..
        } => {
            if condition.is_some() {
                flags.push(false);
            }
            let mut i = 0usize;
            while i < assignments.len() {
                flags.push(true);
                i += 1;
            }
        }
        DmlCommand::Merge { clauses, .. } => {
            flags.push(false);
            let mut ci = 0usize;
            while ci < clauses.len() {
                push_merge_clause_default_flags(&clauses[ci], &mut flags);
                ci += 1;
            }
        }
        DmlCommand::ScopedExpressions { items, .. } => {
            let mut i = 0usize;
            while i < items.len() {
                flags.push(false);
                i += 1;
            }
        }
    }
    flags
}
