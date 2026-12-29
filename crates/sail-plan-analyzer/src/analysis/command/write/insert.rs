// SPDX-License-Identifier: Apache-2.0

use alloc::vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    CommandId, CommandKind, DataType, Expression, ExpressionFragment, ExpressionId, ExpressionKind,
    Origin, PlanGraph, RelationId, RelationKind, SelectItem, TypedValue, WriteCommand,
};

/// Returns true when any expression currently in `graph` is `ExpressionKind::DefaultColumnValue`.
pub fn has_default_column_value(graph: &PlanGraph) -> bool {
    let expressions = graph.expressions();
    let mut i = 0usize;
    while i < expressions.len() {
        if matches!(expressions[i].kind, ExpressionKind::DefaultColumnValue) {
            return true;
        }
        i += 1;
    }
    false
}

fn insert_input_relation(graph: &PlanGraph, command_id: CommandId) -> Option<RelationId> {
    match graph.command(command_id) {
        Some(cmd) => match &cmd.kind {
            CommandKind::Write(WriteCommand::Insert(insert)) => Some(insert.input.relation),
            _ => None,
        },
        None => None,
    }
}

#[expect(
    clippy::manual_map,
    reason = "explicit match avoids closures for Lean extraction"
)]
fn clone_relation_kind(graph: &PlanGraph, relation_id: RelationId) -> Option<RelationKind> {
    match graph.relation(relation_id) {
        Some(r) => Some(r.kind.clone()),
        None => None,
    }
}

/// Replaces standalone `ExpressionKind::DefaultColumnValue` nodes inside `Insert` input
/// `Values` and `Project` relations using the slot-aligned default expression fragments resolved
/// from target table metadata. Rejects non-standalone `DEFAULT` uses.
pub fn apply_insert_default_fragments(
    graph: &mut PlanGraph,
    command_id: CommandId,
    slot_defaults: &[Option<ExpressionFragment>],
) -> PlanResult<()> {
    match insert_input_relation(graph, command_id) {
        Some(start_relation) => {
            apply_insert_defaults_worklist(graph, start_relation, slot_defaults)
        }
        None => Ok(()),
    }
}

fn apply_insert_defaults_worklist(
    graph: &mut PlanGraph,
    start_relation: RelationId,
    slot_defaults: &[Option<ExpressionFragment>],
) -> PlanResult<()> {
    let mut stack = vec![start_relation];
    let mut visited = vec![false; graph.relations().len()];
    while let Some(relation_id) = stack.pop() {
        let idx = relation_id.0 as usize;
        if idx < visited.len() && !visited[idx] {
            visited[idx] = true;
            apply_insert_defaults_to_relation(graph, relation_id, slot_defaults, &mut stack)?;
        }
    }
    Ok(())
}

fn apply_insert_defaults_to_relation(
    graph: &mut PlanGraph,
    relation_id: RelationId,
    slot_defaults: &[Option<ExpressionFragment>],
    stack: &mut alloc::vec::Vec<RelationId>,
) -> PlanResult<()> {
    let Some(kind) = clone_relation_kind(graph, relation_id) else {
        return Ok(());
    };
    match kind {
        RelationKind::Values(mut values) => {
            let modified =
                rewrite_values_defaults(graph, values.rows.as_mut_slice(), slot_defaults)?;
            if modified && let Some(relation) = graph.relation_mut(relation_id) {
                relation.kind = RelationKind::Values(values);
            }
        }
        RelationKind::Project(mut project) => {
            let modified =
                rewrite_project_defaults(graph, project.items.as_mut_slice(), slot_defaults)?;
            let next_input = project.input;
            if modified && let Some(relation) = graph.relation_mut(relation_id) {
                relation.kind = RelationKind::Project(project);
            }
            stack.push(next_input);
        }
        RelationKind::SubqueryAlias(s) => stack.push(s.input),
        RelationKind::Limit(l) => stack.push(l.input),
        RelationKind::Sort(s) => stack.push(s.input),
        RelationKind::Filter(f) => stack.push(f.input),
        RelationKind::SetOperation(s) => {
            stack.push(s.left);
            stack.push(s.right);
        }
        _ => {}
    }
    Ok(())
}

fn rewrite_values_row_defaults(
    graph: &mut PlanGraph,
    row: &mut [ExpressionId],
    slot_defaults: &[Option<ExpressionFragment>],
) -> PlanResult<bool> {
    let mut modified = false;
    let mut slot_i = 0usize;
    while slot_i < row.len() {
        let expr_id = row[slot_i];
        if has_default_expression(graph, expr_id) {
            if !is_standalone_default_expression(graph, expr_id) {
                let origin = match graph.expression(expr_id) {
                    Some(e) => e.origin,
                    None => Origin::none(),
                };
                return Err(PlanError::InvalidGraph { origin });
            }
            let replacement = import_slot_default(graph, slot_defaults, slot_i)?;
            row[slot_i] = replacement;
            modified = true;
        }
        slot_i += 1;
    }
    Ok(modified)
}

fn rewrite_values_defaults(
    graph: &mut PlanGraph,
    rows: &mut [alloc::vec::Vec<ExpressionId>],
    slot_defaults: &[Option<ExpressionFragment>],
) -> PlanResult<bool> {
    let mut modified = false;
    let mut row_i = 0usize;
    while row_i < rows.len() {
        if rewrite_values_row_defaults(graph, rows[row_i].as_mut_slice(), slot_defaults)? {
            modified = true;
        }
        row_i += 1;
    }
    Ok(modified)
}

fn rewrite_project_defaults(
    graph: &mut PlanGraph,
    items: &mut [SelectItem],
    slot_defaults: &[Option<ExpressionFragment>],
) -> PlanResult<bool> {
    let mut modified = false;
    let mut slot_i = 0usize;
    while slot_i < items.len() {
        if let SelectItem::Expression { expression, .. } = &mut items[slot_i] {
            let expr_id = *expression;
            if has_default_expression(graph, expr_id) {
                if !is_standalone_default_expression(graph, expr_id) {
                    let origin = match graph.expression(expr_id) {
                        Some(e) => e.origin,
                        None => Origin::none(),
                    };
                    return Err(PlanError::InvalidGraph { origin });
                }
                let replacement = import_slot_default(graph, slot_defaults, slot_i)?;
                *expression = replace_standalone_default(graph, expr_id, replacement)?;
                modified = true;
            }
        }
        slot_i += 1;
    }
    Ok(modified)
}

fn import_slot_default(
    graph: &mut PlanGraph,
    slot_defaults: &[Option<ExpressionFragment>],
    slot_idx: usize,
) -> PlanResult<ExpressionId> {
    if let Some(Some(fragment)) = slot_defaults.get(slot_idx) {
        let roots = graph.import_expression_fragment(fragment, &[], None)?;
        if !roots.is_empty() {
            return Ok(roots[0]);
        }
    }
    let null_dt = graph.add_data_type(DataType::Null)?;
    graph.add_expression(Expression::new(
        ExpressionKind::Literal(TypedValue {
            data_type: null_dt,
            value: None,
        }),
        Origin::none(),
    ))
}

fn has_default_expression(graph: &PlanGraph, root: ExpressionId) -> bool {
    let mut found = false;
    let mut stack = vec![root];
    let mut visited = vec![false; graph.expressions().len()];
    while let Some(id) = stack.pop() {
        let idx = id.0 as usize;
        if idx < visited.len() && !visited[idx] {
            visited[idx] = true;
            if let Some(expr) = graph.expression(id) {
                if matches!(expr.kind, ExpressionKind::DefaultColumnValue) {
                    found = true;
                } else {
                    expr.push_children(&mut stack);
                }
            }
        }
    }
    found
}

fn is_standalone_default_expression(graph: &PlanGraph, mut cur: ExpressionId) -> bool {
    let mut visited = vec![false; graph.expressions().len()];
    let mut done = false;
    let mut result = false;
    while !done {
        let idx = cur.0 as usize;
        if idx >= visited.len() || visited[idx] {
            done = true;
        } else {
            visited[idx] = true;
            match graph.expression(cur) {
                Some(expr) => match &expr.kind {
                    ExpressionKind::DefaultColumnValue => {
                        result = true;
                        done = true;
                    }
                    ExpressionKind::Alias(a) => cur = a.expression,
                    ExpressionKind::Cast(c) => cur = c.expression,
                    _ => done = true,
                },
                None => done = true,
            }
        }
    }
    result
}

fn replace_standalone_default(
    graph: &mut PlanGraph,
    root: ExpressionId,
    replacement: ExpressionId,
) -> PlanResult<ExpressionId> {
    let Some(expr) = graph.expression(root).cloned() else {
        return Ok(replacement);
    };
    match expr.kind {
        ExpressionKind::DefaultColumnValue => Ok(replacement),
        ExpressionKind::Alias(mut a) => {
            a.expression = replace_standalone_default(graph, a.expression, replacement)?;
            graph.add_expression(Expression::new(ExpressionKind::Alias(a), expr.origin))
        }
        ExpressionKind::Cast(mut c) => {
            c.expression = replace_standalone_default(graph, c.expression, replacement)?;
            graph.add_expression(Expression::new(ExpressionKind::Cast(c), expr.origin))
        }
        _ => Ok(replacement),
    }
}

fn max_values_row_len(rows: &[alloc::vec::Vec<ExpressionId>]) -> usize {
    let mut max_len = 0usize;
    let mut r = 0usize;
    while r < rows.len() {
        if rows[r].len() > max_len {
            max_len = rows[r].len();
        }
        r += 1;
    }
    max_len
}

fn visit_slot_count_rel(
    graph: &PlanGraph,
    relation_id: RelationId,
    stack: &mut alloc::vec::Vec<RelationId>,
    max_slots: usize,
) -> usize {
    let Some(relation) = graph.relation(relation_id) else {
        return max_slots;
    };
    match &relation.kind {
        RelationKind::Values(values) => {
            let row_max = max_values_row_len(values.rows.as_slice());
            if row_max > max_slots {
                row_max
            } else {
                max_slots
            }
        }
        RelationKind::Project(project) => {
            let count = project.items.len();
            stack.push(project.input);
            if count > max_slots { count } else { max_slots }
        }
        RelationKind::SubqueryAlias(s) => {
            stack.push(s.input);
            max_slots
        }
        RelationKind::Limit(l) => {
            stack.push(l.input);
            max_slots
        }
        RelationKind::Sort(s) => {
            stack.push(s.input);
            max_slots
        }
        RelationKind::Filter(f) => {
            stack.push(f.input);
            max_slots
        }
        RelationKind::SetOperation(s) => {
            stack.push(s.left);
            stack.push(s.right);
            max_slots
        }
        _ => max_slots,
    }
}

/// Returns the maximum slot count across `Values` and `Project` nodes inside an `Insert` input.
pub fn insert_default_slot_count(graph: &PlanGraph, start_relation: RelationId) -> usize {
    let mut max_slots = 0usize;
    let mut stack = vec![start_relation];
    let mut visited = vec![false; graph.relations().len()];
    while let Some(relation_id) = stack.pop() {
        let idx = relation_id.0 as usize;
        if idx < visited.len() && !visited[idx] {
            visited[idx] = true;
            max_slots = visit_slot_count_rel(graph, relation_id, &mut stack, max_slots);
        }
    }
    max_slots
}
