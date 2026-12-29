// SPDX-License-Identifier: Apache-2.0

pub mod catalog;
pub mod scope;
pub mod write;

use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    Command, CommandId, DynamicExpressionStatus, ExpressionId, Origin, PlanGraph, ScopedExpression,
};
pub use sail_plan_core::rewrite::CommandExprRewriter;

pub use crate::analysis::command::catalog::table::is_skipped_if_exists_check_constraint;
pub use crate::analysis::command::catalog::view::is_temp_view_schema_stub_allowed;
pub use crate::analysis::command::scope::{
    combine_relation_schemas, command_primary_input, resolve_expression_scope_schema,
};
pub use crate::analysis::command::write::assignment::{
    AssignmentDestinationError, ResolvedAssignmentDestination, StoreAssignmentMode,
    is_store_assignment_compatible, is_unshadowed_default_keyword, resolve_assignment_destinations,
};
pub use crate::analysis::command::write::evolution::{
    EvolvedSchemaPlan, SchemaEvolutionError, evolve_target_schema,
};
pub use crate::analysis::command::write::insert::{
    InsertOptionPolicyContext, NormalizedInsertPolicy, WriteOptionPolicyError,
    apply_insert_default_fragments, find_command_option_ci, has_default_column_value,
    has_replace_matching_command_options, insert_default_slot_count,
    normalize_insert_option_policy,
};
pub use crate::analysis::command::write::is_target_required_before_scans;
pub use crate::analysis::command::write::mapping::{
    ColumnMappingError, MappedWriteColumn, ResolvedColumnMapping, resolve_column_mapping,
};
pub use crate::analysis::command::write::merge::{
    MergeClauseOrderViolation, check_merge_clause_order, validate_merge_clause_order,
};
pub use crate::analysis::command::write::target::{
    CreateTableTargetDisposition, CreateTableTargetFacts, InsertTargetClassificationError,
    InsertTargetDisposition, InsertTargetFacts, classify_create_table_target,
    classify_insert_target,
};

/// Pushes the analyzer-scoped root expressions of `command`, respecting conditional skip guards.
pub fn push_analyzed_command_expressions(command: &Command, out: &mut Vec<ExpressionId>) {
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

/// Returns every reachable `CommandId` that owns one or more active root expressions.
pub fn reachable_commands_with_expressions(graph: &PlanGraph) -> Vec<CommandId> {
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

/// Returns true when any reachable command requires its host target metadata before dependent
/// scan relations can be collected.
pub fn has_command_requiring_target_before_scans(graph: &PlanGraph) -> bool {
    let reachable = graph.reachable_commands();
    let mut i = 0usize;
    while i < graph.commands().len() {
        if i < reachable.len()
            && reachable[i]
            && is_target_required_before_scans(graph, &graph.commands()[i])
        {
            return true;
        }
        i += 1;
    }
    false
}

/// Rewrites every active root expression attached to `command_id` using `rewriter`.
/// Each use is rewritten against its derived `ExpressionScope` and `ExpressionUseContext`, and
/// installed back into its exact slot so shared `ExpressionId` occurrences across distinct scopes
/// never overwrite one another. Optional dynamic expressions (`context.required == false`) record
/// `DynamicExpressionStatus::Failed` on error instead of aborting the operation.
pub fn rewrite_command_expressions<R: CommandExprRewriter>(
    graph: &mut PlanGraph,
    command_id: CommandId,
    rewriter: &mut R,
) -> PlanResult<()> {
    let Some(command) = graph.command(command_id).cloned() else {
        return Err(PlanError::InvalidIndex {
            origin: Origin::none(),
        });
    };
    if is_skipped_if_exists_check_constraint(&command) {
        return Ok(());
    }
    let mut items: Vec<ScopedExpression> = Vec::new();
    command.push_scoped_expressions(&mut items);
    if items.is_empty() {
        return Ok(());
    }
    let static_count = count_static_scoped_expressions(&command);
    let (rewritten_ids, failed_dynamic_slots) =
        rewrite_scoped_items(graph, command_id, items.as_slice(), static_count, rewriter)?;
    if let Some(slot) = graph.command_mut(command_id) {
        slot.apply_scoped_expressions(rewritten_ids.as_slice());
        mark_failed_dynamic_expressions(slot, failed_dynamic_slots.as_slice());
    }
    Ok(())
}

fn rewrite_scoped_items<R: CommandExprRewriter>(
    graph: &mut PlanGraph,
    command_id: CommandId,
    items: &[ScopedExpression],
    static_count: usize,
    rewriter: &mut R,
) -> PlanResult<(Vec<ExpressionId>, Vec<usize>)> {
    let mut rewritten_ids = Vec::with_capacity(items.len());
    let mut failed_dynamic_slots: Vec<usize> = Vec::new();
    let mut idx = 0usize;
    while idx < items.len() {
        let item = &items[idx];
        match rewriter.rewrite_expr(
            graph,
            command_id,
            item.expression,
            &item.scope,
            item.context,
        ) {
            Ok(new_id) => rewritten_ids.push(new_id),
            Err(err) => {
                if !item.context.required && idx >= static_count {
                    rewritten_ids.push(item.expression);
                    failed_dynamic_slots.push(idx - static_count);
                } else {
                    return Err(err);
                }
            }
        }
        idx += 1;
    }
    Ok((rewritten_ids, failed_dynamic_slots))
}

/// Marks every non-failed `DynamicExpression` on `command_id` whose expression type is ready as
/// `DynamicExpressionStatus::Resolved`.
pub fn mark_resolved_dynamic_expressions(graph: &mut PlanGraph, command_id: CommandId) {
    let mut ready_flags: Vec<bool> = Vec::new();
    if let Some(cmd) = graph.command(command_id) {
        let mut i = 0usize;
        while i < cmd.dynamic_expressions.len() {
            let dyn_expr = &cmd.dynamic_expressions[i];
            let ready = !matches!(dyn_expr.status, DynamicExpressionStatus::Failed)
                && graph
                    .expression(dyn_expr.expression)
                    .is_some_and(|e| e.field.is_ready());
            ready_flags.push(ready);
            i += 1;
        }
    }
    if let Some(cmd) = graph.command_mut(command_id) {
        let mut i = 0usize;
        while i < ready_flags.len() && i < cmd.dynamic_expressions.len() {
            if ready_flags[i] {
                cmd.dynamic_expressions[i].status = DynamicExpressionStatus::Resolved;
            }
            i += 1;
        }
    }
}

fn count_static_scoped_expressions(command: &Command) -> usize {
    if command.defer_command_expressions {
        return 0;
    }
    let mut static_items = Vec::new();
    command.kind.push_scoped_expressions(&mut static_items);
    static_items.len()
}

fn mark_failed_dynamic_expressions(command: &mut Command, failed_active_offsets: &[usize]) {
    if failed_active_offsets.is_empty() {
        return;
    }
    let mut active_offset = 0usize;
    let mut i = 0usize;
    while i < command.dynamic_expressions.len() {
        if !matches!(
            command.dynamic_expressions[i].status,
            DynamicExpressionStatus::Failed
        ) {
            if has_index(failed_active_offsets, active_offset) {
                command.dynamic_expressions[i].status = DynamicExpressionStatus::Failed;
            }
            active_offset += 1;
        }
        i += 1;
    }
}

fn has_index(values: &[usize], needle: usize) -> bool {
    let mut i = 0usize;
    while i < values.len() {
        if values[i] == needle {
            return true;
        }
        i += 1;
    }
    false
}
