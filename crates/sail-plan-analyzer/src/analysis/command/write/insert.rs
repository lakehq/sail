// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    CommandId, CommandKind, CommandOption, DataType, Expression, ExpressionFragment, ExpressionId,
    ExpressionKind, Insert, InsertMode, Origin, PlanGraph, RelationId, RelationKind, SelectItem,
    SymbolId, SymbolTable, TypedValue, WriteCommand,
};

/// Inputs governing portable option-derived write mode normalization.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct InsertOptionPolicyContext {
    pub is_overwrite: bool,
    pub honor_replace_where: bool,
    pub has_existing_target: bool,
    pub supports_replace_on: bool,
    pub default_dynamic_partition_overwrite: bool,
}

/// Portable semantic write mode normalized from `Insert.mode` and `Insert.input.options`.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum NormalizedInsertPolicy {
    KeepMode,
    DynamicPartitionOverwrite,
    ReplaceUsingText {
        raw_columns: SymbolId,
        apply_override: bool,
    },
    ReplaceOnText {
        raw_condition: SymbolId,
        target_alias: Option<SymbolId>,
        apply_override: bool,
    },
    ReplaceWhereText {
        raw_condition: SymbolId,
        target_alias: Option<SymbolId>,
    },
}

/// Portable conflict or invalid option error during write option normalization.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum WriteOptionPolicyError {
    OverwriteByFilterIncompatibleReplaceOnOrUsing,
    DynamicPartitionOverwriteIncompatibleReplaceOnOrUsing,
    IncompatibleReplaceOnUsingOrOverwriteSchema,
    IncompatibleDataChangeFalse,
    ReplaceOnRequiresExistingTarget,
    InvalidPartitionOverwriteMode(SymbolId),
}

/// Returns `true` when any expression currently in `graph` is `ExpressionKind::DefaultColumnValue`.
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

/// Replaces standalone `ExpressionKind::DefaultColumnValue` nodes inside `Insert` input
/// `Values` and `Project` relations using the slot-aligned default expression fragments resolved
/// from target table metadata. Rejects non-standalone `DEFAULT` uses.
pub(crate) fn apply_insert_default_fragments(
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

/// Returns the maximum slot count across `Values` and `Project` nodes inside an `Insert` input.
pub fn insert_default_slot_count(graph: &PlanGraph, start_relation: RelationId) -> usize {
    let mut max_slots = 0usize;
    let mut stack = vec![start_relation];
    let mut visited = vec![false; graph.relations().len()];
    while let Some(relation_id) = stack.pop() {
        let idx = relation_id.0 as usize;
        if idx < visited.len() && !visited[idx] {
            visited[idx] = true;
            max_slots = visit_slot_count_relation(graph, relation_id, &mut stack, max_slots);
        }
    }
    max_slots
}

/// Finds the last value matching `key_primary` or `key_alias` (ASCII case-insensitive) in
/// `options`.
pub fn find_command_option_ci(
    symbols: &SymbolTable,
    options: &[CommandOption],
    key_primary: &str,
    key_alias: &str,
) -> Option<SymbolId> {
    let mut i = options.len();
    while i > 0 {
        i -= 1;
        if let Some(opt_key) = symbols.get(options[i].key)
            && (opt_key.eq_ignore_ascii_case(key_primary)
                || opt_key.eq_ignore_ascii_case(key_alias))
        {
            return Some(options[i].value);
        }
    }
    None
}

/// Returns `true` when `options` contain a `replaceUsing` or `replaceOn` write option.
pub fn has_replace_matching_command_options(
    symbols: &SymbolTable,
    options: &[CommandOption],
) -> bool {
    find_command_option_ci(symbols, options, "replaceUsing", "replace_using").is_some()
        || find_command_option_ci(symbols, options, "replaceOn", "replace_on").is_some()
}

fn is_replace_where_mode(mode: &InsertMode) -> bool {
    matches!(mode, InsertMode::ReplaceWhere(_))
}

fn is_overwrite_partitions_mode(mode: &InsertMode) -> bool {
    matches!(mode, InsertMode::OverwritePartitions)
}

fn is_explicit_replace_mode(mode: &InsertMode) -> bool {
    matches!(
        mode,
        InsertMode::ReplaceWhere(_) | InsertMode::ReplaceOn(_) | InsertMode::ReplaceUsing(_)
    )
}

fn normalize_replace_on_or_using_policy(
    symbols: &SymbolTable,
    options: &[CommandOption],
    mode: &InsertMode,
    context: InsertOptionPolicyContext,
    has_replace_where: bool,
    replace_using_opt: Option<SymbolId>,
    replace_on_opt: Option<SymbolId>,
    target_alias: Option<SymbolId>,
) -> Result<NormalizedInsertPolicy, WriteOptionPolicyError> {
    let incompatible_replace_where = has_replace_where || is_replace_where_mode(mode);
    if incompatible_replace_where {
        return Err(WriteOptionPolicyError::OverwriteByFilterIncompatibleReplaceOnOrUsing);
    }
    let has_partition_overwrite_opt = find_command_option_ci(
        symbols,
        options,
        "partitionOverwriteMode",
        "partition_overwrite_mode",
    )
    .is_some();
    let incompatible_dynamic_partition =
        is_overwrite_partitions_mode(mode) || has_partition_overwrite_opt;
    if incompatible_dynamic_partition {
        return Err(WriteOptionPolicyError::DynamicPartitionOverwriteIncompatibleReplaceOnOrUsing);
    }
    let overwrite_schema = is_option_eq_ci(
        symbols,
        find_command_option_ci(symbols, options, "overwriteSchema", "overwrite_schema"),
        "true",
    );
    let incompatible_on_using_or_schema = (replace_using_opt.is_some() && replace_on_opt.is_some())
        || (context.is_overwrite && overwrite_schema);
    if incompatible_on_using_or_schema {
        return Err(WriteOptionPolicyError::IncompatibleReplaceOnUsingOrOverwriteSchema);
    }
    if is_option_eq_ci(
        symbols,
        find_command_option_ci(symbols, options, "dataChange", "data_change"),
        "false",
    ) {
        return Err(WriteOptionPolicyError::IncompatibleDataChangeFalse);
    }
    if let Some(raw_columns) = replace_using_opt {
        return Ok(NormalizedInsertPolicy::ReplaceUsingText {
            raw_columns,
            apply_override: context.is_overwrite,
        });
    }
    if let Some(raw_condition) = replace_on_opt {
        let missing_existing_target =
            context.is_overwrite && context.supports_replace_on && !context.has_existing_target;
        if missing_existing_target {
            return Err(WriteOptionPolicyError::ReplaceOnRequiresExistingTarget);
        }
        return Ok(NormalizedInsertPolicy::ReplaceOnText {
            raw_condition,
            target_alias,
            apply_override: context.is_overwrite,
        });
    }
    Ok(NormalizedInsertPolicy::KeepMode)
}

fn resolve_dynamic_partition_overwrite(
    symbols: &SymbolTable,
    options: &[CommandOption],
    default_dynamic: bool,
) -> Result<bool, WriteOptionPolicyError> {
    let dynamic_opt = find_command_option_ci(
        symbols,
        options,
        "partitionOverwriteMode",
        "partition_overwrite_mode",
    );
    match dynamic_opt {
        Some(sym) => {
            if is_option_eq_ci(symbols, Some(sym), "dynamic") {
                Ok(true)
            } else if is_option_eq_ci(symbols, Some(sym), "static") {
                Ok(false)
            } else {
                Err(WriteOptionPolicyError::InvalidPartitionOverwriteMode(sym))
            }
        }
        None => {
            let overwrite_mode_opt =
                find_command_option_ci(symbols, options, "overwrite-mode", "overwrite-mode");
            if is_option_eq_ci(symbols, overwrite_mode_opt, "dynamic") {
                Ok(true)
            } else if is_option_eq_ci(symbols, overwrite_mode_opt, "static") {
                Ok(false)
            } else {
                Ok(default_dynamic)
            }
        }
    }
}

/// Normalizes option-derived write policies (`replaceWhere`, `replaceOn`, `replaceUsing`,
/// `targetAlias`, `partitionOverwriteMode`, `overwrite-mode`, `overwriteSchema`, `dataChange`)
/// in portable `sail-plan-analyzer` before frontend SQL expression parsing.
pub fn normalize_insert_option_policy(
    symbols: &SymbolTable,
    insert: &Insert,
    context: InsertOptionPolicyContext,
) -> Result<NormalizedInsertPolicy, WriteOptionPolicyError> {
    let options = insert.input.options.options.as_slice();
    let replace_where_opt =
        find_command_option_ci(symbols, options, "replaceWhere", "replace_where");
    let has_replace_where = context.honor_replace_where && replace_where_opt.is_some();
    let replace_using_opt =
        find_command_option_ci(symbols, options, "replaceUsing", "replace_using");
    let replace_on_opt = find_command_option_ci(symbols, options, "replaceOn", "replace_on");
    let target_alias = find_command_option_ci(symbols, options, "targetAlias", "target_alias");

    let has_replace_on_or_using = replace_using_opt.is_some() || replace_on_opt.is_some();
    if has_replace_on_or_using {
        return normalize_replace_on_or_using_policy(
            symbols,
            options,
            &insert.mode,
            context,
            has_replace_where,
            replace_using_opt,
            replace_on_opt,
            target_alias,
        );
    }

    let check_overwrite_options = !is_explicit_replace_mode(&insert.mode) && context.is_overwrite;
    if check_overwrite_options {
        if context.honor_replace_where
            && let Some(raw_condition) = replace_where_opt
        {
            return Ok(NormalizedInsertPolicy::ReplaceWhereText {
                raw_condition,
                target_alias,
            });
        }
        let is_dynamic = resolve_dynamic_partition_overwrite(
            symbols,
            options,
            context.default_dynamic_partition_overwrite,
        )?;
        if is_dynamic {
            return Ok(NormalizedInsertPolicy::DynamicPartitionOverwrite);
        }
    }

    Ok(NormalizedInsertPolicy::KeepMode)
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
        Some(relation) => Some(relation.kind.clone()),
        None => None,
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
    stack: &mut Vec<RelationId>,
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

fn rewrite_values_defaults(
    graph: &mut PlanGraph,
    rows: &mut [Vec<ExpressionId>],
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

fn visit_slot_count_relation(
    graph: &PlanGraph,
    relation_id: RelationId,
    stack: &mut Vec<RelationId>,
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

fn max_values_row_len(rows: &[Vec<ExpressionId>]) -> usize {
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

fn is_option_eq_ci(symbols: &SymbolTable, value: Option<SymbolId>, expected: &str) -> bool {
    match value {
        Some(sym) => match symbols.get(sym) {
            Some(text) => text.eq_ignore_ascii_case(expected),
            None => false,
        },
        None => false,
    }
}
