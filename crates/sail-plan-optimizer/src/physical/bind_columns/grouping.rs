// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    AggregateOutputSlot, AggregateSlotMapping, Deferred, ExpressionId, ExpressionKind, FunctionId,
    FunctionKind, GroupingSetExpression, Origin, PlanGraph,
    expression_is_deterministic_for_grouping, expressions_equal_bound,
    expressions_equal_bound_display_key,
};

const MAX_CUBE_DIMENSIONS: usize = 20;
const MAX_GROUPING_SET_MASKS: usize = 1 << 20;

pub(crate) fn build_aggregate_slot_mapping(
    graph: &PlanGraph,
    grouping: &[ExpressionId],
    aggregates: &[ExpressionId],
    with_grouping_expressions: bool,
    schema_group_count: usize,
    origin: Origin,
) -> PlanResult<AggregateSlotMapping> {
    let mut flat_group_expressions = Vec::new();
    let mut raw_group_slots = Vec::new();
    let mut current_masks = vec![Vec::new()];
    let mut has_grouping_set_expr = false;

    let mut i = 0usize;
    while i < grouping.len() {
        let expr_id = grouping[i];
        step_group_expr(
            graph,
            expr_id,
            &mut flat_group_expressions,
            &mut raw_group_slots,
            &mut current_masks,
            &mut has_grouping_set_expr,
            origin,
        )?;
        i += 1;
    }

    if current_masks.is_empty() {
        current_masks.push(vec![false; flat_group_expressions.len()]);
    }
    if current_masks.len() > 1 {
        has_grouping_set_expr = true;
    }
    let has_grouping_sets = has_grouping_set_expr;
    let grouping_function_argument_slots = resolve_grouping_fn_arg_slots(
        graph,
        aggregates,
        flat_group_expressions.as_slice(),
        has_grouping_sets,
    );
    let mut output_slots = Vec::with_capacity(
        (if with_grouping_expressions {
            if schema_group_count > flat_group_expressions.len() {
                schema_group_count
            } else {
                flat_group_expressions.len()
            }
        } else {
            0
        }) + aggregates.len(),
    );
    if with_grouping_expressions {
        if schema_group_count == raw_group_slots.len()
            && raw_group_slots.len() > flat_group_expressions.len()
        {
            let mut r = 0usize;
            while r < raw_group_slots.len() {
                output_slots.push(AggregateOutputSlot::GroupingExpression(
                    raw_group_slots[r] as u32,
                ));
                r += 1;
            }
        } else {
            let use_dedup_output =
                schema_group_count > 0 && schema_group_count < flat_group_expressions.len();
            let mut g = 0usize;
            let mut emitted = 0usize;
            while g < flat_group_expressions.len() {
                let duplicate_prev = use_dedup_output
                    && has_prior_structurally_equal_expr(
                        graph,
                        flat_group_expressions.as_slice(),
                        g,
                        flat_group_expressions[g],
                    );
                if !duplicate_prev && (!use_dedup_output || emitted < schema_group_count) {
                    output_slots.push(AggregateOutputSlot::GroupingExpression(g as u32));
                    emitted += 1;
                }
                g += 1;
            }
        }
    }
    let mut a = 0usize;
    while a < aggregates.len() {
        output_slots.push(AggregateOutputSlot::AggregateExpression(a as u32));
        a += 1;
    }

    Ok(AggregateSlotMapping {
        flat_group_expressions,
        grouping_set_masks: current_masks,
        has_grouping_sets,
        grouping_function_argument_slots,
        output_slots,
    })
}

fn has_prior_structurally_equal_expr(
    graph: &PlanGraph,
    exprs: &[ExpressionId],
    limit: usize,
    needle: ExpressionId,
) -> bool {
    let mut i = 0usize;
    while i < limit {
        if expressions_equal_bound_display_key(graph, exprs[i], needle) {
            return true;
        }
        i += 1;
    }
    false
}

fn find_prior_structurally_equal_expr_index(
    graph: &PlanGraph,
    exprs: &[ExpressionId],
    needle: ExpressionId,
) -> Option<usize> {
    let mut i = 0usize;
    while i < exprs.len() {
        if expressions_equal_bound_display_key(graph, exprs[i], needle) {
            return Some(i);
        }
        i += 1;
    }
    None
}

fn extract_grouping_set_expr(
    graph: &PlanGraph,
    expr_id: ExpressionId,
) -> Option<(&GroupingSetExpression, Origin)> {
    let expr = graph.expression(expr_id)?;
    match &expr.kind {
        ExpressionKind::GroupingSet(gs) => Some((gs, expr.origin)),
        _ => None,
    }
}

fn step_group_expr(
    graph: &PlanGraph,
    expr_id: ExpressionId,
    flat_group_expressions: &mut Vec<ExpressionId>,
    raw_group_slots: &mut Vec<usize>,
    current_masks: &mut Vec<Vec<bool>>,
    has_grouping_set_expr: &mut bool,
    origin: Origin,
) -> PlanResult<()> {
    if let Some((gs, expr_origin)) = extract_grouping_set_expr(graph, expr_id) {
        *has_grouping_set_expr = true;
        let (sub_ids, sub_masks) = expand_grouping_set_masks(graph, gs, expr_origin)?;
        merge_grouping_step(
            graph,
            flat_group_expressions,
            raw_group_slots,
            current_masks,
            sub_ids.as_slice(),
            sub_masks.as_slice(),
            origin,
        )?;
    } else {
        let single_mask = vec![vec![false]];
        merge_grouping_step(
            graph,
            flat_group_expressions,
            raw_group_slots,
            current_masks,
            &[expr_id],
            single_mask.as_slice(),
            origin,
        )?;
    }
    Ok(())
}

fn merge_grouping_step(
    graph: &PlanGraph,
    flat_group_expressions: &mut Vec<ExpressionId>,
    raw_group_slots: &mut Vec<usize>,
    current_masks: &mut Vec<Vec<bool>>,
    sub_ids: &[ExpressionId],
    sub_masks: &[Vec<bool>],
    origin: Origin,
) -> PlanResult<()> {
    let left_len = current_masks.len();
    let right_len = sub_masks.len();
    if left_len > 0 && right_len > MAX_GROUPING_SET_MASKS / left_len {
        return Err(PlanError::ConstraintViolation { origin });
    }
    let mut sub_slots = Vec::with_capacity(sub_ids.len());
    let mut s = 0usize;
    while s < sub_ids.len() {
        let slot = match find_prior_structurally_equal_expr_index(
            graph,
            flat_group_expressions.as_slice(),
            sub_ids[s],
        ) {
            Some(existing) => existing,
            None => {
                let idx = flat_group_expressions.len();
                flat_group_expressions.push(sub_ids[s]);
                idx
            }
        };
        sub_slots.push(slot);
        raw_group_slots.push(slot);
        s += 1;
    }
    let new_width = flat_group_expressions.len();
    let mut out = Vec::with_capacity(left_len * right_len);
    let mut i = 0usize;
    while i < left_len {
        let mut j = 0usize;
        while j < right_len {
            let mut combined = vec![true; new_width];
            let mut k = 0usize;
            while k < current_masks[i].len() {
                combined[k] = current_masks[i][k];
                k += 1;
            }
            let mut m = 0usize;
            while m < sub_slots.len() && m < sub_masks[j].len() {
                let slot = sub_slots[m];
                combined[slot] = combined[slot] && sub_masks[j][m];
                m += 1;
            }
            out.push(combined);
            j += 1;
        }
        i += 1;
    }
    *current_masks = out;
    Ok(())
}

fn expand_grouping_set_masks(
    graph: &PlanGraph,
    gs: &GroupingSetExpression,
    origin: Origin,
) -> PlanResult<(Vec<ExpressionId>, Vec<Vec<bool>>)> {
    match gs {
        GroupingSetExpression::Rollup(items) => {
            let n = items.len();
            if n >= MAX_GROUPING_SET_MASKS {
                return Err(PlanError::ConstraintViolation { origin });
            }
            let mut masks = Vec::with_capacity(n + 1);
            let mut step = 0usize;
            while step <= n {
                masks.push(build_prefix_mask(n, step));
                step += 1;
            }
            Ok((items.clone(), masks))
        }
        GroupingSetExpression::Cube(items) => {
            let n = items.len();
            if n > MAX_CUBE_DIMENSIONS {
                return Err(PlanError::ConstraintViolation { origin });
            }
            let total = 1usize << n;
            let mut masks = Vec::with_capacity(total);
            let mut bits = 0usize;
            while bits < total {
                masks.push(build_cube_mask(n, bits));
                bits += 1;
            }
            Ok((items.clone(), masks))
        }
        GroupingSetExpression::GroupingSets(sets) => {
            if sets.len() > MAX_GROUPING_SET_MASKS {
                return Err(PlanError::ConstraintViolation { origin });
            }
            let mut unique_ids = Vec::new();
            let mut occurrence_slots = Vec::with_capacity(sets.len());
            let mut s = 0usize;
            while s < sets.len() {
                let slots = collect_grouping_set_occurrence_slots(
                    graph,
                    sets[s].as_slice(),
                    &mut unique_ids,
                );
                occurrence_slots.push(slots);
                s += 1;
            }
            let num_slots = unique_ids.len();
            let mut masks = Vec::with_capacity(sets.len());
            let mut m = 0usize;
            while m < occurrence_slots.len() {
                masks.push(build_mask_from_slots(
                    num_slots,
                    occurrence_slots[m].as_slice(),
                ));
                m += 1;
            }
            Ok((unique_ids, masks))
        }
    }
}

fn build_prefix_mask(n: usize, keep: usize) -> Vec<bool> {
    let mut mask = vec![true; n];
    let mut i = 0usize;
    while i < keep && i < n {
        mask[i] = false;
        i += 1;
    }
    mask
}

fn build_cube_mask(n: usize, bits: usize) -> Vec<bool> {
    let mut mask = Vec::with_capacity(n);
    let mut bit = 0usize;
    while bit < n {
        mask.push(((bits >> bit) & 1) == 1);
        bit += 1;
    }
    mask
}

fn find_first_shareable_bound_expr_pos(
    graph: &PlanGraph,
    haystack: &[ExpressionId],
    needle: ExpressionId,
) -> Option<usize> {
    let mut i = 0usize;
    while i < haystack.len() {
        if expression_is_deterministic_for_grouping(graph, haystack[i])
            && expressions_equal_bound(graph, haystack[i], needle)
        {
            return Some(i);
        }
        i += 1;
    }
    None
}

fn find_exact_expr_pos(haystack: &[ExpressionId], needle: ExpressionId) -> Option<usize> {
    let mut i = 0usize;
    while i < haystack.len() {
        if haystack[i] == needle {
            return Some(i);
        }
        i += 1;
    }
    None
}

fn find_last_bound_expr_pos(
    graph: &PlanGraph,
    haystack: &[ExpressionId],
    needle: ExpressionId,
) -> Option<usize> {
    let mut i = haystack.len();
    while i > 0 {
        i -= 1;
        if expressions_equal_bound(graph, haystack[i], needle) {
            return Some(i);
        }
    }
    None
}

fn collect_grouping_set_occurrence_slots(
    graph: &PlanGraph,
    set: &[ExpressionId],
    unique_ids: &mut Vec<ExpressionId>,
) -> Vec<usize> {
    let mut slots = Vec::with_capacity(set.len());
    let mut i = 0usize;
    while i < set.len() {
        let id = set[i];
        let slot = if expression_is_deterministic_for_grouping(graph, id) {
            match find_first_shareable_bound_expr_pos(graph, unique_ids.as_slice(), id) {
                Some(pos) => pos,
                None => {
                    let pos = unique_ids.len();
                    unique_ids.push(id);
                    pos
                }
            }
        } else {
            let pos = unique_ids.len();
            unique_ids.push(id);
            pos
        };
        slots.push(slot);
        i += 1;
    }
    slots
}

fn build_mask_from_slots(num_slots: usize, active_slots: &[usize]) -> Vec<bool> {
    let mut mask = vec![true; num_slots];
    let mut i = 0usize;
    while i < active_slots.len() {
        let pos = active_slots[i];
        if pos < num_slots {
            mask[pos] = false;
        }
        i += 1;
    }
    mask
}

fn resolve_grouping_fn_arg_slots(
    graph: &PlanGraph,
    aggregates: &[ExpressionId],
    flat_group_expressions: &[ExpressionId],
    has_grouping_sets: bool,
) -> Vec<Option<Vec<u32>>> {
    let mut out = Vec::with_capacity(aggregates.len());
    let mut i = 0usize;
    while i < aggregates.len() {
        let entry = if has_grouping_sets {
            resolve_grouping_function_slots(graph, aggregates[i], flat_group_expressions)
        } else {
            None
        };
        out.push(entry);
        i += 1;
    }
    out
}

fn resolve_grouping_function_slots(
    graph: &PlanGraph,
    expr_id: ExpressionId,
    flat_group_expressions: &[ExpressionId],
) -> Option<Vec<u32>> {
    let arg_ids = extract_grouping_fn_arg_ids(graph, expr_id)?;
    resolve_arg_ids_to_group_slots(graph, arg_ids.as_slice(), flat_group_expressions)
}

fn extract_grouping_fn_arg_ids(
    graph: &PlanGraph,
    expr_id: ExpressionId,
) -> Option<Vec<ExpressionId>> {
    let (fn_id, arg_ids) = extract_ready_call_fn_and_args(graph, expr_id)?;
    if is_grouping_fn_id(graph, fn_id) {
        Some(arg_ids)
    } else {
        None
    }
}

fn extract_ready_call_fn_and_args(
    graph: &PlanGraph,
    expr_id: ExpressionId,
) -> Option<(FunctionId, Vec<ExpressionId>)> {
    let expr = graph.expression(expr_id)?;
    let ExpressionKind::FunctionCall(call) = &expr.kind else {
        return None;
    };
    let Deferred::Ready(fn_id) = call.function else {
        return None;
    };
    let mut arg_ids = Vec::with_capacity(call.arguments.len());
    let mut j = 0usize;
    while j < call.arguments.len() {
        arg_ids.push(call.arguments[j].expression);
        j += 1;
    }
    Some((fn_id, arg_ids))
}

fn is_grouping_fn_id(graph: &PlanGraph, fn_id: FunctionId) -> bool {
    let Some(def) = graph.resources().function(fn_id) else {
        return false;
    };
    if def.kind != FunctionKind::Aggregate {
        return false;
    }
    let Some(name) = graph.symbols().get(def.key.name) else {
        return false;
    };
    name == "grouping" || name == "grouping_id"
}

fn resolve_arg_ids_to_group_slots(
    graph: &PlanGraph,
    arg_ids: &[ExpressionId],
    flat_group_expressions: &[ExpressionId],
) -> Option<Vec<u32>> {
    let mut slots = Vec::with_capacity(arg_ids.len());
    let mut j = 0usize;
    while j < arg_ids.len() {
        let pos = match find_exact_expr_pos(flat_group_expressions, arg_ids[j]) {
            Some(p) => p,
            None => find_last_bound_expr_pos(graph, flat_group_expressions, arg_ids[j])?,
        };
        slots.push(pos as u32);
        j += 1;
    }
    Some(slots)
}
