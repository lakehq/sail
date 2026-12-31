// SPDX-License-Identifier: Apache-2.0

use crate::graph::deferred::Deferred;
use crate::graph::expression::{
    CallArgument, Expression, ExpressionKind, GroupingSetExpression, SortOrderExpression,
    WindowFrameBoundary, WindowSpec,
};
use crate::graph::id::ExpressionId;

impl Expression {
    /// Remaps every direct child `ExpressionId` in place using `(from, to)` replacement pairs.
    pub fn remap_children_from_pairs(&mut self, pairs: &[(ExpressionId, ExpressionId)]) {
        if pairs.is_empty() {
            return;
        }
        match &mut self.kind {
            ExpressionKind::Literal(_)
            | ExpressionKind::Column(_)
            | ExpressionKind::OuterReference { .. }
            | ExpressionKind::LambdaVariable { .. }
            | ExpressionKind::ScalarSubquery { .. }
            | ExpressionKind::Exists { .. }
            | ExpressionKind::TableArgument { .. }
            | ExpressionKind::ArgumentSlot(_)
            | ExpressionKind::UnresolvedRegex { .. }
            | ExpressionKind::Placeholder { .. }
            | ExpressionKind::DefaultColumnValue
            | ExpressionKind::UnresolvedTemporal { .. } => {}
            ExpressionKind::Wildcard { options, .. } => {
                if let Some(opts) = options
                    && let Some(replaces) = &mut opts.replace_columns
                {
                    let mut i = 0usize;
                    while i < replaces.len() {
                        replaces[i].expression =
                            find_expression_pair(pairs, replaces[i].expression);
                        i += 1;
                    }
                }
            }
            ExpressionKind::Unary { expression, .. } => {
                *expression = find_expression_pair(pairs, *expression);
            }
            ExpressionKind::Binary { left, right, .. } => {
                *left = find_expression_pair(pairs, *left);
                *right = find_expression_pair(pairs, *right);
            }
            ExpressionKind::Cast(cast) => {
                cast.expression = find_expression_pair(pairs, cast.expression);
            }
            ExpressionKind::Case(case) => {
                if let Some(operand) = &mut case.operand {
                    *operand = find_expression_pair(pairs, *operand);
                }
                remap_expression_pair_slice(case.when_then.as_mut_slice(), pairs);
                if let Some(else_expression) = &mut case.else_expression {
                    *else_expression = find_expression_pair(pairs, *else_expression);
                }
            }
            ExpressionKind::InList(in_list) => {
                in_list.expression = find_expression_pair(pairs, in_list.expression);
                remap_expression_id_slice(in_list.list.as_mut_slice(), pairs);
            }
            ExpressionKind::Like(like) => {
                like.expression = find_expression_pair(pairs, like.expression);
                like.pattern = find_expression_pair(pairs, like.pattern);
            }
            ExpressionKind::GetStructField(get) => {
                get.expression = find_expression_pair(pairs, get.expression);
            }
            ExpressionKind::ExtractValue { child, extraction } => {
                *child = find_expression_pair(pairs, *child);
                *extraction = find_expression_pair(pairs, *extraction);
            }
            ExpressionKind::UpdateFields(update) => {
                update.struct_expression = find_expression_pair(pairs, update.struct_expression);
                if let Some(value) = &mut update.value_expression {
                    *value = find_expression_pair(pairs, *value);
                }
            }
            ExpressionKind::FunctionCall(call) => {
                remap_call_argument_slice(call.arguments.as_mut_slice(), pairs);
                if let Some(filter) = &mut call.filter {
                    *filter = find_expression_pair(pairs, *filter);
                }
                remap_sort_order_slice(call.order_by.as_mut_slice(), pairs);
                if let Deferred::Pending(syntax) = &mut call.function {
                    if let Some(filter) = &mut syntax.filter {
                        *filter = find_expression_pair(pairs, *filter);
                    }
                    remap_sort_order_slice(syntax.order_by.as_mut_slice(), pairs);
                }
            }
            ExpressionKind::Window(window) => {
                window.function = find_expression_pair(pairs, window.function);
                remap_window_spec_children(&mut window.spec, pairs);
            }
            ExpressionKind::Lambda(lambda) => {
                lambda.body = find_expression_pair(pairs, lambda.body);
            }
            ExpressionKind::GroupingSet(grouping) => match grouping {
                GroupingSetExpression::Rollup(items) | GroupingSetExpression::Cube(items) => {
                    remap_expression_id_slice(items.as_mut_slice(), pairs);
                }
                GroupingSetExpression::GroupingSets(sets) => {
                    let mut i = 0usize;
                    while i < sets.len() {
                        remap_expression_id_slice(sets[i].as_mut_slice(), pairs);
                        i += 1;
                    }
                }
            },
            ExpressionKind::InSubquery { expression, .. } => {
                *expression = find_expression_pair(pairs, *expression);
            }
            ExpressionKind::Alias(alias) => {
                alias.expression = find_expression_pair(pairs, alias.expression);
            }
            ExpressionKind::MultiAlias(alias) => {
                alias.expression = find_expression_pair(pairs, alias.expression);
            }
            ExpressionKind::Between(between) => {
                between.expression = find_expression_pair(pairs, between.expression);
                between.low = find_expression_pair(pairs, between.low);
                between.high = find_expression_pair(pairs, between.high);
            }
            ExpressionKind::SubqueryRef { in_values, .. } => {
                remap_expression_id_slice(in_values.as_mut_slice(), pairs);
            }
            ExpressionKind::IdentifierClause { expression } => {
                *expression = find_expression_pair(pairs, *expression);
            }
            ExpressionKind::SortOrder(order) => {
                order.expression = find_expression_pair(pairs, order.expression);
            }
        }
    }
}

fn remap_expression_id_slice(items: &mut [ExpressionId], pairs: &[(ExpressionId, ExpressionId)]) {
    let mut i = 0usize;
    while i < items.len() {
        items[i] = find_expression_pair(pairs, items[i]);
        i += 1;
    }
}

fn remap_expression_pair_slice(
    items: &mut [(ExpressionId, ExpressionId)],
    pairs: &[(ExpressionId, ExpressionId)],
) {
    let mut i = 0usize;
    while i < items.len() {
        let (first, second) = items[i];
        items[i] = (
            find_expression_pair(pairs, first),
            find_expression_pair(pairs, second),
        );
        i += 1;
    }
}

fn remap_call_argument_slice(items: &mut [CallArgument], pairs: &[(ExpressionId, ExpressionId)]) {
    let mut i = 0usize;
    while i < items.len() {
        items[i].expression = find_expression_pair(pairs, items[i].expression);
        i += 1;
    }
}

fn remap_sort_order_slice(
    items: &mut [SortOrderExpression],
    pairs: &[(ExpressionId, ExpressionId)],
) {
    let mut i = 0usize;
    while i < items.len() {
        items[i].expression = find_expression_pair(pairs, items[i].expression);
        i += 1;
    }
}

fn find_expression_pair(pairs: &[(ExpressionId, ExpressionId)], id: ExpressionId) -> ExpressionId {
    let mut i = 0usize;
    while i < pairs.len() {
        if pairs[i].0 == id {
            return pairs[i].1;
        }
        i += 1;
    }
    id
}

fn remap_window_spec_children(spec: &mut WindowSpec, pairs: &[(ExpressionId, ExpressionId)]) {
    if let WindowSpec::Inline {
        cluster_by,
        partition_by,
        order_by,
        frame,
    } = spec
    {
        remap_expression_id_slice(cluster_by.as_mut_slice(), pairs);
        remap_expression_id_slice(partition_by.as_mut_slice(), pairs);
        remap_sort_order_slice(order_by.as_mut_slice(), pairs);
        if let Some(frame) = frame {
            remap_window_boundary_children(&mut frame.lower, pairs);
            remap_window_boundary_children(&mut frame.upper, pairs);
        }
    }
}

fn remap_window_boundary_children(
    boundary: &mut WindowFrameBoundary,
    pairs: &[(ExpressionId, ExpressionId)],
) {
    match boundary {
        WindowFrameBoundary::Preceding(id)
        | WindowFrameBoundary::Following(id)
        | WindowFrameBoundary::Value(id) => {
            *id = find_expression_pair(pairs, *id);
        }
        WindowFrameBoundary::UnboundedPreceding
        | WindowFrameBoundary::CurrentRow
        | WindowFrameBoundary::UnboundedFollowing => {}
    }
}
