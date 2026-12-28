// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use crate::graph::PlanGraph;
use crate::graph::deferred::Deferred;
use crate::graph::expression::{
    CallArgument, CaseExpression, CastExpression, ColumnReference, ExpressionKind, FunctionCall,
    GetStructField, InListExpression, LikeExpression, SortOrderExpr, UnresolvedColumn,
    WindowExpression, WindowFrame, WindowSpec,
};
use crate::graph::id::{ExpressionId, FunctionId, SymbolId};
use crate::graph::value::TypedValue;

/// Comparison policy separating unresolved surface syntax equality from bound semantic structure.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum ExprComparePolicy {
    UnresolvedSyntax { case_sensitive: bool },
    BoundStructure,
    BoundDisplayKey,
}

/// Compares two expressions in `graph` according to `policy`, independent of arena positions.
pub fn exprs_equal(
    graph: &PlanGraph,
    left: ExpressionId,
    right: ExpressionId,
    policy: ExprComparePolicy,
) -> bool {
    if left == right {
        return true;
    }
    let mut stack: Vec<(ExpressionId, ExpressionId, bool)> = vec![(left, right, false)];
    let mut active_left = vec![false; graph.expressions().len()];
    while let Some((a_id, b_id, is_exit)) = stack.pop() {
        let idx = a_id.0 as usize;
        if is_exit {
            if idx < active_left.len() {
                active_left[idx] = false;
            }
            continue;
        }
        if a_id == b_id {
            continue;
        }
        if idx >= active_left.len() || active_left[idx] {
            return false;
        }
        let Some(a) = graph.expression(a_id) else {
            return false;
        };
        let Some(b) = graph.expression(b_id) else {
            return false;
        };
        active_left[idx] = true;
        stack.push((a_id, b_id, true));
        let mut child_pairs = Vec::new();
        if !compare_expression_kinds(graph, &a.kind, &b.kind, policy, &mut child_pairs) {
            return false;
        }
        push_compare_pairs(child_pairs.as_slice(), &mut stack);
    }
    true
}

fn push_compare_pairs(
    pairs: &[(ExpressionId, ExpressionId)],
    stack: &mut Vec<(ExpressionId, ExpressionId, bool)>,
) {
    let mut i = 0usize;
    while i < pairs.len() {
        stack.push((pairs[i].0, pairs[i].1, false));
        i += 1;
    }
}

/// Compares two unresolved expressions using surface syntax rules.
pub fn exprs_equal_syntax(
    graph: &PlanGraph,
    left: ExpressionId,
    right: ExpressionId,
    case_sensitive: bool,
) -> bool {
    exprs_equal(
        graph,
        left,
        right,
        ExprComparePolicy::UnresolvedSyntax { case_sensitive },
    )
}

/// Compares two resolved or bound expressions using bound structural identity.
pub fn exprs_equal_bound(graph: &PlanGraph, left: ExpressionId, right: ExpressionId) -> bool {
    exprs_equal(graph, left, right, ExprComparePolicy::BoundStructure)
}

/// Compares two bound expressions by structure and logical function key, ignoring per-site
/// leased primitive identifiers.
pub fn exprs_equal_bound_display_key(
    graph: &PlanGraph,
    left: ExpressionId,
    right: ExpressionId,
) -> bool {
    exprs_equal(graph, left, right, ExprComparePolicy::BoundDisplayKey)
}

/// Returns `true` when evaluating `root` once and sharing the result preserves semantics
/// (non-volatile, non-fallible, and containing no subqueries or windows).
/// Returns `true` when `root` is deterministic and free of windows or subqueries, so repeated
/// occurrences across grouping sets refer to the same grouping key slot. Volatile occurrences
/// always return `false` and preserve distinct physical grouping slots and evaluations.
pub fn expr_is_deterministic_for_grouping(graph: &PlanGraph, root: ExpressionId) -> bool {
    let count = graph.expressions().len();
    let mut visited = vec![false; count];
    let mut stack = vec![root];
    while let Some(id) = stack.pop() {
        let idx = id.0 as usize;
        if idx >= visited.len() {
            return false;
        }
        if visited[idx] {
            continue;
        }
        visited[idx] = true;
        let Some(expr) = graph.expression(id) else {
            return false;
        };
        let Deferred::Ready(props) = expr.properties else {
            return false;
        };
        if props.volatile {
            return false;
        }
        if matches!(
            expr.kind,
            ExpressionKind::Window(_)
                | ExpressionKind::ScalarSubquery { .. }
                | ExpressionKind::Exists { .. }
                | ExpressionKind::InSubquery { .. }
        ) {
            return false;
        }
        expr.push_children(&mut stack);
    }
    true
}

/// Returns `true` when `root` is deterministic, total (non-fallible), and free of windows or
/// subqueries so distinct occurrences may safely share one evaluation.
pub fn expr_is_safe_to_share(graph: &PlanGraph, root: ExpressionId) -> bool {
    let count = graph.expressions().len();
    let mut visited = vec![false; count];
    let mut stack = vec![root];
    while let Some(id) = stack.pop() {
        let idx = id.0 as usize;
        if idx >= visited.len() {
            return false;
        }
        if visited[idx] {
            continue;
        }
        visited[idx] = true;
        let Some(expr) = graph.expression(id) else {
            return false;
        };
        let Deferred::Ready(props) = expr.properties else {
            return false;
        };
        if props.volatile || props.fallible {
            return false;
        }
        if matches!(
            expr.kind,
            ExpressionKind::Window(_)
                | ExpressionKind::ScalarSubquery { .. }
                | ExpressionKind::Exists { .. }
                | ExpressionKind::InSubquery { .. }
        ) {
            return false;
        }
        expr.push_children(&mut stack);
    }
    true
}

fn compare_expression_kinds(
    graph: &PlanGraph,
    a: &ExpressionKind,
    b: &ExpressionKind,
    policy: ExprComparePolicy,
    stack: &mut Vec<(ExpressionId, ExpressionId)>,
) -> bool {
    match a {
        ExpressionKind::Literal(la) => compare_literal_rhs(graph, *la, b),
        ExpressionKind::Column(ca) => compare_column_rhs(graph, ca, b, policy),
        ExpressionKind::OuterReference { attribute } => {
            matches!(b, ExpressionKind::OuterReference { attribute: rb } if *attribute == *rb)
        }
        ExpressionKind::Unary {
            operator,
            expression,
        } => compare_unary_rhs(*operator, *expression, b, stack),
        ExpressionKind::Binary {
            operator,
            left,
            right,
        } => compare_binary_rhs(*operator, *left, *right, b, stack),
        ExpressionKind::Cast(ca) => compare_cast_rhs(ca, b, stack),
        ExpressionKind::Case(ca) => compare_case_rhs(ca, b, stack),
        ExpressionKind::InList(ia) => compare_in_list_rhs(ia, b, stack),
        ExpressionKind::Like(la) => compare_like_rhs(la, b, stack),
        ExpressionKind::GetStructField(ga) => {
            compare_get_struct_field_rhs(graph, ga, b, policy, stack)
        }
        ExpressionKind::ExtractValue { child, extraction } => {
            compare_extract_value_rhs(*child, *extraction, b, stack)
        }
        ExpressionKind::FunctionCall(fa) => compare_function_call_rhs(graph, fa, b, policy, stack),
        ExpressionKind::Window(wa) => compare_window_rhs(wa, b, stack),
        ExpressionKind::LambdaVariable { name, id } => {
            compare_lambda_var_rhs(graph, name.as_slice(), *id, b, policy)
        }
        ExpressionKind::ArgumentSlot(index) => {
            matches!(b, ExpressionKind::ArgumentSlot(other) if *index == *other)
        }
        _ => false,
    }
}

fn compare_literal_rhs(graph: &PlanGraph, la: TypedValue, b: &ExpressionKind) -> bool {
    let ExpressionKind::Literal(lb) = b else {
        return false;
    };
    if la.data_type != lb.data_type {
        return false;
    }
    match (la.value, lb.value) {
        (None, None) => true,
        (Some(va), Some(vb)) => graph.value(va) == graph.value(vb),
        _ => false,
    }
}

fn compare_column_rhs(
    graph: &PlanGraph,
    ca: &ColumnReference,
    b: &ExpressionKind,
    policy: ExprComparePolicy,
) -> bool {
    let ExpressionKind::Column(cb) = b else {
        return false;
    };
    match policy {
        ExprComparePolicy::UnresolvedSyntax { case_sensitive } => {
            compare_column_syntax(graph, ca, cb, case_sensitive)
        }
        ExprComparePolicy::BoundStructure | ExprComparePolicy::BoundDisplayKey => ca == cb,
    }
}

fn compare_column_syntax(
    graph: &PlanGraph,
    ca: &ColumnReference,
    cb: &ColumnReference,
    case_sensitive: bool,
) -> bool {
    match ca {
        ColumnReference::Unresolved(ua) => match cb {
            ColumnReference::Unresolved(ub) => {
                compare_unresolved_columns(graph, ua, ub, case_sensitive)
            }
            _ => false,
        },
        _ => ca == cb,
    }
}

fn compare_unresolved_columns(
    graph: &PlanGraph,
    ua: &UnresolvedColumn,
    ub: &UnresolvedColumn,
    case_sensitive: bool,
) -> bool {
    if !graph.symbols().matches(ua.name, ub.name, case_sensitive) {
        return false;
    }
    if !ua.qualifier.is_empty()
        && !ub.qualifier.is_empty()
        && !symbol_slices_match(
            graph,
            ua.qualifier.as_slice(),
            ub.qualifier.as_slice(),
            case_sensitive,
        )
    {
        return false;
    }
    if ua.resolved_index.is_some()
        && ub.resolved_index.is_some()
        && ua.resolved_index != ub.resolved_index
    {
        return false;
    }
    true
}

fn compare_unary_rhs(
    oa: crate::graph::expression::UnaryOperator,
    ea: ExpressionId,
    b: &ExpressionKind,
    stack: &mut Vec<(ExpressionId, ExpressionId)>,
) -> bool {
    let ExpressionKind::Unary {
        operator: ob,
        expression: eb,
    } = b
    else {
        return false;
    };
    if oa != *ob {
        return false;
    }
    stack.push((ea, *eb));
    true
}

fn compare_binary_rhs(
    oa: crate::graph::expression::BinaryOperator,
    la: ExpressionId,
    ra: ExpressionId,
    b: &ExpressionKind,
    stack: &mut Vec<(ExpressionId, ExpressionId)>,
) -> bool {
    let ExpressionKind::Binary {
        operator: ob,
        left: lb,
        right: rb,
    } = b
    else {
        return false;
    };
    if oa != *ob {
        return false;
    }
    stack.push((ra, *rb));
    stack.push((la, *lb));
    true
}

fn compare_cast_rhs(
    ca: &CastExpression,
    b: &ExpressionKind,
    stack: &mut Vec<(ExpressionId, ExpressionId)>,
) -> bool {
    let ExpressionKind::Cast(cb) = b else {
        return false;
    };
    if ca.target_type != cb.target_type || ca.is_try != cb.is_try {
        return false;
    }
    stack.push((ca.expression, cb.expression));
    true
}

fn compare_case_rhs(
    ca: &CaseExpression,
    b: &ExpressionKind,
    stack: &mut Vec<(ExpressionId, ExpressionId)>,
) -> bool {
    let ExpressionKind::Case(cb) = b else {
        return false;
    };
    if ca.when_then.len() != cb.when_then.len() {
        return false;
    }
    if !push_optional_expr_pair(ca.operand, cb.operand, stack) {
        return false;
    }
    if !push_optional_expr_pair(ca.else_expr, cb.else_expr, stack) {
        return false;
    }
    let mut i = 0usize;
    while i < ca.when_then.len() {
        stack.push((ca.when_then[i].0, cb.when_then[i].0));
        stack.push((ca.when_then[i].1, cb.when_then[i].1));
        i += 1;
    }
    true
}

fn compare_in_list_rhs(
    ia: &InListExpression,
    b: &ExpressionKind,
    stack: &mut Vec<(ExpressionId, ExpressionId)>,
) -> bool {
    let ExpressionKind::InList(ib) = b else {
        return false;
    };
    if ia.negated != ib.negated || ia.list.len() != ib.list.len() {
        return false;
    }
    stack.push((ia.expression, ib.expression));
    let mut i = 0usize;
    while i < ia.list.len() {
        stack.push((ia.list[i], ib.list[i]));
        i += 1;
    }
    true
}

fn compare_like_rhs(
    la: &LikeExpression,
    b: &ExpressionKind,
    stack: &mut Vec<(ExpressionId, ExpressionId)>,
) -> bool {
    let ExpressionKind::Like(lb) = b else {
        return false;
    };
    if la.negated != lb.negated
        || la.case_insensitive != lb.case_insensitive
        || la.escape_char != lb.escape_char
        || la.is_similar_to != lb.is_similar_to
    {
        return false;
    }
    stack.push((la.expression, lb.expression));
    stack.push((la.pattern, lb.pattern));
    true
}

fn compare_get_struct_field_rhs(
    graph: &PlanGraph,
    ga: &GetStructField,
    b: &ExpressionKind,
    policy: ExprComparePolicy,
    stack: &mut Vec<(ExpressionId, ExpressionId)>,
) -> bool {
    let ExpressionKind::GetStructField(gb) = b else {
        return false;
    };
    let name_matches = match policy {
        ExprComparePolicy::UnresolvedSyntax { case_sensitive } => {
            graph
                .symbols()
                .matches(ga.field_name, gb.field_name, case_sensitive)
        }
        ExprComparePolicy::BoundStructure | ExprComparePolicy::BoundDisplayKey => {
            ga.field_name == gb.field_name
        }
    };
    if !name_matches {
        return false;
    }
    stack.push((ga.expression, gb.expression));
    true
}

fn compare_extract_value_rhs(
    child_a: ExpressionId,
    ext_a: ExpressionId,
    b: &ExpressionKind,
    stack: &mut Vec<(ExpressionId, ExpressionId)>,
) -> bool {
    let ExpressionKind::ExtractValue {
        child: child_b,
        extraction: ext_b,
    } = b
    else {
        return false;
    };
    stack.push((child_a, *child_b));
    stack.push((ext_a, *ext_b));
    true
}

fn compare_function_call_rhs(
    graph: &PlanGraph,
    fa: &FunctionCall,
    b: &ExpressionKind,
    policy: ExprComparePolicy,
    stack: &mut Vec<(ExpressionId, ExpressionId)>,
) -> bool {
    let ExpressionKind::FunctionCall(fb) = b else {
        return false;
    };
    if fa.is_distinct != fb.is_distinct
        || fa.ignore_nulls != fb.ignore_nulls
        || fa.arguments.len() != fb.arguments.len()
        || fa.order_by.len() != fb.order_by.len()
    {
        return false;
    }
    if !compare_function_targets(graph, fa, fb, policy) {
        return false;
    }
    if !push_optional_expr_pair(fa.filter, fb.filter, stack) {
        return false;
    }
    if !push_sort_order_pairs(fa.order_by.as_slice(), fb.order_by.as_slice(), stack) {
        return false;
    }
    push_call_argument_pairs(
        graph,
        fa.arguments.as_slice(),
        fb.arguments.as_slice(),
        policy,
        stack,
    )
}

fn compare_function_targets(
    graph: &PlanGraph,
    fa: &FunctionCall,
    fb: &FunctionCall,
    policy: ExprComparePolicy,
) -> bool {
    match (&fa.function, &fb.function) {
        (Deferred::Ready(ida), Deferred::Ready(idb)) => {
            function_definitions_match(graph, *ida, *idb, policy)
        }
        (Deferred::Pending(sa), Deferred::Pending(sb)) => match policy {
            ExprComparePolicy::UnresolvedSyntax { .. } => {
                sa.is_distinct == sb.is_distinct
                    && sa.ignore_nulls == sb.ignore_nulls
                    && sa.inline_id == sb.inline_id
                    && sa.inline_is_aggregate == sb.inline_is_aggregate
                    && sa.is_user_defined == sb.is_user_defined
                    && sa.is_internal == sb.is_internal
                    && symbol_slices_match(graph, sa.name.as_slice(), sb.name.as_slice(), false)
            }
            ExprComparePolicy::BoundStructure | ExprComparePolicy::BoundDisplayKey => {
                sa.is_distinct == sb.is_distinct
                    && sa.ignore_nulls == sb.ignore_nulls
                    && sa.inline_id == sb.inline_id
                    && sa.inline_is_aggregate == sb.inline_is_aggregate
                    && sa.is_user_defined == sb.is_user_defined
                    && sa.is_internal == sb.is_internal
                    && symbol_slices_match(graph, sa.name.as_slice(), sb.name.as_slice(), false)
            }
        },
        _ => false,
    }
}

fn function_definitions_match(
    graph: &PlanGraph,
    ida: FunctionId,
    idb: FunctionId,
    policy: ExprComparePolicy,
) -> bool {
    if ida == idb {
        return true;
    }
    let Some(da) = graph.resources().function(ida) else {
        return false;
    };
    let Some(db) = graph.resources().function(idb) else {
        return false;
    };
    let primitive_ok = match policy {
        ExprComparePolicy::BoundDisplayKey => true,
        ExprComparePolicy::UnresolvedSyntax { .. } | ExprComparePolicy::BoundStructure => {
            da.primitive == db.primitive
        }
    };
    da.key == db.key && primitive_ok && da.kind == db.kind && da.options == db.options
}

fn push_call_argument_pairs(
    graph: &PlanGraph,
    args_a: &[CallArgument],
    args_b: &[CallArgument],
    policy: ExprComparePolicy,
    stack: &mut Vec<(ExpressionId, ExpressionId)>,
) -> bool {
    if args_a.len() != args_b.len() {
        return false;
    }
    let mut k = 0usize;
    while k < args_a.len() {
        if !optional_symbol_matches(graph, args_a[k].name, args_b[k].name, policy) {
            return false;
        }
        stack.push((args_a[k].expression, args_b[k].expression));
        k += 1;
    }
    true
}

fn optional_symbol_matches(
    graph: &PlanGraph,
    a: Option<SymbolId>,
    b: Option<SymbolId>,
    policy: ExprComparePolicy,
) -> bool {
    match (a, b) {
        (None, None) => true,
        (Some(sa), Some(sb)) => match policy {
            ExprComparePolicy::UnresolvedSyntax { case_sensitive } => {
                graph.symbols().matches(sa, sb, case_sensitive)
            }
            ExprComparePolicy::BoundStructure | ExprComparePolicy::BoundDisplayKey => sa == sb,
        },
        _ => false,
    }
}

fn compare_window_rhs(
    wa: &WindowExpression,
    b: &ExpressionKind,
    stack: &mut Vec<(ExpressionId, ExpressionId)>,
) -> bool {
    let ExpressionKind::Window(wb) = b else {
        return false;
    };
    if !compare_window_spec(&wa.spec, &wb.spec, stack) {
        return false;
    }
    stack.push((wa.function, wb.function));
    true
}

fn compare_window_spec(
    sa: &WindowSpec,
    sb: &WindowSpec,
    stack: &mut Vec<(ExpressionId, ExpressionId)>,
) -> bool {
    match sa {
        WindowSpec::Named(na) => matches!(sb, WindowSpec::Named(nb) if *na == *nb),
        WindowSpec::Inline {
            cluster_by: ca,
            partition_by: pa,
            order_by: oa,
            frame: fa,
        } => {
            let WindowSpec::Inline {
                cluster_by: cb,
                partition_by: pb,
                order_by: ob,
                frame: fb,
            } = sb
            else {
                return false;
            };
            if ca.len() != cb.len()
                || pa.len() != pb.len()
                || oa.len() != ob.len()
                || !compare_optional_window_frame(fa, fb)
            {
                return false;
            }
            let mut i = 0usize;
            while i < ca.len() {
                stack.push((ca[i], cb[i]));
                i += 1;
            }
            let mut j = 0usize;
            while j < pa.len() {
                stack.push((pa[j], pb[j]));
                j += 1;
            }
            push_sort_order_pairs(oa.as_slice(), ob.as_slice(), stack)
        }
    }
}

fn compare_optional_window_frame(a: &Option<WindowFrame>, b: &Option<WindowFrame>) -> bool {
    a == b
}

fn push_optional_expr_pair(
    a: Option<ExpressionId>,
    b: Option<ExpressionId>,
    stack: &mut Vec<(ExpressionId, ExpressionId)>,
) -> bool {
    match (a, b) {
        (None, None) => true,
        (Some(ea), Some(eb)) => {
            stack.push((ea, eb));
            true
        }
        _ => false,
    }
}

fn push_sort_order_pairs(
    a: &[SortOrderExpr],
    b: &[SortOrderExpr],
    stack: &mut Vec<(ExpressionId, ExpressionId)>,
) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut i = 0usize;
    while i < a.len() {
        if a[i].ascending != b[i].ascending || a[i].nulls_first != b[i].nulls_first {
            return false;
        }
        stack.push((a[i].expression, b[i].expression));
        i += 1;
    }
    true
}

fn compare_lambda_var_rhs(
    graph: &PlanGraph,
    name_a: &[SymbolId],
    id_a: Option<crate::graph::id::LambdaId>,
    b: &ExpressionKind,
    policy: ExprComparePolicy,
) -> bool {
    let ExpressionKind::LambdaVariable {
        name: name_b,
        id: id_b,
    } = b
    else {
        return false;
    };
    match policy {
        ExprComparePolicy::BoundStructure | ExprComparePolicy::BoundDisplayKey => {
            id_a == *id_b && name_a == name_b.as_slice()
        }
        ExprComparePolicy::UnresolvedSyntax { case_sensitive } => {
            id_a == *id_b && symbol_slices_match(graph, name_a, name_b.as_slice(), case_sensitive)
        }
    }
}

fn symbol_slices_match(
    graph: &PlanGraph,
    qa: &[SymbolId],
    qb: &[SymbolId],
    case_sensitive: bool,
) -> bool {
    if qa.len() != qb.len() {
        return false;
    }
    let mut i = 0usize;
    while i < qa.len() {
        if !graph.symbols().matches(qa[i], qb[i], case_sensitive) {
            return false;
        }
        i += 1;
    }
    true
}
