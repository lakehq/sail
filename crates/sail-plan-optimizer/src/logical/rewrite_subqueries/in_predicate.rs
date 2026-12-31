// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    BinaryOperator, CallArgument, CaseExpression, CastExpression, ColumnReference, DataTypeId,
    Deferred, Expression, ExpressionId, ExpressionKind, ExpressionProperties, Field, FunctionCall,
    FunctionId, FunctionSyntax, JoinCondition, JoinCriteriaSyntax, Origin, PlanGraph, Relation,
    RelationId, RelationKind, SelectItem, UnaryOperator, Value, ValueId,
};
use sail_plan_core::rewrite::{
    ExpressionRewriter, ExpressionVisitor, RelationVisitor, WalkControl, require_mapped_expression,
    rewrite_expression, split_conjuncts, walk_expression_unique, walk_expressions_unique,
    walk_relations_unique,
};

use crate::logical::helpers::rebuild_analyzed_expression;
use crate::logical::rewrite_subqueries::helpers::{
    SubqueryRewriteContext, expression_has_outer_ref,
};
use crate::logical::rewrite_subqueries::in_subquery::is_boolean_data_type;

pub(crate) fn expressions_contain_in_subquery(graph: &PlanGraph, roots: &[ExpressionId]) -> bool {
    let mut visitor = ContainsInSubqueryVisitor { found: false };
    let _ = walk_expressions_unique(graph, roots, &mut visitor);
    visitor.found
}

pub(crate) fn simplify_in_predicate_expr(
    graph: &mut PlanGraph,
    root: ExpressionId,
    boolean_type: DataTypeId,
) -> PlanResult<ExpressionId> {
    let mut rewriter = SimplifyInPredicateRewriter { boolean_type };
    rewrite_expression(graph, root, false, &mut rewriter)
}

pub(crate) fn push_not_into_in_subquery_expr(
    graph: &mut PlanGraph,
    root: ExpressionId,
    ctx: SubqueryRewriteContext<'_>,
) -> PlanResult<ExpressionId> {
    let origin = ctx.origin;
    let mut stack = vec![PushNotTask::Eval {
        id: root,
        negate: false,
    }];
    let mut results: Vec<ExpressionId> = Vec::new();
    let mut active = vec![false; graph.expressions().len()];
    while let Some(task) = stack.pop() {
        match task {
            PushNotTask::Exit(id) => {
                let idx = id.0 as usize;
                if idx < active.len() {
                    active[idx] = false;
                }
            }
            PushNotTask::BuildBinary {
                orig_id,
                orig_left,
                orig_right,
                operator,
                field,
                properties,
                origin: expr_origin,
                force_new,
            } => {
                let Some(next_right) = results.pop() else {
                    return Err(PlanError::InvalidGraph { origin });
                };
                let Some(next_left) = results.pop() else {
                    return Err(PlanError::InvalidGraph { origin });
                };
                if !force_new && next_left.0 == orig_left.0 && next_right.0 == orig_right.0 {
                    results.push(orig_id);
                } else {
                    let built = graph.add_expression(Expression {
                        kind: ExpressionKind::Binary {
                            operator,
                            left: next_left,
                            right: next_right,
                        },
                        field,
                        properties,
                        origin: expr_origin,
                    })?;
                    results.push(built);
                }
            }
            PushNotTask::Eval { id, negate } => {
                let state = PushNotState {
                    active: active.as_mut_slice(),
                    stack: &mut stack,
                    results: &mut results,
                };
                step_push_not_eval(graph, id, negate, ctx, state)?;
            }
        }
    }
    results.pop().ok_or(PlanError::InvalidGraph { origin })
}

struct ContainsInSubqueryVisitor {
    found: bool,
}

impl ExpressionVisitor for ContainsInSubqueryVisitor {
    fn visit(
        &mut self,
        _graph: &PlanGraph,
        _id: ExpressionId,
        expr: &Expression,
    ) -> PlanResult<WalkControl> {
        if matches!(expr.kind, ExpressionKind::InSubquery { .. }) {
            self.found = true;
            return Ok(WalkControl::Stop);
        }
        Ok(WalkControl::Continue)
    }
}

fn is_expr_boolean(graph: &PlanGraph, expr_id: ExpressionId) -> bool {
    let Some(field) = graph.expression_field(expr_id) else {
        return false;
    };
    is_boolean_data_type(graph, field.data_type)
}

enum FoldedConst {
    Bool(bool),
    Null,
    Unknown,
}

fn extract_i64_literal(graph: &PlanGraph, expr_id: ExpressionId) -> Option<i64> {
    let expr = graph.expression(expr_id)?;
    let ExpressionKind::Literal(tv) = &expr.kind else {
        return None;
    };
    let val_id = tv.value?;
    match graph.value(val_id)? {
        Value::Int8(v) => Some(*v as i64),
        Value::Int16(v) => Some(*v as i64),
        Value::Int32(v) => Some(*v as i64),
        Value::Int64(v) => Some(*v),
        _ => None,
    }
}

enum FoldOp {
    Cast { is_boolean_target: bool },
    Not,
    IsNull,
    IsNotNull,
}

fn apply_fold_op(op: FoldOp, value: FoldedConst) -> FoldedConst {
    match op {
        FoldOp::Cast { is_boolean_target } => match value {
            FoldedConst::Null => FoldedConst::Null,
            FoldedConst::Bool(b) if is_boolean_target => FoldedConst::Bool(b),
            _ => FoldedConst::Unknown,
        },
        FoldOp::Not => match value {
            FoldedConst::Bool(b) => FoldedConst::Bool(!b),
            FoldedConst::Null => FoldedConst::Null,
            FoldedConst::Unknown => FoldedConst::Unknown,
        },
        FoldOp::IsNull => match value {
            FoldedConst::Null => FoldedConst::Bool(true),
            FoldedConst::Bool(_) => FoldedConst::Bool(false),
            FoldedConst::Unknown => FoldedConst::Unknown,
        },
        FoldOp::IsNotNull => match value {
            FoldedConst::Null => FoldedConst::Bool(false),
            FoldedConst::Bool(_) => FoldedConst::Bool(true),
            FoldedConst::Unknown => FoldedConst::Unknown,
        },
    }
}

fn fold_simple_const(graph: &PlanGraph, expr_id: ExpressionId) -> FoldedConst {
    let mut cur = expr_id;
    let mut visited = vec![false; graph.expressions().len()];
    let mut ops = Vec::new();
    let mut result = FoldedConst::Unknown;
    let mut done = false;
    while !done {
        let idx = cur.0 as usize;
        if idx >= visited.len() || visited[idx] {
            done = true;
            continue;
        }
        visited[idx] = true;
        let Some(expr) = graph.expression(cur) else {
            done = true;
            continue;
        };
        match &expr.kind {
            ExpressionKind::Literal(tv) => {
                result = match tv.value {
                    None => FoldedConst::Null,
                    Some(val_id) => match graph.value(val_id) {
                        Some(Value::Boolean(b)) => FoldedConst::Bool(*b),
                        _ => FoldedConst::Unknown,
                    },
                };
                done = true;
            }
            ExpressionKind::Alias(a) => {
                cur = a.expression;
            }
            ExpressionKind::Cast(c) => {
                ops.push(FoldOp::Cast {
                    is_boolean_target: is_boolean_data_type(graph, c.target_type),
                });
                cur = c.expression;
            }
            ExpressionKind::Unary {
                operator,
                expression: child,
            } => match operator {
                UnaryOperator::Not => {
                    ops.push(FoldOp::Not);
                    cur = *child;
                }
                UnaryOperator::IsNull => {
                    if let Some(f) = graph.expression_field(*child)
                        && !f.nullable
                    {
                        result = FoldedConst::Bool(false);
                        done = true;
                    } else {
                        ops.push(FoldOp::IsNull);
                        cur = *child;
                    }
                }
                UnaryOperator::IsNotNull => {
                    if let Some(f) = graph.expression_field(*child)
                        && !f.nullable
                    {
                        result = FoldedConst::Bool(true);
                        done = true;
                    } else {
                        ops.push(FoldOp::IsNotNull);
                        cur = *child;
                    }
                }
                _ => {
                    done = true;
                }
            },
            ExpressionKind::Binary {
                operator,
                left,
                right,
            } => {
                if let (Some(l), Some(r)) = (
                    extract_i64_literal(graph, *left),
                    extract_i64_literal(graph, *right),
                ) {
                    result = match operator {
                        BinaryOperator::Equal | BinaryOperator::IsNotDistinctFrom => {
                            FoldedConst::Bool(l == r)
                        }
                        BinaryOperator::NotEqual => FoldedConst::Bool(l != r),
                        BinaryOperator::LessThan => FoldedConst::Bool(l < r),
                        BinaryOperator::LessThanOrEqual => FoldedConst::Bool(l <= r),
                        BinaryOperator::GreaterThan => FoldedConst::Bool(l > r),
                        BinaryOperator::GreaterThanOrEqual => FoldedConst::Bool(l >= r),
                        _ => FoldedConst::Unknown,
                    };
                }
                done = true;
            }
            _ => {
                done = true;
            }
        }
    }
    while let Some(op) = ops.pop() {
        result = apply_fold_op(op, result);
    }
    result
}

fn is_coalesce_function_call(
    graph: &PlanGraph,
    fn_ref: &Deferred<FunctionId, FunctionSyntax>,
) -> bool {
    let Deferred::Ready(fn_id) = fn_ref else {
        return false;
    };
    let Some(def) = graph.resources().function(*fn_id) else {
        return false;
    };
    match graph.symbols().get(def.key.name) {
        Some(name) => name.eq_ignore_ascii_case("coalesce"),
        None => false,
    }
}

fn is_if_function_call(graph: &PlanGraph, fn_ref: &Deferred<FunctionId, FunctionSyntax>) -> bool {
    let Deferred::Ready(fn_id) = fn_ref else {
        return false;
    };
    let Some(def) = graph.resources().function(*fn_id) else {
        return false;
    };
    match graph.symbols().get(def.key.name) {
        Some(name) => name.eq_ignore_ascii_case("if"),
        None => false,
    }
}

struct ContainsInnerColVisitor {
    found: bool,
}

impl ExpressionVisitor for ContainsInnerColVisitor {
    fn visit(
        &mut self,
        _graph: &PlanGraph,
        _id: ExpressionId,
        expr: &Expression,
    ) -> PlanResult<WalkControl> {
        if matches!(expr.kind, ExpressionKind::Column(_)) {
            self.found = true;
            return Ok(WalkControl::Stop);
        }
        Ok(WalkControl::Continue)
    }
}

fn expr_contains_inner_col(graph: &PlanGraph, root: ExpressionId) -> bool {
    let mut visitor = ContainsInnerColVisitor { found: false };
    let _ = walk_expression_unique(graph, root, &mut visitor);
    visitor.found
}

fn filter_pred_has_only_outer_only_corr(graph: &PlanGraph, pred: ExpressionId) -> bool {
    let Ok(conjuncts) = split_conjuncts(graph, pred) else {
        return false;
    };
    let mut ok = true;
    let mut i = 0usize;
    while i < conjuncts.len() && ok {
        let c = conjuncts[i];
        if expression_has_outer_ref(graph, c) && expr_contains_inner_col(graph, c) {
            ok = false;
        }
        i += 1;
    }
    ok
}

fn relation_has_only_outer_only_corr(graph: &PlanGraph, relation: &Relation) -> bool {
    match &relation.kind {
        RelationKind::Filter(filter) => {
            if expression_has_outer_ref(graph, filter.predicate) {
                filter_pred_has_only_outer_only_corr(graph, filter.predicate)
            } else {
                true
            }
        }
        RelationKind::Join(join) => match &join.condition {
            Deferred::Ready(cond) => match cond.filter {
                Some(f) => !expression_has_outer_ref(graph, f),
                None => true,
            },
            Deferred::Pending(_) => true,
        },
        _ => true,
    }
}

struct OnlyOuterOnlyCorrVisitor {
    all_outer_only: bool,
}

impl RelationVisitor for OnlyOuterOnlyCorrVisitor {
    fn visit(
        &mut self,
        graph: &PlanGraph,
        _id: RelationId,
        relation: &Relation,
    ) -> PlanResult<WalkControl> {
        if !relation_has_only_outer_only_corr(graph, relation) {
            self.all_outer_only = false;
            return Ok(WalkControl::Stop);
        }
        Ok(WalkControl::Continue)
    }
}

fn subquery_has_only_outer_only_corr_filters(graph: &PlanGraph, root: RelationId) -> bool {
    let mut visitor = OnlyOuterOnlyCorrVisitor {
        all_outer_only: true,
    };
    let _ = walk_relations_unique(graph, &[root], &mut visitor);
    visitor.all_outer_only
}

pub(crate) fn strip_alias_expr(graph: &PlanGraph, mut expr_id: ExpressionId) -> ExpressionId {
    let mut visited = vec![false; graph.expressions().len()];
    let mut keep_going = true;
    while keep_going {
        let idx = expr_id.0 as usize;
        if idx >= visited.len() || visited[idx] {
            keep_going = false;
        } else {
            visited[idx] = true;
            match graph.expression(expr_id) {
                Some(expr) => match &expr.kind {
                    ExpressionKind::Alias(a) => {
                        expr_id = a.expression;
                    }
                    _ => {
                        keep_going = false;
                    }
                },
                None => {
                    keep_going = false;
                }
            }
        }
    }
    expr_id
}

fn expr_is_non_volatile(graph: &PlanGraph, expr_id: ExpressionId) -> bool {
    match graph.expression(expr_id) {
        Some(expr) => match &expr.properties {
            Deferred::Ready(p) => !p.volatile,
            Deferred::Pending(_) => true,
        },
        None => false,
    }
}

enum EquivTask {
    Expr(ExpressionId, ExpressionId, bool),
    ExitExpr(ExpressionId),
    Rel(RelationId, RelationId),
    ExitRel(RelationId),
}

fn push_expr_slice_pairs(
    a: &[ExpressionId],
    b: &[ExpressionId],
    inside_subquery: bool,
    stack: &mut Vec<EquivTask>,
) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut i = 0usize;
    while i < a.len() {
        stack.push(EquivTask::Expr(a[i], b[i], inside_subquery));
        i += 1;
    }
    true
}

fn push_values_row_pairs(
    a: &[Vec<ExpressionId>],
    b: &[Vec<ExpressionId>],
    stack: &mut Vec<EquivTask>,
) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut ok = true;
    let mut i = 0usize;
    while i < a.len() && ok {
        if !push_expr_slice_pairs(a[i].as_slice(), b[i].as_slice(), true, stack) {
            ok = false;
        }
        i += 1;
    }
    ok
}

fn push_select_item_pair(a: &SelectItem, b: &SelectItem, stack: &mut Vec<EquivTask>) -> bool {
    match (a, b) {
        (
            SelectItem::Expression { expression: ea, .. },
            SelectItem::Expression { expression: eb, .. },
        ) => {
            stack.push(EquivTask::Expr(*ea, *eb, true));
            true
        }
        _ => false,
    }
}

fn push_select_item_pairs(a: &[SelectItem], b: &[SelectItem], stack: &mut Vec<EquivTask>) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut ok = true;
    let mut i = 0usize;
    while i < a.len() && ok {
        if !push_select_item_pair(&a[i], &b[i], stack) {
            ok = false;
        }
        i += 1;
    }
    ok
}

fn push_join_cond_pairs(
    a: &Deferred<JoinCondition, JoinCriteriaSyntax>,
    b: &Deferred<JoinCondition, JoinCriteriaSyntax>,
    stack: &mut Vec<EquivTask>,
) -> bool {
    match (a, b) {
        (Deferred::Ready(ca), Deferred::Ready(cb)) => {
            if ca.null_aware != cb.null_aware || ca.equi_keys.len() != cb.equi_keys.len() {
                return false;
            }
            let mut ok = true;
            let mut i = 0usize;
            while i < ca.equi_keys.len() && ok {
                let ka = &ca.equi_keys[i];
                let kb = &cb.equi_keys[i];
                if ka.null_safe != kb.null_safe {
                    ok = false;
                } else {
                    stack.push(EquivTask::Expr(ka.left, kb.left, true));
                    stack.push(EquivTask::Expr(ka.right, kb.right, true));
                }
                i += 1;
            }
            if !ok {
                return false;
            }
            match (ca.filter, cb.filter) {
                (None, None) => true,
                (Some(fa), Some(fb)) => {
                    stack.push(EquivTask::Expr(fa, fb, true));
                    true
                }
                _ => false,
            }
        }
        _ => false,
    }
}

fn step_rel_equiv(
    graph: &PlanGraph,
    a: RelationId,
    b: RelationId,
    stack: &mut Vec<EquivTask>,
) -> bool {
    if a.0 == b.0 {
        return true;
    }
    let Some(ra) = graph.relation(a) else {
        return false;
    };
    let Some(rb) = graph.relation(b) else {
        return false;
    };
    match (ra.kind.as_subquery_alias(), rb.kind.as_subquery_alias()) {
        (Some(sa), Some(sb)) => {
            stack.push(EquivTask::Rel(sa.input, sb.input));
            return true;
        }
        (Some(sa), None) => {
            stack.push(EquivTask::Rel(sa.input, b));
            return true;
        }
        (None, Some(sb)) => {
            stack.push(EquivTask::Rel(a, sb.input));
            return true;
        }
        (None, None) => {}
    }
    match &ra.kind {
        RelationKind::Distinct(da) => {
            let Some(db) = rb.kind.as_distinct() else {
                return false;
            };
            stack.push(EquivTask::Rel(da.input, db.input));
            match (&da.on_expressions, &db.on_expressions) {
                (None, None) => true,
                (Some(ea), Some(eb)) => {
                    push_expr_slice_pairs(ea.as_slice(), eb.as_slice(), true, stack)
                }
                _ => false,
            }
        }
        RelationKind::Aggregate(aa) => {
            let Some(ab) = rb.kind.as_aggregate() else {
                return false;
            };
            if aa.with_grouping_expressions != ab.with_grouping_expressions
                || aa.having.is_some()
                || ab.having.is_some()
            {
                return false;
            }
            stack.push(EquivTask::Rel(aa.input, ab.input));
            push_expr_slice_pairs(aa.grouping.as_slice(), ab.grouping.as_slice(), true, stack)
                && push_expr_slice_pairs(
                    aa.aggregates.as_slice(),
                    ab.aggregates.as_slice(),
                    true,
                    stack,
                )
        }
        RelationKind::Values(va) => {
            let Some(vb) = rb.kind.as_values() else {
                return false;
            };
            push_values_row_pairs(va.rows.as_slice(), vb.rows.as_slice(), stack)
        }
        RelationKind::Scan(sa) => {
            let Some(sb) = rb.kind.as_scan() else {
                return false;
            };
            sa.source == sb.source
        }
        RelationKind::Filter(fa) => {
            let Some(fb) = rb.kind.as_filter() else {
                return false;
            };
            stack.push(EquivTask::Rel(fa.input, fb.input));
            stack.push(EquivTask::Expr(fa.predicate, fb.predicate, true));
            true
        }
        RelationKind::Project(pa) => {
            let Some(pb) = rb.kind.as_project() else {
                return false;
            };
            stack.push(EquivTask::Rel(pa.input, pb.input));
            push_select_item_pairs(pa.items.as_slice(), pb.items.as_slice(), stack)
        }
        RelationKind::Join(ja) => {
            let Some(jb) = rb.kind.as_join() else {
                return false;
            };
            if ja.kind != jb.kind {
                return false;
            }
            stack.push(EquivTask::Rel(ja.left, jb.left));
            stack.push(EquivTask::Rel(ja.right, jb.right));
            push_join_cond_pairs(&ja.condition, &jb.condition, stack)
        }
        RelationKind::Empty(ea) => {
            let Some(eb) = rb.kind.as_empty() else {
                return false;
            };
            ea.produce_one_row == eb.produce_one_row
        }
        RelationKind::SharedCteRef(ca) => {
            if let RelationKind::SharedCteRef(cb) = &rb.kind {
                ca.id == cb.id
            } else {
                false
            }
        }
        _ => false,
    }
}

fn step_expr_equiv(
    graph: &PlanGraph,
    a_id: ExpressionId,
    b_id: ExpressionId,
    inside_subquery: bool,
    stack: &mut Vec<EquivTask>,
) -> bool {
    let a = strip_alias_expr(graph, a_id);
    let b = strip_alias_expr(graph, b_id);
    if a.0 == b.0 {
        return true;
    }
    let Some(ea) = graph.expression(a) else {
        return false;
    };
    let Some(eb) = graph.expression(b) else {
        return false;
    };
    match &ea.kind {
        ExpressionKind::Literal(la) => {
            let Some(lb) = eb.kind.as_literal() else {
                return false;
            };
            la.data_type == lb.data_type && literal_values_equal(graph, la.value, lb.value)
        }
        ExpressionKind::OuterReference { attribute: aa } => {
            let Some(ab) = eb.kind.as_outer_reference() else {
                return false;
            };
            aa.0 == ab.0
        }
        ExpressionKind::Column(ColumnReference::Resolved(aa)) => {
            let Some(ColumnReference::Resolved(ab)) = eb.kind.as_column() else {
                return false;
            };
            if !inside_subquery {
                aa.0 == ab.0
            } else {
                match (&ea.field, &eb.field) {
                    (Deferred::Ready(fa), Deferred::Ready(fb)) => {
                        fa.name == fb.name && fa.data_type == fb.data_type
                    }
                    _ => aa.0 == ab.0,
                }
            }
        }
        ExpressionKind::Unary {
            operator: oa,
            expression: xa,
        } => {
            let Some((ob, xb)) = eb.kind.as_unary() else {
                return false;
            };
            if *oa == ob {
                stack.push(EquivTask::Expr(*xa, xb, inside_subquery));
                true
            } else {
                false
            }
        }
        ExpressionKind::Binary {
            operator: oa,
            left: la,
            right: ra,
        } => {
            let Some((ob, lb, rb)) = eb.kind.as_binary() else {
                return false;
            };
            if *oa == ob {
                stack.push(EquivTask::Expr(*la, lb, inside_subquery));
                stack.push(EquivTask::Expr(*ra, rb, inside_subquery));
                true
            } else {
                false
            }
        }
        ExpressionKind::Cast(ca) => {
            let Some(cb) = eb.kind.as_cast() else {
                return false;
            };
            if ca.target_type == cb.target_type && ca.is_try == cb.is_try {
                stack.push(EquivTask::Expr(
                    ca.expression,
                    cb.expression,
                    inside_subquery,
                ));
                true
            } else {
                false
            }
        }
        ExpressionKind::InSubquery {
            expression: la,
            subquery: sa,
            negated: na,
        } => {
            let Some((lb, sb, nb)) = eb.kind.as_in_subquery() else {
                return false;
            };
            if *na == nb
                && subquery_has_only_outer_only_corr_filters(graph, *sa)
                && subquery_has_only_outer_only_corr_filters(graph, sb)
            {
                stack.push(EquivTask::Expr(*la, lb, inside_subquery));
                stack.push(EquivTask::Rel(*sa, sb));
                true
            } else {
                false
            }
        }
        _ => false,
    }
}

fn exprs_membership_equiv(graph: &PlanGraph, a_id: ExpressionId, b_id: ExpressionId) -> bool {
    let mut stack = vec![EquivTask::Expr(a_id, b_id, false)];
    let mut active_exprs = vec![false; graph.expressions().len()];
    let mut active_relations = vec![false; graph.relations().len()];
    let mut matched = true;
    while matched {
        match stack.pop() {
            Some(EquivTask::ExitExpr(ea)) => {
                let idx = ea.0 as usize;
                if idx < active_exprs.len() {
                    active_exprs[idx] = false;
                }
            }
            Some(EquivTask::ExitRel(ra)) => {
                let idx = ra.0 as usize;
                if idx < active_relations.len() {
                    active_relations[idx] = false;
                }
            }
            Some(EquivTask::Expr(ea, eb, inside)) => {
                let idx = ea.0 as usize;
                if idx >= active_exprs.len() || active_exprs[idx] {
                    matched = false;
                } else {
                    active_exprs[idx] = true;
                    stack.push(EquivTask::ExitExpr(ea));
                    if !step_expr_equiv(graph, ea, eb, inside, &mut stack) {
                        matched = false;
                    }
                }
            }
            Some(EquivTask::Rel(ra, rb)) => {
                let idx = ra.0 as usize;
                if idx >= active_relations.len() || active_relations[idx] {
                    matched = false;
                } else {
                    active_relations[idx] = true;
                    stack.push(EquivTask::ExitRel(ra));
                    if !step_rel_equiv(graph, ra, rb, &mut stack) {
                        matched = false;
                    }
                }
            }
            None => {
                break;
            }
        }
    }
    matched
}

pub(crate) fn literal_values_equal(
    graph: &PlanGraph,
    a: Option<ValueId>,
    b: Option<ValueId>,
) -> bool {
    match (a, b) {
        (None, None) => true,
        (Some(va), Some(vb)) => match (graph.value(va), graph.value(vb)) {
            (Some(x), Some(y)) => x == y,
            _ => false,
        },
        _ => false,
    }
}

fn all_case_branches_equiv(
    graph: &PlanGraph,
    branches: &[(ExpressionId, ExpressionId)],
    fallback: ExpressionId,
) -> bool {
    if !expressions_contain_in_subquery(graph, &[fallback]) {
        return false;
    }
    let mut ok = true;
    let mut i = 0usize;
    while i < branches.len() && ok {
        let (cond, val) = branches[i];
        if !expr_is_non_volatile(graph, cond) || !exprs_membership_equiv(graph, val, fallback) {
            ok = false;
        }
        i += 1;
    }
    ok
}

fn simplify_case_in_expr(
    graph: &mut PlanGraph,
    when_then: &[(ExpressionId, ExpressionId)],
    else_expression: Option<ExpressionId>,
    field: Field,
    properties: Deferred<ExpressionProperties>,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let mut branches = Vec::new();
    let mut fallback = else_expression;
    let mut i = 0usize;
    let mut stopped = false;
    while i < when_then.len() && !stopped {
        let (cond, val) = when_then[i];
        match fold_simple_const(graph, cond) {
            FoldedConst::Bool(true) => {
                if branches.is_empty() {
                    fallback = Some(val);
                } else {
                    branches.push((cond, val));
                    fallback = None;
                }
                stopped = true;
            }
            FoldedConst::Bool(false) | FoldedConst::Null => {}
            FoldedConst::Unknown => {
                branches.push((cond, val));
            }
        }
        i += 1;
    }
    if let Some(val) = fallback
        && is_expr_boolean(graph, val)
    {
        if branches.is_empty() {
            return Ok(val);
        }
        if all_case_branches_equiv(graph, branches.as_slice(), val) {
            return Ok(val);
        }
    }
    graph.add_expression(Expression {
        kind: ExpressionKind::Case(CaseExpression {
            operand: None,
            when_then: branches,
            else_expression: fallback,
        }),
        field: Deferred::Ready(field),
        properties,
        origin,
    })
}

struct SimplifyInPredicateRewriter {
    boolean_type: DataTypeId,
}

fn map_case_when_then(
    when_then: &[(ExpressionId, ExpressionId)],
    mapped: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<(ExpressionId, ExpressionId)>> {
    let mut out = Vec::with_capacity(when_then.len());
    let mut i = 0usize;
    while i < when_then.len() {
        let (w, t) = when_then[i];
        let mw = require_mapped_expression(mapped, w, origin)?;
        let mt = require_mapped_expression(mapped, t, origin)?;
        out.push((mw, mt));
        i += 1;
    }
    Ok(out)
}

fn map_call_arguments(
    arguments: &[CallArgument],
    mapped: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<CallArgument>> {
    let mut out = Vec::with_capacity(arguments.len());
    let mut i = 0usize;
    while i < arguments.len() {
        let arg_expr = require_mapped_expression(mapped, arguments[i].expression, origin)?;
        out.push(CallArgument {
            name: arguments[i].name,
            expression: arg_expr,
        });
        i += 1;
    }
    Ok(out)
}

fn find_single_non_null_coalesce_arg(
    graph: &PlanGraph,
    mapped_args: &[CallArgument],
) -> Option<ExpressionId> {
    let mut single = None;
    let mut multi = false;
    let mut k = 0usize;
    while k < mapped_args.len() && !multi {
        let a = mapped_args[k].expression;
        if !matches!(fold_simple_const(graph, a), FoldedConst::Null) {
            if single.is_some() {
                multi = true;
            } else {
                single = Some(a);
            }
        }
        k += 1;
    }
    if !multi { single } else { None }
}

fn simplify_in_case_arm(
    graph: &mut PlanGraph,
    case: CaseExpression,
    mapped: &[Option<ExpressionId>],
    field: Field,
    properties: Deferred<ExpressionProperties>,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let mapped_wt = map_case_when_then(case.when_then.as_slice(), mapped, origin)?;
    let mapped_else = match case.else_expression {
        Some(e) => Some(require_mapped_expression(mapped, e, origin)?),
        None => None,
    };
    if expressions_contain_in_subquery_case(mapped_wt.as_slice(), mapped_else, graph) {
        simplify_case_in_expr(
            graph,
            mapped_wt.as_slice(),
            mapped_else,
            field,
            properties,
            origin,
        )
    } else {
        graph.add_expression(Expression {
            kind: ExpressionKind::Case(CaseExpression {
                operand: None,
                when_then: mapped_wt,
                else_expression: mapped_else,
            }),
            field: Deferred::Ready(field),
            properties,
            origin,
        })
    }
}

fn simplify_in_function_call_arm(
    graph: &mut PlanGraph,
    call: FunctionCall,
    mapped: &[Option<ExpressionId>],
    field: Field,
    properties: Deferred<ExpressionProperties>,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let mapped_args = map_call_arguments(call.arguments.as_slice(), mapped, origin)?;
    if is_if_function_call(graph, &call.function) && mapped_args.len() == 3 {
        let cond = mapped_args[0].expression;
        let then_e = mapped_args[1].expression;
        let else_e = mapped_args[2].expression;
        if expressions_contain_in_subquery(graph, &[then_e, else_e]) {
            return simplify_case_in_expr(
                graph,
                &[(cond, then_e)],
                Some(else_e),
                field,
                properties,
                origin,
            );
        }
    }
    if is_coalesce_function_call(graph, &call.function)
        && let Some(val) = find_single_non_null_coalesce_arg(graph, mapped_args.as_slice())
        && is_expr_boolean(graph, val)
        && expressions_contain_in_subquery(graph, &[val])
    {
        return Ok(val);
    }
    graph.add_expression(Expression {
        kind: ExpressionKind::FunctionCall(FunctionCall {
            site: call.site,
            function: call.function,
            arguments: mapped_args,
            argument_constants: call.argument_constants,
            argument_metadata: call.argument_metadata,
            is_distinct: call.is_distinct,
            ignore_nulls: call.ignore_nulls,
            filter: call.filter,
            order_by: call.order_by,
        }),
        field: Deferred::Ready(field),
        properties,
        origin,
    })
}

fn rebuild_analyzed_kind(
    graph: &mut PlanGraph,
    kind: ExpressionKind,
    field: Field,
    properties: Deferred<ExpressionProperties>,
    origin: Origin,
    mapped: &[Option<ExpressionId>],
) -> PlanResult<ExpressionId> {
    rebuild_analyzed_expression(
        graph,
        Expression {
            kind,
            field: Deferred::Ready(field),
            properties,
            origin,
        },
        mapped,
    )
}

fn simplify_in_cast_arm(
    graph: &mut PlanGraph,
    cast: CastExpression,
    mapped: &[Option<ExpressionId>],
    field: Field,
    properties: Deferred<ExpressionProperties>,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let child = require_mapped_expression(mapped, cast.expression, origin)?;
    let can_unwrap = is_boolean_data_type(graph, cast.target_type)
        && is_expr_boolean(graph, child)
        && expressions_contain_in_subquery(graph, &[child]);
    if can_unwrap {
        return Ok(child);
    }
    graph.add_expression(Expression {
        kind: ExpressionKind::Cast(CastExpression {
            expression: child,
            target_type: cast.target_type,
            naming: cast.naming,
            is_try: cast.is_try,
        }),
        field: Deferred::Ready(field),
        properties,
        origin,
    })
}

struct BinaryArmInput {
    operator: BinaryOperator,
    left: ExpressionId,
    right: ExpressionId,
    field: Field,
    properties: Deferred<ExpressionProperties>,
    origin: Origin,
}

fn simplify_in_binary_arm(
    graph: &mut PlanGraph,
    arm: BinaryArmInput,
    mapped: &[Option<ExpressionId>],
    boolean_type: DataTypeId,
) -> PlanResult<ExpressionId> {
    let operator = arm.operator;
    let origin = arm.origin;
    let left = require_mapped_expression(mapped, arm.left, origin)?;
    let right = require_mapped_expression(mapped, arm.right, origin)?;
    let is_eq_with_subquery = matches!(operator, BinaryOperator::Equal | BinaryOperator::NotEqual)
        && expressions_contain_in_subquery(graph, &[left, right]);
    if is_eq_with_subquery {
        if is_expr_boolean(graph, left)
            && let FoldedConst::Bool(val) = fold_simple_const(graph, right)
        {
            let negate = val == (operator == BinaryOperator::NotEqual);
            return wrap_optional_not(graph, left, negate, boolean_type, origin);
        }
        if is_expr_boolean(graph, right)
            && let FoldedConst::Bool(val) = fold_simple_const(graph, left)
        {
            let negate = val == (operator == BinaryOperator::NotEqual);
            return wrap_optional_not(graph, right, negate, boolean_type, origin);
        }
    }
    graph.add_expression(Expression {
        kind: ExpressionKind::Binary {
            operator,
            left,
            right,
        },
        field: Deferred::Ready(arm.field),
        properties: arm.properties,
        origin,
    })
}

impl ExpressionRewriter for SimplifyInPredicateRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        _id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        let field = match &expression.field {
            Deferred::Ready(f) => f.clone(),
            Deferred::Pending(_) => return rebuild_analyzed_expression(graph, expression, mapped),
        };
        let properties = expression.properties;
        match expression.kind {
            ExpressionKind::Alias(alias) => {
                let child = require_mapped_expression(mapped, alias.expression, origin)?;
                if is_expr_boolean(graph, child) {
                    Ok(child)
                } else {
                    rebuild_analyzed_kind(
                        graph,
                        ExpressionKind::Alias(alias),
                        field,
                        properties,
                        origin,
                        mapped,
                    )
                }
            }
            ExpressionKind::Cast(cast) => {
                simplify_in_cast_arm(graph, cast, mapped, field, properties, origin)
            }
            ExpressionKind::Binary {
                operator,
                left,
                right,
            } => simplify_in_binary_arm(
                graph,
                BinaryArmInput {
                    operator,
                    left,
                    right,
                    field,
                    properties,
                    origin,
                },
                mapped,
                self.boolean_type,
            ),
            ExpressionKind::Case(case) if case.operand.is_none() => {
                simplify_in_case_arm(graph, case, mapped, field, properties, origin)
            }
            ExpressionKind::FunctionCall(call) => {
                simplify_in_function_call_arm(graph, call, mapped, field, properties, origin)
            }
            other => rebuild_analyzed_kind(graph, other, field, properties, origin, mapped),
        }
    }
}

fn expressions_contain_in_subquery_case(
    when_then: &[(ExpressionId, ExpressionId)],
    else_expression: Option<ExpressionId>,
    graph: &PlanGraph,
) -> bool {
    let mut roots = Vec::with_capacity(when_then.len() + 1);
    let mut i = 0usize;
    while i < when_then.len() {
        roots.push(when_then[i].1);
        i += 1;
    }
    if let Some(e) = else_expression {
        roots.push(e);
    }
    expressions_contain_in_subquery(graph, roots.as_slice())
}

fn wrap_optional_not(
    graph: &mut PlanGraph,
    expr: ExpressionId,
    negate: bool,
    boolean_type: DataTypeId,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    if !negate {
        return Ok(expr);
    }
    let name = graph.intern_symbol("not")?;
    let nullable = graph.expression_field(expr).is_none_or(|f| f.nullable);
    graph.add_expression(Expression {
        kind: ExpressionKind::Unary {
            operator: UnaryOperator::Not,
            expression: expr,
        },
        field: Deferred::Ready(Field::new(name, boolean_type, nullable)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })
}

enum PushNotTask {
    Eval {
        id: ExpressionId,
        negate: bool,
    },
    Exit(ExpressionId),
    BuildBinary {
        orig_id: ExpressionId,
        orig_left: ExpressionId,
        orig_right: ExpressionId,
        operator: BinaryOperator,
        field: Deferred<Field>,
        properties: Deferred<ExpressionProperties>,
        origin: Origin,
        force_new: bool,
    },
}

struct PushNotState<'a> {
    active: &'a mut [bool],
    stack: &'a mut Vec<PushNotTask>,
    results: &'a mut Vec<ExpressionId>,
}

fn push_eval_leaf(
    graph: &mut PlanGraph,
    id: ExpressionId,
    negate: bool,
    boolean_type: DataTypeId,
    origin: Origin,
    results: &mut Vec<ExpressionId>,
) -> PlanResult<()> {
    let out = if negate {
        wrap_optional_not(graph, id, true, boolean_type, origin)?
    } else {
        id
    };
    results.push(out);
    Ok(())
}

struct PushEvalBinaryInput {
    id: ExpressionId,
    operator: BinaryOperator,
    left: ExpressionId,
    right: ExpressionId,
    field: Deferred<Field, ()>,
    properties: Deferred<ExpressionProperties, ()>,
    origin: Origin,
}

fn push_eval_binary(
    graph: &mut PlanGraph,
    input: PushEvalBinaryInput,
    negate: bool,
    ctx: SubqueryRewriteContext<'_>,
    state: PushNotState<'_>,
) -> PlanResult<()> {
    if !negate {
        state.stack.push(PushNotTask::BuildBinary {
            orig_id: input.id,
            orig_left: input.left,
            orig_right: input.right,
            operator: input.operator,
            field: input.field,
            properties: input.properties,
            origin: input.origin,
            force_new: false,
        });
        state.stack.push(PushNotTask::Eval {
            id: input.right,
            negate: false,
        });
        state.stack.push(PushNotTask::Eval {
            id: input.left,
            negate: false,
        });
        return Ok(());
    }
    let flipped = match input.operator {
        BinaryOperator::Or => Some((BinaryOperator::And, ctx.and_name)),
        BinaryOperator::And => Some((BinaryOperator::Or, graph.intern_symbol("or")?)),
        _ => None,
    };
    let Some((new_op, name)) = flipped else {
        return push_eval_leaf(
            graph,
            input.id,
            true,
            ctx.boolean_type,
            ctx.origin,
            state.results,
        );
    };
    state.stack.push(PushNotTask::BuildBinary {
        orig_id: input.id,
        orig_left: input.left,
        orig_right: input.right,
        operator: new_op,
        field: Deferred::Ready(Field::new(name, ctx.boolean_type, true)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin: ctx.origin,
        force_new: true,
    });
    state.stack.push(PushNotTask::Eval {
        id: input.right,
        negate: true,
    });
    state.stack.push(PushNotTask::Eval {
        id: input.left,
        negate: true,
    });
    Ok(())
}

fn step_push_not_eval(
    graph: &mut PlanGraph,
    id: ExpressionId,
    negate: bool,
    ctx: SubqueryRewriteContext<'_>,
    state: PushNotState<'_>,
) -> PlanResult<()> {
    let origin = ctx.origin;
    let boolean_type = ctx.boolean_type;
    let idx = id.0 as usize;
    let is_active = idx >= state.active.len() || state.active[idx];
    let skip_eval = !expressions_contain_in_subquery(graph, &[id]) || is_active;
    if skip_eval {
        return push_eval_leaf(graph, id, negate, boolean_type, origin, state.results);
    }
    state.active[idx] = true;
    state.stack.push(PushNotTask::Exit(id));
    let expr = graph.require_expression(id, origin)?.clone();
    match expr.kind {
        ExpressionKind::Unary {
            operator: UnaryOperator::Not,
            expression: inner_id,
        } => {
            state.stack.push(PushNotTask::Eval {
                id: inner_id,
                negate: !negate,
            });
            Ok(())
        }
        ExpressionKind::InSubquery {
            expression,
            subquery,
            negated,
        } => {
            if negate {
                let flipped = graph.add_expression(Expression {
                    kind: ExpressionKind::InSubquery {
                        expression,
                        subquery,
                        negated: !negated,
                    },
                    field: expr.field,
                    properties: expr.properties,
                    origin: expr.origin,
                })?;
                state.results.push(flipped);
            } else {
                state.results.push(id);
            }
            Ok(())
        }
        ExpressionKind::Binary {
            operator,
            left,
            right,
        } => push_eval_binary(
            graph,
            PushEvalBinaryInput {
                id,
                operator,
                left,
                right,
                field: expr.field,
                properties: expr.properties,
                origin: expr.origin,
            },
            negate,
            ctx,
            state,
        ),
        _ => push_eval_leaf(graph, id, negate, boolean_type, origin, state.results),
    }
}
