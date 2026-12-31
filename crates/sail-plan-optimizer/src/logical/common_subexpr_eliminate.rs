// SPDX-License-Identifier: Apache-2.0
// SPDX-FileNotice: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements. See the NOTICE file distributed with this work for additional information regarding copyright ownership.
// SPDX-FileComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/optimizer/src/common_subexpr_eliminate.rs
// SPDX-FileAttributionText: Notice: https://github.com/apache/datafusion/blob/56.0.0/NOTICE.txt

use alloc::vec::Vec;

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::{
    Attribute, BinaryOperator, Deferred, Expression, ExpressionId, ExpressionKind, Field,
    PlanGraph, Project, Relation, RelationId, RelationKind, RelationSchema, SelectItem,
    expression_is_safe_to_share, expressions_equal_bound,
};
use sail_plan_core::rewrite::{
    ExpressionRewriter, RelationRewriter, require_mapped_relation, rewrite_expression,
    rewrite_relations,
};
use sail_plan_core::rule::TrackedRule;
use sail_plan_macro::rule;

use crate::logical::helpers::{
    expr_contains_input_file_metadata, expr_contains_lambda, make_resolved_column,
    rebuild_analyzed_expression, remap_relation_children,
};

/// Factors repeated pure non-trivial subexpressions inside `Project` into an inner `Project`
/// so they are evaluated once per batch (`CommonSubexprEliminate`).
#[rule(
    method = run,
    requires(Desugared, ColumnsResolved, FunctionsResolved, WellTyped, Decorrelated),
    ensures(Desugared, ColumnsResolved, FunctionsResolved, WellTyped, Decorrelated),
    preserves(EffectsPlanned, DomainsConsistent),
)]
pub struct CommonSubexprEliminate;

impl CommonSubexprEliminate {
    fn run(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        let (graph, _) = self.run_tracked(graph)?;
        Ok(graph)
    }

    fn run_tracked(&self, graph: PlanGraph) -> PlanResult<(PlanGraph, bool)> {
        if !graph.context().planning.enable_common_subexpr_elimination {
            return Ok((graph, false));
        }
        let mut rewriter = CommonSubexprEliminateRewriter { changed: false };
        let graph = rewrite_relations(graph, &mut rewriter)?;
        Ok((graph, rewriter.changed))
    }
}

impl TrackedRule for CommonSubexprEliminate {
    fn apply_tracked(&self, graph: PlanGraph) -> PlanResult<(PlanGraph, bool)> {
        self.run_tracked(graph)
    }
}

struct CommonSubexprEliminateRewriter {
    changed: bool,
}

impl RelationRewriter for CommonSubexprEliminateRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation: Relation,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let origin = relation.origin;
        match relation.kind {
            RelationKind::Project(project) => {
                let input = require_mapped_relation(mapped, project.input, origin)?;
                if let Some(rewritten) =
                    try_cse_project(graph, input, &project, &relation.schema, origin)?
                {
                    self.changed = true;
                    return Ok(rewritten);
                }
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Project(Project {
                        input,
                        items: project.items,
                    }),
                    schema: relation.schema,
                    origin,
                })
            }
            _ => remap_relation_children(graph, id, relation, mapped),
        }
    }
}

struct SubexprCount {
    expr: ExpressionId,
    count: u32,
}

fn is_cse_candidate(graph: &PlanGraph, id: ExpressionId) -> bool {
    let Some(expr) = graph.expression(id) else {
        return false;
    };
    if matches!(
        expr.kind,
        ExpressionKind::Literal(_)
            | ExpressionKind::Column(_)
            | ExpressionKind::OuterReference { .. }
            | ExpressionKind::Lambda(_)
            | ExpressionKind::LambdaVariable { .. }
            | ExpressionKind::Window(_)
            | ExpressionKind::GroupingSet(_)
            | ExpressionKind::ScalarSubquery { .. }
            | ExpressionKind::Exists { .. }
            | ExpressionKind::InSubquery { .. }
    ) {
        return false;
    }
    if !expression_is_safe_to_share(graph, id) {
        return false;
    }
    if expr_contains_lambda(graph, id) || expr_contains_input_file_metadata(graph, id) {
        return false;
    }
    // Avoid hoisting fallible subexpressions above short-circuit contexts.
    match expr.properties {
        Deferred::Ready(props) => !props.volatile && !props.fallible && !props.constant,
        Deferred::Pending(_) => false,
    }
}

fn collect_cse_counts(graph: &PlanGraph, root: ExpressionId, counts: &mut Vec<SubexprCount>) {
    let mut stack: Vec<ExpressionId> = Vec::new();
    stack.push(root);
    while let Some(expr_id) = stack.pop() {
        let Some(expr) = graph.expression(expr_id) else {
            continue;
        };
        // Do not descend into short-circuiting or lambda bodies.
        if matches!(
            expr.kind,
            ExpressionKind::Case(_)
                | ExpressionKind::Lambda(_)
                | ExpressionKind::Binary {
                    operator: BinaryOperator::And | BinaryOperator::Or,
                    ..
                }
        ) {
            continue;
        }
        if is_cse_candidate(graph, expr_id) {
            let mut found = false;
            let mut i = 0usize;
            while i < counts.len() {
                if expressions_equal_bound(graph, counts[i].expr, expr_id) {
                    counts[i].count = counts[i].count.saturating_add(1);
                    found = true;
                    break;
                }
                i += 1;
            }
            if !found {
                counts.push(SubexprCount {
                    expr: expr_id,
                    count: 1,
                });
            }
        }
        expr.push_children(&mut stack);
    }
}

struct ReplaceSubexprsRewriter<'a> {
    replacements: &'a [(ExpressionId, Attribute)],
    replaced_any: bool,
}

impl ExpressionRewriter for ReplaceSubexprsRewriter<'_> {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        let mut matched: Option<usize> = None;
        let mut i = 0usize;
        while matched.is_none() && i < self.replacements.len() {
            if expressions_equal_bound(graph, self.replacements[i].0, id) {
                matched = Some(i);
            }
            i += 1;
        }
        if let Some(idx) = matched {
            self.replaced_any = true;
            return make_resolved_column(graph, &self.replacements[idx].1, origin);
        }
        rebuild_analyzed_expression(graph, expression, mapped)
    }
}

fn extract_select_item_expr(item: &SelectItem) -> Option<ExpressionId> {
    match item {
        SelectItem::Expression { expression, .. } => Some(*expression),
        _ => None,
    }
}

fn collect_project_cse_counts(
    graph: &PlanGraph,
    items: &[SelectItem],
) -> Option<Vec<SubexprCount>> {
    let mut counts: Vec<SubexprCount> = Vec::new();
    let mut ok = true;
    let mut i = 0usize;
    while ok && i < items.len() {
        match extract_select_item_expr(&items[i]) {
            Some(expr_id) => {
                let has_lambda = expr_contains_lambda(graph, expr_id);
                let has_meta = expr_contains_input_file_metadata(graph, expr_id);
                let blocked = has_lambda | has_meta;
                if blocked {
                    ok = false;
                } else {
                    collect_cse_counts(graph, expr_id, &mut counts);
                }
            }
            None => ok = false,
        }
        i += 1;
    }
    if ok { Some(counts) } else { None }
}

fn collect_cse_fields(graph: &PlanGraph, common: &[ExpressionId]) -> Option<Vec<Field>> {
    let mut cse_fields: Vec<Field> = Vec::with_capacity(common.len());
    let mut ok = true;
    let mut i = 0usize;
    while ok && i < common.len() {
        match graph.expression_field(common[i]).cloned() {
            Some(field) => cse_fields.push(field),
            None => ok = false,
        }
        i += 1;
    }
    if ok { Some(cse_fields) } else { None }
}

fn rewrite_cse_outer_items(
    graph: &mut PlanGraph,
    items: &[SelectItem],
    replacements: &[(ExpressionId, Attribute)],
) -> PlanResult<(Vec<SelectItem>, bool)> {
    let mut outer_items = Vec::with_capacity(items.len());
    let mut any_replaced = false;
    let mut i = 0usize;
    while i < items.len() {
        if let SelectItem::Expression {
            expression,
            alias,
            metadata,
        } = &items[i]
        {
            let mut expr_rewriter = ReplaceSubexprsRewriter {
                replacements,
                replaced_any: false,
            };
            let new_expr = rewrite_expression(graph, *expression, false, &mut expr_rewriter)?;
            if expr_rewriter.replaced_any {
                any_replaced = true;
            }
            outer_items.push(SelectItem::Expression {
                expression: new_expr,
                alias: *alias,
                metadata: metadata.clone(),
            });
        }
        i += 1;
    }
    Ok((outer_items, any_replaced))
}

#[expect(clippy::type_complexity)]
fn build_inner_cse_projection(
    graph: &mut PlanGraph,
    input_schema: &RelationSchema,
    common: &[ExpressionId],
    cse_attrs: &[Attribute],
    origin: sail_plan_core::graph::Origin,
) -> PlanResult<(
    Vec<SelectItem>,
    Vec<Attribute>,
    Vec<(ExpressionId, Attribute)>,
)> {
    let mut inner_items: Vec<SelectItem> =
        Vec::with_capacity(input_schema.attributes.len() + common.len());
    let mut inner_attrs: Vec<Attribute> =
        Vec::with_capacity(input_schema.attributes.len() + common.len());
    let mut a_idx = 0usize;
    while a_idx < input_schema.attributes.len() {
        let attr = &input_schema.attributes[a_idx];
        let col = make_resolved_column(graph, attr, origin)?;
        inner_items.push(SelectItem::Expression {
            expression: col,
            alias: None,
            metadata: None,
        });
        inner_attrs.push(attr.clone());
        a_idx += 1;
    }
    let mut replacements: Vec<(ExpressionId, Attribute)> = Vec::with_capacity(common.len());
    let mut idx = 0usize;
    while idx < common.len() {
        inner_items.push(SelectItem::Expression {
            expression: common[idx],
            alias: None,
            metadata: None,
        });
        inner_attrs.push(cse_attrs[idx].clone());
        replacements.push((common[idx], cse_attrs[idx].clone()));
        idx += 1;
    }
    Ok((inner_items, inner_attrs, replacements))
}

fn try_cse_project(
    graph: &mut PlanGraph,
    input: RelationId,
    project: &Project,
    proj_schema: &Deferred<RelationSchema>,
    origin: sail_plan_core::graph::Origin,
) -> PlanResult<Option<RelationId>> {
    if project.items.len() < 2 {
        return Ok(None);
    }
    let Some(input_schema) = graph.relation_schema(input).cloned() else {
        return Ok(None);
    };
    let Some(counts) = collect_project_cse_counts(graph, project.items.as_slice()) else {
        return Ok(None);
    };

    let mut common: Vec<ExpressionId> = Vec::new();
    let mut c_idx = 0usize;
    while c_idx < counts.len() {
        if counts[c_idx].count >= 2 {
            common.push(counts[c_idx].expr);
        }
        c_idx += 1;
    }
    if common.is_empty() {
        return Ok(None);
    }

    let Some(cse_fields) = collect_cse_fields(graph, common.as_slice()) else {
        return Ok(None);
    };
    let cse_attrs = graph.allocate_attributes(cse_fields.as_slice())?;
    let (inner_items, inner_attrs, replacements) = build_inner_cse_projection(
        graph,
        &input_schema,
        common.as_slice(),
        cse_attrs.as_slice(),
        origin,
    )?;

    let inner_proj = graph.add_relation_detached(Relation {
        kind: RelationKind::Project(Project {
            input,
            items: inner_items,
        }),
        schema: Deferred::Ready(RelationSchema::new(inner_attrs)),
        origin,
    })?;

    let (outer_items, any_replaced) =
        rewrite_cse_outer_items(graph, project.items.as_slice(), replacements.as_slice())?;
    if !any_replaced || outer_items.len() != project.items.len() {
        return Ok(None);
    }

    let outer_proj = graph.add_relation_detached(Relation {
        kind: RelationKind::Project(Project {
            input: inner_proj,
            items: outer_items,
        }),
        schema: proj_schema.clone(),
        origin,
    })?;
    Ok(Some(outer_proj))
}
