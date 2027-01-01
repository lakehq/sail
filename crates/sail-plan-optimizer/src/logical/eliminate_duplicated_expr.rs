// SPDX-License-Identifier: Apache-2.0
// SPDX-FileNotice: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements. See the NOTICE file distributed with this work for additional information regarding copyright ownership.
// SPDX-FileComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/optimizer/src/eliminate_duplicated_expr.rs
// SPDX-FileAttributionText: Notice: https://github.com/apache/datafusion/blob/56.0.0/NOTICE.txt

use alloc::vec::Vec;

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::{
    Aggregate, AggregateMode, ColumnReference, Deferred, Expression, ExpressionId, ExpressionKind,
    ExpressionProperties, GroupingSetExpression, Origin, PlanGraph, Project, Relation, RelationId,
    RelationKind, RelationSchema, SelectItem, Sort, SortOrderExpression, expressions_equal_bound,
};
use sail_plan_core::rewrite::{RelationRewriter, require_mapped_relation, rewrite_relations};
use sail_plan_core::rule::TrackedRule;
use sail_plan_macro::rule;

use crate::logical::helpers::{expr_is_volatile, remap_relation_children};

/// Removes duplicate sort keys in `Sort` (keeping the first occurrence of each expression).
#[rule(
    method = run,
    requires(Desugared, ColumnsResolved, FunctionsResolved, WellTyped, Decorrelated),
    ensures(Desugared, ColumnsResolved, FunctionsResolved, WellTyped, Decorrelated),
    preserves(EffectsPlanned, DomainsConsistent),
)]
pub struct EliminateDuplicatedExpr;

impl EliminateDuplicatedExpr {
    fn run(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        let (graph, _) = self.run_tracked(graph)?;
        Ok(graph)
    }

    fn run_tracked(&self, graph: PlanGraph) -> PlanResult<(PlanGraph, bool)> {
        let mut rewriter = EliminateDuplicatedExprRewriter { changed: false };
        let graph = rewrite_relations(graph, &mut rewriter)?;
        Ok((graph, rewriter.changed))
    }
}

impl TrackedRule for EliminateDuplicatedExpr {
    fn apply_tracked(&self, graph: PlanGraph) -> PlanResult<(PlanGraph, bool)> {
        self.run_tracked(graph)
    }
}

struct EliminateDuplicatedExprRewriter {
    changed: bool,
}

impl RelationRewriter for EliminateDuplicatedExprRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation: Relation,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let origin = relation.origin;
        match relation.kind {
            RelationKind::Sort(sort) => {
                let input = require_mapped_relation(mapped, sort.input, origin)?;
                let mut deduped: Vec<SortOrderExpression> = Vec::with_capacity(sort.order.len());
                let mut i = 0usize;
                while i < sort.order.len() {
                    let candidate = sort.order[i];
                    let is_dup = !expr_is_volatile(graph, candidate.expression)
                        && contains_sort_expr(graph, deduped.as_slice(), candidate.expression);
                    if is_dup {
                        self.changed = true;
                    } else {
                        deduped.push(candidate);
                    }
                    i += 1;
                }
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Sort(Sort {
                        input,
                        order: deduped,
                        is_global: sort.is_global,
                        fetch: sort.fetch,
                    }),
                    schema: relation.schema,
                    origin,
                })
            }
            RelationKind::Aggregate(agg)
                if agg.mode == AggregateMode::Single
                    && agg.grouping.len() > 1
                    && agg.having.is_none()
                    && !grouping_has_grouping_sets(graph, agg.grouping.as_slice()) =>
            {
                let input = require_mapped_relation(mapped, agg.input, origin)?;
                let (rebuilt, changed) =
                    dedup_aggregate_grouping(graph, input, agg, relation.schema, origin)?;
                if changed {
                    self.changed = true;
                }
                Ok(rebuilt)
            }
            _ => remap_relation_children(graph, id, relation, mapped),
        }
    }
}

fn dedup_aggregate_grouping(
    graph: &mut PlanGraph,
    input: RelationId,
    agg: Aggregate,
    schema: Deferred<RelationSchema>,
    origin: Origin,
) -> PlanResult<(RelationId, bool)> {
    let mut deduped_grouping: Vec<ExpressionId> = Vec::with_capacity(agg.grouping.len());
    let mut remap_to_kept: Vec<usize> = Vec::with_capacity(agg.grouping.len());
    let mut has_dup = false;
    let mut i = 0usize;
    while i < agg.grouping.len() {
        let candidate = agg.grouping[i];
        let dup_idx = if expr_is_volatile(graph, candidate) {
            None
        } else {
            find_duplicate_expr(graph, deduped_grouping.as_slice(), candidate)
        };
        if let Some(kept_idx) = dup_idx {
            has_dup = true;
            remap_to_kept.push(kept_idx);
        } else {
            let new_idx = deduped_grouping.len();
            deduped_grouping.push(candidate);
            remap_to_kept.push(new_idx);
        }
        i += 1;
    }
    let orig_schema_opt = match &schema {
        Deferred::Ready(s)
            if has_dup && s.attributes.len() == agg.grouping.len() + agg.aggregates.len() =>
        {
            Some(s.clone())
        }
        _ => None,
    };
    match orig_schema_opt {
        None => {
            let unchanged = graph.add_relation_detached(Relation {
                kind: RelationKind::Aggregate(Aggregate { input, ..agg }),
                schema,
                origin,
            })?;
            Ok((unchanged, false))
        }
        Some(orig_schema_cloned) => {
            let projected = rebuild_deduped_aggregate(
                graph,
                input,
                agg,
                deduped_grouping,
                remap_to_kept,
                orig_schema_cloned,
                schema,
                origin,
            )?;
            Ok((projected, true))
        }
    }
}

fn push_deduped_group_items(
    graph: &mut PlanGraph,
    new_agg_attrs: &[sail_plan_core::graph::Attribute],
    orig_attrs: &[sail_plan_core::graph::Attribute],
    remap_to_kept: &[usize],
    origin: Origin,
    items: &mut Vec<SelectItem>,
) -> PlanResult<()> {
    let mut g = 0usize;
    while g < remap_to_kept.len() {
        let kept_attr = &new_agg_attrs[remap_to_kept[g]];
        let orig_attr = &orig_attrs[g];
        let col = make_col_expr(graph, kept_attr, origin)?;
        items.push(SelectItem::Expression {
            expression: col,
            alias: Some(orig_attr.field.name),
            metadata: None,
        });
        g += 1;
    }
    Ok(())
}

fn push_deduped_agg_items(
    graph: &mut PlanGraph,
    new_agg_attrs: &[sail_plan_core::graph::Attribute],
    kept_group_len: usize,
    origin: Origin,
    items: &mut Vec<SelectItem>,
) -> PlanResult<()> {
    let mut agg_i = 0usize;
    while kept_group_len + agg_i < new_agg_attrs.len() {
        let agg_attr = &new_agg_attrs[kept_group_len + agg_i];
        let col = make_col_expr(graph, agg_attr, origin)?;
        items.push(SelectItem::Expression {
            expression: col,
            alias: Some(agg_attr.field.name),
            metadata: None,
        });
        agg_i += 1;
    }
    Ok(())
}

fn rebuild_deduped_aggregate(
    graph: &mut PlanGraph,
    input: RelationId,
    agg: Aggregate,
    deduped_grouping: Vec<ExpressionId>,
    remap_to_kept: Vec<usize>,
    orig_schema_cloned: RelationSchema,
    schema: Deferred<RelationSchema>,
    origin: Origin,
) -> PlanResult<RelationId> {
    let mut new_agg_attrs = Vec::with_capacity(deduped_grouping.len() + agg.aggregates.len());
    let mut k = 0usize;
    while k < agg.grouping.len() {
        if remap_to_kept[k] == new_agg_attrs.len() {
            new_agg_attrs.push(orig_schema_cloned.attributes[k].clone());
        }
        k += 1;
    }
    let mut a = 0usize;
    while a < agg.aggregates.len() {
        new_agg_attrs.push(orig_schema_cloned.attributes[agg.grouping.len() + a].clone());
        a += 1;
    }
    let new_agg_schema = RelationSchema::new(new_agg_attrs.clone());
    let new_agg = graph.add_relation_detached(Relation {
        kind: RelationKind::Aggregate(Aggregate {
            input,
            grouping: deduped_grouping,
            aggregates: agg.aggregates,
            aggregate_aliases: agg.aggregate_aliases,
            having: None,
            with_grouping_expressions: agg.with_grouping_expressions,
            mode: agg.mode,
            limit: agg.limit,
            slot_mapping: None,
        }),
        schema: Deferred::Ready(new_agg_schema),
        origin,
    })?;
    let mut items = Vec::with_capacity(orig_schema_cloned.attributes.len());
    push_deduped_group_items(
        graph,
        new_agg_attrs.as_slice(),
        orig_schema_cloned.attributes.as_slice(),
        remap_to_kept.as_slice(),
        origin,
        &mut items,
    )?;
    let kept_group_len =
        new_agg_attrs.len() - (orig_schema_cloned.attributes.len() - remap_to_kept.len());
    push_deduped_agg_items(
        graph,
        new_agg_attrs.as_slice(),
        kept_group_len,
        origin,
        &mut items,
    )?;
    graph.add_relation_detached(Relation {
        kind: RelationKind::Project(Project {
            input: new_agg,
            items,
        }),
        schema,
        origin,
    })
}

fn find_duplicate_expr(
    graph: &PlanGraph,
    existing: &[ExpressionId],
    candidate: ExpressionId,
) -> Option<usize> {
    let mut i = 0usize;
    while i < existing.len() {
        if expressions_equal_bound(graph, existing[i], candidate) {
            return Some(i);
        }
        i += 1;
    }
    None
}

fn grouping_has_grouping_sets(graph: &PlanGraph, grouping: &[ExpressionId]) -> bool {
    let mut i = 0usize;
    while i < grouping.len() {
        if let Some(expr) = graph.expression(grouping[i])
            && matches!(
                expr.kind,
                ExpressionKind::GroupingSet(
                    GroupingSetExpression::GroupingSets(_)
                        | GroupingSetExpression::Cube(_)
                        | GroupingSetExpression::Rollup(_)
                )
            )
        {
            return true;
        }
        i += 1;
    }
    false
}

fn make_col_expr(
    graph: &mut PlanGraph,
    attr: &sail_plan_core::graph::Attribute,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    graph.add_expression(Expression {
        kind: ExpressionKind::Column(ColumnReference::Resolved(attr.id)),
        field: Deferred::Ready(attr.field.clone()),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })
}

fn contains_sort_expr(
    graph: &PlanGraph,
    existing: &[SortOrderExpression],
    candidate: sail_plan_core::graph::ExpressionId,
) -> bool {
    let mut i = 0usize;
    while i < existing.len() {
        if expressions_equal_bound(graph, existing[i].expression, candidate) {
            return true;
        }
        i += 1;
    }
    false
}
