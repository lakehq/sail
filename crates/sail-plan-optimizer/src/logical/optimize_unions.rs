// SPDX-License-Identifier: Apache-2.0
// SPDX-FileNotice: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements. See the NOTICE file distributed with this work for additional information regarding copyright ownership.
// SPDX-FileAttributionText: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/optimizer/src/optimize_unions.rs
// SPDX-FileAttributionText: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/optimizer/src/unions_to_filter.rs
// SPDX-FileAttributionText: Notice: https://github.com/apache/datafusion/blob/56.0.0/NOTICE.txt

use alloc::vec::Vec;

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::{
    BinaryOperator, DataType, Deferred, Expression, ExpressionId, ExpressionKind, Field, Filter,
    PlanGraph, Relation, RelationId, RelationKind, SetOpKind,
};
use sail_plan_core::rewrite::{
    RelationRewriter, is_pure_total_expression, require_mapped_relation, rewrite_relations,
};
use sail_plan_core::rule::TrackedRule;
use sail_plan_macro::rule;

use crate::logical::helpers::{remap_relation_children, substitute_attributes};

/// Optimizes set unions by converting unions of filtered identical scans into a single scan with
/// a combined disjunction filter (`UnionsToFilter`) when semantically equivalent.
#[rule(
    method = run,
    requires(Desugared, ColumnsResolved, FunctionsResolved, WellTyped, Decorrelated),
    ensures(Desugared, ColumnsResolved, FunctionsResolved, WellTyped, Decorrelated),
    preserves(EffectsPlanned, DomainsConsistent),
)]
pub struct OptimizeUnions;

impl OptimizeUnions {
    fn run(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        let (graph, _) = self.run_tracked(graph)?;
        Ok(graph)
    }

    fn run_tracked(&self, graph: PlanGraph) -> PlanResult<(PlanGraph, bool)> {
        let mut rewriter = OptimizeUnionsRewriter { changed: false };
        let graph = rewrite_relations(graph, &mut rewriter)?;
        Ok((graph, rewriter.changed))
    }
}

impl TrackedRule for OptimizeUnions {
    fn apply_tracked(&self, graph: PlanGraph) -> PlanResult<(PlanGraph, bool)> {
        self.run_tracked(graph)
    }
}

struct OptimizeUnionsRewriter {
    changed: bool,
}

impl RelationRewriter for OptimizeUnionsRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation: Relation,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let origin = relation.origin;
        match &relation.kind {
            RelationKind::SetOperation(op) if matches!(op.kind, SetOpKind::Union) && !op.is_all => {
                // For `UNION` (distinct), `Filter(S, p1) UNION Filter(S, p2)` is equivalent to
                // `Distinct(Filter(S, p1 OR p2))` when both sides scan the exact same source
                // and snapshot with identical column layout and pure total predicates.
                let left = require_mapped_relation(mapped, op.left, origin)?;
                let right = require_mapped_relation(mapped, op.right, origin)?;
                if let Some(merged) =
                    try_merge_union_distinct_filters(graph, left, right, &relation.schema, origin)?
                {
                    self.changed = true;
                    return Ok(merged);
                }
                remap_relation_children(graph, id, relation, mapped)
            }
            _ => remap_relation_children(graph, id, relation, mapped),
        }
    }
}

fn schemas_same_attr_ids(
    a: &sail_plan_core::graph::RelationSchema,
    b: &sail_plan_core::graph::RelationSchema,
) -> bool {
    if a.attributes.len() != b.attributes.len() {
        return false;
    }
    let mut ok = true;
    let mut k = 0usize;
    while ok && k < a.attributes.len() {
        if a.attributes[k].id != b.attributes[k].id {
            ok = false;
        }
        k += 1;
    }
    ok
}

fn try_merge_union_distinct_filters(
    graph: &mut PlanGraph,
    left_id: RelationId,
    right_id: RelationId,
    union_schema: &Deferred<sail_plan_core::graph::RelationSchema>,
    origin: sail_plan_core::graph::Origin,
) -> PlanResult<Option<RelationId>> {
    let Deferred::Ready(out_schema) = union_schema else {
        return Ok(None);
    };
    let (Some(left_rel), Some(right_rel)) = (
        graph.relation(left_id).cloned(),
        graph.relation(right_id).cloned(),
    ) else {
        return Ok(None);
    };
    let (RelationKind::Filter(left_filter), RelationKind::Filter(right_filter)) =
        (&left_rel.kind, &right_rel.kind)
    else {
        return Ok(None);
    };
    if !is_pure_total_expression(graph, left_filter.predicate)
        || !is_pure_total_expression(graph, right_filter.predicate)
    {
        return Ok(None);
    }
    let (Some(left_scan_rel), Some(right_scan_rel)) = (
        graph.relation(left_filter.input).cloned(),
        graph.relation(right_filter.input).cloned(),
    ) else {
        return Ok(None);
    };
    let (RelationKind::Scan(left_scan), RelationKind::Scan(right_scan)) =
        (&left_scan_rel.kind, &right_scan_rel.kind)
    else {
        return Ok(None);
    };
    let same_source = match (&left_scan.source, &right_scan.source) {
        (Deferred::Ready(a), Deferred::Ready(b)) => *a == *b,
        _ => false,
    };
    let same_snapshot = match (&left_scan.snapshot, &right_scan.snapshot) {
        (Deferred::Ready(a), Deferred::Ready(b)) => *a == *b,
        _ => false,
    };
    if !same_source
        || !same_snapshot
        || !left_scan.read.is_pending()
        || !right_scan.read.is_pending()
    {
        return Ok(None);
    }
    let (Deferred::Ready(left_schema), Deferred::Ready(right_schema)) =
        (&left_scan_rel.schema, &right_scan_rel.schema)
    else {
        return Ok(None);
    };
    let same_out = schemas_same_attr_ids(left_schema, out_schema);
    if left_schema.attributes.len() != right_schema.attributes.len() || !same_out {
        return Ok(None);
    }
    let mut subst = Vec::with_capacity(right_schema.attributes.len());
    let mut fields_match = true;
    let mut i = 0usize;
    while fields_match && i < right_schema.attributes.len() {
        if left_schema.attributes[i].field != right_schema.attributes[i].field {
            fields_match = false;
        } else {
            subst.push((right_schema.attributes[i].id, left_schema.attributes[i].id));
        }
        i += 1;
    }
    if !fields_match {
        return Ok(None);
    }

    let remapped_right_pred =
        substitute_attributes(graph, right_filter.predicate, subst.as_slice())?;
    let boolean_type = graph.add_data_type(DataType::Boolean)?;
    let or_name = graph.intern_symbol("or")?;
    let (left_field, left_props) =
        graph.require_expression_field_and_properties(left_filter.predicate, origin)?;
    let left_nullable = left_field.nullable;
    let (right_field, right_props) =
        graph.require_expression_field_and_properties(remapped_right_pred, origin)?;
    let right_nullable = right_field.nullable;
    let or_pred: ExpressionId = graph.add_expression(Expression {
        kind: ExpressionKind::Binary {
            operator: BinaryOperator::Or,
            left: left_filter.predicate,
            right: remapped_right_pred,
        },
        field: Deferred::Ready(Field::new(
            or_name,
            boolean_type,
            left_nullable || right_nullable,
        )),
        properties: Deferred::Ready(left_props.combine(right_props)),
        origin,
    })?;
    let filtered = graph.add_relation_detached(Relation {
        kind: RelationKind::Filter(Filter {
            input: left_filter.input,
            predicate: or_pred,
        }),
        schema: Deferred::Ready(out_schema.clone()),
        origin,
    })?;
    let distinct = graph.add_relation_detached(Relation {
        kind: RelationKind::Distinct(sail_plan_core::graph::Distinct {
            input: filtered,
            on_expressions: None,
        }),
        schema: Deferred::Ready(out_schema.clone()),
        origin,
    })?;
    Ok(Some(distinct))
}
