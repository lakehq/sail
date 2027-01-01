// SPDX-License-Identifier: Apache-2.0
// SPDX-FileNotice: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements. See the NOTICE file distributed with this work for additional information regarding copyright ownership.
// SPDX-FileComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/optimizer/src/eliminate_cross_join.rs
// SPDX-FileAttributionText: Notice: https://github.com/apache/datafusion/blob/56.0.0/NOTICE.txt

use alloc::vec::Vec;

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::{
    Attribute, AttributeId, ColumnReference, DataType, DataTypeId, Deferred, ExpressionId,
    ExpressionKind, Join, JoinCondition, JoinKeyPair, JoinKind, Origin, PlanGraph, Project,
    Relation, RelationId, RelationKind, RelationSchema, SelectItem, SymbolId,
};
use sail_plan_core::rewrite::{
    RelationRewriter, collect_referenced_attributes, combine_conjuncts, require_mapped_relation,
    rewrite_relations, split_conjuncts,
};
use sail_plan_core::rule::TrackedRule;
use sail_plan_macro::rule;

use crate::logical::helpers::{
    all_attrs_in_schema, any_attr_in_schema, join_schema_matches_children, make_resolved_column,
    remap_relation_children,
};

/// Reorders inner and cross join trees to eliminate avoidable Cartesian cross joins whenever
/// join equality keys or predicates connect leaves across the tree.
#[rule(
    method = run,
    requires(Desugared, ColumnsResolved, FunctionsResolved, WellTyped, Decorrelated),
    ensures(Desugared, ColumnsResolved, FunctionsResolved, WellTyped, Decorrelated),
    preserves(EffectsPlanned, DomainsConsistent),
)]
pub struct EliminateCrossJoin;

impl EliminateCrossJoin {
    fn run(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        let (graph, _) = self.run_tracked(graph)?;
        Ok(graph)
    }

    fn run_tracked(&self, mut graph: PlanGraph) -> PlanResult<(PlanGraph, bool)> {
        let boolean_type = graph.add_data_type(DataType::Boolean)?;
        let and_name = graph.intern_symbol("and")?;
        let mut rewriter = EliminateCrossJoinRewriter {
            boolean_type,
            and_name,
            changed: false,
        };
        let graph = rewrite_relations(graph, &mut rewriter)?;
        Ok((graph, rewriter.changed))
    }
}

impl TrackedRule for EliminateCrossJoin {
    fn apply_tracked(&self, graph: PlanGraph) -> PlanResult<(PlanGraph, bool)> {
        self.run_tracked(graph)
    }
}

struct EliminateCrossJoinRewriter {
    boolean_type: DataTypeId,
    and_name: SymbolId,
    changed: bool,
}

impl RelationRewriter for EliminateCrossJoinRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation: Relation,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let origin = relation.origin;
        match relation.kind {
            RelationKind::Join(join) => {
                let left = require_mapped_relation(mapped, join.left, origin)?;
                let right = require_mapped_relation(mapped, join.right, origin)?;
                let rebuilt = graph.add_relation_detached(Relation {
                    kind: RelationKind::Join(Join {
                        left,
                        right,
                        kind: join.kind,
                        condition: join.condition,
                        join_data_type: join.join_data_type,
                        strategy: join.strategy,
                    }),
                    schema: relation.schema.clone(),
                    origin,
                })?;
                if matches!(join.kind, JoinKind::Inner | JoinKind::Cross)
                    && subtree_has_cross_join(graph, rebuilt)
                    && let Some(optimized) =
                        self.try_eliminate_cross_join(graph, rebuilt, &relation.schema, origin)?
                {
                    self.changed = true;
                    return Ok(optimized);
                }
                Ok(rebuilt)
            }
            _ => remap_relation_children(graph, id, relation, mapped),
        }
    }
}

fn is_passthrough_identity_project(
    graph: &PlanGraph,
    project: &Project,
    schema: &RelationSchema,
) -> bool {
    if project.items.len() != schema.attributes.len() {
        return false;
    }
    let mut i = 0usize;
    while i < project.items.len() {
        let SelectItem::Expression { expression, .. } = &project.items[i] else {
            return false;
        };
        let Some(expr) = graph.expression(*expression) else {
            return false;
        };
        let ExpressionKind::Column(ColumnReference::Resolved(attr_id)) = expr.kind else {
            return false;
        };
        if attr_id != schema.attributes[i].id {
            return false;
        }
        i += 1;
    }
    true
}

fn subtree_has_cross_join(graph: &PlanGraph, id: RelationId) -> bool {
    let Some(rel) = graph.relation(id) else {
        return false;
    };
    match &rel.kind {
        RelationKind::Project(project) => {
            if let Deferred::Ready(schema) = &rel.schema
                && is_passthrough_identity_project(graph, project, schema)
            {
                subtree_has_cross_join(graph, project.input)
            } else {
                false
            }
        }
        RelationKind::Join(join) => {
            let Deferred::Ready(cond) = &join.condition else {
                return false;
            };
            if join.kind == JoinKind::Cross
                || (join.kind == JoinKind::Inner && cond.equi_keys.is_empty())
            {
                return true;
            }
            if join.kind == JoinKind::Inner && !cond.null_aware {
                subtree_has_cross_join(graph, join.left)
                    || subtree_has_cross_join(graph, join.right)
            } else {
                false
            }
        }
        _ => false,
    }
}

struct FlattenedJoin {
    leaves: Vec<RelationId>,
    equi_edges: Vec<JoinKeyPair>,
    extra_filters: Vec<ExpressionId>,
    valid: bool,
}

fn flatten_inner_cross_tree(graph: &PlanGraph, id: RelationId, out: &mut FlattenedJoin) {
    if !out.valid {
        return;
    }
    let Some(rel) = graph.relation(id) else {
        out.valid = false;
        return;
    };
    match &rel.kind {
        RelationKind::Project(project) => {
            if let Deferred::Ready(schema) = &rel.schema
                && is_passthrough_identity_project(graph, project, schema)
            {
                flatten_inner_cross_tree(graph, project.input, out);
                return;
            }
            out.leaves.push(id);
        }
        RelationKind::Join(join)
            if matches!(join.kind, JoinKind::Inner | JoinKind::Cross)
                && join.join_data_type.is_none()
                && join_schema_matches_children(graph, rel, join) =>
        {
            let Deferred::Ready(cond) = &join.condition else {
                out.valid = false;
                return;
            };
            if cond.null_aware {
                out.leaves.push(id);
                return;
            }
            if any_equi_key_null_safe(cond.equi_keys.as_slice()) {
                out.leaves.push(id);
                return;
            }
            for &pair in &cond.equi_keys {
                out.equi_edges.push(pair);
            }
            if let Some(f) = cond.filter {
                match split_conjuncts(graph, f) {
                    Ok(parts) => {
                        for p in parts {
                            out.extra_filters.push(p);
                        }
                    }
                    Err(_) => {
                        out.valid = false;
                        return;
                    }
                }
            }
            flatten_inner_cross_tree(graph, join.left, out);
            flatten_inner_cross_tree(graph, join.right, out);
        }
        _ => out.leaves.push(id),
    }
}

fn any_equi_key_null_safe(keys: &[JoinKeyPair]) -> bool {
    let mut found = false;
    let mut i = 0usize;
    while !found && i < keys.len() {
        if keys[i].null_safe {
            found = true;
        }
        i += 1;
    }
    found
}

fn collect_unique_leaf_schemas(
    graph: &PlanGraph,
    leaves: &[RelationId],
) -> Option<Vec<RelationSchema>> {
    let mut seen_attrs: Vec<AttributeId> = Vec::new();
    let mut leaf_schemas: Vec<RelationSchema> = Vec::with_capacity(leaves.len());
    let mut ok = true;
    let mut i = 0usize;
    while ok && i < leaves.len() {
        match graph.relation_schema(leaves[i]).cloned() {
            Some(schema) => {
                if !record_unique_attrs(&schema, &mut seen_attrs) {
                    ok = false;
                } else {
                    leaf_schemas.push(schema);
                }
            }
            None => ok = false,
        }
        i += 1;
    }
    if ok { Some(leaf_schemas) } else { None }
}

fn record_unique_attrs(schema: &RelationSchema, seen_attrs: &mut Vec<AttributeId>) -> bool {
    let mut ok = true;
    let mut i = 0usize;
    while ok && i < schema.attributes.len() {
        let attr_id = schema.attributes[i].id;
        if seen_attrs.contains(&attr_id) {
            ok = false;
        } else {
            seen_attrs.push(attr_id);
        }
        i += 1;
    }
    ok
}

fn partition_join_edges(
    graph: &PlanGraph,
    remaining_edges: Vec<JoinKeyPair>,
    current_schema: &RelationSchema,
    right_schema: &RelationSchema,
) -> PlanResult<(Vec<JoinKeyPair>, Vec<JoinKeyPair>)> {
    let mut on_pairs: Vec<JoinKeyPair> = Vec::new();
    let mut next_edges: Vec<JoinKeyPair> = Vec::new();
    for pair in remaining_edges {
        let l_refs = collect_referenced_attributes(graph, pair.left)?;
        let r_refs = collect_referenced_attributes(graph, pair.right)?;
        if all_attrs_in_schema(l_refs.as_slice(), current_schema)
            && all_attrs_in_schema(r_refs.as_slice(), right_schema)
        {
            on_pairs.push(pair);
        } else if all_attrs_in_schema(l_refs.as_slice(), right_schema)
            && all_attrs_in_schema(r_refs.as_slice(), current_schema)
        {
            on_pairs.push(JoinKeyPair {
                left: pair.right,
                right: pair.left,
                null_safe: pair.null_safe,
            });
        } else {
            next_edges.push(pair);
        }
    }
    Ok((on_pairs, next_edges))
}

fn partition_join_filters(
    graph: &PlanGraph,
    remaining_filters: Vec<ExpressionId>,
    combined_schema: &RelationSchema,
) -> PlanResult<(Vec<ExpressionId>, Vec<ExpressionId>)> {
    let mut applicable_filters: Vec<ExpressionId> = Vec::new();
    let mut next_filters: Vec<ExpressionId> = Vec::new();
    for f in remaining_filters {
        let refs = collect_referenced_attributes(graph, f)?;
        if all_attrs_in_schema(refs.as_slice(), combined_schema) {
            applicable_filters.push(f);
        } else {
            next_filters.push(f);
        }
    }
    Ok((applicable_filters, next_filters))
}

fn all_target_attrs_present(
    current_schema: &RelationSchema,
    target_schema: &RelationSchema,
) -> bool {
    let mut ok = true;
    let mut i = 0usize;
    while ok && i < target_schema.attributes.len() {
        if current_schema
            .find_attribute(target_schema.attributes[i].id)
            .is_none()
        {
            ok = false;
        }
        i += 1;
    }
    ok
}

fn build_reordered_projection_items(
    graph: &mut PlanGraph,
    current_schema: &RelationSchema,
    target_schema: &RelationSchema,
    origin: Origin,
) -> PlanResult<Vec<SelectItem>> {
    let mut items = Vec::with_capacity(target_schema.attributes.len());
    let mut i = 0usize;
    while i < target_schema.attributes.len() {
        if let Some(src_attr) = current_schema.find_attribute(target_schema.attributes[i].id) {
            let col = make_resolved_column(graph, src_attr, origin)?;
            items.push(SelectItem::Expression {
                expression: col,
                alias: None,
                metadata: None,
            });
        }
        i += 1;
    }
    Ok(items)
}

type ReorderedJoinResult = (
    RelationId,
    RelationSchema,
    Vec<JoinKeyPair>,
    Vec<ExpressionId>,
    bool,
);

fn build_reordered_join_chain(
    graph: &mut PlanGraph,
    mut remaining: Vec<(RelationId, RelationSchema)>,
    mut remaining_edges: Vec<JoinKeyPair>,
    mut remaining_filters: Vec<ExpressionId>,
    boolean_type: DataTypeId,
    and_name: SymbolId,
    origin: Origin,
) -> PlanResult<ReorderedJoinResult> {
    let (mut current_id, mut current_schema) = remaining.remove(0);
    let mut reordered = false;

    while !remaining.is_empty() {
        let next_idx = find_next_connected_leaf(
            graph,
            &current_schema,
            remaining.as_slice(),
            remaining_edges.as_slice(),
            remaining_filters.as_slice(),
        )?;
        if next_idx != 0 {
            reordered = true;
        }
        let (right_id, right_schema) = remaining.remove(next_idx);

        let (on_pairs, next_edges) =
            partition_join_edges(graph, remaining_edges, &current_schema, &right_schema)?;
        remaining_edges = next_edges;

        let combined_schema = concat_schemas(&current_schema, &right_schema);
        let (applicable_filters, next_filters) =
            partition_join_filters(graph, remaining_filters, &combined_schema)?;
        remaining_filters = next_filters;

        let filter_expr = combine_conjuncts(
            graph,
            applicable_filters.as_slice(),
            boolean_type,
            and_name,
            origin,
        )?;
        let kind = if on_pairs.is_empty() && filter_expr.is_none() {
            JoinKind::Cross
        } else {
            JoinKind::Inner
        };
        current_id = graph.add_relation_detached(Relation {
            kind: RelationKind::Join(Join {
                left: current_id,
                right: right_id,
                kind,
                condition: Deferred::Ready(JoinCondition {
                    equi_keys: on_pairs,
                    filter: filter_expr,
                    null_aware: false,
                }),
                join_data_type: None,
                strategy: Deferred::pending(),
            }),
            schema: Deferred::Ready(combined_schema.clone()),
            origin,
        })?;
        current_schema = combined_schema;
    }

    Ok((
        current_id,
        current_schema,
        remaining_edges,
        remaining_filters,
        reordered,
    ))
}

impl EliminateCrossJoinRewriter {
    fn try_eliminate_cross_join(
        &self,
        graph: &mut PlanGraph,
        root_id: RelationId,
        expected_schema: &Deferred<RelationSchema>,
        origin: Origin,
    ) -> PlanResult<Option<RelationId>> {
        let Deferred::Ready(target_schema) = expected_schema else {
            return Ok(None);
        };
        let mut flat = FlattenedJoin {
            leaves: Vec::new(),
            equi_edges: Vec::new(),
            extra_filters: Vec::new(),
            valid: true,
        };
        flatten_inner_cross_tree(graph, root_id, &mut flat);
        if !flat.valid || flat.leaves.len() < 3 || flat.equi_edges.is_empty() {
            return Ok(None);
        }

        let Some(leaf_schemas) = collect_unique_leaf_schemas(graph, flat.leaves.as_slice()) else {
            return Ok(None);
        };

        let mut remaining: Vec<(RelationId, RelationSchema)> =
            Vec::with_capacity(flat.leaves.len());
        let mut i = 0usize;
        while i < flat.leaves.len() {
            remaining.push((flat.leaves[i], leaf_schemas[i].clone()));
            i += 1;
        }

        let (current_id, current_schema, remaining_edges, remaining_filters, reordered) =
            build_reordered_join_chain(
                graph,
                remaining,
                flat.equi_edges,
                flat.extra_filters,
                self.boolean_type,
                self.and_name,
                origin,
            )?;

        if !reordered || !remaining_edges.is_empty() || !remaining_filters.is_empty() {
            return Ok(None);
        }

        if &current_schema == target_schema {
            return Ok(Some(current_id));
        }
        if !all_target_attrs_present(&current_schema, target_schema) {
            return Ok(None);
        }
        let items =
            build_reordered_projection_items(graph, &current_schema, target_schema, origin)?;
        let projected = graph.add_relation_detached(Relation {
            kind: RelationKind::Project(Project {
                input: current_id,
                items,
            }),
            schema: Deferred::Ready(target_schema.clone()),
            origin,
        })?;
        Ok(Some(projected))
    }
}

fn concat_schemas(left: &RelationSchema, right: &RelationSchema) -> RelationSchema {
    let mut attributes: Vec<Attribute> =
        Vec::with_capacity(left.attributes.len() + right.attributes.len());
    for attr in &left.attributes {
        attributes.push(attr.clone());
    }
    for attr in &right.attributes {
        attributes.push(attr.clone());
    }
    RelationSchema::new(attributes)
}

fn leaf_connects_via_edge(
    graph: &PlanGraph,
    joined_schema: &RelationSchema,
    cand_schema: &RelationSchema,
    edges: &[JoinKeyPair],
) -> PlanResult<bool> {
    let mut connected = false;
    let mut k = 0usize;
    while !connected && k < edges.len() {
        let pair = &edges[k];
        let l_refs = collect_referenced_attributes(graph, pair.left)?;
        let r_refs = collect_referenced_attributes(graph, pair.right)?;
        if (all_attrs_in_schema(l_refs.as_slice(), joined_schema)
            && all_attrs_in_schema(r_refs.as_slice(), cand_schema))
            || (all_attrs_in_schema(l_refs.as_slice(), cand_schema)
                && all_attrs_in_schema(r_refs.as_slice(), joined_schema))
        {
            connected = true;
        }
        k += 1;
    }
    Ok(connected)
}

fn leaf_connects_via_filter(
    graph: &PlanGraph,
    joined_schema: &RelationSchema,
    cand_schema: &RelationSchema,
    filters: &[ExpressionId],
) -> PlanResult<bool> {
    let combined = concat_schemas(joined_schema, cand_schema);
    let mut connected = false;
    let mut k = 0usize;
    while !connected && k < filters.len() {
        let refs = collect_referenced_attributes(graph, filters[k])?;
        if any_attr_in_schema(refs.as_slice(), joined_schema)
            && any_attr_in_schema(refs.as_slice(), cand_schema)
            && all_attrs_in_schema(refs.as_slice(), &combined)
        {
            connected = true;
        }
        k += 1;
    }
    Ok(connected)
}

fn find_leaf_connected_via_edge_from(
    graph: &PlanGraph,
    joined_schema: &RelationSchema,
    remaining: &[(RelationId, RelationSchema)],
    edges: &[JoinKeyPair],
    i: usize,
) -> PlanResult<Option<usize>> {
    if i >= remaining.len() {
        return Ok(None);
    }
    if leaf_connects_via_edge(graph, joined_schema, &remaining[i].1, edges)? {
        return Ok(Some(i));
    }
    find_leaf_connected_via_edge_from(graph, joined_schema, remaining, edges, i + 1)
}

fn find_leaf_connected_via_edge(
    graph: &PlanGraph,
    joined_schema: &RelationSchema,
    remaining: &[(RelationId, RelationSchema)],
    edges: &[JoinKeyPair],
) -> PlanResult<Option<usize>> {
    find_leaf_connected_via_edge_from(graph, joined_schema, remaining, edges, 0)
}

fn find_leaf_connected_via_filter_from(
    graph: &PlanGraph,
    joined_schema: &RelationSchema,
    remaining: &[(RelationId, RelationSchema)],
    filters: &[ExpressionId],
    j: usize,
) -> PlanResult<Option<usize>> {
    if j >= remaining.len() {
        return Ok(None);
    }
    if leaf_connects_via_filter(graph, joined_schema, &remaining[j].1, filters)? {
        return Ok(Some(j));
    }
    find_leaf_connected_via_filter_from(graph, joined_schema, remaining, filters, j + 1)
}

fn find_leaf_connected_via_filter(
    graph: &PlanGraph,
    joined_schema: &RelationSchema,
    remaining: &[(RelationId, RelationSchema)],
    filters: &[ExpressionId],
) -> PlanResult<Option<usize>> {
    find_leaf_connected_via_filter_from(graph, joined_schema, remaining, filters, 0)
}

fn find_next_connected_leaf(
    graph: &PlanGraph,
    joined_schema: &RelationSchema,
    remaining: &[(RelationId, RelationSchema)],
    edges: &[JoinKeyPair],
    filters: &[ExpressionId],
) -> PlanResult<usize> {
    if let Some(idx) = find_leaf_connected_via_edge(graph, joined_schema, remaining, edges)? {
        return Ok(idx);
    }
    let found = find_leaf_connected_via_filter(graph, joined_schema, remaining, filters)?;
    Ok(found.unwrap_or(0))
}
