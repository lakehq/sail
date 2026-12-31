// SPDX-License-Identifier: Apache-2.0

mod cost_model;
mod dp_plan;
mod enumerator;
mod graph;
mod join_set;

use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    Attribute, Deferred, ExpressionId, Join, JoinCondition, JoinKeyPair, JoinKind,
    JoinPartitionMode, JoinStrategy, Origin, PlanGraph, Project, Relation, RelationId,
    RelationKind, RelationSchema, SelectItem,
};
use sail_plan_core::rewrite::{RelationRewriter, rewrite_relations, split_conjuncts};
use sail_plan_macro::rule;

use crate::logical::helpers::{make_resolved_column, remap_relation_children};
use crate::physical::helpers::{
    DEFAULT_UNKNOWN_ROWS, FIXED_SCALE, collect_expression_attributes, combine_conjuncts_nonempty,
    estimate_relation_stats, max_u128, min_usize,
};
use crate::physical::join_reorder::cost_model::CostModel;
use crate::physical::join_reorder::dp_plan::JoinTree;
use crate::physical::join_reorder::enumerator::JoinEnumerator;
use crate::physical::join_reorder::graph::{JoinEdge, JoinGraph, QueryRelation};
use crate::physical::join_reorder::join_set::JoinSet;

/// Reorders multi-way inner and cross join subtrees using DPccp with greedy fallback and a
/// fixed-point build/probe/output cost model.
#[rule(
    method = run,
    requires(
        Desugared,
        ColumnsResolved,
        FunctionsResolved,
        WellTyped,
        Decorrelated,
        SourcesPrepared,
        EffectsPlanned,
        DomainsConsistent,
    ),
    ensures(
        Desugared,
        ColumnsResolved,
        FunctionsResolved,
        WellTyped,
        Decorrelated,
        SourcesPrepared,
        EffectsPlanned,
        DomainsConsistent,
    ),
    preserves(),
)]
pub struct JoinReorder;

impl JoinReorder {
    fn run(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        if !graph.context().planning.enable_join_reorder {
            return Ok(graph);
        }
        let max_relations = min_usize(
            graph.context().planning.join_reorder_max_relations as usize,
            JoinSet::MAX_RELATIONS,
        );
        if max_relations < 3 {
            return Ok(graph);
        }
        let emit_threshold = graph.context().planning.join_reorder_emit_threshold as usize;
        let mut rewriter = JoinReorderRewriter {
            max_relations,
            emit_threshold,
            reordered_roots: Vec::new(),
        };
        rewrite_relations(graph, &mut rewriter)
    }
}

struct JoinReorderRewriter {
    max_relations: usize,
    emit_threshold: usize,
    reordered_roots: Vec<RelationId>,
}

impl RelationRewriter for JoinReorderRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation: Relation,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let origin = relation.origin;
        if is_reorderable_join(&relation) {
            // Check whether this join has a parent that is ALSO a reorderable join: we collect
            // at the highest reorderable join root in the rewritten tree by trying to extract
            // a multi-way component of size >= 3 from its already-mapped children.
            let remapped = remap_relation_children(graph, id, relation.clone(), mapped)?;
            if let Some(reordered) = try_reorder_join_root(
                graph,
                remapped,
                self.max_relations,
                self.emit_threshold,
                origin,
            )? {
                self.reordered_roots.push(reordered);
                return Ok(reordered);
            }
            return Ok(remapped);
        }
        remap_relation_children(graph, id, relation, mapped)
    }
}

fn is_reorderable_join(relation: &Relation) -> bool {
    let RelationKind::Join(join) = &relation.kind else {
        return false;
    };
    if !matches!(join.kind, JoinKind::Inner | JoinKind::Cross) {
        return false;
    }
    let Deferred::Ready(cond) = &join.condition else {
        return false;
    };
    if cond.null_aware {
        return false;
    }
    // Avoid reordering joins that already carry an embedded projection.
    !matches!(
        &join.strategy,
        Deferred::Ready(
            JoinStrategy::Hash {
                projection: Some(_),
                ..
            } | JoinStrategy::NestedLoop {
                projection: Some(_),
            }
        )
    )
}

fn collect_leaf_attr_ids(schema: &RelationSchema) -> Vec<sail_plan_core::graph::AttributeId> {
    let mut attrs = Vec::with_capacity(schema.attributes.len());
    let mut a = 0usize;
    while a < schema.attributes.len() {
        attrs.push(schema.attributes[a].id);
        a += 1;
    }
    attrs
}

fn build_one_query_relation(graph: &PlanGraph, leaf_id: RelationId) -> Option<QueryRelation> {
    let schema = graph.relation_schema(leaf_id)?;
    let attrs = collect_leaf_attr_ids(schema);
    let stats = estimate_relation_stats(graph, leaf_id);
    let rows = stats.num_rows.unwrap_or(DEFAULT_UNKNOWN_ROWS);
    let card_milli = max_u128((rows as u128).saturating_mul(FIXED_SCALE), FIXED_SCALE);
    Some(QueryRelation {
        relation: leaf_id,
        attributes: attrs,
        cardinality_milli: card_milli,
    })
}

fn build_query_relations(graph: &PlanGraph, leaves: &[RelationId]) -> Option<Vec<QueryRelation>> {
    let mut query_relations = Vec::with_capacity(leaves.len());
    let mut ok = true;
    let mut i = 0usize;
    while ok && i < leaves.len() {
        match build_one_query_relation(graph, leaves[i]) {
            Some(qr) => query_relations.push(qr),
            None => ok = false,
        }
        i += 1;
    }
    if ok { Some(query_relations) } else { None }
}

fn merge_or_push_equi_edge(
    edges: &mut Vec<JoinEdge>,
    l_set: JoinSet,
    r_set: JoinSet,
    pair: JoinKeyPair,
) {
    let mut merged = false;
    let mut e = 0usize;
    while !merged && e < edges.len() {
        let same_dir = (edges[e].left_set == l_set) & (edges[e].right_set == r_set);
        let flip_dir = (edges[e].left_set == r_set) & (edges[e].right_set == l_set);
        if same_dir | flip_dir {
            let oriented = if same_dir {
                pair
            } else {
                JoinKeyPair {
                    left: pair.right,
                    right: pair.left,
                    null_safe: pair.null_safe,
                }
            };
            edges[e].equi_keys.push(oriented);
            merged = true;
        }
        e += 1;
    }
    if !merged {
        edges.push(JoinEdge {
            left_set: l_set,
            right_set: r_set,
            equi_keys: alloc::vec![pair],
            filter: None,
        });
    }
}

fn build_equi_join_edges(
    graph: &PlanGraph,
    raw_equis: &[JoinKeyPair],
    query_relations: &[QueryRelation],
) -> Option<Vec<JoinEdge>> {
    let mut edges: Vec<JoinEdge> = Vec::new();
    let mut ok = true;
    let mut k = 0usize;
    while ok && k < raw_equis.len() {
        let pair = raw_equis[k];
        let l_set = expr_relation_set(graph, pair.left, query_relations);
        let r_set = expr_relation_set(graph, pair.right, query_relations);
        let bad = l_set.is_empty() | r_set.is_empty() | !l_set.is_disjoint(r_set);
        if bad {
            ok = false;
        } else {
            merge_or_push_equi_edge(&mut edges, l_set, r_set, pair);
        }
        k += 1;
    }
    if ok { Some(edges) } else { None }
}

fn partition_raw_filters(
    graph: &PlanGraph,
    raw_filters: &[ExpressionId],
    query_relations: &[QueryRelation],
    edges: &mut Vec<JoinEdge>,
) -> Option<Vec<(usize, Vec<ExpressionId>)>> {
    let mut single_rel_filters: Vec<(usize, Vec<ExpressionId>)> = Vec::new();
    let mut ok = true;
    let mut f = 0usize;
    while ok && f < raw_filters.len() {
        let pred = raw_filters[f];
        let rel_set = expr_relation_set(graph, pred, query_relations);
        let rlen = rel_set.len();
        if rlen == 1 {
            if let Some(idx) = rel_set.min_element() {
                add_single_rel_filter(&mut single_rel_filters, idx, pred);
            }
        } else if rlen >= 2 {
            if let Some(first) = rel_set.min_element()
                && let Some(first_set) = JoinSet::singleton(first)
            {
                let rest = rel_set.difference(first_set);
                edges.push(JoinEdge {
                    left_set: first_set,
                    right_set: rest,
                    equi_keys: Vec::new(),
                    filter: Some(pred),
                });
            }
        } else {
            ok = false;
        }
        f += 1;
    }
    if ok { Some(single_rel_filters) } else { None }
}

fn apply_early_single_rel_filters(
    graph: &mut PlanGraph,
    query_relations: &mut [QueryRelation],
    single_rel_filters: &[(usize, Vec<ExpressionId>)],
    origin: Origin,
) -> PlanResult<()> {
    let mut sf = 0usize;
    while sf < single_rel_filters.len() {
        let rel_idx = single_rel_filters[sf].0;
        let preds = single_rel_filters[sf].1.as_slice();
        let leaf_id = query_relations[rel_idx].relation;
        let leaf_schema = graph.require_relation_schema(leaf_id, origin)?.clone();
        let combined = combine_conjuncts_nonempty(graph, preds, origin)?;
        let filtered = graph.add_relation_detached(Relation {
            kind: RelationKind::Filter(sail_plan_core::graph::Filter {
                input: leaf_id,
                predicate: combined,
            }),
            schema: Deferred::Ready(leaf_schema),
            origin,
        })?;
        query_relations[rel_idx].relation = filtered;
        let new_stats = estimate_relation_stats(graph, filtered);
        if let Some(rows) = new_stats.num_rows {
            query_relations[rel_idx].cardinality_milli =
                max_u128((rows as u128).saturating_mul(FIXED_SCALE), FIXED_SCALE);
        }
        sf += 1;
    }
    Ok(())
}

fn build_restore_schema_proj_items(
    graph: &mut PlanGraph,
    original_schema: &RelationSchema,
    origin: Origin,
) -> PlanResult<Vec<SelectItem>> {
    let mut items = Vec::with_capacity(original_schema.attributes.len());
    let mut a = 0usize;
    while a < original_schema.attributes.len() {
        let attr = &original_schema.attributes[a];
        let expr_id = make_resolved_column(graph, attr, origin)?;
        items.push(SelectItem::Expression {
            expression: expr_id,
            alias: Some(attr.field.name),
            metadata: None,
        });
        a += 1;
    }
    Ok(items)
}

fn try_reorder_join_root(
    graph: &mut PlanGraph,
    root: RelationId,
    max_relations: usize,
    emit_threshold: usize,
    origin: Origin,
) -> PlanResult<Option<RelationId>> {
    let mut leaves: Vec<RelationId> = Vec::new();
    let mut raw_equis: Vec<JoinKeyPair> = Vec::new();
    let mut raw_filters: Vec<ExpressionId> = Vec::new();
    collect_join_component(
        graph,
        root,
        max_relations,
        &mut leaves,
        &mut raw_equis,
        &mut raw_filters,
    );
    if leaves.len() < 3 || leaves.len() > max_relations {
        return Ok(None);
    }

    let Some(mut query_relations) = build_query_relations(graph, leaves.as_slice()) else {
        return Ok(None);
    };
    let Some(mut edges) =
        build_equi_join_edges(graph, raw_equis.as_slice(), query_relations.as_slice())
    else {
        return Ok(None);
    };
    let Some(single_rel_filters) = partition_raw_filters(
        graph,
        raw_filters.as_slice(),
        query_relations.as_slice(),
        &mut edges,
    ) else {
        return Ok(None);
    };

    apply_early_single_rel_filters(
        graph,
        query_relations.as_mut_slice(),
        single_rel_filters.as_slice(),
        origin,
    )?;

    let join_graph = JoinGraph::new(query_relations, edges);
    let cost_model = CostModel::default();
    let mut enumerator = JoinEnumerator::new(emit_threshold);
    let Some(full_set) = enumerator.solve(&join_graph, &cost_model) else {
        return Ok(None);
    };

    let original_schema = graph.require_relation_schema(root, origin)?.clone();
    let original_has_cross = subtree_has_cross_join(graph, root);
    let reconstructed = reconstruct_join_tree(graph, &join_graph, &enumerator, full_set, origin)?;
    if !original_has_cross && subtree_has_cross_join(graph, reconstructed) {
        return Ok(None);
    }

    // Restore original column ordering via a Project if the reconstructed attribute order differs.
    let recon_schema = graph
        .require_relation_schema(reconstructed, origin)?
        .clone();
    if schemas_have_same_attribute_order(&recon_schema, &original_schema) {
        return Ok(Some(reconstructed));
    }

    let items = build_restore_schema_proj_items(graph, &original_schema, origin)?;
    let projected = graph.add_relation_detached(Relation {
        kind: RelationKind::Project(Project {
            input: reconstructed,
            items,
        }),
        schema: Deferred::Ready(original_schema),
        origin,
    })?;
    Ok(Some(projected))
}

fn subtree_has_cross_join(graph: &PlanGraph, id: RelationId) -> bool {
    subtree_has_cross_join_rec(graph, id, graph.relations().len())
}

fn subtree_has_cross_join_rec(graph: &PlanGraph, id: RelationId, fuel: usize) -> bool {
    if fuel == 0 {
        return false;
    }
    let Some(rel) = graph.relation(id) else {
        return false;
    };
    let RelationKind::Join(join) = &rel.kind else {
        return false;
    };
    if join.kind == JoinKind::Cross {
        return true;
    }
    if let Deferred::Ready(ref cond) = join.condition
        && cond.equi_keys.is_empty()
        && cond.filter.is_none()
    {
        return true;
    }
    if !is_reorderable_join(rel) {
        return false;
    }
    subtree_has_cross_join_rec(graph, join.left, fuel - 1)
        || subtree_has_cross_join_rec(graph, join.right, fuel - 1)
}

fn collect_join_component(
    graph: &PlanGraph,
    id: RelationId,
    max_relations: usize,
    leaves: &mut Vec<RelationId>,
    equis: &mut Vec<JoinKeyPair>,
    filters: &mut Vec<ExpressionId>,
) {
    if leaves.len() >= max_relations {
        leaves.push(id);
        return;
    }
    let Some(rel) = graph.relation(id) else {
        leaves.push(id);
        return;
    };
    if !is_reorderable_join(rel) {
        leaves.push(id);
        return;
    }
    let RelationKind::Join(join) = &rel.kind else {
        leaves.push(id);
        return;
    };
    if !crate::logical::helpers::join_schema_matches_children(graph, rel, join) {
        leaves.push(id);
        return;
    }
    let Deferred::Ready(cond) = &join.condition else {
        leaves.push(id);
        return;
    };
    let left = join.left;
    let right = join.right;
    let mut k = 0usize;
    while k < cond.equi_keys.len() {
        equis.push(cond.equi_keys[k]);
        k += 1;
    }
    if let Some(f) = cond.filter
        && let Ok(parts) = split_conjuncts(graph, f)
    {
        let mut p = 0usize;
        while p < parts.len() {
            filters.push(parts[p]);
            p += 1;
        }
    }
    collect_join_component(graph, left, max_relations, leaves, equis, filters);
    collect_join_component(graph, right, max_relations, leaves, equis, filters);
}

fn attr_slice_contains(
    attrs: &[sail_plan_core::graph::AttributeId],
    needle: sail_plan_core::graph::AttributeId,
) -> bool {
    let mut found = false;
    let mut i = 0usize;
    while !found && i < attrs.len() {
        found = attrs[i] == needle;
        i += 1;
    }
    found
}

fn union_if_matched(set: JoinSet, r: usize, matched: bool) -> JoinSet {
    if !matched {
        return set;
    }
    match JoinSet::singleton(r) {
        Some(single) => set.union(single),
        None => set,
    }
}

fn add_matching_relations_from(
    relations: &[QueryRelation],
    needle: sail_plan_core::graph::AttributeId,
    r: usize,
    set: JoinSet,
) -> JoinSet {
    if r >= relations.len() {
        return set;
    }
    let matched = attr_slice_contains(relations[r].attributes.as_slice(), needle);
    let next_set = union_if_matched(set, r, matched);
    add_matching_relations_from(relations, needle, r + 1, next_set)
}

fn add_matching_relations(
    relations: &[QueryRelation],
    needle: sail_plan_core::graph::AttributeId,
    set: JoinSet,
) -> JoinSet {
    add_matching_relations_from(relations, needle, 0, set)
}

fn expr_relation_set(
    graph: &PlanGraph,
    expr_id: ExpressionId,
    relations: &[QueryRelation],
) -> JoinSet {
    let mut attrs = Vec::new();
    collect_expression_attributes(graph, expr_id, &mut attrs);
    let mut set = JoinSet::empty();
    let mut a = 0usize;
    while a < attrs.len() {
        set = add_matching_relations(relations, attrs[a], set);
        a += 1;
    }
    set
}

fn add_single_rel_filter(
    list: &mut Vec<(usize, Vec<ExpressionId>)>,
    idx: usize,
    pred: ExpressionId,
) {
    let mut i = 0usize;
    while i < list.len() {
        if list[i].0 == idx {
            list[i].1.push(pred);
            return;
        }
        i += 1;
    }
    list.push((idx, alloc::vec![pred]));
}

fn append_oriented_edge_keys(
    edge: &JoinEdge,
    left: JoinSet,
    right: JoinSet,
    equi_keys: &mut Vec<JoinKeyPair>,
) {
    let l_in_left = edge.left_set.is_subset(left) & edge.right_set.is_subset(right);
    let l_in_right = edge.left_set.is_subset(right) & edge.right_set.is_subset(left);
    let mut k = 0usize;
    while k < edge.equi_keys.len() {
        let pair = edge.equi_keys[k];
        if l_in_left {
            equi_keys.push(pair);
        } else if l_in_right {
            equi_keys.push(JoinKeyPair {
                left: pair.right,
                right: pair.left,
                null_safe: pair.null_safe,
            });
        }
        k += 1;
    }
}

fn collect_reconstructed_join_edges(
    join_graph: &JoinGraph,
    left: JoinSet,
    right: JoinSet,
    edge_indices: &[usize],
) -> (Vec<JoinKeyPair>, Vec<ExpressionId>) {
    let mut equi_keys = Vec::new();
    let mut filter_parts = Vec::new();
    let mut i = 0usize;
    while i < edge_indices.len() {
        let edge_idx = edge_indices[i];
        append_oriented_edge_keys(&join_graph.edges[edge_idx], left, right, &mut equi_keys);
        if let Some(f) = join_graph.edges[edge_idx].filter {
            filter_parts.push(f);
        }
        i += 1;
    }
    (equi_keys, filter_parts)
}

fn choose_reconstructed_join_kind_and_strategy(
    has_equi: bool,
    has_filter: bool,
) -> (JoinKind, JoinStrategy) {
    if !has_equi && !has_filter {
        (JoinKind::Cross, JoinStrategy::Cross)
    } else if has_equi {
        (
            JoinKind::Inner,
            JoinStrategy::Hash {
                mode: JoinPartitionMode::Auto,
                projection: None,
            },
        )
    } else {
        (
            JoinKind::Inner,
            JoinStrategy::NestedLoop { projection: None },
        )
    }
}

fn reconstruct_join_tree(
    graph: &mut PlanGraph,
    join_graph: &JoinGraph,
    enumerator: &JoinEnumerator,
    set: JoinSet,
    origin: Origin,
) -> PlanResult<RelationId> {
    let Some(dp) = enumerator.lookup(set) else {
        return Err(PlanError::ConstraintViolation { origin });
    };
    match dp.tree.clone() {
        JoinTree::Leaf(idx) => Ok(join_graph.relations[idx].relation),
        JoinTree::Join {
            left,
            right,
            edge_indices,
        } => {
            let left_rel = reconstruct_join_tree(graph, join_graph, enumerator, left, origin)?;
            let right_rel = reconstruct_join_tree(graph, join_graph, enumerator, right, origin)?;

            let (equi_keys, filter_parts) =
                collect_reconstructed_join_edges(join_graph, left, right, edge_indices.as_slice());

            let has_filter = !filter_parts.is_empty();
            let filter = if !has_filter {
                None
            } else {
                Some(combine_conjuncts_nonempty(
                    graph,
                    filter_parts.as_slice(),
                    origin,
                )?)
            };
            let has_equi = !equi_keys.is_empty();
            let (kind, strategy_val) =
                choose_reconstructed_join_kind_and_strategy(has_equi, has_filter);
            let strategy = Deferred::Ready(strategy_val);

            let left_schema = graph.require_relation_schema(left_rel, origin)?.clone();
            let right_schema = graph.require_relation_schema(right_rel, origin)?.clone();
            let mut out_attrs: Vec<Attribute> =
                Vec::with_capacity(left_schema.attributes.len() + right_schema.attributes.len());
            append_attributes(&mut out_attrs, left_schema.attributes.as_slice());
            append_attributes(&mut out_attrs, right_schema.attributes.as_slice());

            graph.add_relation_detached(Relation {
                kind: RelationKind::Join(Join {
                    left: left_rel,
                    right: right_rel,
                    kind,
                    condition: Deferred::Ready(JoinCondition {
                        equi_keys,
                        filter,
                        null_aware: false,
                    }),
                    join_data_type: None,
                    strategy,
                }),
                schema: Deferred::Ready(RelationSchema::new(out_attrs)),
                origin,
            })
        }
    }
}

fn append_attributes(dst: &mut Vec<Attribute>, src: &[Attribute]) {
    let mut i = 0usize;
    while i < src.len() {
        dst.push(src[i].clone());
        i += 1;
    }
}

fn schemas_have_same_attribute_order(a: &RelationSchema, b: &RelationSchema) -> bool {
    if a.attributes.len() != b.attributes.len() {
        return false;
    }
    let mut i = 0usize;
    while i < a.attributes.len() {
        if a.attributes[i].id != b.attributes[i].id {
            return false;
        }
        i += 1;
    }
    true
}
