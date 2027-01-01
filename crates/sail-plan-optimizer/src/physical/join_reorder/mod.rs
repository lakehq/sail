// SPDX-License-Identifier: Apache-2.0

mod cost_model;
mod dp_plan;
mod enumerator;
mod graph;
mod join_set;

use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    Attribute, AttributeId, ColumnReference, Deferred, ExpressionId, ExpressionKind, Join,
    JoinCondition, JoinKeyPair, JoinKind, JoinPartitionMode, JoinStrategy, Origin, PlanGraph,
    Project, Relation, RelationId, RelationKind, RelationSchema, SelectItem,
};
use sail_plan_core::rewrite::{RelationRewriter, rewrite_relations, split_conjuncts};
use sail_plan_macro::rule;

use crate::logical::helpers::{make_resolved_column, remap_relation_children};
use crate::physical::helpers::{
    DEFAULT_UNKNOWN_ROWS, FIXED_SCALE, collect_expression_attributes, combine_conjuncts_nonempty,
    estimate_relation_stats, lookup_column_domain, max_u128, min_usize,
};
use crate::physical::join_reorder::cost_model::CostModel;
use crate::physical::join_reorder::dp_plan::JoinTree;
use crate::physical::join_reorder::enumerator::JoinEnumerator;
use crate::physical::join_reorder::graph::{EquiKeyEndpoint, JoinEdge, JoinGraph, QueryRelation};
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
        let has_reorderable_parent = compute_reorderable_join_children(&graph);
        let mut rewriter = JoinReorderRewriter {
            max_relations,
            emit_threshold,
            has_reorderable_parent,
            reordered_roots: Vec::new(),
        };
        rewrite_relations(graph, &mut rewriter)
    }
}

struct JoinReorderRewriter {
    max_relations: usize,
    emit_threshold: usize,
    has_reorderable_parent: Vec<bool>,
    reordered_roots: Vec<RelationId>,
}

/// Marks relations that are direct children (or through a column-only `Project`) of a
/// reorderable join so bottom-up rewriting only triggers `try_reorder_join_root` at the
/// maximal root of each multi-way join component (preventing 3-way subtrees from fragmenting
/// 4+ way join chains).
fn compute_reorderable_join_children(graph: &PlanGraph) -> Vec<bool> {
    let n = graph.relations().len();
    let mut is_child = alloc::vec![false; n];
    let mut parent_count = alloc::vec![0u32; n];
    let mut i = 0usize;
    while i < n {
        if let Some(rel) = graph.relation(RelationId(i as u32)) {
            let mut children = Vec::new();
            rel.kind.push_inputs(&mut children);
            let mut ci = 0usize;
            while ci < children.len() {
                let cidx = children[ci].0 as usize;
                if cidx < n {
                    parent_count[cidx] = parent_count[cidx].saturating_add(1);
                }
                ci += 1;
            }
        }
        i += 1;
    }
    let mut j = 0usize;
    while j < n {
        if let Some(rel) = graph.relation(RelationId(j as u32))
            && is_reorderable_join(rel)
            && let RelationKind::Join(join) = &rel.kind
            && crate::logical::helpers::join_schema_matches_children(graph, rel, join)
        {
            mark_join_child_chain(graph, join.left, &parent_count, &mut is_child);
            mark_join_child_chain(graph, join.right, &parent_count, &mut is_child);
        }
        j += 1;
    }
    is_child
}

fn mark_join_child_chain(
    graph: &PlanGraph,
    mut current: RelationId,
    parent_count: &[u32],
    is_child: &mut [bool],
) {
    let mut steps = 0usize;
    while steps < graph.relations().len() {
        steps += 1;
        let idx = current.0 as usize;
        if idx >= is_child.len() || parent_count[idx] > 1 {
            return;
        }
        is_child[idx] = true;
        let Some(rel) = graph.relation(current) else {
            return;
        };
        if let RelationKind::Project(proj) = &rel.kind
            && is_column_passthrough_project(graph, rel, proj)
        {
            current = proj.input;
        } else {
            return;
        }
    }
}

fn resolved_column_attr_id(graph: &PlanGraph, expr_id: ExpressionId) -> Option<AttributeId> {
    match graph.expression(expr_id) {
        Some(expr) => match &expr.kind {
            ExpressionKind::Column(ColumnReference::Resolved(attr_id)) => Some(*attr_id),
            _ => None,
        },
        None => None,
    }
}

fn project_item_matches_attr(
    graph: &PlanGraph,
    item: &SelectItem,
    expected_id: AttributeId,
) -> bool {
    let SelectItem::Expression { expression, .. } = item else {
        return false;
    };
    match resolved_column_attr_id(graph, *expression) {
        Some(in_attr) => in_attr.0 == expected_id.0,
        None => false,
    }
}

fn is_column_passthrough_project(graph: &PlanGraph, rel: &Relation, proj: &Project) -> bool {
    let Deferred::Ready(out_schema) = &rel.schema else {
        return false;
    };
    if proj.items.len() != out_schema.attributes.len() {
        return false;
    }
    let mut ok = true;
    let mut i = 0usize;
    while ok && i < proj.items.len() {
        let expected_id = out_schema.attributes[i].id;
        ok = project_item_matches_attr(graph, &proj.items[i], expected_id);
        i += 1;
    }
    ok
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
        let idx = id.0 as usize;
        let has_parent = if idx < self.has_reorderable_parent.len() {
            self.has_reorderable_parent[idx]
        } else {
            false
        };
        if !has_parent && is_reorderable_join(&relation) {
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
    let mut column_domains = Vec::with_capacity(attrs.len());
    let mut column_has_distinct = Vec::with_capacity(attrs.len());
    let mut a = 0usize;
    while a < attrs.len() {
        let (dom, has_distinct) = lookup_column_domain(graph, leaf_id, attrs[a]);
        column_domains.push(dom);
        column_has_distinct.push(has_distinct);
        a += 1;
    }
    let stats = estimate_relation_stats(graph, leaf_id);
    let rows = stats.num_rows.unwrap_or(DEFAULT_UNKNOWN_ROWS);
    let card_milli = max_u128((rows as u128).saturating_mul(FIXED_SCALE), FIXED_SCALE);
    let base_rows = estimate_base_relation_rows(graph, leaf_id).unwrap_or(rows);
    let base_card_milli = max_u128((base_rows as u128).saturating_mul(FIXED_SCALE), FIXED_SCALE);
    Some(QueryRelation {
        relation: leaf_id,
        attributes: attrs,
        column_domains,
        column_has_distinct,
        cardinality_milli: card_milli,
        base_cardinality_milli: base_card_milli,
    })
}

fn estimate_base_relation_rows(graph: &PlanGraph, mut current: RelationId) -> Option<u64> {
    let mut steps = 0usize;
    while steps < graph.relations().len() {
        steps += 1;
        let rel = graph.relation(current)?;
        match &rel.kind {
            RelationKind::Filter(f) => current = f.input,
            RelationKind::Project(p) => current = p.input,
            RelationKind::SubqueryAlias(a) => current = a.input,
            RelationKind::Cooperative(c) => current = c.input,
            RelationKind::Scan(scan) => {
                if let Deferred::Ready(read) = &scan.read {
                    match read.statistics.relation.row_count {
                        sail_plan_core::graph::StatisticPrecision::Exact(n)
                        | sail_plan_core::graph::StatisticPrecision::Estimate(n) => return Some(n),
                        sail_plan_core::graph::StatisticPrecision::Unknown => {}
                    }
                }
                return estimate_relation_stats(graph, current).num_rows;
            }
            _ => return estimate_relation_stats(graph, current).num_rows,
        }
    }
    None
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

fn find_attr_in_slice(attrs: &[AttributeId], target: AttributeId) -> Option<usize> {
    let mut found = None;
    let mut c = 0usize;
    while found.is_none() && c < attrs.len() {
        if attrs[c] == target {
            found = Some(c);
        }
        c += 1;
    }
    found
}

fn pick_first_found_attr(
    current: Option<(usize, usize)>,
    rel_idx: usize,
    col_opt: Option<usize>,
) -> Option<(usize, usize)> {
    if let Some(pair) = current {
        return Some(pair);
    }
    let c = col_opt?;
    Some((rel_idx, c))
}

fn resolve_equi_endpoint(
    graph: &PlanGraph,
    expr_id: ExpressionId,
    query_relations: &[QueryRelation],
) -> EquiKeyEndpoint {
    let Some(attr_id) = resolved_column_attr_id(graph, expr_id) else {
        return EquiKeyEndpoint {
            relation_idx: None,
            column_idx: None,
        };
    };
    let mut found: Option<(usize, usize)> = None;
    let mut r = 0usize;
    while r < query_relations.len() {
        let col_opt = find_attr_in_slice(query_relations[r].attributes.as_slice(), attr_id);
        found = pick_first_found_attr(found, r, col_opt);
        r += 1;
    }
    match found {
        Some((rel_idx, col_idx)) => EquiKeyEndpoint {
            relation_idx: Some(rel_idx),
            column_idx: Some(col_idx),
        },
        None => EquiKeyEndpoint {
            relation_idx: None,
            column_idx: None,
        },
    }
}

fn merge_or_push_equi_edge(
    edges: &mut Vec<JoinEdge>,
    l_set: JoinSet,
    r_set: JoinSet,
    pair: JoinKeyPair,
    l_ep: EquiKeyEndpoint,
    r_ep: EquiKeyEndpoint,
) {
    let mut merged = false;
    let mut e = 0usize;
    while !merged && e < edges.len() {
        let same_dir = (edges[e].left_set == l_set) & (edges[e].right_set == r_set);
        let flip_dir = (edges[e].left_set == r_set) & (edges[e].right_set == l_set);
        if same_dir | flip_dir {
            let (oriented, oriented_ep) = if same_dir {
                (pair, (l_ep, r_ep))
            } else {
                (
                    JoinKeyPair {
                        left: pair.right,
                        right: pair.left,
                        null_safe: pair.null_safe,
                    },
                    (r_ep, l_ep),
                )
            };
            edges[e].equi_keys.push(oriented);
            edges[e].equi_endpoints.push(oriented_ep);
            merged = true;
        }
        e += 1;
    }
    if !merged {
        edges.push(JoinEdge {
            left_set: l_set,
            right_set: r_set,
            equi_keys: alloc::vec![pair],
            equi_endpoints: alloc::vec![(l_ep, r_ep)],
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
            let l_ep = resolve_equi_endpoint(graph, pair.left, query_relations);
            let r_ep = resolve_equi_endpoint(graph, pair.right, query_relations);
            merge_or_push_equi_edge(&mut edges, l_set, r_set, pair, l_ep, r_ep);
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
                    equi_endpoints: Vec::new(),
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
    if let RelationKind::Project(proj) = &rel.kind
        && is_column_passthrough_project(graph, rel, proj)
    {
        collect_join_component(graph, proj.input, max_relations, leaves, equis, filters);
        return;
    }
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
