// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use datafusion::arrow::datatypes::DataType;
use datafusion::common::stats::Precision;
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::interval_arithmetic::Interval;
use datafusion::logical_expr::{JoinType, Operator};
use datafusion::physical_expr::expressions::BinaryExpr;
use log::trace;

use crate::join_reorder::graph::{JoinEdge, QueryGraph, RelationNode, StableColumn};
use crate::join_reorder::join_set::JoinSet;

/// Heuristic selectivity for non-equi filter conditions
const HEURISTIC_FILTER_SELECTIVITY: f64 = 0.1;

/// Heuristic selectivity for *theta joins* (no equi-join keys, i.e. `equi_pairs` empty).
///
/// For safety in greedy join ordering, we assume such predicates are *not very selective*.
/// Under-estimating theta-join output can cause catastrophic join orders (e.g. joining two
/// dimensions on `!=` early, materializing a near-cross-product).
const HEURISTIC_THETA_JOIN_SELECTIVITY: f64 = 1.0;

/// Represents a group of columns that have the same domain due to equi-joins.
#[derive(Debug, Default, Clone)]
pub struct EquivalenceSet {
    /// Set of stable columns that are equivalent to each other.
    pub columns: HashSet<StableColumn>,
    /// Estimated unique value count for this domain (Total Domain).
    pub t_dom_count: f64,
    /// Whether `t_dom_count` is backed by explicit distinct-count statistics on at least one column.
    pub has_known_stats: bool,
    /// Whether `t_dom_count` is bounded by an explicit column type or `[min, max]` value range.
    pub has_domain_bound: bool,
}

impl EquivalenceSet {
    pub fn new() -> Self {
        Self::default()
    }

    /// Add a column to the equivalence set.
    pub fn add_column(&mut self, stable_column: StableColumn) {
        self.columns.insert(stable_column);
    }

    /// Set T-dom count.
    pub fn set_t_dom_count(&mut self, count: f64) {
        self.t_dom_count = count;
    }

    /// Check if the equivalence set contains a specific column.
    pub fn contains(&self, stable_column: &StableColumn) -> bool {
        self.columns.contains(stable_column)
    }
}

/// Disjoint-set tracker over dense equi-join column IDs so cycle handling only skips column
/// equalities that are genuinely implied by already-enforced edges.
struct ColumnUnionFind {
    parent: Vec<usize>,
}

impl ColumnUnionFind {
    fn new(size: usize) -> Self {
        Self {
            parent: (0..size).collect(),
        }
    }

    fn find(&mut self, mut x: usize) -> usize {
        while self.parent[x] != x {
            let next = self.parent[x];
            self.parent[x] = self.parent[next];
            x = next;
        }
        x
    }

    /// Unions `a` and `b`, returning `true` iff they were not already equivalent.
    fn union(&mut self, a: usize, b: usize) -> bool {
        let ra = self.find(a);
        let rb = self.find(b);
        if ra == rb {
            false
        } else {
            self.parent[rb] = ra;
            true
        }
    }
}

/// Precomputed edge metadata for spanning-forest / cycle reduction estimation.
struct PrecomputedEdge {
    join_set: JoinSet,
    is_equi: bool,
    filter_selectivity: f64,
    order_tdom: f64,
    has_known_stats: bool,
    min_base_card: f64,
    /// `(left_dense_id, right_dense_id, equiv_set_idx)` for each equi-join column pair.
    dense_pairs: Vec<(usize, usize, usize)>,
}

/// Cardinality estimator.
pub struct CardinalityEstimator {
    graph: QueryGraph,
    /// Cache for computed cardinalities.
    cardinality_cache: HashMap<JoinSet, f64>,
    /// Cache for canonical join-reduction denominators per `JoinSet`.
    reduction_cache: HashMap<JoinSet, f64>,
    /// List of equivalence sets.
    equivalence_sets: Vec<EquivalenceSet>,
    /// Fast lookup from stable column -> equivalence set index.
    column_to_equiv_set: HashMap<StableColumn, usize>,
    /// Dense ID per stable column participating in equi-join predicates.
    column_to_dense_id: HashMap<StableColumn, usize>,
    /// Precomputed edge attributes aligned with `graph.edges`.
    precomputed_edges: Vec<PrecomputedEdge>,
    /// Mapping from (relation_id, column_index) to initial distinct_count
    initial_distinct_counts: HashMap<StableColumn, f64>,
}

impl CardinalityEstimator {
    pub fn new(graph: QueryGraph) -> Self {
        let mut estimator = Self {
            graph,
            cardinality_cache: HashMap::new(),
            reduction_cache: HashMap::new(),
            equivalence_sets: vec![],
            column_to_equiv_set: HashMap::new(),
            column_to_dense_id: HashMap::new(),
            precomputed_edges: vec![],
            initial_distinct_counts: HashMap::new(),
        };

        estimator.populate_initial_distinct_counts();
        estimator.init_equivalence_sets();
        estimator.init_precomputed_edges();

        trace!(
            "CardinalityEstimator: Initialized with {} equivalence sets.",
            estimator.equivalence_sets.len()
        );
        for (i, set) in estimator.equivalence_sets.iter().enumerate() {
            trace!(
                "  - Set {}: TDom = {:.2}, Columns = {:?}",
                i,
                set.t_dom_count,
                set.columns
                    .iter()
                    .map(|c| format!("R{}.C{}", c.relation_id, c.column_index))
                    .collect::<Vec<_>>()
            );
        }

        estimator
    }

    /// Populate initial distinct counts from query graph statistics.
    fn populate_initial_distinct_counts(&mut self) {
        for relation in &self.graph.relations {
            let relation_id = relation.relation_id;
            let column_stats = &relation.statistics.column_statistics;
            if column_stats.len() != relation.plan.schema().fields().len() {
                continue;
            }
            for (column_index, stats) in column_stats.iter().enumerate() {
                let distinct_count = stats.distinct_count;
                let stable_col = StableColumn {
                    relation_id,
                    column_index,
                    name: format!("col_{}", column_index),
                };
                // DataFusion's distinct_count is a Precision enum
                let count_val = match distinct_count {
                    Precision::Exact(c) => c as f64,
                    Precision::Inexact(c) => c as f64,
                    Precision::Absent => continue, // Skip if absent
                };
                self.initial_distinct_counts.insert(stable_col, count_val);
            }
        }
    }

    /// Initialize equivalence sets from query graph.
    fn init_equivalence_sets(&mut self) {
        let mut sets: Vec<EquivalenceSet> = vec![];

        // Traverse all edges in the QueryGraph
        for edge in &self.graph.edges {
            // For each equi-join pair, merge columns into sets
            for (left_col, right_col) in &edge.equi_pairs {
                self.merge_columns_into_sets(&mut sets, left_col.clone(), right_col.clone());
            }
        }

        // After merging, estimate TDom for each set
        for set in &mut sets {
            self.estimate_tdom_for_set(set);
        }

        // Build lookup maps for fast edge selectivity and column-equality tracking.
        let mut column_to_equiv_set = HashMap::new();
        let mut column_to_dense_id = HashMap::new();
        for (idx, set) in sets.iter().enumerate() {
            for col in &set.columns {
                column_to_equiv_set.insert(col.clone(), idx);
                let next_id = column_to_dense_id.len();
                column_to_dense_id.entry(col.clone()).or_insert(next_id);
            }
        }

        self.equivalence_sets = sets;
        self.column_to_equiv_set = column_to_equiv_set;
        self.column_to_dense_id = column_to_dense_id;
    }

    /// Merge two columns into equivalence sets using Union-Find like logic.
    fn merge_columns_into_sets(
        &self,
        sets: &mut Vec<EquivalenceSet>,
        col1: StableColumn,
        col2: StableColumn,
    ) {
        let mut idx1 = None;
        let mut idx2 = None;

        // Find which sets contain col1 and col2
        for (i, set) in sets.iter().enumerate() {
            if set.contains(&col1) {
                idx1 = Some(i);
            }
            if set.contains(&col2) {
                idx2 = Some(i);
            }
        }

        match (idx1, idx2) {
            (Some(i1), Some(i2)) => {
                // Both columns are in existing sets
                if i1 != i2 {
                    // They are in different sets, merge them
                    // To avoid borrowing issues, we need to be careful with indices
                    let (smaller_idx, larger_idx) = if i1 < i2 { (i1, i2) } else { (i2, i1) };

                    // Remove the set with larger index first to preserve smaller index
                    let set_to_merge = sets.remove(larger_idx);

                    // Merge into the set with smaller index
                    for col in set_to_merge.columns {
                        sets[smaller_idx].add_column(col);
                    }
                }
                // else: already in the same set, no action needed
            }
            (Some(i), None) => {
                // col1 is in a set, col2 is not
                sets[i].add_column(col2);
            }
            (None, Some(i)) => {
                // col2 is in a set, col1 is not
                sets[i].add_column(col1);
            }
            (None, None) => {
                // Neither column is in any set, create a new set
                let mut new_set = EquivalenceSet::new();
                new_set.add_column(col1);
                new_set.add_column(col2);
                sets.push(new_set);
            }
        }
    }

    /// Precompute per-edge reduction metadata once per query graph.
    fn init_precomputed_edges(&mut self) {
        let mut precomputed_edges = Vec::with_capacity(self.graph.edges.len());
        for edge in &self.graph.edges {
            let is_equi = !edge.equi_pairs.is_empty();
            let filter_selectivity = if !is_equi {
                // Theta join (no equi keys): assume *not selective* to avoid underestimating output.
                HEURISTIC_THETA_JOIN_SELECTIVITY
            } else if self.has_non_equi_filter(edge) {
                // Non-equi residual predicates: apply a mild factor so greedy/DP does not pull
                // NLJ-like residual joins too early.
                0.8
            } else {
                1.0
            };

            let min_base_card = edge
                .join_set
                .iter()
                .map(|id| {
                    self.graph
                        .get_relation(id)
                        .map(|r| r.base_cardinality)
                        .unwrap_or(1.0)
                })
                .fold(f64::INFINITY, f64::min)
                .max(1.0);

            let mut dense_pairs = Vec::with_capacity(edge.equi_pairs.len());
            for (left_col, right_col) in &edge.equi_pairs {
                if let (Some(&u), Some(&v)) = (
                    self.column_to_dense_id.get(left_col),
                    self.column_to_dense_id.get(right_col),
                ) && let Some(&set_idx) = self
                    .column_to_equiv_set
                    .get(left_col)
                    .or_else(|| self.column_to_equiv_set.get(right_col))
                {
                    dense_pairs.push((u, v, set_idx));
                }
            }

            let mut edge_uf = ColumnUnionFind::new(self.column_to_dense_id.len());
            let mut independent_sets = Vec::with_capacity(dense_pairs.len());
            for &(u, v, set_idx) in &dense_pairs {
                if edge_uf.union(u, v) {
                    independent_sets.push(set_idx);
                }
            }
            independent_sets.sort_unstable();
            let has_known_stats = !independent_sets.is_empty()
                && independent_sets.iter().all(|&idx| {
                    self.equivalence_sets
                        .get(idx)
                        .is_some_and(|set| set.has_known_stats)
                });
            let has_known_or_bounded = !independent_sets.is_empty()
                && independent_sets.iter().all(|&idx| {
                    self.equivalence_sets
                        .get(idx)
                        .is_some_and(|set| set.has_known_stats || set.has_domain_bound)
                });
            let order_tdom = if is_equi {
                let raw = self.tdom_for_equiv_sets(min_base_card, &independent_sets);
                if raw > 1.0 || has_known_or_bounded {
                    raw
                } else {
                    1.0 / HEURISTIC_FILTER_SELECTIVITY
                }
            } else {
                1.0
            };

            precomputed_edges.push(PrecomputedEdge {
                join_set: edge.join_set,
                is_equi,
                filter_selectivity,
                order_tdom,
                has_known_stats,
                min_base_card,
                dense_pairs,
            });
        }

        self.precomputed_edges = precomputed_edges;
    }

    /// Compute an upper bound on a single column's non-null value domain from its type or min/max
    /// statistics when available.
    fn column_domain_upper_bound(relation: &RelationNode, column_index: usize) -> Option<f64> {
        let schema = relation.plan.schema();
        let field = schema.fields().get(column_index)?;
        let data_type = field.data_type();
        if data_type == &DataType::Boolean {
            return Some(2.0);
        }

        if relation.statistics.column_statistics.len() != schema.fields().len() {
            return None;
        }

        // Restrict `Interval::cardinality()` to unit-step discrete types (integers, Date32, and
        // scale-0 decimals); DataFusion's `Interval::cardinality()` counts IEEE-754 ULPs for
        // floating-point values, scaled ticks for fractional decimals, and sub-second ticks for
        // timestamps.
        let is_unit_discrete = data_type.is_integer()
            || matches!(
                data_type,
                DataType::Date32
                    | DataType::Decimal32(_, 0)
                    | DataType::Decimal64(_, 0)
                    | DataType::Decimal128(_, 0)
                    | DataType::Decimal256(_, 0)
            );
        if !is_unit_discrete {
            return None;
        }

        let stats = relation.statistics.column_statistics.get(column_index)?;
        let (Some(min), Some(max)) = (stats.min_value.get_value(), stats.max_value.get_value())
        else {
            return None;
        };
        if &min.data_type() != data_type || &max.data_type() != data_type {
            return None;
        }
        let card = Interval::try_new(min.clone(), max.clone())
            .ok()
            .and_then(|interval| interval.cardinality())?;
        Some((card as f64).max(1.0))
    }

    /// Estimate TDom (Total Domain) for an equivalence set.
    fn estimate_tdom_for_set(&self, set: &mut EquivalenceSet) {
        let mut max_known_distinct: f64 = 0.0;
        let mut min_base_card: f64 = f64::INFINITY;
        let mut has_known_stats = false;
        let mut all_have_domain_bound = !set.columns.is_empty();
        let mut max_domain_bound: f64 = 0.0;

        for stable_col in &set.columns {
            if let Some(distinct_count) = self.initial_distinct_counts.get(stable_col) {
                max_known_distinct = max_known_distinct.max(*distinct_count);
                has_known_stats = true;
            }

            if let Some(relation) = self.graph.get_relation(stable_col.relation_id) {
                min_base_card = min_base_card.min(relation.base_cardinality);
                if let Some(bound) =
                    Self::column_domain_upper_bound(relation, stable_col.column_index)
                {
                    max_domain_bound = max_domain_bound.max(bound);
                } else {
                    all_have_domain_bound = false;
                }
            } else {
                all_have_domain_bound = false;
            }
        }

        // If we have any usable distinct-count statistics, prefer them. Importantly we must NOT
        // "inflate" TDom to a table cardinality just because some columns in the equivalence set
        // lack column stats, as that would make join selectivity unrealistically tiny and
        // underestimate join sizes.
        //
        // If no stats exist, use a conservative upper bound: the smallest relation cardinality in
        // the equivalence set. Domain cardinality cannot exceed any participating relation's row
        // count, and using `min` avoids the pathological underestimation caused by `max`.
        let mut tdom = if has_known_stats {
            max_known_distinct.max(1.0)
        } else if min_base_card.is_finite() {
            min_base_card.max(1.0)
        } else {
            1.0
        };

        // When every column in the equivalence set has a finite value-range or type domain bound
        // (e.g. `d_year` in `[1900, 2100]`, `d_week_seq` in `[1, 10436]`, or `Boolean`), use the
        // superset domain (`max` across participating columns, following Selinger's `max(NDV_L, NDV_R)`)
        // to prevent inflating low-cardinality bounded columns to full table row counts.
        if !has_known_stats && all_have_domain_bound && max_domain_bound > 0.0 {
            tdom = tdom.min(max_domain_bound).max(1.0);
        }

        // Enforce the obvious upper bound when relation cardinalities are available.
        if min_base_card.is_finite() {
            tdom = tdom.min(min_base_card).max(1.0);
        }

        set.has_known_stats = has_known_stats;
        set.has_domain_bound = all_have_domain_bound && max_domain_bound > 0.0;
        set.set_t_dom_count(tdom);
    }

    /// Estimate cardinality after joining a set of relations.
    pub fn estimate_cardinality(&mut self, join_set: JoinSet) -> Result<f64> {
        // Check cardinality cache first
        if let Some(card) = self.cardinality_cache.get(&join_set) {
            return Ok(*card);
        }

        let estimated_card = if join_set.cardinality() == 1 {
            // Single relation: Get initial cardinality from query graph
            let relation_id = join_set.iter().next().ok_or_else(|| {
                DataFusionError::Internal(
                    "Single relation join_set should have one element".to_string(),
                )
            })?;
            if let Some(relation) = self.graph.get_relation(relation_id) {
                relation.initial_cardinality
            } else {
                1.0
            }
        } else {
            // Multi-relation: Use numerator/denominator formula
            self.estimate_multi_relation_cardinality(join_set)
        };

        self.cardinality_cache.insert(join_set, estimated_card);
        Ok(estimated_card)
    }

    /// Estimate cardinality for multi-relation joins using numerator/denominator formula.
    fn estimate_multi_relation_cardinality(&mut self, join_set: JoinSet) -> f64 {
        let numerator = join_set
            .iter()
            .map(|id| {
                self.graph
                    .get_relation(id)
                    .map(|r| r.initial_cardinality)
                    .unwrap_or(1.0)
            })
            .product::<f64>();

        numerator / self.get_or_compute_reduction_factor(join_set)
    }

    /// Return the cached canonical join-reduction denominator for `join_set`, computing it once
    /// in polynomial time from a two-stage spanning-forest + per-column-equality basis if not yet
    /// cached (with no recursive subset enumeration).
    ///
    /// - Stage 1 identifies a maximum-`order_tdom` spanning forest over `join_set` so high-domain
    ///   unknown-stats bridges (even composite ones) are never demoted to the heuristic cycle cap
    ///   by narrower single-key edges.
    /// - Stage 2 builds the column union-find basis in descending order of marginal reduction per
    ///   newly enforced column equality (`contribution^(1 / new_unions)`), preventing
    ///   `min_base_card`-capped composite edges from preempting higher-value single-column edges.
    fn get_or_compute_reduction_factor(&mut self, join_set: JoinSet) -> f64 {
        if join_set.cardinality() <= 1 {
            return 1.0;
        }
        if let Some(&cached) = self.reduction_cache.get(&join_set) {
            return cached;
        }

        let factor = self.compute_raw_reduction_factor(join_set);
        self.reduction_cache.insert(join_set, factor);
        factor
    }

    fn compute_raw_reduction_factor(&self, join_set: JoinSet) -> f64 {
        let mut filter_selectivity = 1.0;
        let mut candidates = Vec::new();
        for (edge_idx, edge) in self.precomputed_edges.iter().enumerate() {
            if edge.join_set.is_subset(&join_set) {
                filter_selectivity *= edge.filter_selectivity;
                if edge.is_equi {
                    candidates.push(edge_idx);
                }
            }
        }
        if candidates.is_empty() {
            return 1.0 / filter_selectivity;
        }

        // Stage 1: Kruskal maximum-`order_tdom` spanning forest over `join_set` so heavy
        // unknown-stats spanning bridges retain their full domain even if Stage 2 processes
        // higher per-union single-key edges first.
        let mut spanning_order = candidates.clone();
        spanning_order.sort_by(|&idx_l, &idx_r| {
            let left = &self.precomputed_edges[idx_l];
            let right = &self.precomputed_edges[idx_r];
            right
                .order_tdom
                .total_cmp(&left.order_tdom)
                .then_with(|| left.dense_pairs.len().cmp(&right.dense_pairs.len()))
                .then_with(|| right.has_known_stats.cmp(&left.has_known_stats))
                .then_with(|| idx_l.cmp(&idx_r))
        });
        let mut tree_components: Vec<JoinSet> = join_set
            .iter()
            .filter_map(|id| JoinSet::new_singleton(id).ok())
            .collect();
        let mut is_spanning_edge = vec![false; self.precomputed_edges.len()];
        for edge_idx in spanning_order {
            let edge = &self.precomputed_edges[edge_idx];
            let touches = tree_components
                .iter()
                .filter(|comp| !comp.is_disjoint(&edge.join_set))
                .count()
                > 1;
            if touches {
                is_spanning_edge[edge_idx] = true;
                let mut merged = JoinSet::new();
                tree_components.retain(|comp| {
                    if !comp.is_disjoint(&edge.join_set) {
                        merged |= *comp;
                        false
                    } else {
                        true
                    }
                });
                tree_components.push(merged);
            }
        }

        // Stage 2: Adaptive per-column-equality greedy basis using Stage 1's spanning-forest
        // membership (`is_spanning_edge`) so exactly `|V| - #components` unknown-stats tree edges
        // stay uncapped while cycle-closing unknown-stats edges are capped at 10.
        let mut uf = ColumnUnionFind::new(self.column_to_dense_id.len());
        let mut uf_scratch = ColumnUnionFind::new(self.column_to_dense_id.len());
        let mut denominator = 1.0;
        let mut active_sets = Vec::new();

        while !candidates.is_empty() {
            let mut best_choice: Option<(usize, f64, f64, bool, bool, usize)> = None;
            let mut write_pos = 0;

            for read_pos in 0..candidates.len() {
                let edge_idx = candidates[read_pos];
                let edge = &self.precomputed_edges[edge_idx];

                uf_scratch.parent.copy_from_slice(&uf.parent);
                active_sets.clear();
                for &(u, v, set_idx) in &edge.dense_pairs {
                    if uf_scratch.union(u, v) {
                        active_sets.push(set_idx);
                    }
                }
                if active_sets.is_empty() {
                    continue;
                }
                candidates[write_pos] = edge_idx;
                let kept_pos = write_pos;
                write_pos += 1;

                active_sets.sort_unstable();
                let all_known = active_sets.iter().all(|&idx| {
                    self.equivalence_sets
                        .get(idx)
                        .is_some_and(|set| set.has_known_stats)
                });
                let all_known_or_bounded = active_sets.iter().all(|&idx| {
                    self.equivalence_sets
                        .get(idx)
                        .is_some_and(|set| set.has_known_stats || set.has_domain_bound)
                });

                let tdom = self.tdom_for_equiv_sets(edge.min_base_card, &active_sets);
                let base_tdom = if tdom > 1.0 || all_known_or_bounded {
                    tdom
                } else {
                    1.0 / HEURISTIC_FILTER_SELECTIVITY
                };
                let uncapped_tree_or_known = is_spanning_edge[edge_idx] || all_known;
                let contribution = if uncapped_tree_or_known {
                    base_tdom
                } else {
                    base_tdom.min(1.0 / HEURISTIC_FILTER_SELECTIVITY)
                };
                let per_union_gain = if active_sets.len() == 1 {
                    contribution
                } else {
                    contribution.powf(1.0 / active_sets.len() as f64)
                };

                let is_better = match best_choice {
                    None => true,
                    Some((_, b_gain, b_contrib, b_uncapped, b_known, b_idx)) => per_union_gain
                        .total_cmp(&b_gain)
                        .then_with(|| contribution.total_cmp(&b_contrib))
                        .then_with(|| uncapped_tree_or_known.cmp(&b_uncapped))
                        .then_with(|| all_known.cmp(&b_known))
                        .then_with(|| b_idx.cmp(&edge_idx))
                        .is_gt(),
                };
                if is_better {
                    best_choice = Some((
                        kept_pos,
                        per_union_gain,
                        contribution,
                        uncapped_tree_or_known,
                        all_known,
                        edge_idx,
                    ));
                }
            }
            candidates.truncate(write_pos);

            let Some((chosen_pos, _, contribution, _, _, edge_idx)) = best_choice else {
                break;
            };
            candidates.swap_remove(chosen_pos);

            let edge = &self.precomputed_edges[edge_idx];
            for &(u, v, _) in &edge.dense_pairs {
                let _ = uf.union(u, v);
            }
            denominator *= contribution;
        }

        denominator / filter_selectivity
    }

    /// Get all edges that are completely contained within the given join_set.
    #[cfg(test)]
    pub fn get_edges_contained_in_set(&self, join_set: JoinSet) -> Vec<&JoinEdge> {
        self.graph
            .edges
            .iter()
            .filter(|edge| edge.join_set.is_subset(&join_set))
            .collect()
    }

    /// Return the equivalence-set indices for all independent column equalities enforced by `edge`,
    /// preserving multiplicity when multiple independent column pairs belong to the same global
    /// equivalence set while ignoring duplicate pairs within `edge`.
    #[cfg(test)]
    fn edge_equiv_sets(&self, edge: &JoinEdge) -> Vec<usize> {
        let mut uf = ColumnUnionFind::new(self.column_to_dense_id.len());
        let mut used = Vec::with_capacity(edge.equi_pairs.len());
        for (left_col, right_col) in &edge.equi_pairs {
            let (Some(&u), Some(&v)) = (
                self.column_to_dense_id.get(left_col),
                self.column_to_dense_id.get(right_col),
            ) else {
                continue;
            };
            if uf.union(u, v)
                && let Some(&idx) = self
                    .column_to_equiv_set
                    .get(left_col)
                    .or_else(|| self.column_to_equiv_set.get(right_col))
            {
                used.push(idx);
            }
        }
        used.sort_unstable();
        used
    }

    fn tdom_for_equiv_sets(&self, min_base_card: f64, used_equiv_sets: &[usize]) -> f64 {
        if used_equiv_sets.is_empty() {
            return min_base_card;
        }

        let mut tdom_product = 1.0;
        for &idx in used_equiv_sets {
            let tdom = self
                .equivalence_sets
                .get(idx)
                .map(|s| s.t_dom_count)
                .unwrap_or(1.0)
                .max(1.0);
            tdom_product *= tdom;
        }

        tdom_product.min(min_base_card).max(1.0)
    }

    /// Get a domain cardinality (TDom) for a join edge.
    ///
    /// For multi-column equi-joins (e.g. `(a.x = b.x) AND (a.y = b.y)`), we combine
    /// all involved equivalence sets to avoid underestimating join selectivity by
    /// accidentally using only one of the keys.
    ///
    /// We cap the combined domain by the smallest participating relation cardinality,
    /// as the distinct count of a composite key cannot exceed the row count of any
    /// participating relation.
    #[cfg(test)]
    fn get_tdom_for_edge(&self, edge: &JoinEdge) -> f64 {
        // TDom only makes sense for equi-join keys. If this edge has no equi-join pairs, do not
        // invent a domain from relation cardinalities; treat it as "unknown / not applicable".
        if edge.equi_pairs.is_empty() {
            return 1.0;
        }

        let min_base_card = edge
            .join_set
            .iter()
            .map(|id| {
                self.graph
                    .get_relation(id)
                    .map(|r| r.base_cardinality)
                    .unwrap_or(1.0)
            })
            .fold(f64::INFINITY, f64::min)
            .max(1.0);

        // Gather the referenced equivalence sets in a stable order for floating-point multiplication.
        let used_equiv_sets = self.edge_equiv_sets(edge);
        self.tdom_for_equiv_sets(min_base_card, &used_equiv_sets)
    }

    /// Estimate join cardinality for a specific split and join type (used by PlanEnumerator).
    pub fn estimate_join_cardinality_for_type(
        &mut self,
        left_set: JoinSet,
        right_set: JoinSet,
        left_card: f64,
        right_card: f64,
        join_type: JoinType,
    ) -> f64 {
        let inner = self.estimate_join_cardinality(left_set, right_set, left_card, right_card);
        match join_type {
            JoinType::Inner => inner,
            JoinType::Left => inner.max(left_card),
            JoinType::Right => inner.max(right_card),
            JoinType::LeftSemi => inner.min(left_card),
            JoinType::RightSemi => inner.min(right_card),
            JoinType::LeftAnti => {
                if left_card <= 0.0 {
                    0.0
                } else {
                    // `inner / left_card` includes join multiplicity and can easily exceed 1.0
                    // for fact-table anti-joins (e.g. customer NOT IN web_sales). Cap the
                    // estimated elimination ratio conservatively so anti-joins are not pulled
                    // ahead of selective dimension filters.
                    let match_ratio = (inner / left_card).clamp(0.0, 0.5);
                    left_card * (1.0 - match_ratio)
                }
            }
            JoinType::RightAnti => {
                if right_card <= 0.0 {
                    0.0
                } else {
                    let match_ratio = (inner / right_card).clamp(0.0, 0.5);
                    right_card * (1.0 - match_ratio)
                }
            }
            JoinType::Full => inner.max(left_card).max(right_card),
            JoinType::LeftMark => left_card,
            JoinType::RightMark => right_card,
        }
    }

    /// Estimate join cardinality for a specific split (used by PlanEnumerator).
    ///
    /// Computes the incremental reduction `(D(left_set) * D(right_set)) / D(left_set | right_set)`
    /// from the cached canonical spanning/cycle basis so cyclic subplan cardinalities do not depend
    /// on the join order in which edges were closed.
    pub fn estimate_join_cardinality(
        &mut self,
        left_set: JoinSet,
        right_set: JoinSet,
        left_card: f64,
        right_card: f64,
    ) -> f64 {
        let d_left = self.get_or_compute_reduction_factor(left_set);
        let d_right = self.get_or_compute_reduction_factor(right_set);
        let d_parent = self.get_or_compute_reduction_factor(left_set | right_set);
        if d_parent > 0.0 && d_parent.is_finite() {
            left_card * right_card * (d_left * d_right / d_parent)
        } else {
            left_card * right_card
        }
    }

    /// Helper function to determine if an edge contains non-equi filter conditions.
    fn has_non_equi_filter(&self, edge: &JoinEdge) -> bool {
        // Simple heuristic: assume non-equi filters if filter complexity exceeds equi_pairs.

        // Recursively count the number of base conditions in the expression
        fn count_conditions(expr: &Arc<dyn datafusion::physical_expr::PhysicalExpr>) -> usize {
            if let Some(binary_expr) = expr.downcast_ref::<BinaryExpr>()
                && binary_expr.op() == &Operator::And
            {
                return count_conditions(binary_expr.left())
                    + count_conditions(binary_expr.right());
            }
            1 // Not an AND, count as one condition
        }

        let condition_count = count_conditions(&edge.filter);
        condition_count > edge.equi_pairs.len()
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::common::stats::Precision;
    use datafusion::common::{ScalarValue, Statistics};
    use datafusion::logical_expr::{JoinType, Operator};
    use datafusion::physical_expr::PhysicalExpr;
    use datafusion::physical_expr::expressions::{BinaryExpr, Column, Literal};
    use datafusion::physical_plan::empty::EmptyExec;

    use super::*;
    use crate::join_reorder::graph::{QueryGraph, RelationNode};

    fn create_test_graph() -> QueryGraph {
        let mut graph = QueryGraph::new();

        let schema = Arc::new(Schema::new(vec![Field::new(
            "col1",
            DataType::Int32,
            false,
        )]));

        // Add two relations
        let plan1 = Arc::new(EmptyExec::new(schema.clone()));
        let relation1 =
            RelationNode::new(plan1, 0, 1000.0, 1000.0, Statistics::new_unknown(&schema));
        graph.add_relation(relation1);

        let plan2 = Arc::new(EmptyExec::new(schema.clone()));
        let relation2 =
            RelationNode::new(plan2, 1, 2000.0, 2000.0, Statistics::new_unknown(&schema));
        graph.add_relation(relation2);

        graph
    }

    #[test]
    fn test_theta_join_is_not_treated_as_highly_selective() -> Result<()> {
        // Two relations with large initial cardinalities.
        let mut graph = QueryGraph::new();
        let schema = Arc::new(Schema::new(vec![Field::new(
            "col1",
            DataType::Int32,
            false,
        )]));

        let stats = Statistics::new_unknown(schema.as_ref());
        graph.add_relation(RelationNode::new(
            Arc::new(EmptyExec::new(schema.clone())),
            0,
            1_000_000.0,
            1_000_000.0,
            stats.clone(),
        ));
        graph.add_relation(RelationNode::new(
            Arc::new(EmptyExec::new(schema.clone())),
            1,
            1_000_000.0,
            1_000_000.0,
            stats,
        ));

        // A theta predicate with no equi-join pairs.
        let l: Arc<dyn PhysicalExpr> = Arc::new(Column::new("R0.C0", 0));
        let r: Arc<dyn PhysicalExpr> = Arc::new(Literal::new(ScalarValue::Int32(Some(1))));
        let pred: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(l, Operator::Gt, r));

        graph.add_edge(JoinEdge::new(
            JoinSet::new_singleton(0)?,
            JoinSet::new_singleton(1)?,
            pred,
            JoinType::Inner,
            vec![],
        ))?;

        let mut estimator = CardinalityEstimator::new(graph);
        let out = estimator.estimate_join_cardinality(
            JoinSet::new_singleton(0)?,
            JoinSet::new_singleton(1)?,
            1_000_000.0,
            1_000_000.0,
        );

        // For theta joins, we should not estimate an unrealistically tiny output.
        // A safe lower bound is that it's at least 1% of the cross product.
        assert!(out >= 1_000_000.0 * 1_000_000.0 * 0.01, "out={out}");
        Ok(())
    }

    #[test]
    fn test_cardinality_estimator_creation() {
        let graph = create_test_graph();
        let estimator = CardinalityEstimator::new(graph);
        assert_eq!(estimator.equivalence_sets.len(), 0); // No edges means no equivalence sets
    }

    #[test]
    fn test_single_relation_cardinality() {
        let graph = create_test_graph();
        let mut estimator = CardinalityEstimator::new(graph);

        let single_set = JoinSet::new_singleton(0).unwrap();
        let cardinality = match estimator.estimate_cardinality(single_set) {
            Ok(card) => card,
            Err(_) => unreachable!("estimate_cardinality should succeed in test"),
        };
        assert_eq!(cardinality, 1000.0);
    }

    #[test]
    fn test_equivalence_set() {
        let mut equiv_set = EquivalenceSet::new();
        equiv_set.add_column(StableColumn {
            relation_id: 0,
            column_index: 1,
            name: "col1".to_string(),
        });
        equiv_set.add_column(StableColumn {
            relation_id: 1,
            column_index: 2,
            name: "col2".to_string(),
        });
        equiv_set.set_t_dom_count(500.0);

        // Test that the equivalence set contains the expected columns
        assert!(equiv_set.contains(&StableColumn {
            relation_id: 0,
            column_index: 1,
            name: "col1".to_string(),
        }));
        assert!(equiv_set.contains(&StableColumn {
            relation_id: 1,
            column_index: 2,
            name: "col2".to_string(),
        }));
        assert_eq!(equiv_set.t_dom_count, 500.0);
    }

    #[test]
    fn test_has_non_equi_filter() {
        use datafusion::logical_expr::{JoinType, Operator};
        use datafusion::physical_expr::PhysicalExpr;
        use datafusion::physical_expr::expressions::{BinaryExpr, Column};

        use crate::join_reorder::graph::JoinEdge;

        let graph = create_test_graph();
        let estimator = CardinalityEstimator::new(graph);

        // Create a simple equi-join edge (id = id)
        let left_col = Arc::new(Column::new("id", 0)) as Arc<dyn PhysicalExpr>;
        let right_col = Arc::new(Column::new("id", 0)) as Arc<dyn PhysicalExpr>;
        let equi_condition =
            Arc::new(BinaryExpr::new(left_col, Operator::Eq, right_col)) as Arc<dyn PhysicalExpr>;

        let equi_pairs = vec![(
            StableColumn {
                relation_id: 0,
                column_index: 0,
                name: "id".to_string(),
            },
            StableColumn {
                relation_id: 1,
                column_index: 0,
                name: "id".to_string(),
            },
        )];

        let equi_edge = JoinEdge::new(
            JoinSet::new_singleton(0).unwrap(),
            JoinSet::new_singleton(1).unwrap(),
            equi_condition,
            JoinType::Inner,
            equi_pairs.clone(),
        );

        // This should not have non-equi filters
        assert!(!estimator.has_non_equi_filter(&equi_edge));

        // Create a combined edge with both equi and non-equi conditions
        let name_col = Arc::new(Column::new("name", 1)) as Arc<dyn PhysicalExpr>;
        let literal_expr = Arc::new(datafusion::physical_expr::expressions::Literal::new(
            datafusion::common::ScalarValue::Utf8(Some("test".to_string())),
        )) as Arc<dyn PhysicalExpr>;
        let non_equi_condition = Arc::new(BinaryExpr::new(name_col, Operator::NotEq, literal_expr))
            as Arc<dyn PhysicalExpr>;

        let combined_condition = Arc::new(BinaryExpr::new(
            equi_edge.filter.clone(),
            Operator::And,
            non_equi_condition,
        )) as Arc<dyn PhysicalExpr>;

        let combined_edge = JoinEdge::new(
            JoinSet::new_singleton(0).unwrap(),
            JoinSet::new_singleton(1).unwrap(),
            combined_condition,
            JoinType::Inner,
            equi_pairs,
        );

        // This should have non-equi filters
        assert!(estimator.has_non_equi_filter(&combined_edge));
    }

    #[test]
    fn test_get_edges_contained_in_set_direction() {
        use std::sync::Arc;

        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::common::Statistics;
        use datafusion::logical_expr::JoinType;
        use datafusion::physical_expr::PhysicalExpr;
        use datafusion::physical_expr::expressions::{BinaryExpr, Column};
        use datafusion::physical_plan::empty::EmptyExec;

        let mut graph: QueryGraph = QueryGraph::new();
        let schema: Arc<Schema> =
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));

        // 3 relations: R0, R1, R2
        for (id, rows) in [(0, 1000.0), (1, 2000.0), (2, 3000.0)] {
            let plan: Arc<EmptyExec> = Arc::new(EmptyExec::new(schema.clone()));
            let rel: RelationNode =
                RelationNode::new(plan, id, rows, rows, Statistics::new_unknown(&schema));
            graph.add_relation(rel);
        }

        let equi_join = || {
            let l: Arc<dyn PhysicalExpr> = Arc::new(Column::new("id", 0));
            let r: Arc<dyn PhysicalExpr> = Arc::new(Column::new("id", 0));
            Arc::new(BinaryExpr::new(l, Operator::Eq, r)) as Arc<dyn PhysicalExpr>
        };

        // Edge R0 and R1
        let edge01: JoinEdge = JoinEdge::new(
            JoinSet::new_singleton(0).unwrap(),
            JoinSet::new_singleton(1).unwrap(),
            equi_join(),
            JoinType::Inner,
            vec![(
                StableColumn {
                    relation_id: 0,
                    column_index: 0,
                    name: "id".into(),
                },
                StableColumn {
                    relation_id: 1,
                    column_index: 0,
                    name: "id".into(),
                },
            )],
        );
        let _ = graph.add_edge(edge01);

        // Edge R1 and R2
        let edge12: JoinEdge = JoinEdge::new(
            JoinSet::new_singleton(1).unwrap(),
            JoinSet::new_singleton(2).unwrap(),
            equi_join(),
            JoinType::Inner,
            vec![(
                StableColumn {
                    relation_id: 1,
                    column_index: 0,
                    name: "id".into(),
                },
                StableColumn {
                    relation_id: 2,
                    column_index: 0,
                    name: "id".into(),
                },
            )],
        );
        let _ = graph.add_edge(edge12);

        let estimator: CardinalityEstimator = CardinalityEstimator::new(graph);

        // {0,1} → edge 0–1
        let s01: JoinSet = JoinSet::new_singleton(0)
            .unwrap()
            .union(&JoinSet::new_singleton(1).unwrap());
        assert_eq!(estimator.get_edges_contained_in_set(s01).len(), 1);

        // {0,1,2} → both edges
        let s012: JoinSet = JoinSet::from_iter([0, 1, 2]).unwrap();
        assert_eq!(estimator.get_edges_contained_in_set(s012).len(), 2);

        // {0,2} → none
        let s02: JoinSet = JoinSet::new_singleton(0)
            .unwrap()
            .union(&JoinSet::new_singleton(2).unwrap());
        assert_eq!(estimator.get_edges_contained_in_set(s02).len(), 0);
    }

    #[test]
    fn test_tdom_prefers_distinct_stats_over_missing_cols() -> Result<()> {
        use datafusion::logical_expr::JoinType;
        use datafusion::physical_expr::PhysicalExpr;
        use datafusion::physical_expr::expressions::{BinaryExpr, Column};

        let mut graph = QueryGraph::new();
        let schema: Arc<Schema> =
            Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, false)]));

        // R0 has distinct stats on join key (k): 10
        let plan0 = Arc::new(EmptyExec::new(schema.clone()));
        let mut stats0 = Statistics::new_unknown(&schema);
        stats0.column_statistics[0].distinct_count = Precision::Exact(10);
        graph.add_relation(RelationNode::new(plan0, 0, 1000.0, 1000.0, stats0));

        // R1 has no distinct stats on join key (k)
        let plan1 = Arc::new(EmptyExec::new(schema.clone()));
        let stats1 = Statistics::new_unknown(&schema);
        graph.add_relation(RelationNode::new(plan1, 1, 2000.0, 2000.0, stats1));

        // Edge R0.k = R1.k
        let l: Arc<dyn PhysicalExpr> = Arc::new(Column::new("k", 0));
        let r: Arc<dyn PhysicalExpr> = Arc::new(Column::new("k", 0));
        let filter = Arc::new(BinaryExpr::new(l, Operator::Eq, r)) as Arc<dyn PhysicalExpr>;
        let edge = JoinEdge::new(
            JoinSet::new_singleton(0)?,
            JoinSet::new_singleton(1)?,
            filter,
            JoinType::Inner,
            vec![(
                StableColumn {
                    relation_id: 0,
                    column_index: 0,
                    name: "k0".into(),
                },
                StableColumn {
                    relation_id: 1,
                    column_index: 0,
                    name: "k1".into(),
                },
            )],
        );
        graph.add_edge(edge)?;

        let estimator = CardinalityEstimator::new(graph);
        let s01 = JoinSet::from_iter([0, 1])?;
        let edges = estimator.get_edges_contained_in_set(s01);
        assert_eq!(edges.len(), 1);

        // TDom should be the known distinct-count (10), not inflated to a table cardinality.
        assert!((estimator.get_tdom_for_edge(edges[0]) - 10.0).abs() < 1e-9);
        Ok(())
    }

    #[test]
    fn test_tdom_cap_uses_base_cardinality_for_filtered_dimension() -> Result<()> {
        use datafusion::logical_expr::JoinType;
        use datafusion::physical_expr::PhysicalExpr;
        use datafusion::physical_expr::expressions::{BinaryExpr, Column};

        let mut graph = QueryGraph::new();
        let schema: Arc<Schema> =
            Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, false)]));

        // Simulate a filtered dimension table:
        // - base rows = 2,000,000
        // - post-filter rows = 400,000
        // - join-key distincts still reflect base-domain scale
        let mut dim_stats = Statistics::new_unknown(&schema);
        dim_stats.column_statistics[0].distinct_count = Precision::Exact(2_000_000);
        graph.add_relation(RelationNode::new(
            Arc::new(EmptyExec::new(schema.clone())),
            0,
            400_000.0,
            2_000_000.0,
            dim_stats,
        ));

        // Fact table with large cardinality.
        graph.add_relation(RelationNode::new(
            Arc::new(EmptyExec::new(schema.clone())),
            1,
            60_000_000.0,
            60_000_000.0,
            Statistics::new_unknown(&schema),
        ));

        let l: Arc<dyn PhysicalExpr> = Arc::new(Column::new("k", 0));
        let r: Arc<dyn PhysicalExpr> = Arc::new(Column::new("k", 0));
        let filter = Arc::new(BinaryExpr::new(l, Operator::Eq, r)) as Arc<dyn PhysicalExpr>;
        graph.add_edge(JoinEdge::new(
            JoinSet::new_singleton(0)?,
            JoinSet::new_singleton(1)?,
            filter,
            JoinType::Inner,
            vec![(
                StableColumn {
                    relation_id: 0,
                    column_index: 0,
                    name: "k0".into(),
                },
                StableColumn {
                    relation_id: 1,
                    column_index: 0,
                    name: "k1".into(),
                },
            )],
        ))?;

        let mut estimator = CardinalityEstimator::new(graph);
        let s01 = JoinSet::from_iter([0, 1])?;
        let edges = estimator.get_edges_contained_in_set(s01);
        assert_eq!(edges.len(), 1);

        // Cap by base cardinality (2M), not post-filter cardinality (400k).
        assert!((estimator.get_tdom_for_edge(edges[0]) - 2_000_000.0).abs() < 1e-9);

        // This preserves the dimension-side filtering benefit in join output estimation.
        let join_card = estimator.estimate_join_cardinality(
            JoinSet::new_singleton(0)?,
            JoinSet::new_singleton(1)?,
            400_000.0,
            60_000_000.0,
        );
        assert!((join_card - 12_000_000.0).abs() < 1e-6);

        Ok(())
    }

    #[test]
    fn test_tdom_fallback_uses_min_relation_cardinality() -> Result<()> {
        use datafusion::logical_expr::JoinType;
        use datafusion::physical_expr::PhysicalExpr;
        use datafusion::physical_expr::expressions::{BinaryExpr, Column};

        let mut graph = QueryGraph::new();
        let schema: Arc<Schema> =
            Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, false)]));

        // No distinct stats available for either side.
        let plan0 = Arc::new(EmptyExec::new(schema.clone()));
        graph.add_relation(RelationNode::new(
            plan0,
            0,
            1_500_000.0,
            1_500_000.0,
            Statistics::new_unknown(&schema),
        ));
        let plan1 = Arc::new(EmptyExec::new(schema.clone()));
        graph.add_relation(RelationNode::new(
            plan1,
            1,
            100_000.0,
            100_000.0,
            Statistics::new_unknown(&schema),
        ));

        // Edge R0.k = R1.k
        let l: Arc<dyn PhysicalExpr> = Arc::new(Column::new("k", 0));
        let r: Arc<dyn PhysicalExpr> = Arc::new(Column::new("k", 0));
        let filter = Arc::new(BinaryExpr::new(l, Operator::Eq, r)) as Arc<dyn PhysicalExpr>;
        let edge = JoinEdge::new(
            JoinSet::new_singleton(0)?,
            JoinSet::new_singleton(1)?,
            filter,
            JoinType::Inner,
            vec![(
                StableColumn {
                    relation_id: 0,
                    column_index: 0,
                    name: "k0".into(),
                },
                StableColumn {
                    relation_id: 1,
                    column_index: 0,
                    name: "k1".into(),
                },
            )],
        );
        graph.add_edge(edge)?;

        let estimator = CardinalityEstimator::new(graph);
        let s01 = JoinSet::from_iter([0, 1])?;
        let edges = estimator.get_edges_contained_in_set(s01);
        assert_eq!(edges.len(), 1);

        // With no stats, TDom should be bounded by the smaller relation (100k), not the larger.
        assert!((estimator.get_tdom_for_edge(edges[0]) - 100_000.0).abs() < 1e-9);
        Ok(())
    }

    #[test]
    fn test_tdom_for_multi_key_edge_uses_all_equivalence_sets() -> Result<()> {
        use datafusion::logical_expr::JoinType;
        use datafusion::physical_expr::PhysicalExpr;
        use datafusion::physical_expr::expressions::{BinaryExpr, Column};

        let mut graph = QueryGraph::new();
        let schema: Arc<Schema> = Arc::new(Schema::new(vec![
            Field::new("k1", DataType::Int32, false),
            Field::new("k2", DataType::Int32, false),
        ]));

        // Ensure edge-level cap doesn't hide the multiplication behavior.
        let huge_card = 1_000_000_000_000.0;

        // R0: k1 distinct=10, k2 distinct=100
        let plan0 = Arc::new(EmptyExec::new(schema.clone()));
        let mut stats0 = Statistics::new_unknown(&schema);
        stats0.column_statistics[0].distinct_count = Precision::Exact(10);
        stats0.column_statistics[1].distinct_count = Precision::Exact(100);
        graph.add_relation(RelationNode::new(plan0, 0, huge_card, huge_card, stats0));

        // R1: k1 distinct=20, k2 distinct=200
        let plan1 = Arc::new(EmptyExec::new(schema.clone()));
        let mut stats1 = Statistics::new_unknown(&schema);
        stats1.column_statistics[0].distinct_count = Precision::Exact(20);
        stats1.column_statistics[1].distinct_count = Precision::Exact(200);
        graph.add_relation(RelationNode::new(plan1, 1, huge_card, huge_card, stats1));

        // Edge: (R0.k1 = R1.k1) AND (R0.k2 = R1.k2)
        let k1_l: Arc<dyn PhysicalExpr> = Arc::new(Column::new("k1", 0));
        let k1_r: Arc<dyn PhysicalExpr> = Arc::new(Column::new("k1", 0));
        let k2_l: Arc<dyn PhysicalExpr> = Arc::new(Column::new("k2", 1));
        let k2_r: Arc<dyn PhysicalExpr> = Arc::new(Column::new("k2", 1));
        let eq1 = Arc::new(BinaryExpr::new(k1_l, Operator::Eq, k1_r)) as Arc<dyn PhysicalExpr>;
        let eq2 = Arc::new(BinaryExpr::new(k2_l, Operator::Eq, k2_r)) as Arc<dyn PhysicalExpr>;
        let filter = Arc::new(BinaryExpr::new(eq1, Operator::And, eq2)) as Arc<dyn PhysicalExpr>;

        graph.add_edge(JoinEdge::new(
            JoinSet::new_singleton(0)?,
            JoinSet::new_singleton(1)?,
            filter,
            JoinType::Inner,
            vec![
                (
                    StableColumn {
                        relation_id: 0,
                        column_index: 0,
                        name: "k1".into(),
                    },
                    StableColumn {
                        relation_id: 1,
                        column_index: 0,
                        name: "k1".into(),
                    },
                ),
                (
                    StableColumn {
                        relation_id: 0,
                        column_index: 1,
                        name: "k2".into(),
                    },
                    StableColumn {
                        relation_id: 1,
                        column_index: 1,
                        name: "k2".into(),
                    },
                ),
            ],
        ))?;

        let estimator = CardinalityEstimator::new(graph);
        let s01 = JoinSet::from_iter([0, 1])?;
        let edges = estimator.get_edges_contained_in_set(s01);
        assert_eq!(edges.len(), 1);

        // For each key, TDom uses the max distinct across the equivalence set: 20 and 200.
        // Multi-key TDom should combine them (product) and not accidentally use only one key.
        assert!((estimator.get_tdom_for_edge(edges[0]) - 4000.0).abs() < 1e-9);
        Ok(())
    }

    #[test]
    fn test_tdom_for_multi_key_edge_is_capped_by_min_relation_cardinality() -> Result<()> {
        use datafusion::logical_expr::JoinType;
        use datafusion::physical_expr::PhysicalExpr;
        use datafusion::physical_expr::expressions::{BinaryExpr, Column};

        let mut graph = QueryGraph::new();
        let schema: Arc<Schema> = Arc::new(Schema::new(vec![
            Field::new("k1", DataType::Int32, false),
            Field::new("k2", DataType::Int32, false),
        ]));

        // Min relation cardinality is small, so the composite-key domain must be capped.
        let small_card = 1000.0;
        let huge_card = 1_000_000_000_000.0;

        // R0: k1 distinct=100, k2 distinct=200
        let plan0 = Arc::new(EmptyExec::new(schema.clone()));
        let mut stats0 = Statistics::new_unknown(&schema);
        stats0.column_statistics[0].distinct_count = Precision::Exact(100);
        stats0.column_statistics[1].distinct_count = Precision::Exact(200);
        graph.add_relation(RelationNode::new(plan0, 0, small_card, small_card, stats0));

        // R1: k1 distinct=100, k2 distinct=200
        let plan1 = Arc::new(EmptyExec::new(schema.clone()));
        let mut stats1 = Statistics::new_unknown(&schema);
        stats1.column_statistics[0].distinct_count = Precision::Exact(100);
        stats1.column_statistics[1].distinct_count = Precision::Exact(200);
        graph.add_relation(RelationNode::new(plan1, 1, huge_card, huge_card, stats1));

        // Edge: (R0.k1 = R1.k1) AND (R0.k2 = R1.k2)
        let k1_l: Arc<dyn PhysicalExpr> = Arc::new(Column::new("k1", 0));
        let k1_r: Arc<dyn PhysicalExpr> = Arc::new(Column::new("k1", 0));
        let k2_l: Arc<dyn PhysicalExpr> = Arc::new(Column::new("k2", 1));
        let k2_r: Arc<dyn PhysicalExpr> = Arc::new(Column::new("k2", 1));
        let eq1 = Arc::new(BinaryExpr::new(k1_l, Operator::Eq, k1_r)) as Arc<dyn PhysicalExpr>;
        let eq2 = Arc::new(BinaryExpr::new(k2_l, Operator::Eq, k2_r)) as Arc<dyn PhysicalExpr>;
        let filter = Arc::new(BinaryExpr::new(eq1, Operator::And, eq2)) as Arc<dyn PhysicalExpr>;

        graph.add_edge(JoinEdge::new(
            JoinSet::new_singleton(0)?,
            JoinSet::new_singleton(1)?,
            filter,
            JoinType::Inner,
            vec![
                (
                    StableColumn {
                        relation_id: 0,
                        column_index: 0,
                        name: "k1".into(),
                    },
                    StableColumn {
                        relation_id: 1,
                        column_index: 0,
                        name: "k1".into(),
                    },
                ),
                (
                    StableColumn {
                        relation_id: 0,
                        column_index: 1,
                        name: "k2".into(),
                    },
                    StableColumn {
                        relation_id: 1,
                        column_index: 1,
                        name: "k2".into(),
                    },
                ),
            ],
        ))?;

        let estimator = CardinalityEstimator::new(graph);
        let s01 = JoinSet::from_iter([0, 1])?;
        let edges = estimator.get_edges_contained_in_set(s01);
        assert_eq!(edges.len(), 1);

        // Uncapped product would be 100 * 200 = 20000, but composite-key domain cannot exceed
        // the smaller input (R0 has 1000 rows).
        assert!((estimator.get_tdom_for_edge(edges[0]) - 1000.0).abs() < 1e-9);
        Ok(())
    }

    #[test]
    fn test_tdom_uses_interval_and_boolean_domain_upper_bounds_when_ndv_absent() -> Result<()> {
        let mut graph = QueryGraph::new();
        let schema = Arc::new(Schema::new(vec![
            Field::new("year", DataType::Int32, false),
            Field::new("date_sk", DataType::Int32, false),
            Field::new("flag", DataType::Boolean, false),
        ]));

        // R0 (`date_dim`-like): 73,049 rows, year in [1900, 2100] (201 values), date_sk in [1, 73049].
        let mut stats0 = Statistics::new_unknown(&schema);
        stats0.column_statistics[0].min_value = Precision::Exact(ScalarValue::Int32(Some(1900)));
        stats0.column_statistics[0].max_value = Precision::Exact(ScalarValue::Int32(Some(2100)));
        stats0.column_statistics[1].min_value = Precision::Exact(ScalarValue::Int32(Some(1)));
        stats0.column_statistics[1].max_value = Precision::Exact(ScalarValue::Int32(Some(73_049)));
        graph.add_relation(RelationNode::new(
            Arc::new(EmptyExec::new(schema.clone())),
            0,
            73_049.0,
            73_049.0,
            stats0,
        ));

        // R1 (`web_sales`-like): 720M rows, year in [1998, 2002] (5 values), date_sk in [10001, 11827] (1,827 values).
        let mut stats1 = Statistics::new_unknown(&schema);
        stats1.column_statistics[0].min_value = Precision::Exact(ScalarValue::Int32(Some(1998)));
        stats1.column_statistics[0].max_value = Precision::Exact(ScalarValue::Int32(Some(2002)));
        stats1.column_statistics[1].min_value = Precision::Exact(ScalarValue::Int32(Some(10_001)));
        stats1.column_statistics[1].max_value = Precision::Exact(ScalarValue::Int32(Some(11_827)));
        graph.add_relation(RelationNode::new(
            Arc::new(EmptyExec::new(schema.clone())),
            1,
            720_000_000.0,
            720_000_000.0,
            stats1,
        ));

        for col_idx in 0..3 {
            let eq = Arc::new(BinaryExpr::new(
                Arc::new(Column::new("c", col_idx)),
                Operator::Eq,
                Arc::new(Column::new("c", col_idx)),
            )) as Arc<dyn PhysicalExpr>;
            graph.add_edge(JoinEdge::new(
                JoinSet::new_singleton(0)?,
                JoinSet::new_singleton(1)?,
                eq,
                JoinType::Inner,
                vec![(
                    StableColumn {
                        relation_id: 0,
                        column_index: col_idx,
                        name: format!("R0.C{col_idx}"),
                    },
                    StableColumn {
                        relation_id: 1,
                        column_index: col_idx,
                        name: format!("R1.C{col_idx}"),
                    },
                )],
            ))?;
        }

        let estimator = CardinalityEstimator::new(graph);
        // `year`: superset domain max(201, 5) = 201 (not inflated to 73,049).
        assert!((estimator.get_tdom_for_edge(&estimator.graph.edges[0]) - 201.0).abs() < 1e-9);
        // `date_sk`: superset domain max(73_049, 1_827) = 73_049 (preserves full dimension domain).
        assert!((estimator.get_tdom_for_edge(&estimator.graph.edges[1]) - 73_049.0).abs() < 1e-9);
        // `flag` (`Boolean`): bounded by 2.
        assert!((estimator.get_tdom_for_edge(&estimator.graph.edges[2]) - 2.0).abs() < 1e-9);
        Ok(())
    }

    #[test]
    fn test_cyclic_triangle_without_ndv_stats_does_not_collapse_cardinality() -> Result<()> {
        // Model TPC-DS Q85's `{wr, cd1, cd2}` triangle without NDV stats:
        // - R0 (`wr`): 216,000,000 rows
        // - R1 (`cd1`): init 384,160, base 1,920,800
        // - R2 (`cd2`): init 1,920,800, base 1,920,800
        let mut graph = QueryGraph::new();
        let wr_schema = Arc::new(Schema::new(vec![
            Field::new("cd1_sk", DataType::Int32, true),
            Field::new("cd2_sk", DataType::Int32, true),
        ]));
        let cd_schema = Arc::new(Schema::new(vec![
            Field::new("cd_sk", DataType::Int32, false),
            Field::new("ms", DataType::Utf8View, true),
            Field::new("es", DataType::Utf8View, true),
        ]));

        graph.add_relation(RelationNode::new(
            Arc::new(EmptyExec::new(wr_schema.clone())),
            0,
            216_000_000.0,
            216_000_000.0,
            Statistics::new_unknown(&wr_schema),
        ));
        graph.add_relation(RelationNode::new(
            Arc::new(EmptyExec::new(cd_schema.clone())),
            1,
            384_160.0,
            1_920_800.0,
            Statistics::new_unknown(&cd_schema),
        ));
        graph.add_relation(RelationNode::new(
            Arc::new(EmptyExec::new(cd_schema.clone())),
            2,
            1_920_800.0,
            1_920_800.0,
            Statistics::new_unknown(&cd_schema),
        ));

        let dummy_eq = || -> Arc<dyn PhysicalExpr> {
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("a", 0)),
                Operator::Eq,
                Arc::new(Column::new("b", 0)),
            ))
        };

        // Edge 0: wr.cd1_sk = cd1.cd_sk
        graph.add_edge(JoinEdge::new(
            JoinSet::new_singleton(0)?,
            JoinSet::new_singleton(1)?,
            dummy_eq(),
            JoinType::Inner,
            vec![(
                StableColumn {
                    relation_id: 0,
                    column_index: 0,
                    name: "R0.C0".into(),
                },
                StableColumn {
                    relation_id: 1,
                    column_index: 0,
                    name: "R1.C0".into(),
                },
            )],
        ))?;
        // Edge 1: wr.cd2_sk = cd2.cd_sk
        graph.add_edge(JoinEdge::new(
            JoinSet::new_singleton(0)?,
            JoinSet::new_singleton(2)?,
            dummy_eq(),
            JoinType::Inner,
            vec![(
                StableColumn {
                    relation_id: 0,
                    column_index: 1,
                    name: "R0.C1".into(),
                },
                StableColumn {
                    relation_id: 2,
                    column_index: 0,
                    name: "R2.C0".into(),
                },
            )],
        ))?;
        // Edge 2: cd1.(ms, es) = cd2.(ms, es)
        graph.add_edge(JoinEdge::new(
            JoinSet::new_singleton(1)?,
            JoinSet::new_singleton(2)?,
            Arc::new(BinaryExpr::new(dummy_eq(), Operator::And, dummy_eq())),
            JoinType::Inner,
            vec![
                (
                    StableColumn {
                        relation_id: 1,
                        column_index: 1,
                        name: "R1.C1".into(),
                    },
                    StableColumn {
                        relation_id: 2,
                        column_index: 1,
                        name: "R2.C1".into(),
                    },
                ),
                (
                    StableColumn {
                        relation_id: 1,
                        column_index: 2,
                        name: "R1.C2".into(),
                    },
                    StableColumn {
                        relation_id: 2,
                        column_index: 2,
                        name: "R2.C2".into(),
                    },
                ),
            ],
        ))?;

        let mut estimator = CardinalityEstimator::new(graph);
        let all = JoinSet::from_iter([0, 1, 2])?;
        let set_card = estimator.estimate_cardinality(all)?;

        // Order A: (wr ⋈ cd1) ⋈ cd2
        let wr_cd1 = estimator.estimate_join_cardinality(
            JoinSet::new_singleton(0)?,
            JoinSet::new_singleton(1)?,
            216_000_000.0,
            384_160.0,
        );
        let via_wr_cd1 = estimator.estimate_join_cardinality(
            JoinSet::from_iter([0, 1])?,
            JoinSet::new_singleton(2)?,
            wr_cd1,
            1_920_800.0,
        );

        // Order B: (cd1 ⋈ cd2) ⋈ wr
        let cd1_cd2 = estimator.estimate_join_cardinality(
            JoinSet::new_singleton(1)?,
            JoinSet::new_singleton(2)?,
            384_160.0,
            1_920_800.0,
        );
        let via_cd1_cd2 = estimator.estimate_join_cardinality(
            JoinSet::from_iter([1, 2])?,
            JoinSet::new_singleton(0)?,
            cd1_cd2,
            216_000_000.0,
        );

        // Must NOT collapse to 22.5 rows; should be 4,320,000 across all paths.
        assert!((set_card - 4_320_000.0).abs() < 1e-3, "set_card={set_card}");
        assert!(
            (via_wr_cd1 - 4_320_000.0).abs() < 1e-3,
            "via_wr_cd1={via_wr_cd1}"
        );
        assert!(
            (via_cd1_cd2 - 4_320_000.0).abs() < 1e-3,
            "via_cd1_cd2={via_cd1_cd2}"
        );
        Ok(())
    }

    #[test]
    fn test_transitive_cycle_edges_on_same_equiv_set_do_not_double_count() -> Result<()> {
        let mut graph = QueryGraph::new();
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, false)]));
        for id in 0..3 {
            let mut stats = Statistics::new_unknown(&schema);
            stats.column_statistics[0].distinct_count = Precision::Exact(100);
            graph.add_relation(RelationNode::new(
                Arc::new(EmptyExec::new(schema.clone())),
                id,
                1_000.0,
                1_000.0,
                stats,
            ));
        }
        let dummy_eq = || -> Arc<dyn PhysicalExpr> {
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("k", 0)),
                Operator::Eq,
                Arc::new(Column::new("k", 0)),
            ))
        };
        for (l, r) in [(0, 1), (1, 2), (0, 2)] {
            graph.add_edge(JoinEdge::new(
                JoinSet::new_singleton(l)?,
                JoinSet::new_singleton(r)?,
                dummy_eq(),
                JoinType::Inner,
                vec![(
                    StableColumn {
                        relation_id: l,
                        column_index: 0,
                        name: format!("R{l}.C0"),
                    },
                    StableColumn {
                        relation_id: r,
                        column_index: 0,
                        name: format!("R{r}.C0"),
                    },
                )],
            ))?;
        }

        let mut estimator = CardinalityEstimator::new(graph);
        let r01 = estimator.estimate_join_cardinality(
            JoinSet::new_singleton(0)?,
            JoinSet::new_singleton(1)?,
            1_000.0,
            1_000.0,
        );
        assert!((r01 - 10_000.0).abs() < 1e-6);

        // Joining {0, 1} with {2} via both (1=2) and (0=2) should divide by 100 once (-> 100,000),
        // not twice (-> 1,000).
        let r012 = estimator.estimate_join_cardinality(
            JoinSet::from_iter([0, 1])?,
            JoinSet::new_singleton(2)?,
            r01,
            1_000.0,
        );
        let set_012 = estimator.estimate_cardinality(JoinSet::from_iter([0, 1, 2])?)?;
        assert!((r012 - 100_000.0).abs() < 1e-6, "r012={r012}");
        assert!((set_012 - 100_000.0).abs() < 1e-6, "set_012={set_012}");
        Ok(())
    }

    #[test]
    fn test_non_enforced_child_equalities_in_same_equiv_set_are_not_skipped() -> Result<()> {
        // A.id = B.id (edge 0), A.k = C.k (edge 1), B.k = C.k (edge 2).
        // Even though {A.k, B.k, C.k} share one global EquivalenceSet, joining {A, B} (which only
        // enforced A.id = B.id) with {C} must still enforce BOTH A.k = C.k and B.k = C.k.
        let mut graph = QueryGraph::new();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("k", DataType::Int32, false),
        ]));
        for id in 0..3 {
            let mut stats = Statistics::new_unknown(&schema);
            stats.column_statistics[0].distinct_count = Precision::Exact(10);
            stats.column_statistics[1].distinct_count = Precision::Exact(10);
            graph.add_relation(RelationNode::new(
                Arc::new(EmptyExec::new(schema.clone())),
                id,
                100.0,
                100.0,
                stats,
            ));
        }
        let dummy_eq = || -> Arc<dyn PhysicalExpr> {
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("c", 0)),
                Operator::Eq,
                Arc::new(Column::new("c", 0)),
            ))
        };
        let sc = |rel: usize, col: usize| StableColumn {
            relation_id: rel,
            column_index: col,
            name: format!("R{rel}.C{col}"),
        };
        // Edge 0: A.id = B.id
        graph.add_edge(JoinEdge::new(
            JoinSet::new_singleton(0)?,
            JoinSet::new_singleton(1)?,
            dummy_eq(),
            JoinType::Inner,
            vec![(sc(0, 0), sc(1, 0))],
        ))?;
        // Edge 1: A.k = C.k
        graph.add_edge(JoinEdge::new(
            JoinSet::new_singleton(0)?,
            JoinSet::new_singleton(2)?,
            dummy_eq(),
            JoinType::Inner,
            vec![(sc(0, 1), sc(2, 1))],
        ))?;
        // Edge 2: B.k = C.k
        graph.add_edge(JoinEdge::new(
            JoinSet::new_singleton(1)?,
            JoinSet::new_singleton(2)?,
            dummy_eq(),
            JoinType::Inner,
            vec![(sc(1, 1), sc(2, 1))],
        ))?;

        let mut estimator = CardinalityEstimator::new(graph);
        let ab = estimator.estimate_join_cardinality(
            JoinSet::new_singleton(0)?,
            JoinSet::new_singleton(1)?,
            100.0,
            100.0,
        );
        assert!((ab - 1_000.0).abs() < 1e-6, "ab={ab}");

        let abc = estimator.estimate_join_cardinality(
            JoinSet::from_iter([0, 1])?,
            JoinSet::new_singleton(2)?,
            ab,
            100.0,
        );
        let set_abc = estimator.estimate_cardinality(JoinSet::from_iter([0, 1, 2])?)?;
        assert!((abc - 1_000.0).abs() < 1e-6, "abc={abc}");
        assert!((set_abc - 1_000.0).abs() < 1e-6, "set_abc={set_abc}");
        Ok(())
    }

    #[test]
    fn test_unequal_domain_cyclic_triangle_is_join_order_invariant() -> Result<()> {
        // Three 1,000-row relations with absent distinct counts and range-derived domains:
        // AB = 10, AC = 1,000, BC = 1,000 on independent columns.
        let mut graph = QueryGraph::new();
        let schema = Arc::new(Schema::new(vec![
            Field::new("k_ab", DataType::Int32, false),
            Field::new("k_ac", DataType::Int32, false),
            Field::new("k_bc", DataType::Int32, false),
        ]));
        for id in 0..3 {
            let mut stats = Statistics::new_unknown(&schema);
            stats.column_statistics[0].min_value = Precision::Exact(ScalarValue::Int32(Some(1)));
            stats.column_statistics[0].max_value = Precision::Exact(ScalarValue::Int32(Some(10)));
            stats.column_statistics[1].min_value = Precision::Exact(ScalarValue::Int32(Some(1)));
            stats.column_statistics[1].max_value =
                Precision::Exact(ScalarValue::Int32(Some(1_000)));
            stats.column_statistics[2].min_value = Precision::Exact(ScalarValue::Int32(Some(1)));
            stats.column_statistics[2].max_value =
                Precision::Exact(ScalarValue::Int32(Some(1_000)));
            graph.add_relation(RelationNode::new(
                Arc::new(EmptyExec::new(schema.clone())),
                id,
                1_000.0,
                1_000.0,
                stats,
            ));
        }
        let dummy_eq = || -> Arc<dyn PhysicalExpr> {
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("c", 0)),
                Operator::Eq,
                Arc::new(Column::new("c", 0)),
            ))
        };
        let sc = |rel: usize, col: usize| StableColumn {
            relation_id: rel,
            column_index: col,
            name: format!("R{rel}.C{col}"),
        };
        // Edge 0: A.k_ab = B.k_ab (TDom = 10)
        graph.add_edge(JoinEdge::new(
            JoinSet::new_singleton(0)?,
            JoinSet::new_singleton(1)?,
            dummy_eq(),
            JoinType::Inner,
            vec![(sc(0, 0), sc(1, 0))],
        ))?;
        // Edge 1: A.k_ac = C.k_ac (TDom = 1,000)
        graph.add_edge(JoinEdge::new(
            JoinSet::new_singleton(0)?,
            JoinSet::new_singleton(2)?,
            dummy_eq(),
            JoinType::Inner,
            vec![(sc(0, 1), sc(2, 1))],
        ))?;
        // Edge 2: B.k_bc = C.k_bc (TDom = 1,000)
        graph.add_edge(JoinEdge::new(
            JoinSet::new_singleton(1)?,
            JoinSet::new_singleton(2)?,
            dummy_eq(),
            JoinType::Inner,
            vec![(sc(1, 2), sc(2, 2))],
        ))?;

        let mut estimator = CardinalityEstimator::new(graph);
        let set_abc = estimator.estimate_cardinality(JoinSet::from_iter([0, 1, 2])?)?;

        let ab = estimator.estimate_join_cardinality(
            JoinSet::new_singleton(0)?,
            JoinSet::new_singleton(1)?,
            1_000.0,
            1_000.0,
        );
        let via_ab = estimator.estimate_join_cardinality(
            JoinSet::from_iter([0, 1])?,
            JoinSet::new_singleton(2)?,
            ab,
            1_000.0,
        );

        let ac = estimator.estimate_join_cardinality(
            JoinSet::new_singleton(0)?,
            JoinSet::new_singleton(2)?,
            1_000.0,
            1_000.0,
        );
        let via_ac = estimator.estimate_join_cardinality(
            JoinSet::from_iter([0, 2])?,
            JoinSet::new_singleton(1)?,
            ac,
            1_000.0,
        );

        assert!((set_abc - 100.0).abs() < 1e-6, "set_abc={set_abc}");
        assert!((via_ab - 100.0).abs() < 1e-6, "via_ab={via_ab}");
        assert!((via_ac - 100.0).abs() < 1e-6, "via_ac={via_ac}");
        Ok(())
    }

    #[test]
    fn test_mixed_known_and_unknown_triangle_never_exceeds_cross_product() -> Result<()> {
        // Three 1,000,000-row relations:
        // - AB has absent distinct stats => TDom = 1,000,000 (unknown)
        // - AC and BC have Exact(10) distinct stats => TDom = 10 (known)
        // Maximum-TDom Kruskal ordering must keep AB in the spanning tree of {A, B, C} so
        // D({A, B, C}) >= D({A, B}) * D({C}) and joining {A, B} with {C} never exceeds the
        // cross product `ab * 1_000_000`.
        let mut graph = QueryGraph::new();
        let schema = Arc::new(Schema::new(vec![
            Field::new("k_ab", DataType::Int32, false),
            Field::new("k_ac", DataType::Int32, false),
            Field::new("k_bc", DataType::Int32, false),
        ]));
        for id in 0..3 {
            let mut stats = Statistics::new_unknown(&schema);
            stats.column_statistics[1].distinct_count = Precision::Exact(10);
            stats.column_statistics[2].distinct_count = Precision::Exact(10);
            graph.add_relation(RelationNode::new(
                Arc::new(EmptyExec::new(schema.clone())),
                id,
                1_000_000.0,
                1_000_000.0,
                stats,
            ));
        }
        let dummy_eq = || -> Arc<dyn PhysicalExpr> {
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("c", 0)),
                Operator::Eq,
                Arc::new(Column::new("c", 0)),
            ))
        };
        let sc = |rel: usize, col: usize| StableColumn {
            relation_id: rel,
            column_index: col,
            name: format!("R{rel}.C{col}"),
        };
        graph.add_edge(JoinEdge::new(
            JoinSet::new_singleton(0)?,
            JoinSet::new_singleton(1)?,
            dummy_eq(),
            JoinType::Inner,
            vec![(sc(0, 0), sc(1, 0))],
        ))?;
        graph.add_edge(JoinEdge::new(
            JoinSet::new_singleton(0)?,
            JoinSet::new_singleton(2)?,
            dummy_eq(),
            JoinType::Inner,
            vec![(sc(0, 1), sc(2, 1))],
        ))?;
        graph.add_edge(JoinEdge::new(
            JoinSet::new_singleton(1)?,
            JoinSet::new_singleton(2)?,
            dummy_eq(),
            JoinType::Inner,
            vec![(sc(1, 2), sc(2, 2))],
        ))?;

        let mut estimator = CardinalityEstimator::new(graph);
        let set_abc = estimator.estimate_cardinality(JoinSet::from_iter([0, 1, 2])?)?;

        let ab = estimator.estimate_join_cardinality(
            JoinSet::new_singleton(0)?,
            JoinSet::new_singleton(1)?,
            1_000_000.0,
            1_000_000.0,
        );
        let via_ab = estimator.estimate_join_cardinality(
            JoinSet::from_iter([0, 1])?,
            JoinSet::new_singleton(2)?,
            ab,
            1_000_000.0,
        );
        let ac = estimator.estimate_join_cardinality(
            JoinSet::new_singleton(0)?,
            JoinSet::new_singleton(2)?,
            1_000_000.0,
            1_000_000.0,
        );
        let via_ac = estimator.estimate_join_cardinality(
            JoinSet::from_iter([0, 2])?,
            JoinSet::new_singleton(1)?,
            ac,
            1_000_000.0,
        );

        assert!(
            via_ab <= ab * 1_000_000.0,
            "via_ab={via_ab} exceeded cross product {}",
            ab * 1_000_000.0
        );
        // Expected: (10^6)^3 / (1_000_000 * 10 * 10) = 10_000_000_000 across all join orders.
        let expected = 10_000_000_000.0;
        assert!(
            (set_abc - expected).abs() < 1e-2,
            "set_abc={set_abc}, expected={expected}"
        );
        assert!(
            (via_ab - expected).abs() < 1e-2,
            "via_ab={via_ab}, expected={expected}"
        );
        assert!(
            (via_ac - expected).abs() < 1e-2,
            "via_ac={via_ac}, expected={expected}"
        );
        Ok(())
    }

    #[test]
    fn test_column_domain_upper_bound_rejects_mismatched_schema_or_scalar_type() {
        let out_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let two_col_schema = Arc::new(Schema::new(vec![
            Field::new("year", DataType::Int32, false),
            Field::new("id", DataType::Int32, false),
        ]));

        // Mismatched column_statistics length (2 stats for a 1-column schema) must return None.
        let mut unmapped_stats = Statistics::new_unknown(&two_col_schema);
        unmapped_stats.column_statistics[0].min_value =
            Precision::Exact(ScalarValue::Int32(Some(1900)));
        unmapped_stats.column_statistics[0].max_value =
            Precision::Exact(ScalarValue::Int32(Some(2100)));
        let rel_len_mismatch = RelationNode::new(
            Arc::new(EmptyExec::new(out_schema.clone())),
            0,
            1_000_000.0,
            1_000_000.0,
            unmapped_stats,
        );
        assert_eq!(
            CardinalityEstimator::column_domain_upper_bound(&rel_len_mismatch, 0),
            None
        );

        // Mismatched ScalarValue DataType (Int64 bounds for an Int32 field) must return None.
        let mut wrong_type_stats = Statistics::new_unknown(&out_schema);
        wrong_type_stats.column_statistics[0].min_value =
            Precision::Exact(ScalarValue::Int64(Some(1)));
        wrong_type_stats.column_statistics[0].max_value =
            Precision::Exact(ScalarValue::Int64(Some(10)));
        let rel_type_mismatch = RelationNode::new(
            Arc::new(EmptyExec::new(out_schema)),
            1,
            1_000_000.0,
            1_000_000.0,
            wrong_type_stats,
        );
        assert_eq!(
            CardinalityEstimator::column_domain_upper_bound(&rel_type_mismatch, 0),
            None
        );
    }

    #[test]
    fn test_multi_column_hub_and_clique_preserves_equality_multiplicity() -> Result<()> {
        // Test both uncapped (`ndv = 10`) and composite-key-capped (`ndv = 500`, where `500^3` is
        // capped at `1,000` rows per relation) domains on five 1,000-row relations:
        // - R0..R3 form a 4-clique using dedicated columns per neighbor (6 independent equalities).
        // - Hub R4 has key column `k` and joins each R_i via all 3 of R_i's columns equated to `k`.
        for (ndv, expected_d_clique, expected_d_all, expected_all_card) in [
            (
                10_usize,
                1_000_000.0_f64,
                1_000_000_000_000.0_f64,
                1_000.0_f64,
            ),
            (
                500_usize,
                500.0_f64.powi(6),
                500.0_f64.powi(7) * 1_000.0_f64.powi(2),
                1_000.0_f64.powi(5) / (500.0_f64.powi(7) * 1_000.0_f64.powi(2)),
            ),
        ] {
            let mut graph = QueryGraph::new();
            let clique_schema = Arc::new(Schema::new(vec![
                Field::new("c0", DataType::Int32, false),
                Field::new("c1", DataType::Int32, false),
                Field::new("c2", DataType::Int32, false),
            ]));
            for id in 0..4 {
                let mut stats = Statistics::new_unknown(&clique_schema);
                for col in &mut stats.column_statistics {
                    col.distinct_count = Precision::Exact(ndv);
                }
                graph.add_relation(RelationNode::new(
                    Arc::new(EmptyExec::new(clique_schema.clone())),
                    id,
                    1_000.0,
                    1_000.0,
                    stats,
                ));
            }

            let hub_schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, false)]));
            let mut hub_stats = Statistics::new_unknown(&hub_schema);
            hub_stats.column_statistics[0].distinct_count = Precision::Exact(ndv);
            graph.add_relation(RelationNode::new(
                Arc::new(EmptyExec::new(hub_schema.clone())),
                4,
                1_000.0,
                1_000.0,
                hub_stats,
            ));

            let dummy_eq = || -> Arc<dyn PhysicalExpr> {
                Arc::new(BinaryExpr::new(
                    Arc::new(Column::new("a", 0)),
                    Operator::Eq,
                    Arc::new(Column::new("b", 0)),
                ))
            };
            let sc = |rel: usize, col: usize| StableColumn {
                relation_id: rel,
                column_index: col,
                name: format!("R{rel}.C{col}"),
            };

            let clique_edges = [
                (0, 0, 1, 0),
                (0, 1, 2, 0),
                (0, 2, 3, 0),
                (1, 1, 2, 1),
                (1, 2, 3, 1),
                (2, 2, 3, 2),
            ];
            for (l, lc, r, rc) in clique_edges {
                graph.add_edge(JoinEdge::new(
                    JoinSet::new_singleton(l)?,
                    JoinSet::new_singleton(r)?,
                    dummy_eq(),
                    JoinType::Inner,
                    vec![(sc(l, lc), sc(r, rc))],
                ))?;
            }

            let three_eq: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
                Arc::new(BinaryExpr::new(dummy_eq(), Operator::And, dummy_eq())),
                Operator::And,
                dummy_eq(),
            ));
            for rel in 0..4 {
                graph.add_edge(JoinEdge::new(
                    JoinSet::new_singleton(rel)?,
                    JoinSet::new_singleton(4)?,
                    Arc::clone(&three_eq),
                    JoinType::Inner,
                    vec![
                        (sc(rel, 0), sc(4, 0)),
                        (sc(rel, 1), sc(4, 0)),
                        (sc(rel, 2), sc(4, 0)),
                    ],
                ))?;
            }

            let mut estimator = CardinalityEstimator::new(graph);
            let clique = JoinSet::from_iter([0, 1, 2, 3])?;
            let all = JoinSet::from_iter([0, 1, 2, 3, 4])?;

            let d_clique = estimator.get_or_compute_reduction_factor(clique);
            let d_all = estimator.get_or_compute_reduction_factor(all);
            assert!(
                d_all >= d_clique,
                "ndv={ndv}: d_all={d_all} must not shrink below d_clique={d_clique}"
            );
            assert!(
                (d_clique - expected_d_clique).abs() <= expected_d_clique * 1e-12,
                "ndv={ndv}: d_clique={d_clique}, expected={expected_d_clique}"
            );
            assert!(
                (d_all - expected_d_all).abs() <= expected_d_all * 1e-12,
                "ndv={ndv}: d_all={d_all}, expected={expected_d_all}"
            );

            let clique_card = estimator.estimate_cardinality(clique)?;
            let set_all_card = estimator.estimate_cardinality(all)?;
            let clique_first = estimator.estimate_join_cardinality(
                clique,
                JoinSet::new_singleton(4)?,
                clique_card,
                1_000.0,
            );
            assert!(
                clique_first <= clique_card * 1_000.0,
                "ndv={ndv}: clique_first={clique_first} exceeded cross product {}",
                clique_card * 1_000.0
            );

            let h0 = estimator.estimate_join_cardinality(
                JoinSet::new_singleton(4)?,
                JoinSet::new_singleton(0)?,
                1_000.0,
                1_000.0,
            );
            let h01 = estimator.estimate_join_cardinality(
                JoinSet::from_iter([4, 0])?,
                JoinSet::new_singleton(1)?,
                h0,
                1_000.0,
            );
            let h012 = estimator.estimate_join_cardinality(
                JoinSet::from_iter([4, 0, 1])?,
                JoinSet::new_singleton(2)?,
                h01,
                1_000.0,
            );
            let hub_first = estimator.estimate_join_cardinality(
                JoinSet::from_iter([4, 0, 1, 2])?,
                JoinSet::new_singleton(3)?,
                h012,
                1_000.0,
            );

            let tol = expected_all_card * 1e-12;
            assert!(
                (set_all_card - expected_all_card).abs() <= tol,
                "ndv={ndv}: set_all_card={set_all_card}, expected={expected_all_card}"
            );
            assert!(
                (clique_first - expected_all_card).abs() <= tol,
                "ndv={ndv}: clique_first={clique_first}, expected={expected_all_card}"
            );
            assert!(
                (hub_first - expected_all_card).abs() <= tol,
                "ndv={ndv}: hub_first={hub_first}, expected={expected_all_card}"
            );
        }
        Ok(())
    }

    #[test]
    fn test_composite_unknown_stats_bridge_in_triangle_preserves_monotonicity() -> Result<()> {
        // Three 1e9-row relations without distinct-count statistics:
        // - AB has 3 independent keys (combined domain capped at 1e9; per-union 1000).
        // - AC and BC each have 1 independent range-bounded key with domain 2000.
        // AB (`order_tdom = 1e9`) must remain in the spanning forest of ABC so D(ABC) = 2e13 >=
        // D(AB) = 1e9, keeping split selectivity <= 1.0 and preserving join-order invariance.
        let mut graph = QueryGraph::new();
        let schema = Arc::new(Schema::new(vec![
            Field::new("k0", DataType::Int32, false),
            Field::new("k1", DataType::Int32, false),
            Field::new("k2", DataType::Int32, false),
            Field::new("r_ac", DataType::Int32, false),
            Field::new("r_bc", DataType::Int32, false),
        ]));
        for id in 0..3 {
            let mut stats = Statistics::new_unknown(&schema);
            stats.column_statistics[3].min_value = Precision::Exact(ScalarValue::Int32(Some(1)));
            stats.column_statistics[3].max_value =
                Precision::Exact(ScalarValue::Int32(Some(2_000)));
            stats.column_statistics[4].min_value = Precision::Exact(ScalarValue::Int32(Some(1)));
            stats.column_statistics[4].max_value =
                Precision::Exact(ScalarValue::Int32(Some(2_000)));
            graph.add_relation(RelationNode::new(
                Arc::new(EmptyExec::new(schema.clone())),
                id,
                1_000_000_000.0,
                1_000_000_000.0,
                stats,
            ));
        }

        let dummy_eq = || -> Arc<dyn PhysicalExpr> {
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("a", 0)),
                Operator::Eq,
                Arc::new(Column::new("b", 0)),
            ))
        };
        let sc = |rel: usize, col: usize| StableColumn {
            relation_id: rel,
            column_index: col,
            name: format!("R{rel}.C{col}"),
        };
        let three_eq: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(BinaryExpr::new(dummy_eq(), Operator::And, dummy_eq())),
            Operator::And,
            dummy_eq(),
        ));

        // Edge 0 (AB): 3 independent keys, combined TDom capped at 1e9.
        graph.add_edge(JoinEdge::new(
            JoinSet::new_singleton(0)?,
            JoinSet::new_singleton(1)?,
            three_eq,
            JoinType::Inner,
            vec![
                (sc(0, 0), sc(1, 0)),
                (sc(0, 1), sc(1, 1)),
                (sc(0, 2), sc(1, 2)),
            ],
        ))?;
        // Edge 1 (AC): 1 range-bounded key with domain 2000.
        graph.add_edge(JoinEdge::new(
            JoinSet::new_singleton(0)?,
            JoinSet::new_singleton(2)?,
            dummy_eq(),
            JoinType::Inner,
            vec![(sc(0, 3), sc(2, 3))],
        ))?;
        // Edge 2 (BC): 1 range-bounded key with domain 2000.
        graph.add_edge(JoinEdge::new(
            JoinSet::new_singleton(1)?,
            JoinSet::new_singleton(2)?,
            dummy_eq(),
            JoinType::Inner,
            vec![(sc(1, 4), sc(2, 4))],
        ))?;

        let mut estimator = CardinalityEstimator::new(graph);
        let ab_set = JoinSet::from_iter([0, 1])?;
        let abc_set = JoinSet::from_iter([0, 1, 2])?;

        let d_ab = estimator.get_or_compute_reduction_factor(ab_set);
        let d_abc = estimator.get_or_compute_reduction_factor(abc_set);
        assert!(d_abc >= d_ab, "d_abc={d_abc} must be >= d_ab={d_ab}");
        assert!((d_ab - 1e9).abs() < 1e-3, "d_ab={d_ab}");
        assert!((d_abc - 2e13).abs() < 1.0, "d_abc={d_abc}");

        let ab_card = estimator.estimate_cardinality(ab_set)?;
        let ac_card = estimator.estimate_cardinality(JoinSet::from_iter([0, 2])?)?;
        let set_abc = estimator.estimate_cardinality(abc_set)?;
        let via_ab =
            estimator.estimate_join_cardinality(ab_set, JoinSet::new_singleton(2)?, ab_card, 1e9);
        let via_ac = estimator.estimate_join_cardinality(
            JoinSet::from_iter([0, 2])?,
            JoinSet::new_singleton(1)?,
            ac_card,
            1e9,
        );

        assert!(
            via_ab <= ab_card * 1e9,
            "via_ab={via_ab} exceeded child cross product {}",
            ab_card * 1e9
        );
        let expected = 5e13;
        assert!((set_abc - expected).abs() <= expected * 1e-12);
        assert!((via_ab - expected).abs() <= expected * 1e-12);
        assert!((via_ac - expected).abs() <= expected * 1e-12);
        Ok(())
    }

    #[test]
    fn test_range_derived_domain_of_one_preserves_cross_product() -> Result<()> {
        // Two 1,000,000-row relations whose join columns both have exact min = max = 7 and absent
        // NDV stats: the join matches every pair of rows (10^12), not 10^11 from a heuristic 0.1
        // selectivity fallback.
        let mut graph = QueryGraph::new();
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, false)]));
        for id in 0..2 {
            let mut stats = Statistics::new_unknown(&schema);
            stats.column_statistics[0].min_value = Precision::Exact(ScalarValue::Int32(Some(7)));
            stats.column_statistics[0].max_value = Precision::Exact(ScalarValue::Int32(Some(7)));
            graph.add_relation(RelationNode::new(
                Arc::new(EmptyExec::new(schema.clone())),
                id,
                1_000_000.0,
                1_000_000.0,
                stats,
            ));
        }
        let eq: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("k", 0)),
            Operator::Eq,
            Arc::new(Column::new("k", 0)),
        ));
        graph.add_edge(JoinEdge::new(
            JoinSet::new_singleton(0)?,
            JoinSet::new_singleton(1)?,
            eq,
            JoinType::Inner,
            vec![(
                StableColumn {
                    relation_id: 0,
                    column_index: 0,
                    name: "R0.C0".into(),
                },
                StableColumn {
                    relation_id: 1,
                    column_index: 0,
                    name: "R1.C0".into(),
                },
            )],
        ))?;

        let mut estimator = CardinalityEstimator::new(graph);
        let set_01 = JoinSet::from_iter([0, 1])?;
        let whole = estimator.estimate_cardinality(set_01)?;
        let split = estimator.estimate_join_cardinality(
            JoinSet::new_singleton(0)?,
            JoinSet::new_singleton(1)?,
            1_000_000.0,
            1_000_000.0,
        );
        assert!((whole - 1e12).abs() < 1e-3, "whole={whole}");
        assert!((split - 1e12).abs() < 1e-3, "split={split}");
        Ok(())
    }

    #[test]
    fn test_large_join_set_reduction_avoids_subset_recursion() -> Result<()> {
        // A 20-relation chain must evaluate `get_or_compute_reduction_factor` in a single cached
        // entry without recursively enumerating subsets.
        let mut graph = QueryGraph::new();
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, false)]));
        for id in 0..20 {
            let mut stats = Statistics::new_unknown(&schema);
            stats.column_statistics[0].distinct_count = Precision::Exact(100);
            graph.add_relation(RelationNode::new(
                Arc::new(EmptyExec::new(schema.clone())),
                id,
                1_000.0,
                1_000.0,
                stats,
            ));
        }
        let eq: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("k", 0)),
            Operator::Eq,
            Arc::new(Column::new("k", 0)),
        ));
        for id in 0..19 {
            graph.add_edge(JoinEdge::new(
                JoinSet::new_singleton(id)?,
                JoinSet::new_singleton(id + 1)?,
                Arc::clone(&eq),
                JoinType::Inner,
                vec![(
                    StableColumn {
                        relation_id: id,
                        column_index: 0,
                        name: format!("R{id}.C0"),
                    },
                    StableColumn {
                        relation_id: id + 1,
                        column_index: 0,
                        name: format!("R{}.C0", id + 1),
                    },
                )],
            ))?;
        }

        let mut estimator = CardinalityEstimator::new(graph);
        let all = JoinSet::from_iter(0..20)?;
        let d_all = estimator.get_or_compute_reduction_factor(all);
        assert_eq!(estimator.reduction_cache.len(), 1);
        assert!(
            (d_all - 100.0_f64.powi(19)).abs() <= 100.0_f64.powi(19) * 1e-12,
            "d_all={d_all}"
        );
        Ok(())
    }

    #[test]
    fn test_estimate_join_cardinality_for_type_non_inner_bounds() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, false)]));
        let mut graph = QueryGraph::new();
        for id in 0..2 {
            let mut stats = Statistics::new_unknown(&schema);
            stats.num_rows = Precision::Exact(100);
            stats.column_statistics[0].distinct_count = Precision::Exact(100);
            graph.add_relation(RelationNode::new(
                Arc::new(EmptyExec::new(schema.clone())),
                id,
                100.0,
                100.0,
                stats,
            ));
        }
        let eq: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("k", 0)),
            Operator::Eq,
            Arc::new(Column::new("k", 0)),
        ));
        graph.add_edge(JoinEdge::new(
            JoinSet::new_singleton(0)?,
            JoinSet::new_singleton(1)?,
            eq,
            JoinType::Inner,
            vec![(
                StableColumn {
                    relation_id: 0,
                    column_index: 0,
                    name: "R0.C0".to_string(),
                },
                StableColumn {
                    relation_id: 1,
                    column_index: 0,
                    name: "R1.C0".to_string(),
                },
            )],
        ))?;

        let mut estimator = CardinalityEstimator::new(graph);
        let l = JoinSet::new_singleton(0)?;
        let r = JoinSet::new_singleton(1)?;

        // With D=100, inner = left_card * right_card / 100.
        // Table: (left_card, right_card, join_type, expected)
        let cases = [
            // Low multiplicity: left=100, right=20 -> inner=20
            (100.0, 20.0, JoinType::Inner, 20.0),
            (100.0, 20.0, JoinType::Left, 100.0),
            (100.0, 20.0, JoinType::Right, 20.0),
            (100.0, 20.0, JoinType::LeftSemi, 20.0),
            (100.0, 20.0, JoinType::RightSemi, 20.0),
            (100.0, 20.0, JoinType::LeftAnti, 80.0),
            (100.0, 20.0, JoinType::RightAnti, 10.0), // match_ratio=1.0 clamped to 0.5
            // High multiplicity: left=50, right=1000 -> inner=500
            (50.0, 1000.0, JoinType::Left, 500.0),
            (50.0, 1000.0, JoinType::Right, 1000.0),
            (50.0, 1000.0, JoinType::LeftSemi, 50.0),
            (50.0, 1000.0, JoinType::RightSemi, 500.0),
            (50.0, 1000.0, JoinType::LeftAnti, 25.0), // match_ratio=10.0 clamped to 0.5
            (50.0, 1000.0, JoinType::RightAnti, 500.0), // match_ratio=0.5
            // Empty inputs
            (0.0, 100.0, JoinType::Left, 0.0),
            (0.0, 100.0, JoinType::Right, 100.0),
            (0.0, 100.0, JoinType::LeftSemi, 0.0),
            (0.0, 100.0, JoinType::RightSemi, 0.0),
            (0.0, 100.0, JoinType::LeftAnti, 0.0),
            (0.0, 100.0, JoinType::RightAnti, 100.0),
            (100.0, 0.0, JoinType::Left, 100.0),
            (100.0, 0.0, JoinType::Right, 0.0),
            (100.0, 0.0, JoinType::LeftSemi, 0.0),
            (100.0, 0.0, JoinType::RightSemi, 0.0),
            (100.0, 0.0, JoinType::LeftAnti, 100.0),
            (100.0, 0.0, JoinType::RightAnti, 0.0),
        ];

        for (left_card, right_card, join_type, expected) in cases {
            let actual = estimator
                .estimate_join_cardinality_for_type(l, r, left_card, right_card, join_type);
            assert!(
                (actual - expected).abs() <= 1e-9,
                "left={left_card}, right={right_card}, join_type={join_type:?}: expected={expected}, actual={actual}"
            );
        }
        Ok(())
    }
}
