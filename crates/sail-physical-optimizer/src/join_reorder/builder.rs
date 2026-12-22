// SPDX-License-Identifier: Apache-2.0

use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::rc::Rc;
use std::sync::Arc;

use datafusion::common::stats::Precision;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::{JoinType, Operator};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{BinaryExpr, Column, InListExpr, Literal};
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::HashJoinExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};
use datafusion_physical_expr::intervals::utils::check_support;
use datafusion_physical_expr::{AnalysisContext, analyze};
use log::trace;
use sail_physical_plan::shared_cte::SharedCteScanExec;

use crate::join_reorder::JoinReorderOptions;
use crate::join_reorder::graph::{JoinEdge, QueryGraph, RelationNode, StableColumn};
use crate::join_reorder::join_set::JoinSet;

type PhysicalExprRef = Arc<dyn PhysicalExpr>;
type EquiPair = (StableColumn, StableColumn);
type PhysicalExprWithEquiPairs = (PhysicalExprRef, Vec<EquiPair>);
type GroupedPredicates = BTreeMap<(JoinSet, JoinSet), Vec<PhysicalExprWithEquiPairs>>;
/// Whether the walk over the plan that a reference to a shared CTE stands for succeeds, by
/// the CTE, the columns that the reference reads, and the number of relations before the
/// reference, which is all that the walk depends on.
pub type InlinedWalks = Rc<RefCell<HashMap<(usize, Option<Vec<usize>>, usize), bool>>>;

/// Maps an output column from an ExecutionPlan back to a stable identifier.
/// The vector is indexed by the column index in the plan's output schema.
pub type ColumnMap = Vec<ColumnMapEntry>;

/// Represents how a column is derived.
#[derive(Debug, Clone)]
pub enum ColumnMapEntry {
    /// The column is a direct reference to a column from a base relation.
    Stable {
        relation_id: usize,
        column_index: usize,
    },
    /// The column is a derived expression (e.g., a + b, or a literal).
    /// We need to store the expression itself and its input context to reconstruct it later.
    Expression {
        expr: Arc<dyn PhysicalExpr>,
        /// This map describes the input schema for the expression `expr`.
        input_map: ColumnMap,
    },
}

struct PeeledFilterChain {
    pre_filter_plan: Arc<dyn ExecutionPlan>,
    selectivity: f64,
    projections: Vec<Vec<usize>>,
}

#[derive(Clone, Copy)]
enum ScalarDomainBounds {
    Discrete(i128, i128),
    Continuous(f64, f64),
}

#[derive(Clone, Copy)]
struct DiscreteInterval {
    lo: i128,
    hi: i128,
}

impl DiscreteInterval {
    fn new(lo: i128, hi: i128) -> Option<Self> {
        (lo <= hi).then_some(Self { lo, hi })
    }

    fn is_singleton(self) -> bool {
        self.lo == self.hi
    }

    fn contains(self, x: i128) -> bool {
        self.lo <= x && x <= self.hi
    }

    fn intersect(self, other: Self) -> Option<Self> {
        Self::new(self.lo.max(other.lo), self.hi.min(other.hi))
    }
}

#[derive(Clone, Copy)]
struct ContinuousInterval {
    lo: f64,
    hi: f64,
    lo_inc: bool,
    hi_inc: bool,
}

impl ContinuousInterval {
    fn closed(lo: f64, hi: f64) -> Self {
        Self {
            lo,
            hi,
            lo_inc: true,
            hi_inc: true,
        }
    }

    fn is_non_empty(self) -> bool {
        self.lo.is_finite()
            && self.hi.is_finite()
            && (self.lo < self.hi
                || ((self.lo - self.hi).abs() == 0.0 && self.lo_inc && self.hi_inc))
    }

    fn is_singleton(self) -> bool {
        self.is_non_empty() && (self.hi - self.lo).abs() == 0.0
    }

    fn contains(self, x: f64) -> bool {
        let ge_lo = x > self.lo || ((x - self.lo).abs() == 0.0 && self.lo_inc);
        let le_hi = x < self.hi || ((x - self.hi).abs() == 0.0 && self.hi_inc);
        ge_lo && le_hi
    }

    fn intersect(self, other: Self) -> Option<Self> {
        let (lo, lo_inc) = if self.lo > other.lo {
            (self.lo, self.lo_inc)
        } else if other.lo > self.lo {
            (other.lo, other.lo_inc)
        } else {
            (self.lo, self.lo_inc && other.lo_inc)
        };
        let (hi, hi_inc) = if self.hi < other.hi {
            (self.hi, self.hi_inc)
        } else if other.hi < self.hi {
            (other.hi, other.hi_inc)
        } else {
            (self.hi, self.hi_inc && other.hi_inc)
        };
        let res = Self {
            lo,
            hi,
            lo_inc,
            hi_inc,
        };
        res.is_non_empty().then_some(res)
    }
}

/// Builder for constructing query graph from ExecutionPlan.
#[derive(Clone)]
pub struct GraphBuilder {
    /// The query graph being built.
    graph: QueryGraph,
    /// Counter for assigning unique relation IDs.
    relation_counter: usize,
    /// Maps original PhysicalExprs (specifically Columns) to their stable IDs.
    /// This helps resolve join conditions that reference columns by their expression object.
    /// Key: A Column expression (which is hashable). Value: Stable ID.
    expr_to_stable_id: HashMap<Column, (usize, usize)>,
    options: JoinReorderOptions,
    /// Shared by the copies of the builder that walk the plans of shared CTEs, and by the
    /// builders of one run of the rule, so that each such plan is walked once.
    inlined_walks: InlinedWalks,
}

impl GraphBuilder {
    pub fn new(options: JoinReorderOptions) -> Self {
        Self {
            graph: QueryGraph::new(),
            relation_counter: 0,
            expr_to_stable_id: HashMap::new(),
            options,
            inlined_walks: Rc::default(),
        }
    }

    pub fn with_inlined_walks(self, inlined_walks: InlinedWalks) -> Self {
        Self {
            inlined_walks,
            ..self
        }
    }

    /// Build query graph from the given execution plan.
    /// Returns None if the plan contains no reorderable joins.
    /// Returns (QueryGraph, ColumnMap) where ColumnMap represents the original plan's output columns.
    pub fn build(
        &mut self,
        plan: Arc<dyn ExecutionPlan>,
    ) -> Result<Option<(QueryGraph, ColumnMap)>> {
        trace!("Building query graph from execution plan");
        // Attempt to build a graph starting from this node.
        // visit_plan will return an error if the node is not part of a reorderable region.
        let result = self.visit_plan(plan);

        if let Ok(original_column_map) = result {
            // A graph was successfully built.
            // Check if the built graph is worth reordering (at least 2 relations needed for reordering)
            if self.graph.relation_count() >= 2 {
                Ok(Some((self.graph.clone(), original_column_map)))
            } else {
                // If too few relations, no need to reorder, return None
                Ok(None)
            }
        } else {
            // This node is not the start of a reorderable join chain.
            Ok(None)
        }
    }

    /// Recursively traverses the execution plan, building the query graph.
    /// Returns a map of the plan's output columns to our stable IDs.
    fn visit_plan(&mut self, plan: Arc<dyn ExecutionPlan>) -> Result<ColumnMap> {
        trace!("Visiting plan: {}", plan.name());

        // TODO: Extend to support `SortMergeJoinExec`.
        if let Some(join_plan) = plan.downcast_ref::<HashJoinExec>() {
            if !join_plan.null_aware
                && matches!(
                    join_plan.join_type(),
                    JoinType::Inner
                        | JoinType::Left
                        | JoinType::Right
                        | JoinType::LeftSemi
                        | JoinType::RightSemi
                        | JoinType::LeftAnti
                        | JoinType::RightAnti
                )
                && !Self::join_has_volatile_expr(join_plan)?
            {
                trace!(
                    "Visiting hash join ({:?}): {}",
                    join_plan.join_type(),
                    join_plan.name()
                );
                return self.visit_hash_join(join_plan);
            }
            trace!(
                "Skipping unsupported join ({:?}, null_aware={}): {}",
                join_plan.join_type(),
                join_plan.null_aware,
                join_plan.name()
            );
        }

        if let Some(proj_plan) = plan.downcast_ref::<ProjectionExec>() {
            trace!("Visiting projection: {}", proj_plan.name());
            // Only "see through" projections that are a pure column passthrough
            // (possibly pruning/reordering/renaming/duplicating columns).
            //
            // Projections that introduce computed expressions are treated as a boundary leaf:
            // seeing through them can lose the expression semantics and/or create join keys
            // we can't reconstruct from stable base columns.
            if self.is_trivial_projection(proj_plan) {
                //TODO: consider apply this limit in different levels of the plan.
                if self.graph.relation_count() >= self.options.max_relations {
                    trace!(
                        "GraphBuilder: relation_count={} >= MAX_RELATIONS={}, treating ProjectionExec as boundary leaf",
                        self.graph.relation_count(),
                        self.options.max_relations
                    );
                    return self.visit_boundary_or_leaf(plan);
                }
                return self.visit_projection(proj_plan);
            }
            return self.visit_boundary_or_leaf(plan);
        }

        // If it's not a reorderable join or a projection we can see through,
        // it's either a boundary (leaf of our graph) or not part of a reorderable region.
        // AggregateExec and other transformation nodes are not part of reorderable regions.

        if let Some(scan) = plan.downcast_ref::<SharedCteScanExec>()
            && let Some(inlined) = scan.inlined()?
        {
            // The reference is a leaf, but no region is formed where none would be formed
            // with the plan that takes the place of the reference when the CTE is not shared.
            let key = (
                scan.cte().id(),
                scan.projection().map(<[usize]>::to_vec),
                self.graph.relation_count(),
            );
            let known = self.inlined_walks.borrow().get(&key).copied();
            let walked = match known {
                Some(walked) => walked,
                None => {
                    let walked = self.clone().visit_plan(inlined).is_ok();
                    self.inlined_walks.borrow_mut().insert(key, walked);
                    walked
                }
            };
            if !walked {
                return Err(DataFusionError::Internal(
                    "the plan of a shared CTE is not part of a reorderable join region".to_string(),
                ));
            }
        }

        if plan.is::<AggregateExec>() {
            trace!("AggregateExec encountered - not part of reorderable region");
            return Err(DataFusionError::Internal(
                "AggregateExec is not part of a reorderable join region".to_string(),
            ));
        }

        // Treat any other node type as a potential leaf for the query graph.
        // This includes DataSourceExec, non-inner joins, etc.
        // The key is that we *stop* descending here.
        self.visit_boundary_or_leaf(plan)
    }

    /// This function is called when a node is a boundary of the reorderable region.
    /// It creates a `RelationNode` for this plan and stops further recursion.
    fn visit_boundary_or_leaf(&mut self, plan: Arc<dyn ExecutionPlan>) -> Result<ColumnMap> {
        // Boundary nodes are treated as single relations in the query graph.
        self.create_relation_node(plan)
    }

    fn expr_is_volatile(expr: &Arc<dyn PhysicalExpr>) -> Result<bool> {
        expr.exists(|node| Ok(node.is_volatile_node()))
    }

    fn join_has_volatile_expr(join_plan: &HashJoinExec) -> Result<bool> {
        for (left_on, right_on) in join_plan.on() {
            if Self::expr_is_volatile(left_on)? || Self::expr_is_volatile(right_on)? {
                return Ok(true);
            }
        }
        if let Some(filter) = join_plan.filter()
            && Self::expr_is_volatile(filter.expression())?
        {
            return Ok(true);
        }
        Ok(false)
    }

    /// Visits the non-preserved side of a one-sided non-inner join (`Left`/`Right`/`Semi`/`Anti`)
    /// as an atomic leaf relation, seeing through trivial column-passthrough projections so
    /// `FilterExec` selectivity estimation still applies to filtered dimension leaves.
    fn visit_non_preserved_leaf(&mut self, plan: Arc<dyn ExecutionPlan>) -> Result<ColumnMap> {
        if let Some(proj_plan) = plan.downcast_ref::<ProjectionExec>()
            && self.is_trivial_projection(proj_plan)
        {
            let input_map = self.visit_non_preserved_leaf(proj_plan.input().clone())?;
            let mut output_map = Vec::with_capacity(proj_plan.expr().len());
            for proj_expr in proj_plan.expr() {
                if let Some(col) = proj_expr.expr.downcast_ref::<Column>() {
                    let entry = input_map.get(col.index()).cloned().ok_or_else(|| {
                        DataFusionError::Internal(
                            "Projection column index out of bounds".to_string(),
                        )
                    })?;
                    output_map.push(entry);
                } else {
                    output_map.push(ColumnMapEntry::Expression {
                        expr: proj_expr.expr.clone(),
                        input_map: input_map.clone(),
                    });
                }
            }
            return Ok(output_map);
        }
        self.visit_boundary_or_leaf(plan)
    }

    fn visit_hash_join(&mut self, join_plan: &HashJoinExec) -> Result<ColumnMap> {
        // Recursively build the graph from the join's children.
        //
        // For `Inner` joins we descend into both inputs. For one-sided non-inner joins
        // (`Left`/`LeftSemi`/`LeftAnti` and `Right`/`RightSemi`/`RightAnti`), we descend into the
        // preserved side so inner/semi/anti joins can commute across it, while keeping the
        // non-preserved side as an atomic leaf relation (whose own inner joins were already
        // optimized during the bottom-up traversal).
        let (left_map, right_map) = match join_plan.join_type() {
            JoinType::Inner => (
                self.visit_plan(join_plan.left().clone())?,
                self.visit_plan(join_plan.right().clone())?,
            ),
            JoinType::Left | JoinType::LeftSemi | JoinType::LeftAnti => (
                self.visit_plan(join_plan.left().clone())?,
                self.visit_non_preserved_leaf(join_plan.right().clone())?,
            ),
            JoinType::Right | JoinType::RightSemi | JoinType::RightAnti => (
                self.visit_non_preserved_leaf(join_plan.left().clone())?,
                self.visit_plan(join_plan.right().clone())?,
            ),
            _ => (
                self.visit_boundary_or_leaf(join_plan.left().clone())?,
                self.visit_boundary_or_leaf(join_plan.right().clone())?,
            ),
        };

        // Build join predicates and add edges.
        //
        // Note: avoid creating a single hyperedge that unions unrelated binary predicates
        // (e.g. a join node with ON conditions that touch different base table pairs). Instead,
        // split AND-conjuncts by their base-relation dependencies and create one edge per group.

        // Collect conjunct predicates originating from join `on` conditions.
        // These are equi-join predicates by construction (HashJoin keys), and we require that
        // each side resolves to a single base StableColumn so we can reconstruct HashJoinExec.
        let mut conjuncts: Vec<PhysicalExprWithEquiPairs> = Vec::new();

        for (left_on, right_on) in join_plan.on() {
            let left_stable_col = self
                .resolve_to_single_stable_col(left_on, &left_map)?
                .ok_or_else(|| {
                    DataFusionError::Internal(
                        "JoinReorder: join key is not a simple column reference".to_string(),
                    )
                })?;
            let right_stable_col = self
                .resolve_to_single_stable_col(right_on, &right_map)?
                .ok_or_else(|| {
                    DataFusionError::Internal(
                        "JoinReorder: join key is not a simple column reference".to_string(),
                    )
                })?;

            // Represent the equality in stable-name form so downstream dependency analysis and
            // join-filter rewriting can work without relying on transient schema names.
            let l: PhysicalExprRef = Arc::new(Column::new(&left_stable_col.name, 0));
            let r: PhysicalExprRef = Arc::new(Column::new(&right_stable_col.name, 0));
            let eq = Arc::new(BinaryExpr::new(l, Operator::Eq, r)) as PhysicalExprRef;

            conjuncts.push((eq, vec![(left_stable_col, right_stable_col)]));
        }

        // Collect conjunct predicates from join filter (non-equi predicates / residuals).
        if let Some(join_filter) = join_plan.filter() {
            // Rewrite join filter to stable column names.
            let extra = self.rewrite_join_filter_to_stable(
                join_plan,
                join_filter.expression(),
                &left_map,
                &right_map,
            )?;

            for c in Self::decompose_conjuncts(&extra) {
                conjuncts.push((c, vec![]));
            }
        }

        // Group conjuncts by their base-relation dependency set and add one edge per group
        // in a stable order. Reconstruction uses edge order to assemble join conditions.
        //
        // This avoids generating hyperedges for join nodes where each conjunct is actually
        // a binary predicate between two base relations.
        let mut grouped = GroupedPredicates::new();
        let left_relations = self.relations_in_map(&left_map)?;
        let right_relations = self.relations_in_map(&right_map)?;

        if join_plan.join_type() == &JoinType::Inner {
            for (pred, pairs) in conjuncts {
                let deps = self.relations_for_expr(&pred, &left_map, &right_map)?;

                // NOTE: If a predicate depends on <2 base relations, keep it associated with the full
                // join node so it is not lost (it may be a single-side residual predicate).
                let deps = if deps.cardinality() < 2 {
                    self.all_relations_in_maps(&left_map, &right_map)?
                } else {
                    deps
                };

                let mut left_endpoint = deps & left_relations;
                let mut right_endpoint = deps & right_relations;
                if left_endpoint.is_empty() || right_endpoint.is_empty() {
                    let fallback = self.all_relations_in_maps(&left_map, &right_map)?;
                    left_endpoint = fallback & left_relations;
                    right_endpoint = fallback & right_relations;
                }

                if left_endpoint.is_empty() || right_endpoint.is_empty() {
                    return Err(DataFusionError::Internal(
                        "JoinReorder: predicate did not reference both sides of join region"
                            .to_string(),
                    ));
                }

                grouped
                    .entry((left_endpoint, right_endpoint))
                    .or_default()
                    .push((pred, pairs));
            }
        } else {
            if conjuncts.is_empty() {
                return Err(DataFusionError::Internal(format!(
                    "JoinReorder: {:?} join without predicates is not supported",
                    join_plan.join_type()
                )));
            }
            let mut all_deps = JoinSet::new();
            for (pred, _) in &conjuncts {
                all_deps |= self.relations_for_expr(pred, &left_map, &right_map)?;
            }
            let (left_endpoint, right_endpoint) = match join_plan.join_type() {
                JoinType::Left | JoinType::LeftSemi | JoinType::LeftAnti => {
                    let preserved = all_deps & left_relations;
                    let left_ep = if preserved.is_empty() {
                        left_relations
                    } else {
                        preserved
                    };
                    (left_ep, right_relations)
                }
                JoinType::Right | JoinType::RightSemi | JoinType::RightAnti => {
                    let preserved = all_deps & right_relations;
                    let right_ep = if preserved.is_empty() {
                        right_relations
                    } else {
                        preserved
                    };
                    (left_relations, right_ep)
                }
                _ => (left_relations, right_relations),
            };
            grouped.insert((left_endpoint, right_endpoint), conjuncts);
        }

        for ((left_endpoint, right_endpoint), preds) in grouped {
            let (filter, equi_pairs) = Self::combine_predicates(preds)?;
            let mut edge = JoinEdge::new(
                left_endpoint,
                right_endpoint,
                filter,
                *join_plan.join_type(),
                equi_pairs,
            );
            edge.null_equality = join_plan.null_equality();
            self.graph.add_edge(edge)?;
        }

        // Build and return the output ColumnMap for current Join node.
        let mut output_map =
            Self::join_output_map_for_type(&left_map, &right_map, *join_plan.join_type())?;
        // A projection may be embedded into HashJoinExec; apply it so ColumnMap matches
        // the actual join output schema (reorder/drop columns).
        if let Some(projection) = join_plan.projection.as_ref() {
            let mut projected: ColumnMap = Vec::with_capacity(projection.len());
            for &idx in projection.iter() {
                projected.push(output_map.get(idx).cloned().ok_or_else(|| {
                    DataFusionError::Internal(format!(
                        "HashJoinExec projection index {} out of bounds (len {})",
                        idx,
                        output_map.len()
                    ))
                })?);
            }
            output_map = projected;
        }
        Ok(output_map)
    }

    fn join_output_map_for_type(
        left_map: &ColumnMap,
        right_map: &ColumnMap,
        join_type: JoinType,
    ) -> Result<ColumnMap> {
        let mut output = Vec::new();
        match join_type {
            JoinType::Inner | JoinType::Left | JoinType::Right | JoinType::Full => {
                output.extend(left_map.iter().cloned());
                output.extend(right_map.iter().cloned());
            }
            JoinType::LeftSemi | JoinType::LeftAnti => {
                output.extend(left_map.iter().cloned());
            }
            JoinType::RightSemi | JoinType::RightAnti => {
                output.extend(right_map.iter().cloned());
            }
            JoinType::LeftMark | JoinType::RightMark => {
                return Err(DataFusionError::Internal(format!(
                    "JoinReorder: {:?} is not supported in non-inner join reorder",
                    join_type
                )));
            }
        }
        Ok(output)
    }

    fn decompose_conjuncts(expr: &Arc<dyn PhysicalExpr>) -> Vec<Arc<dyn PhysicalExpr>> {
        let mut result = Vec::new();
        if let Some(binary) = expr.downcast_ref::<BinaryExpr>() {
            match binary.op() {
                Operator::And => {
                    result.extend(Self::decompose_conjuncts(binary.left()));
                    result.extend(Self::decompose_conjuncts(binary.right()));
                }
                _ => result.push(Arc::clone(expr)),
            }
        } else {
            result.push(Arc::clone(expr));
        }
        result
    }

    /// Returns true if this projection is a pure column passthrough:
    /// - each output expression is a Column (aliases may differ)
    ///
    /// We allow pruning/reordering/duplication: join reordering will later recompute the
    /// minimal required columns for the chosen join tree, and re-apply projections during
    /// reconstruction.
    fn is_trivial_projection(&self, proj_plan: &ProjectionExec) -> bool {
        let input_len = proj_plan.input().schema().fields().len();
        let exprs = proj_plan.expr();
        if exprs.is_empty() {
            return false;
        }
        for p in exprs.iter() {
            let Some(c) = p.expr.downcast_ref::<Column>() else {
                return false;
            };
            let idx = c.index();
            if idx >= input_len {
                return false;
            }
        }
        true
    }

    /// Return the set of base relations referenced by `expr`.
    ///
    /// The expression can refer to:
    /// - stable names ("R{rel}.C{col}") emitted by join-filter rewriting, or
    /// - Column indices into either `left_map` or `right_map` (for expressions that have not
    ///   been rewritten yet).
    fn relations_for_expr(
        &self,
        expr: &Arc<dyn PhysicalExpr>,
        left_map: &ColumnMap,
        right_map: &ColumnMap,
    ) -> Result<JoinSet> {
        let cols = collect_columns(expr);
        let mut bits: u64 = 0;

        for c in &cols {
            // Prefer parsing stable names if present.
            if let Some((rel, _cidx)) = StableColumn::parse_stable_name(c.name()) {
                bits |= 1u64 << rel;
                continue;
            }

            // Otherwise, fall back to column index mapping. The same expression can exist in
            // either the left or the right join input; if present in both, it's ambiguous.
            let l = left_map.get(c.index());
            let r = right_map.get(c.index());

            match (l, r) {
                (Some(entry), None) => self.add_relation_bits_from_entry(entry, &mut bits)?,
                (None, Some(entry)) => self.add_relation_bits_from_entry(entry, &mut bits)?,
                (Some(_), Some(_)) => {
                    return Err(DataFusionError::Internal(format!(
                        "JoinReorder: ambiguous column index {} found in both left and right maps while analyzing predicate dependencies",
                        c.index()
                    )));
                }
                (None, None) => {
                    return Err(DataFusionError::Internal(format!(
                        "JoinReorder: column index {} out of bounds for both left_map (len {}) and right_map (len {})",
                        c.index(),
                        left_map.len(),
                        right_map.len()
                    )));
                }
            }
        }

        Ok(JoinSet::from_bits(bits))
    }

    fn add_relation_bits_from_entry(&self, entry: &ColumnMapEntry, bits: &mut u64) -> Result<()> {
        match entry {
            ColumnMapEntry::Stable { relation_id, .. } => {
                *bits |= 1u64 << *relation_id;
                Ok(())
            }
            ColumnMapEntry::Expression { expr, input_map } => {
                // Conservative: if a predicate references a derived column, analyze its base
                // dependencies so we can still attach the predicate at the right time.
                self.add_relation_bits_from_expr(expr, input_map, bits)
            }
        }
    }

    fn add_relation_bits_from_expr(
        &self,
        expr: &Arc<dyn PhysicalExpr>,
        column_map: &ColumnMap,
        bits: &mut u64,
    ) -> Result<()> {
        let cols = collect_columns(expr);
        for c in &cols {
            if let Some((rel, _)) = StableColumn::parse_stable_name(c.name()) {
                *bits |= 1u64 << rel;
                continue;
            }

            let entry = column_map.get(c.index()).ok_or_else(|| {
                DataFusionError::Internal(format!(
                    "JoinReorder: expression column index {} out of bounds (len {}) while analyzing predicate dependencies",
                    c.index(),
                    column_map.len()
                ))
            })?;

            self.add_relation_bits_from_entry(entry, bits)?;
        }
        Ok(())
    }

    /// Return all base relations present in either column map.
    fn all_relations_in_maps(
        &self,
        left_map: &ColumnMap,
        right_map: &ColumnMap,
    ) -> Result<JoinSet> {
        Ok(self.relations_in_map(left_map)? | self.relations_in_map(right_map)?)
    }

    fn relations_in_map(&self, map: &ColumnMap) -> Result<JoinSet> {
        let mut bits: u64 = 0;
        for e in map {
            self.add_relation_bits_from_entry(e, &mut bits)?;
        }
        Ok(JoinSet::from_bits(bits))
    }

    fn combine_predicates(
        preds: Vec<PhysicalExprWithEquiPairs>,
    ) -> Result<(PhysicalExprRef, Vec<EquiPair>)> {
        if preds.is_empty() {
            return Err(DataFusionError::Internal(
                "JoinReorder: cannot combine empty predicate list".to_string(),
            ));
        }

        let mut filter = preds[0].0.clone();
        let mut equi_pairs: Vec<EquiPair> = Vec::new();
        equi_pairs.extend_from_slice(&preds[0].1);

        for (pred, pairs) in preds.into_iter().skip(1) {
            filter = Arc::new(BinaryExpr::new(filter, Operator::And, pred)) as PhysicalExprRef;
            equi_pairs.extend(pairs);
        }

        Ok((filter, equi_pairs))
    }

    /// Rewrite a HashJoin's JoinFilter expression so that any Column references are
    /// converted to stable names based on base relations: "R{relation_id}.C{column_index}".
    /// This avoids depending on transient projection aliases like "#37" and local indices.
    fn rewrite_join_filter_to_stable(
        &self,
        join_plan: &HashJoinExec,
        expr: &Arc<dyn PhysicalExpr>,
        left_map: &ColumnMap,
        right_map: &ColumnMap,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        if join_plan.filter().is_none() {
            return Ok(Arc::clone(expr));
        }

        let filter = join_plan.filter().ok_or_else(|| {
            DataFusionError::Internal(
                "Filter should exist when join_plan.filter() is not None".to_string(),
            )
        })?;
        let indices = filter.column_indices();

        let expr_arc = Arc::clone(expr);
        let transformed = expr_arc.transform(|node| {
            if let Some(col) = node.downcast_ref::<Column>() {
                let i = col.index();
                // Safeguard: if index out of bounds, return error
                if i >= indices.len() {
                    return Err(DataFusionError::Internal(
                        "Column index out of bounds in join filter rewrite".to_string(),
                    ));
                }
                let ci = &indices[i];
                // Determine which stable column this refers to
                let stable_entry_opt = match ci.side {
                    datafusion::common::JoinSide::Left => left_map.get(ci.index),
                    datafusion::common::JoinSide::Right => right_map.get(ci.index),
                    _ => None,
                };

                if let Some(ColumnMapEntry::Stable {
                    relation_id,
                    column_index,
                }) = stable_entry_opt.cloned()
                {
                    // Build the canonical stable name used by dependency analysis.
                    let stable_name = StableColumn::format_stable_name(relation_id, column_index);
                    // TODO: Reconstructor will retarget indices to its compact schema
                    let new_col = Column::new(&stable_name, 0);
                    return Ok(Transformed::yes(Arc::new(new_col) as Arc<dyn PhysicalExpr>));
                }
            }
            Ok(Transformed::no(node))
        })?;

        Ok(transformed.data)
    }

    fn visit_projection(&mut self, proj_plan: &ProjectionExec) -> Result<ColumnMap> {
        // Recursively visit child node
        let input_map = self.visit_plan(proj_plan.input().clone())?;

        // Build output ColumnMap for current projection node
        let mut output_map = Vec::with_capacity(proj_plan.expr().len());
        for proj_expr in proj_plan.expr() {
            let expr = &proj_expr.expr;
            // Try to parse expression directly as a single stable column
            if let Some(col) = expr.downcast_ref::<Column>() {
                // This is a simple column reference, like `SELECT a FROM ...`
                // `col.index()` is its index in the input Schema
                let entry = input_map.get(col.index()).cloned().ok_or_else(|| {
                    DataFusionError::Internal("Projection column index out of bounds".to_string())
                })?;
                output_map.push(entry);
            } else {
                // This is a complex expression, like `SELECT a + 1 FROM ...`
                // We cannot map it back to a single stable column, so save the entire expression
                // and its input context (input_map).
                output_map.push(ColumnMapEntry::Expression {
                    expr: expr.clone(),
                    input_map: input_map.clone(),
                });
            }
        }

        Ok(output_map)
    }

    fn create_relation_node(&mut self, plan: Arc<dyn ExecutionPlan>) -> Result<ColumnMap> {
        if self.graph.relation_count() >= self.options.max_relations {
            return Err(DataFusionError::Internal(format!(
                "JoinReorder: relation_count {} reached MAX_RELATIONS {}",
                self.graph.relation_count(),
                self.options.max_relations
            )));
        }

        // Assign new relation_id
        let relation_id = self.relation_counter;
        self.relation_counter += 1;

        // Estimate initial cardinality and choose statistics for downstream estimation.
        //
        // Special-case FilterExec: treat it as a boundary leaf (same as before), but pull
        // statistics from its *input* (pre-filter) so we retain the most original/accurate
        // datasource stats (e.g., Parquet), and apply the filter's selectivity as a penalty
        // factor to initial cardinality.
        let (stats, initial_cardinality, base_cardinality) =
            if plan.is::<FilterExec>() {
                // NOTE: We keep FilterExec as the boundary leaf (filter-boundary strategy), but avoid
                // an inconsistent stats state where num_rows is post-filter while distinct_count (and
                // thus TDom) remains pre-filter.
                let peeled = self.peel_filter_chain_and_estimate_selectivity(plan.clone())?;
                let pre_stats = overall_statistics(peeled.pre_filter_plan.as_ref())?;
                let base = match pre_stats.num_rows {
                    Precision::Exact(count) => count as f64,
                    Precision::Inexact(count) => count as f64,
                    Precision::Absent => 1000.0,
                };

                let mut adjusted = pre_stats.to_inexact();
                adjusted.num_rows = adjusted
                    .num_rows
                    .with_estimated_selectivity(peeled.selectivity);
                adjusted.total_byte_size = adjusted
                    .total_byte_size
                    .with_estimated_selectivity(peeled.selectivity);
                let mut estimated_card = base * peeled.selectivity;

                // Also consult the full post-filter statistics so custom providers
                // (e.g. window ranking top-K bounds) tighten row and byte estimates
                // while retaining the pre-filter column statistics for TDom.
                if let Ok(post_stats) = overall_statistics(plan.as_ref())
                    && let Some(&post_rows) = post_stats.num_rows.get_value()
                {
                    let tighter = match adjusted.num_rows.get_value() {
                        Some(&adj_rows) => post_rows < adj_rows,
                        None => true,
                    };
                    if tighter {
                        adjusted.num_rows = Precision::Inexact(post_rows);
                        estimated_card = (post_rows as f64).min(estimated_card);
                        if let Some(&post_bytes) = post_stats.total_byte_size.get_value() {
                            adjusted.total_byte_size = Precision::Inexact(post_bytes);
                        }
                    }
                }
                for proj in peeled.projections.into_iter().rev() {
                    adjusted.column_statistics =
                        proj.into_iter()
                            .map(|idx| {
                                adjusted.column_statistics.get(idx).cloned().unwrap_or_else(
                                    datafusion::common::ColumnStatistics::new_unknown,
                                )
                            })
                            .collect();
                }

                (adjusted, estimated_card, base)
            } else if plan.is::<ProjectionExec>() {
                // Preserve ProjectionExec as a relation leaf, preferring row-count statistics from
                // beneath the projection chain while remapping `column_statistics` to align 1-to-1
                // with `plan.schema()`.
                let mut proj_chain: Vec<Arc<dyn ExecutionPlan>> = Vec::new();
                let mut cur = plan.clone();
                while let Some(p) = cur.downcast_ref::<ProjectionExec>() {
                    proj_chain.push(cur.clone());
                    cur = p.input().clone();
                }
                let mut stats = overall_statistics(cur.as_ref())?;
                for proj_plan in proj_chain.into_iter().rev() {
                    if let Some(p) = proj_plan.downcast_ref::<ProjectionExec>() {
                        let own_stats = overall_statistics(proj_plan.as_ref()).ok();
                        stats.column_statistics = p
                            .expr()
                            .iter()
                            .enumerate()
                            .map(|(out_idx, proj_expr)| {
                                if let Some(col) = proj_expr.expr.downcast_ref::<Column>() {
                                    stats
                                        .column_statistics
                                        .get(col.index())
                                        .cloned()
                                        .unwrap_or_else(
                                            datafusion::common::ColumnStatistics::new_unknown,
                                        )
                                } else {
                                    own_stats
                                        .as_ref()
                                        .and_then(|s| s.column_statistics.get(out_idx).cloned())
                                        .unwrap_or_else(
                                            datafusion::common::ColumnStatistics::new_unknown,
                                        )
                                }
                            })
                            .collect();
                    }
                }
                let initial_cardinality = match stats.num_rows {
                    Precision::Exact(count) => count as f64,
                    Precision::Inexact(count) => count as f64,
                    Precision::Absent => 1000.0, // Default estimation
                };
                (stats, initial_cardinality, initial_cardinality)
            } else {
                let stats = overall_statistics(plan.as_ref())?;
                let initial_cardinality = match stats.num_rows {
                    Precision::Exact(count) => count as f64,
                    Precision::Inexact(count) => count as f64,
                    Precision::Absent => 1000.0, // Default estimation
                };
                (stats, initial_cardinality, initial_cardinality)
            };

        let relation_node = RelationNode::new(
            plan.clone(),
            relation_id,
            initial_cardinality,
            base_cardinality,
            stats,
        );
        self.graph.add_relation(relation_node);

        // Create stable IDs for all output columns of this new relation and build ColumnMap
        let mut output_map = Vec::with_capacity(plan.schema().fields().len());
        for i in 0..plan.schema().fields().len() {
            let entry = ColumnMapEntry::Stable {
                relation_id,
                column_index: i,
            };
            output_map.push(entry);

            // Update expr_to_stable_id mapping for subsequent join condition resolution
            let col_expr = Column::new(plan.schema().field(i).name(), i);
            self.expr_to_stable_id.insert(col_expr, (relation_id, i));
        }

        Ok(output_map)
    }

    /// If `plan` is a FilterExec (possibly a chain of stacked FilterExecs), returns:
    /// - the first non-Filter child plan (the "pre-filter" plan), and
    /// - a multiplicative selectivity factor estimated from filter predicates.
    ///
    /// This is used to keep base datasource statistics (e.g., Parquet) while still
    /// penalizing cardinality for table/subplan filters.
    fn peel_filter_chain_and_estimate_selectivity(
        &self,
        plan: Arc<dyn ExecutionPlan>,
    ) -> Result<PeeledFilterChain> {
        let mut cur = plan;
        let mut selectivity: f64 = 1.0;
        let mut projections: Vec<Vec<usize>> = Vec::new();

        while let Some(filter) = cur.downcast_ref::<FilterExec>() {
            if let Some(proj) = filter.projection() {
                projections.push(proj.to_vec());
            }
            let input = filter.input().clone();
            let input_stats = overall_statistics(input.as_ref())?;
            let input_schema = input.schema();

            let sel = self.estimate_filter_selectivity(
                filter.predicate(),
                &input_schema,
                &input_stats,
                filter.default_selectivity(),
            );
            selectivity *= sel;
            cur = input;
        }

        Ok(PeeledFilterChain {
            pre_filter_plan: cur,
            selectivity: selectivity.clamp(0.0, 1.0),
            projections,
        })
    }

    /// Estimate selectivity for a Filter predicate using DataFusion's interval analysis when
    /// possible, falling back to FilterExec's default selectivity otherwise.
    fn estimate_filter_selectivity(
        &self,
        predicate: &Arc<dyn PhysicalExpr>,
        schema: &datafusion::arrow::datatypes::SchemaRef,
        input_stats: &datafusion::common::Statistics,
        default_selectivity: u8,
    ) -> f64 {
        // Default: `FilterExec.default_selectivity` is expressed as percent [0, 100].
        //
        // In practice this can be configured to 100 (no reduction), which is too optimistic
        // for join ordering when the predicate is selective but cannot be analyzed.
        // Cap our fallback to a conservative upper bound.
        let configured = (default_selectivity as f64 / 100.0).clamp(0.0, 1.0);
        // If configured to 100% ("no filtering"), use a conservative fallback when we can't
        // estimate from stats to avoid catastrophic join orderings.
        let fallback = if configured >= 0.999 { 0.2 } else { configured };

        // First try a small set of cheap, deterministic heuristics that work well for common
        // predicates (e.g. col = literal, range filters, IN-lists, conjunctions/disjunctions).
        if let Some(sel) =
            Self::estimate_selectivity_from_stats(predicate, schema, input_stats, fallback)
        {
            return sel.clamp(0.0, 1.0);
        }

        if !check_support(predicate, schema) {
            return fallback;
        }

        // Best effort: analyze predicate to derive a selectivity from column statistics.
        let Ok(input_ctx) =
            AnalysisContext::try_from_statistics(schema, &input_stats.column_statistics)
        else {
            return fallback;
        };

        let Ok(ctx) = analyze(predicate, input_ctx, schema) else {
            return fallback;
        };

        ctx.selectivity.unwrap_or(fallback).clamp(0.0, 1.0)
    }

    fn estimate_selectivity_from_stats(
        expr: &Arc<dyn PhysicalExpr>,
        schema: &datafusion::arrow::datatypes::SchemaRef,
        input_stats: &datafusion::common::Statistics,
        fallback: f64,
    ) -> Option<f64> {
        if let Some(sel) = Self::estimate_single_column_range_selectivity(expr, schema, input_stats)
        {
            return Some(sel.clamp(0.0, 1.0));
        }

        if let Some(in_list) = expr.downcast_ref::<InListExpr>() {
            return Self::estimate_in_list_selectivity_from_stats(in_list, schema, input_stats);
        }

        let bin = expr.downcast_ref::<BinaryExpr>()?;
        match bin.op() {
            Operator::And => {
                let l = Self::estimate_selectivity_from_stats(
                    bin.left(),
                    schema,
                    input_stats,
                    fallback,
                );
                let r = Self::estimate_selectivity_from_stats(
                    bin.right(),
                    schema,
                    input_stats,
                    fallback,
                );
                match (l, r) {
                    (Some(l), Some(r)) => Some((l * r).clamp(0.0, 1.0)),
                    (Some(s), None) | (None, Some(s)) => Some((s * fallback).clamp(0.0, 1.0)),
                    (None, None) => None,
                }
            }
            Operator::Or => {
                let l = Self::estimate_selectivity_from_stats(
                    bin.left(),
                    schema,
                    input_stats,
                    fallback,
                )?;
                let r = Self::estimate_selectivity_from_stats(
                    bin.right(),
                    schema,
                    input_stats,
                    fallback,
                )?;
                // Independence assumption: P(A ∪ B) = P(A) + P(B) - P(A)P(B).
                Some((l + r - l * r).clamp(0.0, 1.0))
            }
            Operator::Eq | Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq => {
                Self::estimate_binary_selectivity_from_stats(bin, schema, input_stats)
            }
            _ => None,
        }
    }

    /// Evaluate exact interval union/intersection selectivity when an expression tree constrains
    /// a single column with known scalar `[min, max]` bounds (e.g. `x BETWEEN a AND b` or
    /// multi-branch `OR`s of `BETWEEN` ranges such as TPC-DS Q85).
    fn estimate_single_column_range_selectivity(
        expr: &Arc<dyn PhysicalExpr>,
        schema: &datafusion::arrow::datatypes::SchemaRef,
        input_stats: &datafusion::common::Statistics,
    ) -> Option<f64> {
        let cols = collect_columns(expr);
        if cols.len() != 1 {
            return None;
        }
        let col = cols.iter().next()?;
        let col_idx = col.index();
        if col_idx >= schema.fields().len() {
            return None;
        }
        let stats = input_stats.column_statistics.get(col_idx)?;
        let (min_val, max_val) = match (&stats.min_value, &stats.max_value) {
            (Precision::Exact(min), Precision::Exact(max))
            | (Precision::Inexact(min), Precision::Inexact(max))
            | (Precision::Exact(min), Precision::Inexact(max))
            | (Precision::Inexact(min), Precision::Exact(max)) => (min, max),
            _ => return None,
        };

        let domain_bounds = Self::scalar_domain_bounds(min_val, max_val)?;

        // Only use range-interval evaluation over compound expressions (`And`/`Or`) so single
        // equality predicates continue preferring explicit `distinct_count` when present.
        let bin = expr.downcast_ref::<BinaryExpr>()?;
        if !matches!(bin.op(), Operator::And | Operator::Or) {
            return None;
        }

        let known_ndv = match stats.distinct_count {
            Precision::Exact(v) | Precision::Inexact(v) if v > 0 => {
                let ndv = v as f64;
                ndv.is_finite().then_some(ndv)
            }
            _ => None,
        };
        let has_known_ndv = known_ndv.is_some();

        match domain_bounds {
            ScalarDomainBounds::Discrete(domain_min, domain_max) => {
                let intervals = Self::eval_discrete_intervals(
                    expr,
                    col_idx,
                    domain_min,
                    domain_max,
                    has_known_ndv,
                )?;
                if has_known_ndv && intervals.iter().any(|iv| iv.is_singleton()) {
                    return None;
                }

                let width = domain_max.abs_diff(domain_min).checked_add(1)? as f64;
                let mut covered_u128: u128 = 0;
                for iv in &intervals {
                    covered_u128 =
                        covered_u128.checked_add(iv.hi.abs_diff(iv.lo).checked_add(1)?)?;
                }
                let raw = covered_u128 as f64 / width;
                if !raw.is_finite() {
                    return None;
                }

                let endpoint_floor = if let Some(ndv) = known_ndv {
                    let contains_min = intervals.iter().any(|iv| iv.contains(domain_min));
                    let contains_max = intervals.iter().any(|iv| iv.contains(domain_max));
                    let witnessed = if domain_min == domain_max {
                        usize::from(contains_min || contains_max)
                    } else {
                        usize::from(contains_min) + usize::from(contains_max)
                    };
                    (witnessed as f64 / ndv).clamp(0.0, 1.0)
                } else {
                    0.0
                };

                Some(raw.max(endpoint_floor).clamp(0.0, 1.0))
            }
            ScalarDomainBounds::Continuous(domain_min, domain_max) => {
                let intervals =
                    Self::eval_continuous_intervals(expr, col_idx, domain_min, domain_max)?;
                // Defer singleton point intervals (including those formed by intersecting
                // inequalities like `f >= 1.0 AND f <= 1.0`) so point matches are not
                // underestimated to 0.
                if intervals.iter().any(|iv| iv.is_singleton()) {
                    return None;
                }

                let span = domain_max - domain_min;
                if !span.is_finite() || span <= 0.0 {
                    return None;
                }

                let covered: f64 = intervals
                    .iter()
                    .map(|iv| {
                        if iv.is_non_empty() {
                            (iv.hi - iv.lo).max(0.0)
                        } else {
                            0.0
                        }
                    })
                    .sum();
                let raw = covered / span;
                if !raw.is_finite() {
                    return None;
                }

                let endpoint_floor = if let Some(ndv) = known_ndv {
                    let contains_min = intervals.iter().any(|iv| iv.contains(domain_min));
                    let contains_max = intervals.iter().any(|iv| iv.contains(domain_max));
                    let witnessed = if (domain_max - domain_min).abs() == 0.0 {
                        usize::from(contains_min || contains_max)
                    } else {
                        usize::from(contains_min) + usize::from(contains_max)
                    };
                    (witnessed as f64 / ndv).clamp(0.0, 1.0)
                } else {
                    0.0
                };

                Some(raw.max(endpoint_floor).clamp(0.0, 1.0))
            }
        }
    }

    fn eval_discrete_intervals(
        expr: &Arc<dyn PhysicalExpr>,
        col_idx: usize,
        domain_min: i128,
        domain_max: i128,
        has_known_ndv: bool,
    ) -> Option<Vec<DiscreteInterval>> {
        const MAX_INTERVALS: usize = 64;

        if let Some(in_list) = expr.downcast_ref::<InListExpr>() {
            if in_list.negated() || has_known_ndv {
                return None;
            }
            let col = in_list.expr().downcast_ref::<Column>()?;
            if col.index() != col_idx {
                return None;
            }
            let mut raw = Vec::new();
            for item in in_list.list() {
                let lit = item.downcast_ref::<Literal>()?;
                if lit.value().is_null() {
                    continue;
                }
                let v = Self::scalar_to_discrete_i128(lit.value())?;
                if v >= domain_min
                    && v <= domain_max
                    && let Some(iv) = DiscreteInterval::new(v, v)
                {
                    raw.push(iv);
                }
            }
            let merged = Self::normalize_discrete_intervals(raw);
            return (merged.len() <= MAX_INTERVALS).then_some(merged);
        }

        let bin = expr.downcast_ref::<BinaryExpr>()?;
        match bin.op() {
            Operator::And => {
                let left = Self::eval_discrete_intervals(
                    bin.left(),
                    col_idx,
                    domain_min,
                    domain_max,
                    has_known_ndv,
                )?;
                let right = Self::eval_discrete_intervals(
                    bin.right(),
                    col_idx,
                    domain_min,
                    domain_max,
                    has_known_ndv,
                )?;
                let mut intersected = Vec::new();
                for &l_iv in &left {
                    for &r_iv in &right {
                        if let Some(iv) = l_iv.intersect(r_iv) {
                            intersected.push(iv);
                        }
                    }
                }
                let merged = Self::normalize_discrete_intervals(intersected);
                (merged.len() <= MAX_INTERVALS).then_some(merged)
            }
            Operator::Or => {
                let mut combined = Self::eval_discrete_intervals(
                    bin.left(),
                    col_idx,
                    domain_min,
                    domain_max,
                    has_known_ndv,
                )?;
                let right = Self::eval_discrete_intervals(
                    bin.right(),
                    col_idx,
                    domain_min,
                    domain_max,
                    has_known_ndv,
                )?;
                combined.extend(right);
                let merged = Self::normalize_discrete_intervals(combined);
                (merged.len() <= MAX_INTERVALS).then_some(merged)
            }
            Operator::Eq | Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq => {
                let (col, op, lit) = Self::extract_col_op_lit(bin)?;
                if col.index() != col_idx {
                    return None;
                }
                let v = Self::scalar_to_discrete_i128(lit.value())?;
                match op {
                    Operator::Eq if !has_known_ndv => {
                        if v >= domain_min && v <= domain_max {
                            Some(DiscreteInterval::new(v, v).into_iter().collect())
                        } else {
                            Some(vec![])
                        }
                    }
                    Operator::Eq => None,
                    Operator::Lt => {
                        if v <= domain_min {
                            Some(vec![])
                        } else {
                            let hi = v.checked_sub(1)?.min(domain_max);
                            Some(DiscreteInterval::new(domain_min, hi).into_iter().collect())
                        }
                    }
                    Operator::LtEq => {
                        if v < domain_min {
                            Some(vec![])
                        } else {
                            let hi = v.min(domain_max);
                            Some(DiscreteInterval::new(domain_min, hi).into_iter().collect())
                        }
                    }
                    Operator::Gt => {
                        if v >= domain_max {
                            Some(vec![])
                        } else {
                            let lo = v.checked_add(1)?.max(domain_min);
                            Some(DiscreteInterval::new(lo, domain_max).into_iter().collect())
                        }
                    }
                    Operator::GtEq => {
                        if v > domain_max {
                            Some(vec![])
                        } else {
                            let lo = v.max(domain_min);
                            Some(DiscreteInterval::new(lo, domain_max).into_iter().collect())
                        }
                    }
                    _ => None,
                }
            }
            _ => None,
        }
    }

    fn normalize_discrete_intervals(mut intervals: Vec<DiscreteInterval>) -> Vec<DiscreteInterval> {
        intervals.retain(|iv| iv.lo <= iv.hi);
        intervals.sort_unstable_by(|a, b| a.lo.cmp(&b.lo).then_with(|| a.hi.cmp(&b.hi)));
        let mut merged: Vec<DiscreteInterval> = Vec::with_capacity(intervals.len());
        for iv in intervals {
            if let Some(last) = merged.last_mut()
                && iv.lo <= last.hi.saturating_add(1)
            {
                last.hi = last.hi.max(iv.hi);
            } else {
                merged.push(iv);
            }
        }
        merged
    }

    fn eval_continuous_intervals(
        expr: &Arc<dyn PhysicalExpr>,
        col_idx: usize,
        domain_min: f64,
        domain_max: f64,
    ) -> Option<Vec<ContinuousInterval>> {
        const MAX_INTERVALS: usize = 64;

        let bin = expr.downcast_ref::<BinaryExpr>()?;
        match bin.op() {
            Operator::And => {
                let left =
                    Self::eval_continuous_intervals(bin.left(), col_idx, domain_min, domain_max)?;
                let right =
                    Self::eval_continuous_intervals(bin.right(), col_idx, domain_min, domain_max)?;
                let mut intersected = Vec::new();
                for &l_iv in &left {
                    for &r_iv in &right {
                        if let Some(iv) = l_iv.intersect(r_iv) {
                            intersected.push(iv);
                        }
                    }
                }
                let merged = Self::normalize_continuous_intervals(intersected);
                (merged.len() <= MAX_INTERVALS).then_some(merged)
            }
            Operator::Or => {
                let mut combined =
                    Self::eval_continuous_intervals(bin.left(), col_idx, domain_min, domain_max)?;
                let right =
                    Self::eval_continuous_intervals(bin.right(), col_idx, domain_min, domain_max)?;
                combined.extend(right);
                let merged = Self::normalize_continuous_intervals(combined);
                (merged.len() <= MAX_INTERVALS).then_some(merged)
            }
            Operator::Eq | Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq => {
                let (col, op, lit) = Self::extract_col_op_lit(bin)?;
                if col.index() != col_idx {
                    return None;
                }
                let v = Self::scalar_to_continuous_f64(lit.value())?;
                let domain = ContinuousInterval::closed(domain_min, domain_max);
                let unclipped = match op {
                    // Defer continuous equality leaves so they retain distinct-count / fallback
                    // estimation instead of zero-width span division.
                    Operator::Eq => return None,
                    Operator::Lt => ContinuousInterval {
                        lo: f64::NEG_INFINITY,
                        hi: v,
                        lo_inc: false,
                        hi_inc: false,
                    },
                    Operator::LtEq => ContinuousInterval {
                        lo: f64::NEG_INFINITY,
                        hi: v,
                        lo_inc: false,
                        hi_inc: true,
                    },
                    Operator::Gt => ContinuousInterval {
                        lo: v,
                        hi: f64::INFINITY,
                        lo_inc: false,
                        hi_inc: false,
                    },
                    Operator::GtEq => ContinuousInterval {
                        lo: v,
                        hi: f64::INFINITY,
                        lo_inc: true,
                        hi_inc: false,
                    },
                    _ => return None,
                };
                Some(unclipped.intersect(domain).into_iter().collect())
            }
            _ => None,
        }
    }

    fn normalize_continuous_intervals(
        mut intervals: Vec<ContinuousInterval>,
    ) -> Vec<ContinuousInterval> {
        intervals.retain(|iv| iv.is_non_empty());
        intervals.sort_by(|a, b| {
            a.lo.total_cmp(&b.lo)
                .then_with(|| b.lo_inc.cmp(&a.lo_inc))
                .then_with(|| a.hi.total_cmp(&b.hi))
                .then_with(|| b.hi_inc.cmp(&a.hi_inc))
        });
        let mut merged: Vec<ContinuousInterval> = Vec::with_capacity(intervals.len());
        for iv in intervals {
            if let Some(last) = merged.last_mut()
                && (iv.lo < last.hi
                    || ((iv.lo - last.hi).abs() == 0.0 && (last.hi_inc || iv.lo_inc)))
            {
                if (iv.lo - last.lo).abs() == 0.0 {
                    last.lo_inc |= iv.lo_inc;
                }
                if iv.hi > last.hi {
                    last.hi = iv.hi;
                    last.hi_inc = iv.hi_inc;
                } else if (iv.hi - last.hi).abs() == 0.0 {
                    last.hi_inc |= iv.hi_inc;
                }
                continue;
            }
            merged.push(iv);
        }
        merged
    }

    fn extract_col_op_lit(bin: &BinaryExpr) -> Option<(&Column, Operator, &Literal)> {
        if let (Some(c), Some(l)) = (
            bin.left().downcast_ref::<Column>(),
            bin.right().downcast_ref::<Literal>(),
        ) {
            Some((c, *bin.op(), l))
        } else if let (Some(l), Some(c)) = (
            bin.left().downcast_ref::<Literal>(),
            bin.right().downcast_ref::<Column>(),
        ) {
            let flipped_op = match bin.op() {
                Operator::Lt => Operator::Gt,
                Operator::LtEq => Operator::GtEq,
                Operator::Gt => Operator::Lt,
                Operator::GtEq => Operator::LtEq,
                Operator::Eq => Operator::Eq,
                _ => return None,
            };
            Some((c, flipped_op, l))
        } else {
            None
        }
    }

    fn scalar_to_discrete_i128(val: &datafusion::common::ScalarValue) -> Option<i128> {
        use datafusion::common::ScalarValue;
        match val {
            ScalarValue::Int8(Some(v)) => Some(i128::from(*v)),
            ScalarValue::Int16(Some(v)) => Some(i128::from(*v)),
            ScalarValue::Int32(Some(v)) => Some(i128::from(*v)),
            ScalarValue::Int64(Some(v)) => Some(i128::from(*v)),
            ScalarValue::UInt8(Some(v)) => Some(i128::from(*v)),
            ScalarValue::UInt16(Some(v)) => Some(i128::from(*v)),
            ScalarValue::UInt32(Some(v)) => Some(i128::from(*v)),
            ScalarValue::UInt64(Some(v)) => Some(i128::from(*v)),
            ScalarValue::Date32(Some(v)) => Some(i128::from(*v)),
            ScalarValue::Decimal128(Some(v), _, 0) => Some(*v),
            _ => None,
        }
    }

    fn scalar_to_continuous_f64(val: &datafusion::common::ScalarValue) -> Option<f64> {
        use datafusion::common::ScalarValue;
        // Reject unscaled decimal ticks whose magnitude exceeds `2^53`, where `i128 -> f64`
        // rounding can collapse distinct bounds into an empty/zero-span interval.
        const MAX_EXACT_F64_INT: i128 = 1_i128 << 53;
        match val {
            ScalarValue::Decimal128(Some(v), _, scale) if *scale != 0 => {
                if v.abs() > MAX_EXACT_F64_INT {
                    return None;
                }
                Some(*v as f64)
            }
            ScalarValue::Float32(Some(v)) => {
                let f = f64::from(*v);
                f.is_finite().then_some(f)
            }
            ScalarValue::Float64(Some(v)) => v.is_finite().then_some(*v),
            _ => None,
        }
    }

    fn scalar_domain_bounds(
        min: &datafusion::common::ScalarValue,
        max: &datafusion::common::ScalarValue,
    ) -> Option<ScalarDomainBounds> {
        use datafusion::common::ScalarValue;
        if let (ScalarValue::Decimal128(_, p1, s1), ScalarValue::Decimal128(_, p2, s2)) = (min, max)
            && (p1 != p2 || s1 != s2)
        {
            return None;
        }
        if min.data_type() != max.data_type() {
            return None;
        }
        if let (Some(lo), Some(hi)) = (
            Self::scalar_to_discrete_i128(min),
            Self::scalar_to_discrete_i128(max),
        ) {
            if lo > hi {
                return None;
            }
            let _ = hi.abs_diff(lo).checked_add(1)?;
            return Some(ScalarDomainBounds::Discrete(lo, hi));
        }
        if let (Some(lo), Some(hi)) = (
            Self::scalar_to_continuous_f64(min),
            Self::scalar_to_continuous_f64(max),
        ) {
            if lo > hi || !(hi - lo).is_finite() {
                return None;
            }
            return Some(ScalarDomainBounds::Continuous(lo, hi));
        }
        None
    }

    fn estimate_in_list_selectivity_from_stats(
        in_list: &InListExpr,
        schema: &datafusion::arrow::datatypes::SchemaRef,
        input_stats: &datafusion::common::Statistics,
    ) -> Option<f64> {
        let col = in_list.expr().downcast_ref::<Column>()?;
        let col_idx = col.index();
        if col_idx >= schema.fields().len() {
            return None;
        }
        let stats = input_stats.column_statistics.get(col_idx)?;

        if in_list.negated() {
            let mut has_null = false;
            for expr in in_list.list() {
                let lit = expr.downcast_ref::<Literal>()?;
                if lit.value().is_null() {
                    has_null = true;
                }
            }
            if has_null {
                // SQL three-valued logic: `x NOT IN (..., NULL)` never evaluates to TRUE.
                return Some(0.0);
            }
        }

        let bounds = match (&stats.min_value, &stats.max_value) {
            (Precision::Exact(min), Precision::Exact(max))
            | (Precision::Inexact(min), Precision::Inexact(max))
            | (Precision::Exact(min), Precision::Inexact(max))
            | (Precision::Inexact(min), Precision::Exact(max))
                if !min.is_null() && !max.is_null() && min <= max =>
            {
                Some((min, max))
            }
            _ => None,
        };

        let ndv = match stats.distinct_count {
            Precision::Exact(v) | Precision::Inexact(v) => v as f64,
            Precision::Absent => 0.0,
        };
        let has_ndv = ndv.is_finite() && ndv > 0.0;
        let discrete_width = if has_ndv {
            None
        } else {
            let (min_val, max_val) = bounds?;
            let ScalarDomainBounds::Discrete(min_i, max_i) =
                Self::scalar_domain_bounds(min_val, max_val)?
            else {
                return None;
            };
            let width_u128 = max_i.abs_diff(min_i).checked_add(1)?;
            Some(width_u128 as f64)
        };

        let mut non_null_literals = HashSet::with_capacity(in_list.list().len());
        for expr in in_list.list() {
            let lit = expr.downcast_ref::<Literal>()?;
            let val = lit.value();
            if !val.is_null() {
                if let Some((min_val, max_val)) = bounds {
                    if val.data_type() != min_val.data_type() {
                        return None;
                    }
                    if val < min_val || val > max_val {
                        continue;
                    }
                }
                non_null_literals.insert(val);
            }
        }

        if has_ndv {
            let match_frac = (non_null_literals.len() as f64 / ndv).clamp(0.0, 1.0);
            let sel = if in_list.negated() {
                1.0 - match_frac
            } else {
                match_frac
            };
            return Some(sel.clamp(0.0, 1.0));
        }

        let width = discrete_width?;
        if !width.is_finite() || width <= 0.0 {
            return None;
        }
        let match_frac = (non_null_literals.len() as f64 / width).clamp(0.0, 1.0);
        let sel = if in_list.negated() {
            1.0 - match_frac
        } else {
            match_frac
        };
        Some(sel.clamp(0.0, 1.0))
    }

    fn estimate_binary_selectivity_from_stats(
        bin: &BinaryExpr,
        schema: &datafusion::arrow::datatypes::SchemaRef,
        input_stats: &datafusion::common::Statistics,
    ) -> Option<f64> {
        let Some((col, op, lit)) = Self::extract_col_op_lit(bin) else {
            // For `col = <column-free scalar expr>` (e.g. `d_week_seq = scalar_subquery(<pending>)`),
            // we do not know the concrete runtime value yet, but an equality predicate still selects
            // at most one value from the column's domain: `1 / NDV` or `1 / discrete_domain_width`.
            if *bin.op() != Operator::Eq {
                return None;
            }
            let col = if let Some(c) = bin.left().downcast_ref::<Column>()
                && collect_columns(bin.right()).is_empty()
            {
                c
            } else if let Some(c) = bin.right().downcast_ref::<Column>()
                && collect_columns(bin.left()).is_empty()
            {
                c
            } else {
                return None;
            };
            let col_idx = col.index();
            if col_idx >= schema.fields().len() {
                return None;
            }
            let stats = input_stats.column_statistics.get(col_idx)?;
            if let Precision::Exact(v) | Precision::Inexact(v) = stats.distinct_count
                && v > 0
            {
                let ndv = v as f64;
                if ndv.is_finite() {
                    return Some((1.0 / ndv).clamp(0.0, 1.0));
                }
            }
            let (min_val, max_val) = match (&stats.min_value, &stats.max_value) {
                (Precision::Exact(min), Precision::Exact(max))
                | (Precision::Inexact(min), Precision::Inexact(max))
                | (Precision::Exact(min), Precision::Inexact(max))
                | (Precision::Inexact(min), Precision::Exact(max)) => (min, max),
                _ => return None,
            };
            let ScalarDomainBounds::Discrete(min_i, max_i) =
                Self::scalar_domain_bounds(min_val, max_val)?
            else {
                return None;
            };
            let width = max_i.abs_diff(min_i).checked_add(1)? as f64;
            return (width.is_finite() && width > 0.0).then(|| (1.0 / width).clamp(0.0, 1.0));
        };
        let col_idx = col.index();
        if col_idx >= schema.fields().len() {
            return None;
        }
        let stats = input_stats.column_statistics.get(col_idx)?;

        let ndv_sel = match stats.distinct_count {
            Precision::Exact(v) | Precision::Inexact(v) if v > 0 => {
                let ndv = v as f64;
                ndv.is_finite().then(|| (1.0 / ndv).clamp(0.0, 1.0))
            }
            _ => None,
        };

        // Best-effort range reasoning from min/max for numeric/decimal/date scalars.
        let (min_val, max_val) = match (&stats.min_value, &stats.max_value) {
            (Precision::Exact(min), Precision::Exact(max))
            | (Precision::Inexact(min), Precision::Inexact(max))
            | (Precision::Exact(min), Precision::Inexact(max))
            | (Precision::Inexact(min), Precision::Exact(max)) => (min, max),
            _ => {
                return if op == Operator::Eq { ndv_sel } else { None };
            }
        };
        if lit.value().data_type() != min_val.data_type() {
            return if op == Operator::Eq { ndv_sel } else { None };
        }
        let Some(domain_bounds) = Self::scalar_domain_bounds(min_val, max_val) else {
            // Non-numeric types or extreme non-finite spans still check out-of-bounds equality
            // before using `distinct_count`.
            if op == Operator::Eq {
                if !min_val.is_null()
                    && !max_val.is_null()
                    && min_val <= max_val
                    && (lit.value() < min_val || lit.value() > max_val)
                {
                    return Some(0.0);
                }
                return ndv_sel;
            }
            return None;
        };

        match domain_bounds {
            ScalarDomainBounds::Discrete(min_i, max_i) => {
                let v = Self::scalar_to_discrete_i128(lit.value())?;
                if op == Operator::Eq {
                    if v < min_i || v > max_i {
                        return Some(0.0);
                    }
                    if let Some(sel) = ndv_sel {
                        return Some(sel);
                    }
                }
                let width = max_i.abs_diff(min_i).checked_add(1)? as f64;
                if !width.is_finite() || width <= 0.0 {
                    return None;
                }
                let frac = match op {
                    Operator::Eq => 1.0 / width,
                    Operator::Lt => {
                        if v <= min_i {
                            0.0
                        } else if v > max_i {
                            1.0
                        } else {
                            let raw = (v.abs_diff(min_i) as f64 / width).clamp(0.0, 1.0);
                            if let Some(sel) = ndv_sel {
                                raw.max(sel)
                            } else {
                                raw
                            }
                        }
                    }
                    Operator::LtEq => {
                        if v < min_i {
                            0.0
                        } else if v >= max_i {
                            1.0
                        } else {
                            let count = v.abs_diff(min_i).checked_add(1)? as f64;
                            let raw = (count / width).clamp(0.0, 1.0);
                            if let Some(sel) = ndv_sel {
                                raw.max(sel)
                            } else {
                                raw
                            }
                        }
                    }
                    Operator::Gt => {
                        if v >= max_i {
                            0.0
                        } else if v < min_i {
                            1.0
                        } else {
                            let raw = (max_i.abs_diff(v) as f64 / width).clamp(0.0, 1.0);
                            if let Some(sel) = ndv_sel {
                                raw.max(sel)
                            } else {
                                raw
                            }
                        }
                    }
                    Operator::GtEq => {
                        if v > max_i {
                            0.0
                        } else if v <= min_i {
                            1.0
                        } else {
                            let count = max_i.abs_diff(v).checked_add(1)? as f64;
                            let raw = (count / width).clamp(0.0, 1.0);
                            if let Some(sel) = ndv_sel {
                                raw.max(sel)
                            } else {
                                raw
                            }
                        }
                    }
                    _ => return None,
                };
                frac.is_finite().then(|| frac.clamp(0.0, 1.0))
            }
            ScalarDomainBounds::Continuous(min, max) => {
                let v = Self::scalar_to_continuous_f64(lit.value())?;
                if op == Operator::Eq {
                    if v < min || v > max {
                        return Some(0.0);
                    }
                    return ndv_sel;
                }
                let span = max - min;
                if !span.is_finite() {
                    return None;
                }
                if span <= 0.0 {
                    return match op {
                        Operator::LtEq | Operator::GtEq if (v - min).abs() == 0.0 => Some(1.0),
                        Operator::Lt => Some(if min < v { 1.0 } else { 0.0 }),
                        Operator::LtEq => Some(if min <= v { 1.0 } else { 0.0 }),
                        Operator::Gt => Some(if min > v { 1.0 } else { 0.0 }),
                        Operator::GtEq => Some(if min >= v { 1.0 } else { 0.0 }),
                        _ => None,
                    };
                }
                let frac = match op {
                    Operator::Lt => {
                        if v <= min {
                            0.0
                        } else if v >= max {
                            1.0
                        } else {
                            let raw = ((v - min) / span).clamp(0.0, 1.0);
                            if let Some(sel) = ndv_sel {
                                raw.max(sel)
                            } else {
                                raw
                            }
                        }
                    }
                    Operator::LtEq => {
                        if v < min {
                            0.0
                        } else if (v - min).abs() == 0.0 {
                            return ndv_sel;
                        } else if v >= max {
                            1.0
                        } else {
                            let raw = ((v - min) / span).clamp(0.0, 1.0);
                            if let Some(sel) = ndv_sel {
                                raw.max(sel)
                            } else {
                                raw
                            }
                        }
                    }
                    Operator::Gt => {
                        if v >= max {
                            0.0
                        } else if v <= min {
                            1.0
                        } else {
                            let raw = ((max - v) / span).clamp(0.0, 1.0);
                            if let Some(sel) = ndv_sel {
                                raw.max(sel)
                            } else {
                                raw
                            }
                        }
                    }
                    Operator::GtEq => {
                        if v > max {
                            0.0
                        } else if (v - max).abs() == 0.0 {
                            return ndv_sel;
                        } else if v <= min {
                            1.0
                        } else {
                            let raw = ((max - v) / span).clamp(0.0, 1.0);
                            if let Some(sel) = ndv_sel {
                                raw.max(sel)
                            } else {
                                raw
                            }
                        }
                    }
                    _ => return None,
                };
                frac.is_finite().then(|| frac.clamp(0.0, 1.0))
            }
        }
    }

    /// Helper function to resolve an expression to the set of relation IDs it references.
    /// Traverses the expression tree to find all underlying Stable columns.
    /// Helper function to resolve an expression to a single StableColumn if possible.
    /// Returns None if the expression is not a simple column reference.
    fn resolve_to_single_stable_col(
        &self,
        expr: &Arc<dyn PhysicalExpr>,
        column_map: &ColumnMap,
    ) -> Result<Option<StableColumn>> {
        if let Some(col) = expr.downcast_ref::<Column>() {
            // This is a direct column reference
            if let Some(entry) = column_map.get(col.index()) {
                match entry {
                    ColumnMapEntry::Stable {
                        relation_id,
                        column_index,
                    } => {
                        return Ok(Some(StableColumn {
                            relation_id: *relation_id,
                            column_index: *column_index,
                            // Use a stable, parseable name that uniquely identifies the base column.
                            name: format!("R{}.C{}", relation_id, column_index),
                        }));
                    }
                    ColumnMapEntry::Expression { .. } => {
                        // This column comes from a complex expression
                        return Ok(None);
                    }
                }
            }
        }
        // For complex expressions, return None
        Ok(None)
    }
}

fn overall_statistics(plan: &dyn ExecutionPlan) -> Result<datafusion::common::Statistics> {
    let stats = StatisticsContext::new_with_registry(crate::sail_statistics_registry())
        .compute(plan, &StatisticsArgs::new())?;
    Ok(Arc::unwrap_or_clone(stats))
}

impl Default for GraphBuilder {
    fn default() -> Self {
        Self::new(JoinReorderOptions::default())
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::common::ScalarValue;
    use datafusion::physical_expr::expressions::{Column, Literal};
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::physical_plan::filter::FilterExec;
    use datafusion::physical_plan::joins::HashJoinExec;
    use datafusion::physical_plan::placeholder_row::PlaceholderRowExec;
    use datafusion::physical_plan::projection::ProjectionExpr;

    use super::*;

    #[test]
    fn test_graph_builder_creation() {
        let builder = GraphBuilder::default();
        assert_eq!(builder.relation_counter, 0);
        assert!(builder.graph.relations.is_empty() && builder.graph.edges.is_empty());
    }

    #[test]
    fn test_build_with_simple_plan() -> Result<()> {
        let mut builder = GraphBuilder::default();
        let schema = Arc::new(Schema::new(vec![Field::new(
            "col1",
            DataType::Int32,
            false,
        )]));
        let plan = Arc::new(EmptyExec::new(schema));

        let result = builder.build(plan)?;
        // Simple plan contains no joins, returns None
        // With the new top-down approach, single relations are still built but not returned as reorderable
        assert!(result.is_none());

        Ok(())
    }

    #[test]
    fn test_build_with_single_relation() -> Result<()> {
        let mut builder = GraphBuilder::default();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8, false),
        ]));
        let plan = Arc::new(EmptyExec::new(schema));

        let result = builder.build(plan)?;
        // Single relation returns None (no joins to reorder)
        assert!(result.is_none());

        Ok(())
    }

    #[test]
    fn test_visit_plan_identifies_base_relations() {
        let mut builder = GraphBuilder::default();
        let schema = Arc::new(Schema::new(vec![Field::new(
            "col1",
            DataType::Int32,
            false,
        )]));
        let plan = Arc::new(EmptyExec::new(schema));

        // EmptyExec is handled as a base relation in visit_plan

        // Test the visit_plan method creates a relation node
        let column_map = match builder.visit_plan(plan) {
            Ok(map) => map,
            Err(_) => unreachable!("visit_plan should succeed in test"),
        };
        assert_eq!(column_map.len(), 1);
        assert_eq!(builder.graph.relation_count(), 1);

        // Verify the column map entry
        match &column_map[0] {
            ColumnMapEntry::Stable {
                relation_id,
                column_index,
            } => {
                assert_eq!(*relation_id, 0);
                assert_eq!(*column_index, 0);
            }
            _ => unreachable!("Expected Stable column map entry"),
        }
    }

    #[test]
    fn test_visit_inner_join_simple() -> Result<()> {
        use datafusion::common::NullEquality;
        use datafusion::physical_plan::joins::PartitionMode;

        let mut builder = GraphBuilder::default();

        // Create two base relations
        let schema1 = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8, false),
        ]));
        let schema2 = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("value", DataType::Int32, false),
        ]));

        let left_plan = Arc::new(EmptyExec::new(schema1.clone()));
        let right_plan = Arc::new(EmptyExec::new(schema2.clone()));

        // Create join conditions (id = id)
        let left_col = Arc::new(Column::new("id", 0)) as Arc<dyn PhysicalExpr>;
        let right_col = Arc::new(Column::new("id", 0)) as Arc<dyn PhysicalExpr>;
        let on_conditions = vec![(left_col.clone(), right_col.clone())];

        // Create HashJoinExec
        let join_plan = Arc::new(HashJoinExec::try_new(
            left_plan,
            right_plan,
            on_conditions,
            None, // No filter initially
            &JoinType::Inner,
            None, // projection
            PartitionMode::Auto,
            NullEquality::NullEqualsNothing,
            false, // null_aware
        )?);

        // Test that visit_hash_join correctly handles HashJoinExec
        let result = builder.visit_hash_join(&join_plan);
        assert!(result.is_ok());

        // Check that an edge was created
        assert_eq!(builder.graph.edges.len(), 1);
        // Check that two relations were created (left and right)
        assert_eq!(builder.graph.relation_count(), 2);

        Ok(())
    }

    #[test]
    fn test_shared_cte_reference_ends_the_region_where_its_plan_ends_it() -> Result<()> {
        use datafusion::common::NullEquality;
        use datafusion::physical_plan::aggregates::{AggregateMode, PhysicalGroupBy};
        use datafusion::physical_plan::joins::PartitionMode;
        use datafusion::physical_plan::{Partitioning, Statistics};
        use sail_physical_plan::shared_cte::SharedCte;

        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        let key = || Arc::new(Column::new("k", 0)) as Arc<dyn PhysicalExpr>;
        let input: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(Arc::clone(&schema)));
        let aggregate: Arc<dyn ExecutionPlan> = Arc::new(AggregateExec::try_new(
            AggregateMode::Single,
            PhysicalGroupBy::new_single(vec![(key(), "k".to_string())]),
            vec![],
            vec![],
            Arc::clone(&input),
            Arc::clone(&schema),
        )?);
        let filter: Arc<dyn ExecutionPlan> = Arc::new(FilterExec::try_new(
            Arc::new(Literal::new(ScalarValue::Boolean(Some(true)))),
            Arc::clone(&input),
        )?);
        let reference = |body: &Arc<dyn ExecutionPlan>| -> Arc<SharedCteScanExec> {
            let cte = SharedCte::new(0, "c".to_string(), Partitioning::UnknownPartitioning(1))
                .with_plan(Arc::clone(body));
            Arc::new(SharedCteScanExec::new(
                Arc::new(cte),
                Arc::clone(&schema),
                &Statistics::new_unknown(&schema),
                Some(vec![0]),
            ))
        };
        let relations = |left: Arc<dyn ExecutionPlan>| -> Result<Option<usize>> {
            let join = Arc::new(HashJoinExec::try_new(
                left,
                Arc::new(EmptyExec::new(Arc::clone(&schema))),
                vec![(key(), key())],
                None,
                &JoinType::Inner,
                None,
                PartitionMode::Auto,
                NullEquality::NullEqualsNothing,
                false,
            )?);
            let region = GraphBuilder::default().build(join)?;
            Ok(region.map(|(graph, _)| graph.relation_count()))
        };
        for (body, expected) in [(aggregate, None), (filter, Some(2))] {
            let reference = reference(&body);
            let Some(inlined) = reference.inlined()? else {
                unreachable!("the plan of the CTE is known");
            };
            // The plan that takes the place of the reference is a projection of plain
            // columns over the body, which is seen through.
            assert_eq!(relations(inlined)?, expected);
            assert_eq!(relations(reference)?, expected);
        }
        Ok(())
    }

    #[test]
    fn test_nested_shared_cte_plans_are_walked_once() -> Result<()> {
        use datafusion::common::NullEquality;
        use datafusion::physical_plan::joins::PartitionMode;
        use datafusion::physical_plan::{Partitioning, Statistics};
        use sail_physical_plan::shared_cte::SharedCte;

        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        let key = || Arc::new(Column::new("k", 0)) as Arc<dyn PhysicalExpr>;
        let join = |left, right| -> Result<Arc<dyn ExecutionPlan>> {
            Ok(Arc::new(HashJoinExec::try_new(
                left,
                right,
                vec![(key(), key())],
                None,
                &JoinType::Inner,
                None,
                PartitionMode::Auto,
                NullEquality::NullEqualsNothing,
                false,
            )?))
        };
        // Each CTE is `SELECT a.k FROM c a JOIN c b ON a.k = b.k` of the CTE before it, so
        // its plan has two references to the plan before it.
        let depth = 20;
        let mut body: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(Arc::clone(&schema)));
        let mut reference = Arc::clone(&body);
        for level in 0..depth {
            let cte = SharedCte::new(
                level,
                format!("c{level}"),
                Partitioning::UnknownPartitioning(1),
            )
            .with_plan(body);
            reference = Arc::new(SharedCteScanExec::new(
                Arc::new(cte),
                Arc::clone(&schema),
                &Statistics::new_unknown(&schema),
                Some(vec![0]),
            ));
            body = Arc::new(ProjectionExec::try_new(
                vec![ProjectionExpr::new(key(), "k".to_string())],
                join(Arc::clone(&reference), Arc::clone(&reference))?,
            )?);
        }
        // The limit of relations, which would end each walk early, is not reached.
        let options = JoinReorderOptions {
            max_relations: 4 * depth,
            ..Default::default()
        };
        let mut builder = GraphBuilder::new(options);
        let plan = join(reference, Arc::new(EmptyExec::new(Arc::clone(&schema))))?;
        let start = std::time::Instant::now();
        assert!(builder.build(plan)?.is_some());
        // The plan of each CTE is walked once for each number of relations before a
        // reference to it, and not once for each path to it, of which the first CTE has 2^20.
        assert!(builder.inlined_walks.borrow().len() <= depth * (depth + 1) / 2);
        assert!(start.elapsed() < std::time::Duration::from_secs(5));
        Ok(())
    }

    #[test]
    fn test_supported_and_unsupported_non_inner_joins_in_region() -> Result<()> {
        use datafusion::common::NullEquality;
        use datafusion::physical_plan::joins::PartitionMode;

        let schema_left = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let schema_right = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let left_plan = Arc::new(EmptyExec::new(schema_left));
        let right_plan = Arc::new(EmptyExec::new(schema_right));
        let make_join = |join_type: JoinType, null_aware: bool| -> Result<Arc<dyn ExecutionPlan>> {
            Ok(Arc::new(HashJoinExec::try_new(
                left_plan.clone(),
                right_plan.clone(),
                vec![(
                    Arc::new(Column::new("id", 0)) as Arc<dyn PhysicalExpr>,
                    Arc::new(Column::new("id", 0)) as Arc<dyn PhysicalExpr>,
                )],
                None,
                &join_type,
                None,
                PartitionMode::Auto,
                NullEquality::NullEqualsNothing,
                null_aware,
            )?))
        };

        for jt in [
            JoinType::Left,
            JoinType::Right,
            JoinType::LeftSemi,
            JoinType::RightSemi,
            JoinType::LeftAnti,
            JoinType::RightAnti,
        ] {
            let mut builder = GraphBuilder::default();
            assert!(
                builder.build(make_join(jt, false)?)?.is_some(),
                "{jt:?} join should be included in reorderable region"
            );
        }

        let mut full_builder = GraphBuilder::default();
        assert!(
            full_builder
                .build(make_join(JoinType::Full, false)?)?
                .is_none(),
            "Full join remains a reorder boundary"
        );

        let mut null_aware_builder = GraphBuilder::default();
        assert!(
            null_aware_builder
                .build(make_join(JoinType::LeftAnti, true)?)?
                .is_none(),
            "null-aware join remains a reorder boundary"
        );
        Ok(())
    }

    #[test]
    fn test_trivial_projection_is_seen_through_for_region_building() -> Result<()> {
        use datafusion::common::NullEquality;
        use datafusion::physical_plan::joins::PartitionMode;

        let mut builder = GraphBuilder::default();

        // A(a_id) JOIN B(b_id) -> (a_id, b_id)
        let schema_a = Arc::new(Schema::new(vec![Field::new(
            "a_id",
            DataType::Int32,
            false,
        )]));
        let schema_b = Arc::new(Schema::new(vec![Field::new(
            "b_id",
            DataType::Int32,
            false,
        )]));
        let schema_c = Arc::new(Schema::new(vec![Field::new(
            "c_id",
            DataType::Int32,
            false,
        )]));

        let a = Arc::new(EmptyExec::new(schema_a)) as Arc<dyn ExecutionPlan>;
        let b = Arc::new(EmptyExec::new(schema_b)) as Arc<dyn ExecutionPlan>;
        let c = Arc::new(EmptyExec::new(schema_c)) as Arc<dyn ExecutionPlan>;

        let ab = Arc::new(HashJoinExec::try_new(
            a,
            b,
            vec![(
                Arc::new(Column::new("a_id", 0)) as Arc<dyn PhysicalExpr>,
                Arc::new(Column::new("b_id", 0)) as Arc<dyn PhysicalExpr>,
            )],
            None,
            &JoinType::Inner,
            None,
            PartitionMode::Partitioned,
            NullEquality::NullEqualsNothing,
            false, // null_aware
        )?);

        // Trivial projection over AB: identity (same indices) but with renamed aliases.
        let ab_proj = Arc::new(ProjectionExec::try_new(
            [
                ProjectionExpr {
                    expr: Arc::new(Column::new("a_id", 0)),
                    alias: "a_id_renamed".to_string(),
                },
                ProjectionExpr {
                    expr: Arc::new(Column::new("b_id", 1)),
                    alias: "b_id_renamed".to_string(),
                },
            ],
            ab,
        )?);

        // (AB_proj) JOIN C on a_id_renamed = c_id
        let top = Arc::new(HashJoinExec::try_new(
            ab_proj,
            c,
            vec![(
                Arc::new(Column::new("a_id_renamed", 0)) as Arc<dyn PhysicalExpr>,
                Arc::new(Column::new("c_id", 0)) as Arc<dyn PhysicalExpr>,
            )],
            None,
            &JoinType::Inner,
            None,
            PartitionMode::Partitioned,
            NullEquality::NullEqualsNothing,
            false, // null_aware
        )?) as Arc<dyn ExecutionPlan>;

        let Some((graph, _col_map)) = builder.build(top)? else {
            return Err(DataFusionError::Internal("expected a graph".to_string()));
        };
        assert_eq!(
            graph.relation_count(),
            3,
            "trivial projection should be seen through so the region includes A, B, and C"
        );
        Ok(())
    }

    #[test]
    fn test_trivial_projection_permutation_is_seen_through_for_region_building() -> Result<()> {
        use datafusion::common::NullEquality;
        use datafusion::physical_plan::joins::PartitionMode;

        let mut builder = GraphBuilder::default();

        // A(a_id) JOIN B(b_id) -> (a_id, b_id)
        let schema_a = Arc::new(Schema::new(vec![Field::new(
            "a_id",
            DataType::Int32,
            false,
        )]));
        let schema_b = Arc::new(Schema::new(vec![Field::new(
            "b_id",
            DataType::Int32,
            false,
        )]));
        let schema_c = Arc::new(Schema::new(vec![Field::new(
            "c_id",
            DataType::Int32,
            false,
        )]));

        let a = Arc::new(EmptyExec::new(schema_a)) as Arc<dyn ExecutionPlan>;
        let b = Arc::new(EmptyExec::new(schema_b)) as Arc<dyn ExecutionPlan>;
        let c = Arc::new(EmptyExec::new(schema_c)) as Arc<dyn ExecutionPlan>;

        let ab = Arc::new(HashJoinExec::try_new(
            a,
            b,
            vec![(
                Arc::new(Column::new("a_id", 0)) as Arc<dyn PhysicalExpr>,
                Arc::new(Column::new("b_id", 0)) as Arc<dyn PhysicalExpr>,
            )],
            None,
            &JoinType::Inner,
            None,
            PartitionMode::Partitioned,
            NullEquality::NullEqualsNothing,
            false, // null_aware
        )?);

        // Trivial projection over AB: pure permutation of columns (no prune/dup/exprs).
        let ab_proj = Arc::new(ProjectionExec::try_new(
            [
                ProjectionExpr {
                    expr: Arc::new(Column::new("b_id", 1)),
                    alias: "b_first".to_string(),
                },
                ProjectionExpr {
                    expr: Arc::new(Column::new("a_id", 0)),
                    alias: "a_second".to_string(),
                },
            ],
            ab,
        )?);

        // (AB_proj) JOIN C on a_second (idx=1) = c_id
        let top = Arc::new(HashJoinExec::try_new(
            ab_proj,
            c,
            vec![(
                Arc::new(Column::new("a_second", 1)) as Arc<dyn PhysicalExpr>,
                Arc::new(Column::new("c_id", 0)) as Arc<dyn PhysicalExpr>,
            )],
            None,
            &JoinType::Inner,
            None,
            PartitionMode::Partitioned,
            NullEquality::NullEqualsNothing,
            false, // null_aware
        )?) as Arc<dyn ExecutionPlan>;

        let Some((graph, _col_map)) = builder.build(top)? else {
            return Err(DataFusionError::Internal("expected a graph".to_string()));
        };
        assert_eq!(
            graph.relation_count(),
            3,
            "permutation-only projection should be seen through so the region includes A, B, and C"
        );
        Ok(())
    }

    #[test]
    fn test_projection_with_expression_is_boundary_leaf() -> Result<()> {
        use datafusion::common::NullEquality;
        use datafusion::physical_plan::joins::PartitionMode;

        let mut builder = GraphBuilder::default();

        // A(a_id) JOIN B(b_id) -> (a_id, b_id)
        let schema_a = Arc::new(Schema::new(vec![Field::new(
            "a_id",
            DataType::Int32,
            false,
        )]));
        let schema_b = Arc::new(Schema::new(vec![Field::new(
            "b_id",
            DataType::Int32,
            false,
        )]));
        let schema_c = Arc::new(Schema::new(vec![Field::new(
            "c_id",
            DataType::Int32,
            false,
        )]));

        let a = Arc::new(EmptyExec::new(schema_a)) as Arc<dyn ExecutionPlan>;
        let b = Arc::new(EmptyExec::new(schema_b)) as Arc<dyn ExecutionPlan>;
        let c = Arc::new(EmptyExec::new(schema_c)) as Arc<dyn ExecutionPlan>;

        let ab = Arc::new(HashJoinExec::try_new(
            a,
            b,
            vec![(
                Arc::new(Column::new("a_id", 0)) as Arc<dyn PhysicalExpr>,
                Arc::new(Column::new("b_id", 0)) as Arc<dyn PhysicalExpr>,
            )],
            None,
            &JoinType::Inner,
            None,
            PartitionMode::Partitioned,
            NullEquality::NullEqualsNothing,
            false, // null_aware
        )?);

        // Non-trivial projection: contains a computed expression.
        let ab_proj = Arc::new(ProjectionExec::try_new(
            [
                ProjectionExpr {
                    expr: Arc::new(Column::new("a_id", 0)),
                    alias: "a_id_only".to_string(),
                },
                ProjectionExpr {
                    expr: Arc::new(Literal::new(ScalarValue::Int32(Some(1)))),
                    alias: "one".to_string(),
                },
            ],
            ab,
        )?);

        // (AB_proj) JOIN C on a_id_only = c_id
        let top = Arc::new(HashJoinExec::try_new(
            ab_proj,
            c,
            vec![(
                Arc::new(Column::new("a_id_only", 0)) as Arc<dyn PhysicalExpr>,
                Arc::new(Column::new("c_id", 0)) as Arc<dyn PhysicalExpr>,
            )],
            None,
            &JoinType::Inner,
            None,
            PartitionMode::Partitioned,
            NullEquality::NullEqualsNothing,
            false, // null_aware
        )?) as Arc<dyn ExecutionPlan>;

        let Some((graph, _col_map)) = builder.build(top)? else {
            return Err(DataFusionError::Internal("expected a graph".to_string()));
        };
        assert_eq!(
            graph.relation_count(),
            2,
            "projection with expressions should be a boundary leaf so AB is treated as one relation"
        );
        Ok(())
    }

    #[test]
    fn test_column_only_projection_pruning_is_seen_through_for_region_building() -> Result<()> {
        use datafusion::common::NullEquality;
        use datafusion::physical_plan::joins::PartitionMode;

        let mut builder = GraphBuilder::default();

        // A(a_id) JOIN B(b_id) -> (a_id, b_id)
        let schema_a = Arc::new(Schema::new(vec![Field::new(
            "a_id",
            DataType::Int32,
            false,
        )]));
        let schema_b = Arc::new(Schema::new(vec![Field::new(
            "b_id",
            DataType::Int32,
            false,
        )]));
        let schema_c = Arc::new(Schema::new(vec![Field::new(
            "c_id",
            DataType::Int32,
            false,
        )]));

        let a = Arc::new(EmptyExec::new(schema_a)) as Arc<dyn ExecutionPlan>;
        let b = Arc::new(EmptyExec::new(schema_b)) as Arc<dyn ExecutionPlan>;
        let c = Arc::new(EmptyExec::new(schema_c)) as Arc<dyn ExecutionPlan>;

        let ab = Arc::new(HashJoinExec::try_new(
            a,
            b,
            vec![(
                Arc::new(Column::new("a_id", 0)) as Arc<dyn PhysicalExpr>,
                Arc::new(Column::new("b_id", 0)) as Arc<dyn PhysicalExpr>,
            )],
            None,
            &JoinType::Inner,
            None,
            PartitionMode::Partitioned,
            NullEquality::NullEqualsNothing,
            false, // null_aware
        )?);

        // Column-only projection with pruning (drops b_id).
        let ab_proj = Arc::new(ProjectionExec::try_new(
            [ProjectionExpr {
                expr: Arc::new(Column::new("a_id", 0)),
                alias: "a_id_only".to_string(),
            }],
            ab,
        )?);

        // (AB_proj) JOIN C on a_id_only = c_id
        let top = Arc::new(HashJoinExec::try_new(
            ab_proj,
            c,
            vec![(
                Arc::new(Column::new("a_id_only", 0)) as Arc<dyn PhysicalExpr>,
                Arc::new(Column::new("c_id", 0)) as Arc<dyn PhysicalExpr>,
            )],
            None,
            &JoinType::Inner,
            None,
            PartitionMode::Partitioned,
            NullEquality::NullEqualsNothing,
            false, // null_aware
        )?) as Arc<dyn ExecutionPlan>;

        let Some((graph, _col_map)) = builder.build(top)? else {
            return Err(DataFusionError::Internal("expected a graph".to_string()));
        };
        assert_eq!(
            graph.relation_count(),
            3,
            "column-only projection with pruning should be seen through so the region includes A, B, and C"
        );
        Ok(())
    }

    #[test]
    fn test_filter_leaf_adjusts_statistics_and_penalizes_cardinality() -> Result<()> {
        // Build an input plan with exact row count statistics.
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, true)]));
        let input = Arc::new(PlaceholderRowExec::new(schema));

        // Use a predicate shape that the interval analysis doesn't support so we deterministically
        // fall back to `default_selectivity`:
        //
        // (a > 0) OR (a < 0)
        let a = Arc::new(Column::new("a", 0)) as Arc<dyn PhysicalExpr>;
        let gt0 = Arc::new(BinaryExpr::new(
            a.clone(),
            Operator::Gt,
            Arc::new(Literal::new(ScalarValue::Int32(Some(0)))),
        )) as Arc<dyn PhysicalExpr>;
        let lt0 = Arc::new(BinaryExpr::new(
            a,
            Operator::Lt,
            Arc::new(Literal::new(ScalarValue::Int32(Some(0)))),
        )) as Arc<dyn PhysicalExpr>;
        let pred: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(gt0, Operator::Or, lt0));

        let filter = FilterExec::try_new(pred, input)?.with_default_selectivity(50)?;
        let filter: Arc<dyn ExecutionPlan> = Arc::new(filter);

        let mut builder = GraphBuilder::default();
        let _ = builder.visit_plan(filter.clone())?;

        assert_eq!(builder.graph.relation_count(), 1);

        let rel = &builder.graph.relations[0];
        // Keep FilterExec as the boundary leaf (filter-boundary strategy).
        assert_eq!(rel.plan.name(), "FilterExec");

        // Statistics should reflect the estimated selectivity.
        match rel.statistics.num_rows {
            datafusion::common::stats::Precision::Inexact(n) => assert_eq!(n, 1),
            #[expect(clippy::panic)]
            other => panic!("expected Inexact(1) filtered stats, got {other:?}"),
        }

        // Penalize initial cardinality by default_selectivity (50% here).
        assert!(
            (rel.initial_cardinality - 0.5).abs() < 1e-9,
            "expected initial_cardinality ~= 0.5, got {}",
            rel.initial_cardinality
        );
        assert!(
            (rel.base_cardinality - 1.0).abs() < 1e-9,
            "expected base_cardinality ~= 1.0, got {}",
            rel.base_cardinality
        );

        Ok(())
    }

    #[test]
    fn test_penetrate_complex_plan_structure() -> Result<()> {
        use datafusion::common::NullEquality;
        use datafusion::physical_plan::joins::PartitionMode;

        let mut builder = GraphBuilder::default();

        // Create three base relations for complex join testing
        let schema1 = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8, false),
        ]));
        let schema2 = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("value", DataType::Int32, false),
        ]));
        let schema3 = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("category", DataType::Utf8, false),
        ]));

        let table1 = Arc::new(EmptyExec::new(schema1.clone()));
        let table2 = Arc::new(EmptyExec::new(schema2.clone()));
        let table3 = Arc::new(EmptyExec::new(schema3.clone()));

        // Create first join: table1 ⋈ table2
        let left_col1 = Arc::new(Column::new("id", 0)) as Arc<dyn PhysicalExpr>;
        let right_col1 = Arc::new(Column::new("id", 0)) as Arc<dyn PhysicalExpr>;
        let on_conditions1 = vec![(left_col1, right_col1)];

        let join1 = Arc::new(HashJoinExec::try_new(
            table1,
            table2,
            on_conditions1,
            None,
            &JoinType::Inner,
            None,
            PartitionMode::Auto,
            NullEquality::NullEqualsNothing,
            false, // null_aware
        )?);

        // Create second join: (table1 ⋈ table2) ⋈ table3
        let left_col2 = Arc::new(Column::new("id", 0)) as Arc<dyn PhysicalExpr>;
        let right_col2 = Arc::new(Column::new("id", 0)) as Arc<dyn PhysicalExpr>;
        let on_conditions2 = vec![(left_col2, right_col2)];

        let join2 = Arc::new(HashJoinExec::try_new(
            join1,
            table3,
            on_conditions2,
            None,
            &JoinType::Inner,
            None,
            PartitionMode::Auto,
            NullEquality::NullEqualsNothing,
            false, // null_aware
        )?);

        // Test that our enhanced visit_plan can find the joins directly
        // With the new top-down approach, we test the join structure directly
        let result = builder.build(join2)?;

        // Should find the joins and return a graph with multiple relations
        assert!(
            result.is_some(),
            "Should find reorderable joins in complex plan"
        );

        let (graph, _column_map) = match result {
            Some(result) => result,
            None => unreachable!("Should have reorderable joins in test"),
        };

        // Should have 3 relations (table1, table2, table3)
        assert_eq!(graph.relation_count(), 3, "Should find 3 base relations");

        // Should have 2 join edges
        assert_eq!(graph.edges.len(), 2, "Should find 2 join edges");

        Ok(())
    }

    #[test]
    fn test_builder_splits_multi_pair_join_into_binary_edges() -> Result<()> {
        use datafusion::common::NullEquality;
        use datafusion::physical_plan::joins::PartitionMode;

        let mut builder = GraphBuilder::default();

        // Each table has a single column "id" to keep join key construction simple.
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));

        let t1 = Arc::new(EmptyExec::new(schema.clone()));
        let t2 = Arc::new(EmptyExec::new(schema.clone()));
        let t3 = Arc::new(EmptyExec::new(schema.clone()));
        let t4 = Arc::new(EmptyExec::new(schema.clone()));

        // Join t1 ⋈ t2 on id = id
        let join12 = Arc::new(HashJoinExec::try_new(
            t1,
            t2,
            vec![(
                Arc::new(Column::new("id", 0)) as Arc<dyn PhysicalExpr>,
                Arc::new(Column::new("id", 0)) as Arc<dyn PhysicalExpr>,
            )],
            None,
            &JoinType::Inner,
            None,
            PartitionMode::Auto,
            NullEquality::NullEqualsNothing,
            false, // null_aware
        )?);

        // Join t3 ⋈ t4 on id = id
        let join34 = Arc::new(HashJoinExec::try_new(
            t3,
            t4,
            vec![(
                Arc::new(Column::new("id", 0)) as Arc<dyn PhysicalExpr>,
                Arc::new(Column::new("id", 0)) as Arc<dyn PhysicalExpr>,
            )],
            None,
            &JoinType::Inner,
            None,
            PartitionMode::Auto,
            NullEquality::NullEqualsNothing,
            false, // null_aware
        )?);

        // Root join: (t1 ⋈ t2) ⋈ (t3 ⋈ t4) with two independent equi predicates:
        // - t1.id = t3.id  (left index 0, right index 0)
        // - t2.id = t4.id  (left index 1, right index 1)
        //
        // GraphBuilder should emit two *binary* edges ({t1,t3} and {t2,t4}),
        // not a single hyperedge {t1,t2,t3,t4}.
        let root = Arc::new(HashJoinExec::try_new(
            join12,
            join34,
            vec![
                (
                    Arc::new(Column::new("id", 0)) as Arc<dyn PhysicalExpr>,
                    Arc::new(Column::new("id", 0)) as Arc<dyn PhysicalExpr>,
                ),
                (
                    Arc::new(Column::new("id", 1)) as Arc<dyn PhysicalExpr>,
                    Arc::new(Column::new("id", 1)) as Arc<dyn PhysicalExpr>,
                ),
            ],
            None,
            &JoinType::Inner,
            None,
            PartitionMode::Auto,
            NullEquality::NullEqualsNothing,
            false, // null_aware
        )?);

        let (graph, _map) = builder
            .build(root)?
            .ok_or_else(|| DataFusionError::Internal("expected Some(graph)".to_string()))?;

        assert_eq!(graph.relation_count(), 4);

        // We expect:
        // - edge {0,1} from join12
        // - edge {2,3} from join34
        // - edges {0,2} and {1,3} from the root join's two predicates
        assert_eq!(graph.edges.len(), 4);

        assert!(
            graph.edges.iter().all(|e| e.join_set.cardinality() <= 2),
            "expected all edges to be binary (no hyperedge) for this plan"
        );

        let s02 = JoinSet::from_iter([0, 2])?;
        let s13 = JoinSet::from_iter([1, 3])?;
        assert!(
            graph.edges.iter().any(|e| e.join_set == s02),
            "expected an edge connecting relations {{0,2}}"
        );
        assert!(
            graph.edges.iter().any(|e| e.join_set == s13),
            "expected an edge connecting relations {{1,3}}"
        );

        Ok(())
    }

    #[test]
    fn test_builder_keeps_true_multi_relation_predicate_as_hyperedge() -> Result<()> {
        use datafusion::common::{JoinSide, NullEquality};
        use datafusion::physical_plan::joins::PartitionMode;
        use datafusion::physical_plan::joins::utils::{ColumnIndex, JoinFilter};

        let mut builder = GraphBuilder::default();

        // Three base relations with distinct column names to avoid name ambiguity.
        let schema_a = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        let schema_b = Arc::new(Schema::new(vec![Field::new("b", DataType::Int32, false)]));
        let schema_c = Arc::new(Schema::new(vec![Field::new("c", DataType::Int32, false)]));

        let t1 = Arc::new(EmptyExec::new(schema_a.clone()));
        let t2 = Arc::new(EmptyExec::new(schema_b.clone()));
        let t3 = Arc::new(EmptyExec::new(schema_c.clone()));

        // Join t1 ⋈ t2 on a = b
        let join12 = Arc::new(HashJoinExec::try_new(
            t1,
            t2,
            vec![(
                Arc::new(Column::new("a", 0)) as Arc<dyn PhysicalExpr>,
                Arc::new(Column::new("b", 0)) as Arc<dyn PhysicalExpr>,
            )],
            None,
            &JoinType::Inner,
            None,
            PartitionMode::Auto,
            NullEquality::NullEqualsNothing,
            false, // null_aware
        )?);

        // Root join: (t1 ⋈ t2) ⋈ t3 on a = c, plus a filter that truly depends on all 3 relations:
        // (a + b) > c
        //
        // This conjunct cannot be split into binary predicates, so GraphBuilder must keep it as a
        // hyperedge with join_set {t1,t2,t3}.
        let filter_column_indices = vec![
            ColumnIndex {
                side: JoinSide::Left,
                index: 0, // a
            },
            ColumnIndex {
                side: JoinSide::Left,
                index: 1, // b
            },
            ColumnIndex {
                side: JoinSide::Right,
                index: 0, // c
            },
        ];

        let filter_expr: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("a", 0)),
                Operator::Plus,
                Arc::new(Column::new("b", 1)),
            )),
            Operator::Gt,
            Arc::new(Column::new("c", 2)),
        ));

        let filter_schema = Arc::new(Schema::new(vec![
            join12.schema().field(0).clone(),
            join12.schema().field(1).clone(),
            schema_c.field(0).clone(),
        ]));

        let join_filter = JoinFilter::new(filter_expr, filter_column_indices, filter_schema);

        let root = Arc::new(HashJoinExec::try_new(
            join12,
            t3,
            vec![(
                Arc::new(Column::new("a", 0)) as Arc<dyn PhysicalExpr>,
                Arc::new(Column::new("c", 0)) as Arc<dyn PhysicalExpr>,
            )],
            Some(join_filter),
            &JoinType::Inner,
            None,
            PartitionMode::Auto,
            NullEquality::NullEqualsNothing,
            false, // null_aware
        )?);

        let (graph, _map) = builder
            .build(root)?
            .ok_or_else(|| DataFusionError::Internal("expected Some(graph)".to_string()))?;

        assert_eq!(graph.relation_count(), 3);

        // Ensure we have at least one hyperedge with 3 relations.
        assert!(
            graph.edges.iter().any(|e| e.join_set.cardinality() == 3),
            "expected a 3-relation hyperedge from the (a + b) > c predicate"
        );

        Ok(())
    }

    #[test]
    fn test_visit_inner_join_applies_hash_join_projection() -> Result<()> {
        use datafusion::common::NullEquality;
        use datafusion::logical_expr::JoinType;
        use datafusion::physical_plan::joins::PartitionMode;

        let mut builder = GraphBuilder::default();

        // Two base relations, each with 2 columns, to test projection reorder/drop.
        let schema_left = Arc::new(Schema::new(vec![
            Field::new("l0", DataType::Int32, false),
            Field::new("l1", DataType::Int32, false),
        ]));
        let schema_right = Arc::new(Schema::new(vec![
            Field::new("r0", DataType::Int32, false),
            Field::new("r1", DataType::Int32, false),
        ]));

        let left_plan = Arc::new(EmptyExec::new(schema_left.clone()));
        let right_plan = Arc::new(EmptyExec::new(schema_right.clone()));

        // Join on l0 = r0
        let on_conditions = vec![(
            Arc::new(Column::new("l0", 0)) as Arc<dyn PhysicalExpr>,
            Arc::new(Column::new("r0", 0)) as Arc<dyn PhysicalExpr>,
        )];

        // Projection selects [r1, l0, r0] from the join output:
        // join output (no projection) would be [l0, l1, r0, r1]
        let projection = Some(vec![3usize, 0usize, 2usize]);

        let join_plan = Arc::new(HashJoinExec::try_new(
            left_plan,
            right_plan,
            on_conditions,
            None,
            &JoinType::Inner,
            projection,
            PartitionMode::Auto,
            NullEquality::NullEqualsNothing,
            false, // null_aware
        )?);

        let output_map = builder.visit_hash_join(&join_plan)?;

        // After applying projection [3,0,2], output_map should have length 3.
        assert_eq!(output_map.len(), 3);

        // The first projected column is r1, which is stable (relation 1, col 1).
        match &output_map[0] {
            ColumnMapEntry::Stable {
                relation_id,
                column_index,
            } => {
                assert_eq!(*relation_id, 1);
                assert_eq!(*column_index, 1);
            }
            _ => unreachable!("expected Stable for projected r1"),
        }

        // Second is l0 => (relation 0, col 0)
        match &output_map[1] {
            ColumnMapEntry::Stable {
                relation_id,
                column_index,
            } => {
                assert_eq!(*relation_id, 0);
                assert_eq!(*column_index, 0);
            }
            _ => unreachable!("expected Stable for projected l0"),
        }

        // Third is r0 => (relation 1, col 0)
        match &output_map[2] {
            ColumnMapEntry::Stable {
                relation_id,
                column_index,
            } => {
                assert_eq!(*relation_id, 1);
                assert_eq!(*column_index, 0);
            }
            _ => unreachable!("expected Stable for projected r0"),
        }

        Ok(())
    }

    #[test]
    fn test_visit_sort_merge_join_is_treated_as_boundary_leaf() -> Result<()> {
        use datafusion::common::NullEquality;
        use datafusion::physical_expr::expressions::Column;
        use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
        use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode, SortMergeJoinExec};

        // Two base relations joined by a SortMergeJoinExec. JoinReorder must treat
        // SortMergeJoinExec as an opaque boundary leaf (no descent), regardless of how its
        // join type is set. Wrap it under a HashJoinExec so we get one reorderable join
        // node plus the SMJ sub-tree as a single relation node.
        let smj_left_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let smj_right_schema =
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let smj_left = Arc::new(EmptyExec::new(smj_left_schema.clone()));
        let smj_right = Arc::new(EmptyExec::new(smj_right_schema.clone()));

        let smj_on = vec![(
            Arc::new(Column::new("id", 0)) as Arc<dyn PhysicalExpr>,
            Arc::new(Column::new("id", 0)) as Arc<dyn PhysicalExpr>,
        )];
        let sort_options = vec![datafusion::arrow::compute::SortOptions::default()];
        let smj = Arc::new(SortMergeJoinExec::try_new(
            smj_left,
            smj_right,
            smj_on,
            None,
            JoinType::Inner,
            sort_options,
            NullEquality::NullEqualsNothing,
        )?) as Arc<dyn ExecutionPlan>;

        // Outer HashJoinExec joining the SMJ output to a third base relation.
        let outer_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let outer_right = Arc::new(EmptyExec::new(outer_schema.clone()));

        let outer_on = vec![(
            Arc::new(Column::new("id", 0)) as Arc<dyn PhysicalExpr>,
            Arc::new(Column::new("id", 0)) as Arc<dyn PhysicalExpr>,
        )];
        let outer = Arc::new(HashJoinExec::try_new(
            smj,
            outer_right,
            outer_on,
            None,
            &JoinType::Inner,
            None,
            PartitionMode::Auto,
            NullEquality::NullEqualsNothing,
            false,
        )?) as Arc<dyn ExecutionPlan>;

        let mut builder = GraphBuilder::default();
        let result = builder.build(outer)?;
        let (graph, _) = result.ok_or_else(|| {
            DataFusionError::Internal(
                "expected reorderable region rooted at outer hash join".to_string(),
            )
        })?;

        // Two relations: the SMJ sub-tree as one leaf, and the third table as another.
        assert_eq!(
            graph.relation_count(),
            2,
            "SortMergeJoinExec sub-tree must collapse into a single boundary leaf"
        );
        assert_eq!(graph.edges.len(), 1);

        // Silence unused-import warning from LexOrdering/PhysicalSortExpr in newer datafusion
        let _ = std::marker::PhantomData::<(LexOrdering, PhysicalSortExpr)>;
        Ok(())
    }

    #[test]
    fn test_filter_selectivity_decimal_compound_ranges_and_in_list() -> Result<()> {
        let builder = GraphBuilder::default();
        let schema = Arc::new(Schema::new(vec![
            Field::new("profit", DataType::Decimal128(7, 2), true),
            Field::new("price", DataType::Decimal128(7, 2), true),
            Field::new("year", DataType::Int32, true),
            Field::new("state", DataType::Utf8View, true),
        ]));

        let mut stats = datafusion::common::Statistics::new_unknown(&schema);
        // profit in [-10000.00, 10000.00] -> unscaled [-1_000_000, 1_000_000] (width = 2_000_001)
        stats.column_statistics[0].min_value =
            Precision::Exact(ScalarValue::Decimal128(Some(-1_000_000), 7, 2));
        stats.column_statistics[0].max_value =
            Precision::Exact(ScalarValue::Decimal128(Some(1_000_000), 7, 2));
        // price in [0.00, 300.00] -> unscaled [0, 30_000] (width = 30_001)
        stats.column_statistics[1].min_value =
            Precision::Exact(ScalarValue::Decimal128(Some(0), 7, 2));
        stats.column_statistics[1].max_value =
            Precision::Exact(ScalarValue::Decimal128(Some(30_000), 7, 2));
        // year in [1900, 2100] (width = 201)
        stats.column_statistics[2].min_value = Precision::Exact(ScalarValue::Int32(Some(1900)));
        stats.column_statistics[2].max_value = Precision::Exact(ScalarValue::Int32(Some(2100)));
        // state NDV = 50
        stats.column_statistics[3].distinct_count = Precision::Exact(50);

        let dec_between = |col_name: &str, col_idx: usize, lo: i128, hi: i128| {
            let c: Arc<dyn PhysicalExpr> = Arc::new(Column::new(col_name, col_idx));
            let ge: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
                Arc::clone(&c),
                Operator::GtEq,
                Arc::new(Literal::new(ScalarValue::Decimal128(Some(lo), 7, 2))),
            ));
            let le: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
                c,
                Operator::LtEq,
                Arc::new(Literal::new(ScalarValue::Decimal128(Some(hi), 7, 2))),
            ));
            Arc::new(BinaryExpr::new(ge, Operator::And, le)) as Arc<dyn PhysicalExpr>
        };

        // Q85 profit filter: [100, 200] OR [150, 300] OR [50, 250] => merged [50.00, 300.00]
        // (25,001 / 2,000,001 ~= 0.0125, NOT 0.20 fallback and NOT ~0.58 naive independent AND/OR).
        let profit_or: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(BinaryExpr::new(
                dec_between("profit", 0, 10_000, 20_000),
                Operator::Or,
                dec_between("profit", 0, 15_000, 30_000),
            )),
            Operator::Or,
            dec_between("profit", 0, 5_000, 25_000),
        ));
        let profit_sel = builder.estimate_filter_selectivity(&profit_or, &schema, &stats, 20);
        let expected_profit = 25_000.0 / 2_000_000.0;
        assert!(
            (profit_sel - expected_profit).abs() < 1e-6,
            "profit_sel={profit_sel}, expected={expected_profit}"
        );

        // Combined with price ([100, 150] OR [50, 100] OR [150, 200] => [50.00, 200.00] => 15,000 / 30,000)
        let price_or: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(BinaryExpr::new(
                dec_between("price", 1, 10_000, 15_000),
                Operator::Or,
                dec_between("price", 1, 5_000, 10_000),
            )),
            Operator::Or,
            dec_between("price", 1, 15_000, 20_000),
        ));
        let ws_pred: Arc<dyn PhysicalExpr> =
            Arc::new(BinaryExpr::new(profit_or, Operator::And, price_or));
        let ws_sel = builder.estimate_filter_selectivity(&ws_pred, &schema, &stats, 20);
        let expected_ws = expected_profit * (15_000.0 / 30_000.0);
        assert!(
            (ws_sel - expected_ws).abs() < 1e-6,
            "ws_sel={ws_sel}, expected={expected_ws}"
        );

        // InListExpr with distinct_count (9 states out of 50 => 0.18)
        let states = ["SC", "IN", "VA", "WA", "KS", "KY", "SD", "WI", "NE"]
            .into_iter()
            .map(|s| {
                Arc::new(Literal::new(ScalarValue::Utf8View(Some(s.to_string()))))
                    as Arc<dyn PhysicalExpr>
            })
            .collect();
        let in_list = datafusion::physical_expr::expressions::in_list(
            Arc::new(Column::new("state", 3)),
            states,
            &false,
            &schema,
        )?;
        let in_sel = builder.estimate_filter_selectivity(&in_list, &schema, &stats, 20);
        assert!((in_sel - 0.18).abs() < 1e-9, "in_sel={in_sel}");

        // Partial conjunction: `year = 2001` (1/201) AND unknown `state` (when NDV is cleared)
        // preserves `1/201 * 0.20` instead of discarding `1/201`.
        stats.column_statistics[3].distinct_count = Precision::Absent;
        let year_eq: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("year", 2)),
            Operator::Eq,
            Arc::new(Literal::new(ScalarValue::Int32(Some(2001)))),
        ));
        let partial_and: Arc<dyn PhysicalExpr> =
            Arc::new(BinaryExpr::new(year_eq, Operator::And, in_list));
        let partial_sel = builder.estimate_filter_selectivity(&partial_and, &schema, &stats, 20);
        let expected_partial = (1.0 / 201.0) * 0.20;
        assert!(
            (partial_sel - expected_partial).abs() < 1e-9,
            "partial_sel={partial_sel}, expected={expected_partial}"
        );

        // Floating-point compound equality (`f = 1.0 AND f >= 0.0`) must NOT collapse to 0.0
        // zero-width interval; it must use distinct_count (or fallback when absent).
        let float_schema = Arc::new(Schema::new(vec![
            Field::new("f", DataType::Float64, true),
            Field::new("k", DataType::Int32, true),
        ]));
        let mut float_stats = datafusion::common::Statistics::new_unknown(&float_schema);
        float_stats.column_statistics[0].min_value =
            Precision::Exact(ScalarValue::Float64(Some(0.0)));
        float_stats.column_statistics[0].max_value =
            Precision::Exact(ScalarValue::Float64(Some(10.0)));
        float_stats.column_statistics[0].distinct_count = Precision::Exact(5);
        float_stats.column_statistics[1].distinct_count = Precision::Exact(10);

        let float_compound: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("f", 0)),
                Operator::Eq,
                Arc::new(Literal::new(ScalarValue::Float64(Some(1.0)))),
            )),
            Operator::And,
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("f", 0)),
                Operator::GtEq,
                Arc::new(Literal::new(ScalarValue::Float64(Some(0.0)))),
            )),
        ));
        let float_sel =
            builder.estimate_filter_selectivity(&float_compound, &float_schema, &float_stats, 20);
        assert!(
            (float_sel - 0.2).abs() < 1e-9,
            "float_sel={float_sel}, expected=0.2"
        );

        // `k NOT IN (1, NULL)` must evaluate to 0.0 selectivity under SQL three-valued logic.
        let not_in_with_null = datafusion::physical_expr::expressions::in_list(
            Arc::new(Column::new("k", 1)),
            vec![
                Arc::new(Literal::new(ScalarValue::Int32(Some(1)))),
                Arc::new(Literal::new(ScalarValue::Int32(None))),
            ],
            &true,
            &float_schema,
        )?;
        let not_in_null_sel =
            builder.estimate_filter_selectivity(&not_in_with_null, &float_schema, &float_stats, 20);
        assert_eq!(not_in_null_sel, 0.0);

        // Duplicate non-null literals in `k NOT IN (1, 1, 2)` deduplicate to 2 out of NDV=10 => 0.8.
        let not_in_dups = datafusion::physical_expr::expressions::in_list(
            Arc::new(Column::new("k", 1)),
            vec![
                Arc::new(Literal::new(ScalarValue::Int32(Some(1)))),
                Arc::new(Literal::new(ScalarValue::Int32(Some(1)))),
                Arc::new(Literal::new(ScalarValue::Int32(Some(2)))),
            ],
            &true,
            &float_schema,
        )?;
        let not_in_dups_sel =
            builder.estimate_filter_selectivity(&not_in_dups, &float_schema, &float_stats, 20);
        assert!(
            (not_in_dups_sel - 0.8).abs() < 1e-9,
            "not_in_dups_sel={not_in_dups_sel}"
        );

        // Sparse discrete column (`min = 0, max = 1_000_000_000, distinct_count = 2`):
        // `k = 0 AND k >= 0` must preserve `1 / NDV = 0.5` rather than `1 / 1_000_000_001`.
        float_stats.column_statistics[1].min_value = Precision::Exact(ScalarValue::Int32(Some(0)));
        float_stats.column_statistics[1].max_value =
            Precision::Exact(ScalarValue::Int32(Some(1_000_000_000)));
        float_stats.column_statistics[1].distinct_count = Precision::Exact(2);
        let sparse_compound: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("k", 1)),
                Operator::Eq,
                Arc::new(Literal::new(ScalarValue::Int32(Some(0)))),
            )),
            Operator::And,
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("k", 1)),
                Operator::GtEq,
                Arc::new(Literal::new(ScalarValue::Int32(Some(0)))),
            )),
        ));
        let sparse_sel =
            builder.estimate_filter_selectivity(&sparse_compound, &float_schema, &float_stats, 20);
        assert!(
            (sparse_sel - 0.5).abs() < 1e-9,
            "sparse_sel={sparse_sel}, expected=0.5"
        );

        // Intersected inequalities forming a singleton (`f >= 1.0 AND f <= 1.0` on [0, 10]) and
        // inclusive endpoint predicates (`f <= 0.0`, `f >= 10.0`) must not collapse to 0.0.
        let float_singleton_and: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("f", 0)),
                Operator::GtEq,
                Arc::new(Literal::new(ScalarValue::Float64(Some(1.0)))),
            )),
            Operator::And,
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("f", 0)),
                Operator::LtEq,
                Arc::new(Literal::new(ScalarValue::Float64(Some(1.0)))),
            )),
        ));
        let singleton_sel = builder.estimate_filter_selectivity(
            &float_singleton_and,
            &float_schema,
            &float_stats,
            20,
        );
        assert!(singleton_sel > 0.0, "singleton_sel={singleton_sel}");

        let float_le_min: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("f", 0)),
            Operator::LtEq,
            Arc::new(Literal::new(ScalarValue::Float64(Some(0.0)))),
        ));
        let float_ge_max: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("f", 0)),
            Operator::GtEq,
            Arc::new(Literal::new(ScalarValue::Float64(Some(10.0)))),
        ));
        assert!(
            (builder.estimate_filter_selectivity(&float_le_min, &float_schema, &float_stats, 20)
                - 0.2)
                .abs()
                < 1e-9
        );
        assert!(
            (builder.estimate_filter_selectivity(&float_ge_max, &float_schema, &float_stats, 20)
                - 0.2)
                .abs()
                < 1e-9
        );

        // Out-of-bounds literals in `NOT IN` (`k NOT IN (101..110)` when `k` is in [1, 10], NDV=10)
        // must be excluded before computing match fraction, yielding selectivity 1.0 instead of 0.0.
        float_stats.column_statistics[1].min_value = Precision::Exact(ScalarValue::Int32(Some(1)));
        float_stats.column_statistics[1].max_value = Precision::Exact(ScalarValue::Int32(Some(10)));
        float_stats.column_statistics[1].distinct_count = Precision::Exact(10);
        let out_of_range_not_in = datafusion::physical_expr::expressions::in_list(
            Arc::new(Column::new("k", 1)),
            (101..=110)
                .map(|v| {
                    Arc::new(Literal::new(ScalarValue::Int32(Some(v)))) as Arc<dyn PhysicalExpr>
                })
                .collect(),
            &true,
            &float_schema,
        )?;
        let oor_sel = builder.estimate_filter_selectivity(
            &out_of_range_not_in,
            &float_schema,
            &float_stats,
            20,
        );
        assert!((oor_sel - 1.0).abs() < 1e-9, "oor_sel={oor_sel}");

        Ok(())
    }

    #[test]
    fn test_projection_and_projected_filter_leaves_remap_column_statistics() -> Result<()> {
        use datafusion::common::NullEquality;
        use datafusion::physical_plan::Partitioning;
        use datafusion::physical_plan::joins::PartitionMode;
        use sail_physical_plan::shared_cte::SharedCte;

        use crate::join_reorder::cardinality_estimator::CardinalityEstimator;
        use crate::join_reorder::join_set::JoinSet;

        // Base table schema: (year [1900..2100], id [1..1_000_000]), 1,000,000 rows, absent NDV.
        let base_schema = Arc::new(Schema::new(vec![
            Field::new("year", DataType::Int32, false),
            Field::new("id", DataType::Int32, false),
        ]));
        let mut base_stats = datafusion::common::Statistics::new_unknown(&base_schema);
        base_stats.num_rows = Precision::Exact(1_000_000);
        base_stats.column_statistics[0].min_value =
            Precision::Exact(ScalarValue::Int32(Some(1900)));
        base_stats.column_statistics[0].max_value =
            Precision::Exact(ScalarValue::Int32(Some(2100)));
        base_stats.column_statistics[1].min_value = Precision::Exact(ScalarValue::Int32(Some(1)));
        base_stats.column_statistics[1].max_value =
            Precision::Exact(ScalarValue::Int32(Some(1_000_000)));

        let make_base = |cte_id: usize| -> Arc<dyn ExecutionPlan> {
            let cte = SharedCte::new(
                cte_id,
                format!("base_{cte_id}"),
                Partitioning::UnknownPartitioning(1),
            );
            Arc::new(SharedCteScanExec::new(
                Arc::new(cte),
                Arc::clone(&base_schema),
                &base_stats,
                None,
            ))
        };

        // Right-hand join table: (id [1..1_000_000]), 1,000,000 rows, absent NDV.
        let right_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let mut right_stats = datafusion::common::Statistics::new_unknown(&right_schema);
        right_stats.num_rows = Precision::Exact(1_000_000);
        right_stats.column_statistics[0].min_value = Precision::Exact(ScalarValue::Int32(Some(1)));
        right_stats.column_statistics[0].max_value =
            Precision::Exact(ScalarValue::Int32(Some(1_000_000)));
        let make_right = |cte_id: usize| -> Arc<dyn ExecutionPlan> {
            let cte = SharedCte::new(
                cte_id,
                format!("right_{cte_id}"),
                Partitioning::UnknownPartitioning(1),
            );
            Arc::new(SharedCteScanExec::new(
                Arc::new(cte),
                Arc::clone(&right_schema),
                &right_stats,
                None,
            ))
        };

        // Case 1: Non-trivial ProjectionExec projecting `(id@1, year@0 + 1)`.
        // Output column 0 is `id` ([1..1_000_000]), NOT `year` ([1900..2100]).
        let year_plus_one: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("year", 0)),
            Operator::Plus,
            Arc::new(Literal::new(ScalarValue::Int32(Some(1)))),
        ));
        let proj_leaf: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(
            vec![
                ProjectionExpr::new(Arc::new(Column::new("id", 1)), "id".to_string()),
                ProjectionExpr::new(year_plus_one, "next_year".to_string()),
            ],
            make_base(1),
        )?);
        let join1: Arc<dyn ExecutionPlan> = Arc::new(HashJoinExec::try_new(
            proj_leaf,
            make_right(2),
            vec![(
                Arc::new(Column::new("id", 0)),
                Arc::new(Column::new("id", 0)),
            )],
            None,
            &JoinType::Inner,
            None,
            PartitionMode::Auto,
            NullEquality::NullEqualsNothing,
            false,
        )?);
        let (graph1, _) = GraphBuilder::default()
            .build(join1)?
            .ok_or_else(|| DataFusionError::Internal("expected reorderable graph".to_string()))?;
        let mut est1 = CardinalityEstimator::new(graph1);
        let card1 = est1.estimate_cardinality(JoinSet::from_iter([0, 1])?)?;
        // TDom(id) = 1,000,000 => 1e12 / 1e6 = 1,000,000 (would be ~4.975e9 if year's 201 leaked).
        assert!((card1 - 1_000_000.0).abs() < 1e-3, "card1={card1}");

        // Case 2: FilterExec (`year@0 = 2000`) with embedded projection `Some(vec![1])` outputting `[id]`.
        let year_eq_2000: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("year", 0)),
            Operator::Eq,
            Arc::new(Literal::new(ScalarValue::Int32(Some(2000)))),
        ));
        let filter_leaf: Arc<dyn ExecutionPlan> = Arc::new(
            datafusion::physical_plan::filter::FilterExecBuilder::new(year_eq_2000, make_base(3))
                .apply_projection(Some(vec![1]))?
                .build()?,
        );
        let join2: Arc<dyn ExecutionPlan> = Arc::new(HashJoinExec::try_new(
            filter_leaf,
            make_right(4),
            vec![(
                Arc::new(Column::new("id", 0)),
                Arc::new(Column::new("id", 0)),
            )],
            None,
            &JoinType::Inner,
            None,
            PartitionMode::Auto,
            NullEquality::NullEqualsNothing,
            false,
        )?);
        let (graph2, _) = GraphBuilder::default()
            .build(join2)?
            .ok_or_else(|| DataFusionError::Internal("expected reorderable graph".to_string()))?;
        let mut est2 = CardinalityEstimator::new(graph2);
        let card2 = est2.estimate_cardinality(JoinSet::from_iter([0, 1])?)?;
        let expected_filtered = 1_000_000.0 / 201.0;
        assert!(
            (card2 - expected_filtered).abs() < 1e-3,
            "card2={card2}, expected={expected_filtered}"
        );

        Ok(())
    }

    #[test]
    fn test_duplicate_field_names_and_sparse_endpoint_ranges_in_filter_selectivity() -> Result<()> {
        let builder = GraphBuilder::default();

        // Physical schema with duplicate field names `"k"` (e.g. post-join boundary leaf):
        // - slot 0: k in [1, 10], NDV = 10
        // - slot 1: k in [100, 199], NDV = 100
        let dup_schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int32, false),
            Field::new("k", DataType::Int32, false),
        ]));
        let mut dup_stats = datafusion::common::Statistics::new_unknown(&dup_schema);
        dup_stats.column_statistics[0].min_value = Precision::Exact(ScalarValue::Int32(Some(1)));
        dup_stats.column_statistics[0].max_value = Precision::Exact(ScalarValue::Int32(Some(10)));
        dup_stats.column_statistics[0].distinct_count = Precision::Exact(10);
        dup_stats.column_statistics[1].min_value = Precision::Exact(ScalarValue::Int32(Some(100)));
        dup_stats.column_statistics[1].max_value = Precision::Exact(ScalarValue::Int32(Some(199)));
        dup_stats.column_statistics[1].distinct_count = Precision::Exact(100);

        // Compound range on slot 1 (`k@1 >= 120 AND k@1 <= 139` => 20 / 100 = 0.20, NOT 0.0 from slot 0).
        let range_slot1: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("k", 1)),
                Operator::GtEq,
                Arc::new(Literal::new(ScalarValue::Int32(Some(120)))),
            )),
            Operator::And,
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("k", 1)),
                Operator::LtEq,
                Arc::new(Literal::new(ScalarValue::Int32(Some(139)))),
            )),
        ));
        let range_sel =
            builder.estimate_filter_selectivity(&range_slot1, &dup_schema, &dup_stats, 20);
        assert!((range_sel - 0.20).abs() < 1e-9, "range_sel={range_sel}");

        // IN-list on slot 1 (`k@1 IN (120, 130)` => 2 / 100 = 0.02, NOT 0.0 from slot 0).
        let in_slot1 = datafusion::physical_expr::expressions::in_list(
            Arc::new(Column::new("k", 1)),
            vec![
                Arc::new(Literal::new(ScalarValue::Int32(Some(120)))),
                Arc::new(Literal::new(ScalarValue::Int32(Some(130)))),
            ],
            &false,
            &dup_schema,
        )?;
        let in_sel = builder.estimate_filter_selectivity(&in_slot1, &dup_schema, &dup_stats, 20);
        assert!((in_sel - 0.02).abs() < 1e-9, "in_sel={in_sel}");

        // Binary equality on slot 1 (`k@1 = 120` => 1 / 100 = 0.01, NOT 0.0 from slot 0).
        let eq_slot1: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("k", 1)),
            Operator::Eq,
            Arc::new(Literal::new(ScalarValue::Int32(Some(120)))),
        ));
        let eq_sel = builder.estimate_filter_selectivity(&eq_slot1, &dup_schema, &dup_stats, 20);
        assert!((eq_sel - 0.01).abs() < 1e-9, "eq_sel={eq_sel}");

        // Sparse range regression: values {0, 1_000_000_000} with NDV = 2.
        // Both `k <= 1` and `k >= 0 AND k <= 1` cover the known endpoint 0 and must estimate 0.5
        // rather than collapsing to ~2e-9.
        let sparse_schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, false)]));
        let mut sparse_stats = datafusion::common::Statistics::new_unknown(&sparse_schema);
        sparse_stats.column_statistics[0].min_value = Precision::Exact(ScalarValue::Int32(Some(0)));
        sparse_stats.column_statistics[0].max_value =
            Precision::Exact(ScalarValue::Int32(Some(1_000_000_000)));
        sparse_stats.column_statistics[0].distinct_count = Precision::Exact(2);

        let k_le_1: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("k", 0)),
            Operator::LtEq,
            Arc::new(Literal::new(ScalarValue::Int32(Some(1)))),
        ));
        let k_ge_0: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("k", 0)),
            Operator::GtEq,
            Arc::new(Literal::new(ScalarValue::Int32(Some(0)))),
        ));
        let k_between_0_1: Arc<dyn PhysicalExpr> =
            Arc::new(BinaryExpr::new(k_ge_0, Operator::And, Arc::clone(&k_le_1)));

        let sel_single =
            builder.estimate_filter_selectivity(&k_le_1, &sparse_schema, &sparse_stats, 20);
        let sel_compound =
            builder.estimate_filter_selectivity(&k_between_0_1, &sparse_schema, &sparse_stats, 20);
        assert!((sel_single - 0.5).abs() < 1e-9, "sel_single={sel_single}");
        assert!(
            (sel_compound - 0.5).abs() < 1e-9,
            "sel_compound={sel_compound}"
        );

        // Continuous strict-inequality endpoint regression: Float64 bounds [0.0, 1e9], NDV = 2.
        // `f > 0.0 AND f <= 1.0` excludes `0.0` (open lower bound), so it must NOT trigger the
        // `1 / NDV = 0.5` endpoint floor (`~1e-9`), whereas `f >= 0.0 AND f <= 1.0` includes `0.0`
        // (`0.5`), and `f > 1.0 AND f <= 1.0` is empty (`0.0`).
        let sparse_f_schema =
            Arc::new(Schema::new(vec![Field::new("f", DataType::Float64, false)]));
        let mut sparse_f_stats = datafusion::common::Statistics::new_unknown(&sparse_f_schema);
        sparse_f_stats.column_statistics[0].min_value =
            Precision::Exact(ScalarValue::Float64(Some(0.0)));
        sparse_f_stats.column_statistics[0].max_value =
            Precision::Exact(ScalarValue::Float64(Some(1_000_000_000.0)));
        sparse_f_stats.column_statistics[0].distinct_count = Precision::Exact(2);

        let f_gt_0_le_1: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("f", 0)),
                Operator::Gt,
                Arc::new(Literal::new(ScalarValue::Float64(Some(0.0)))),
            )),
            Operator::And,
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("f", 0)),
                Operator::LtEq,
                Arc::new(Literal::new(ScalarValue::Float64(Some(1.0)))),
            )),
        ));
        let f_ge_0_le_1: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("f", 0)),
                Operator::GtEq,
                Arc::new(Literal::new(ScalarValue::Float64(Some(0.0)))),
            )),
            Operator::And,
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("f", 0)),
                Operator::LtEq,
                Arc::new(Literal::new(ScalarValue::Float64(Some(1.0)))),
            )),
        ));
        let f_empty: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("f", 0)),
                Operator::Gt,
                Arc::new(Literal::new(ScalarValue::Float64(Some(1.0)))),
            )),
            Operator::And,
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("f", 0)),
                Operator::LtEq,
                Arc::new(Literal::new(ScalarValue::Float64(Some(1.0)))),
            )),
        ));

        let sel_open = builder.estimate_filter_selectivity(
            &f_gt_0_le_1,
            &sparse_f_schema,
            &sparse_f_stats,
            20,
        );
        let sel_closed = builder.estimate_filter_selectivity(
            &f_ge_0_le_1,
            &sparse_f_schema,
            &sparse_f_stats,
            20,
        );
        let sel_empty =
            builder.estimate_filter_selectivity(&f_empty, &sparse_f_schema, &sparse_f_stats, 20);
        assert!(
            (sel_open - 1e-9).abs() < 1e-12,
            "sel_open={sel_open}, expected=1e-9"
        );
        assert!(
            (sel_closed - 0.5).abs() < 1e-9,
            "sel_closed={sel_closed}, expected=0.5"
        );
        assert_eq!(sel_empty, 0.0);

        // Large 64-bit discrete precision regression (>= 2^53 where f64 loses unit precision):
        // Int64 min = max = 9007199254740992 (2^53), absent NDV:
        // `k > 2^53 AND k <= 2^53` must evaluate to exact 0.0 (not 1.0), and `k < 2^53 + 1` to 1.0.
        let big_int: i64 = 1_i64 << 53;
        let i64_schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        let mut i64_stats = datafusion::common::Statistics::new_unknown(&i64_schema);
        i64_stats.column_statistics[0].min_value =
            Precision::Exact(ScalarValue::Int64(Some(big_int)));
        i64_stats.column_statistics[0].max_value =
            Precision::Exact(ScalarValue::Int64(Some(big_int)));

        let big_empty: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("k", 0)),
                Operator::Gt,
                Arc::new(Literal::new(ScalarValue::Int64(Some(big_int)))),
            )),
            Operator::And,
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("k", 0)),
                Operator::LtEq,
                Arc::new(Literal::new(ScalarValue::Int64(Some(big_int)))),
            )),
        ));
        let big_lt_next: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("k", 0)),
            Operator::Lt,
            Arc::new(Literal::new(ScalarValue::Int64(Some(big_int + 1)))),
        ));
        assert_eq!(
            builder.estimate_filter_selectivity(&big_empty, &i64_schema, &i64_stats, 20),
            0.0
        );
        assert_eq!(
            builder.estimate_filter_selectivity(&big_lt_next, &i64_schema, &i64_stats, 20),
            1.0
        );

        // Extreme finite Float64 span overflow regression (`[-1e308, 1e308]` overflows `max - min`
        // to `+inf`): full-domain `f >= -1e308 AND f <= 1e308` and single comparisons must stay
        // finite and positive rather than producing `0.0` or `NaN`.
        let mut huge_f_stats = datafusion::common::Statistics::new_unknown(&sparse_f_schema);
        huge_f_stats.column_statistics[0].min_value =
            Precision::Exact(ScalarValue::Float64(Some(-1e308)));
        huge_f_stats.column_statistics[0].max_value =
            Precision::Exact(ScalarValue::Float64(Some(1e308)));
        let huge_full_range: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("f", 0)),
                Operator::GtEq,
                Arc::new(Literal::new(ScalarValue::Float64(Some(-1e308)))),
            )),
            Operator::And,
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("f", 0)),
                Operator::LtEq,
                Arc::new(Literal::new(ScalarValue::Float64(Some(1e308)))),
            )),
        ));
        let huge_single_cmp: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("f", 0)),
            Operator::LtEq,
            Arc::new(Literal::new(ScalarValue::Float64(Some(0.0)))),
        ));
        let huge_full_sel = builder.estimate_filter_selectivity(
            &huge_full_range,
            &sparse_f_schema,
            &huge_f_stats,
            20,
        );
        let huge_single_sel = builder.estimate_filter_selectivity(
            &huge_single_cmp,
            &sparse_f_schema,
            &huge_f_stats,
            20,
        );
        assert!(
            huge_full_sel.is_finite() && huge_full_sel > 0.0,
            "huge_full_sel={huge_full_sel}"
        );
        assert!(
            huge_single_sel.is_finite() && huge_single_sel > 0.0,
            "huge_single_sel={huge_single_sel}"
        );

        // Lossy fractional Decimal128 (> 2^53 unscaled ticks) regression:
        // Decimal128(18, 2) bounds 90071992547409.92..90071992547409.93 must not collapse to the
        // same f64 and turn `x > 90071992547409.92` into selectivity 0.0.
        let dec_big_schema = Arc::new(Schema::new(vec![Field::new(
            "d",
            DataType::Decimal128(18, 2),
            false,
        )]));
        let mut dec_big_stats = datafusion::common::Statistics::new_unknown(&dec_big_schema);
        let dec_lo: i128 = 1_i128 << 53;
        let dec_hi: i128 = dec_lo + 1;
        dec_big_stats.column_statistics[0].min_value =
            Precision::Exact(ScalarValue::Decimal128(Some(dec_lo), 18, 2));
        dec_big_stats.column_statistics[0].max_value =
            Precision::Exact(ScalarValue::Decimal128(Some(dec_hi), 18, 2));
        let dec_gt_lo: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("d", 0)),
            Operator::Gt,
            Arc::new(Literal::new(ScalarValue::Decimal128(Some(dec_lo), 18, 2))),
        ));
        let dec_big_sel =
            builder.estimate_filter_selectivity(&dec_gt_lo, &dec_big_schema, &dec_big_stats, 20);
        assert!(
            dec_big_sel.is_finite() && dec_big_sel > 0.0,
            "dec_big_sel={dec_big_sel}"
        );

        Ok(())
    }

    #[test]
    fn test_builder_skips_join_with_volatile_filter() -> Result<()> {
        use datafusion::common::JoinSide;
        use datafusion::physical_plan::joins::PartitionMode;
        use datafusion::physical_plan::joins::utils::{ColumnIndex, JoinFilter};
        use datafusion_expr::{ColumnarValue, ScalarUDF, ScalarUDFImpl, Signature, Volatility};
        use datafusion_physical_expr::ScalarFunctionExpr;

        #[derive(Debug, PartialEq, Eq, Hash)]
        struct VolatileBoolUdf {
            signature: Signature,
        }

        impl ScalarUDFImpl for VolatileBoolUdf {
            fn name(&self) -> &str {
                "test_volatile_bool"
            }
            fn signature(&self) -> &Signature {
                &self.signature
            }
            fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
                Ok(DataType::Boolean)
            }
            fn invoke_with_args(
                &self,
                _args: datafusion_expr::ScalarFunctionArgs,
            ) -> Result<ColumnarValue> {
                Ok(ColumnarValue::Scalar(ScalarValue::Boolean(Some(true))))
            }
        }

        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, false)]));
        let left = Arc::new(EmptyExec::new(schema.clone())) as Arc<dyn ExecutionPlan>;
        let right = Arc::new(EmptyExec::new(schema.clone())) as Arc<dyn ExecutionPlan>;
        let udf = Arc::new(ScalarUDF::new_from_impl(VolatileBoolUdf {
            signature: Signature::exact(vec![DataType::Int32], Volatility::Volatile),
        }));
        let volatile_expr: Arc<dyn PhysicalExpr> = Arc::new(ScalarFunctionExpr::new(
            "test_volatile_bool",
            udf,
            vec![Arc::new(Column::new("k", 0))],
            Arc::new(Field::new("out", DataType::Boolean, true)),
            Arc::new(datafusion::config::ConfigOptions::default()),
        ));
        let filter = JoinFilter::new(
            volatile_expr,
            vec![ColumnIndex {
                index: 0,
                side: JoinSide::Left,
            }],
            schema.clone(),
        );

        let join = Arc::new(HashJoinExec::try_new(
            left,
            right,
            vec![(
                Arc::new(Column::new("k", 0)) as Arc<dyn PhysicalExpr>,
                Arc::new(Column::new("k", 0)) as Arc<dyn PhysicalExpr>,
            )],
            Some(filter),
            &JoinType::Left,
            None,
            PartitionMode::CollectLeft,
            datafusion::common::NullEquality::NullEqualsNothing,
            false,
        )?) as Arc<dyn ExecutionPlan>;

        let mut builder = GraphBuilder::new(JoinReorderOptions::default());
        assert!(
            builder.build(join)?.is_none(),
            "Join with volatile filter must be treated as a reorder boundary"
        );
        Ok(())
    }
}
