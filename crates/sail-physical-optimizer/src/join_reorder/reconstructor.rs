// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use datafusion::arrow::compute::SortOptions;
use datafusion::common::{JoinSide, NullEquality};
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::{JoinType, Operator};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{BinaryExpr, Column};
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::utils::{ColumnIndex, JoinFilter};
use datafusion::physical_plan::joins::{
    CrossJoinExec, HashJoinExec, NestedLoopJoinExec, PartitionMode, SortMergeJoinExec,
};
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use log::warn;

use crate::join_reorder::builder::{ColumnMap, ColumnMapEntry, EquiJoinKind};
use crate::join_reorder::dp_plan::{DPPlan, PlanType};
use crate::join_reorder::find_physical_index;
use crate::join_reorder::graph::{QueryGraph, StableColumn};
use crate::join_reorder::join_set::JoinSet;

/// Type alias for join condition pairs
type JoinConditionPairs = Vec<(Arc<dyn PhysicalExpr>, Arc<dyn PhysicalExpr>)>;

/// Plan reconstructor, converting the optimal DPPlan back to ExecutionPlan.
pub struct PlanReconstructor<'a> {
    /// Reference to the complete DP table for looking up subproblems
    dp_table: &'a HashMap<JoinSet, Arc<DPPlan>>,
    /// Reference to the query graph
    query_graph: &'a QueryGraph,
    /// Cache for reconstructed plans to avoid duplicate construction
    plan_cache: HashMap<JoinSet, (Arc<dyn ExecutionPlan>, ColumnMap)>,
    /// Pending filters that couldn't be applied yet due to missing dependencies
    pending_filters: Vec<PendingFilter>,
    /// Required stable columns for each JoinSet in the chosen join tree.
    ///
    /// When present, the reconstructor will add projections to keep join inputs/outputs narrow
    /// before `JoinSelection` runs, which can significantly impact physical operator choices.
    required_output_cols: HashMap<JoinSet, HashSet<(usize, usize)>>,
    /// Which equi-join operator to reconstruct (`SortMergeJoinExec` or `HashJoinExec`).
    join_kind: EquiJoinKind,
}

/// Represents a filter that couldn't be applied yet due to missing table dependencies
#[derive(Debug, Clone)]
struct PendingFilter {
    /// The filter expression
    expr: Arc<dyn PhysicalExpr>,
    /// Set of relations this filter depends on
    required_relations: JoinSet,
}

impl<'a> PlanReconstructor<'a> {
    pub fn new(dp_table: &'a HashMap<JoinSet, Arc<DPPlan>>, query_graph: &'a QueryGraph) -> Self {
        Self {
            dp_table,
            query_graph,
            plan_cache: HashMap::new(),
            pending_filters: Vec::new(),
            required_output_cols: HashMap::new(),
            join_kind: EquiJoinKind::Hash,
        }
    }

    pub fn with_join_kind(mut self, join_kind: EquiJoinKind) -> Self {
        self.join_kind = join_kind;
        self
    }

    /// Prepare a per-JoinSet "required output columns" map for the selected join tree rooted at
    /// `root_dp_plan`. The root requirements are derived from `target_map` (i.e. the original
    /// region-root output columns), and then pushed down through the join tree while adding any
    /// columns needed to evaluate each join's predicates.
    pub fn prepare_required_output_columns(
        &mut self,
        root_dp_plan: &DPPlan,
        target_map: &ColumnMap,
    ) -> Result<()> {
        let root_required = self.collect_required_stable_cols_from_column_map(target_map)?;
        self.populate_required_for_plan(root_dp_plan, &root_required)?;
        Ok(())
    }

    fn collect_required_stable_cols_from_column_map(
        &self,
        map: &ColumnMap,
    ) -> Result<HashSet<(usize, usize)>> {
        let mut out: HashSet<(usize, usize)> = HashSet::new();
        for entry in map {
            self.collect_required_from_entry(entry, &mut out)?;
        }
        Ok(out)
    }

    fn collect_required_from_entry(
        &self,
        entry: &ColumnMapEntry,
        out: &mut HashSet<(usize, usize)>,
    ) -> Result<()> {
        match entry {
            ColumnMapEntry::Stable {
                relation_id,
                column_index,
            } => {
                out.insert((*relation_id, *column_index));
            }
            ColumnMapEntry::Expression { expr, input_map } => {
                self.collect_required_from_expr(expr, input_map, out)?;
            }
        }
        Ok(())
    }

    fn collect_required_from_expr(
        &self,
        expr: &Arc<dyn PhysicalExpr>,
        input_map: &ColumnMap,
        out: &mut HashSet<(usize, usize)>,
    ) -> Result<()> {
        let cols = collect_columns(expr);
        for c in &cols {
            // Prefer stable names if they are already present.
            if let Some((rel, col_idx)) = StableColumn::parse_stable_name(c.name()) {
                out.insert((rel, col_idx));
                continue;
            }

            let entry = input_map.get(c.index()).ok_or_else(|| {
                DataFusionError::Internal(format!(
                    "Expression column index {} out of bounds (len {}) while collecting required columns",
                    c.index(),
                    input_map.len()
                ))
            })?;
            self.collect_required_from_entry(entry, out)?;
        }
        Ok(())
    }

    fn populate_required_for_plan(
        &mut self,
        dp_plan: &DPPlan,
        required: &HashSet<(usize, usize)>,
    ) -> Result<()> {
        self.required_output_cols
            .insert(dp_plan.join_set, required.clone());

        match &dp_plan.plan_type {
            PlanType::Leaf { .. } => Ok(()),
            PlanType::Join {
                left_set,
                right_set,
                edge_indices,
            } => {
                let left_dp_plan = self.dp_table.get(left_set).ok_or_else(|| {
                    DataFusionError::Internal("Left subplan not found in DP table".to_string())
                })?;
                let right_dp_plan = self.dp_table.get(right_set).ok_or_else(|| {
                    DataFusionError::Internal("Right subplan not found in DP table".to_string())
                })?;

                let mut req_left = self.filter_required_by_join_set(required, left_set);
                let mut req_right = self.filter_required_by_join_set(required, right_set);

                // Add columns needed to evaluate the join predicates at this join node.
                for &edge_index in edge_indices {
                    let edge = self.query_graph.edges.get(edge_index).ok_or_else(|| {
                        DataFusionError::Internal(format!(
                            "Edge with index {} not found",
                            edge_index
                        ))
                    })?;

                    for (a, b) in &edge.equi_pairs {
                        if Self::join_set_contains_relation(left_set, a.relation_id) {
                            req_left.insert((a.relation_id, a.column_index));
                        } else if Self::join_set_contains_relation(right_set, a.relation_id) {
                            req_right.insert((a.relation_id, a.column_index));
                        }
                        if Self::join_set_contains_relation(left_set, b.relation_id) {
                            req_left.insert((b.relation_id, b.column_index));
                        } else if Self::join_set_contains_relation(right_set, b.relation_id) {
                            req_right.insert((b.relation_id, b.column_index));
                        }
                    }

                    // Best-effort: add stable columns referenced in the filter expression.
                    for c in collect_columns(&edge.filter) {
                        if let Some((rel, col_idx)) = StableColumn::parse_stable_name(c.name()) {
                            if Self::join_set_contains_relation(left_set, rel) {
                                req_left.insert((rel, col_idx));
                            } else if Self::join_set_contains_relation(right_set, rel) {
                                req_right.insert((rel, col_idx));
                            }
                        }
                    }
                }

                self.populate_required_for_plan(left_dp_plan, &req_left)?;
                self.populate_required_for_plan(right_dp_plan, &req_right)?;
                Ok(())
            }
        }
    }

    fn filter_required_by_join_set(
        &self,
        required: &HashSet<(usize, usize)>,
        join_set: &JoinSet,
    ) -> HashSet<(usize, usize)> {
        required
            .iter()
            .filter(|(rel, _)| Self::join_set_contains_relation(join_set, *rel))
            .cloned()
            .collect()
    }

    #[inline]
    fn relation_bit(relation_id: usize) -> u64 {
        debug_assert!(
            relation_id < u64::BITS as usize,
            "relation_id {} must be < {} to fit in JoinSet bitmap",
            relation_id,
            u64::BITS
        );
        1u64 << relation_id
    }

    #[inline]
    fn join_set_contains_relation(join_set: &JoinSet, relation_id: usize) -> bool {
        (join_set.bits() & Self::relation_bit(relation_id)) != 0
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

    fn compute_required_projection(
        &self,
        join_set: JoinSet,
        column_map: &ColumnMap,
    ) -> Option<Vec<usize>> {
        let required = self.required_output_cols.get(&join_set)?;
        let keep: Vec<usize> = column_map
            .iter()
            .enumerate()
            .filter_map(|(i, e)| match e {
                ColumnMapEntry::Stable {
                    relation_id,
                    column_index,
                } => required
                    .contains(&(*relation_id, *column_index))
                    .then_some(i),
                ColumnMapEntry::Expression { .. } => None,
            })
            .collect();

        if keep.is_empty() {
            if !required.is_empty() && !column_map.is_empty() {
                warn!(
                    "JoinReorder: required columns resolved to empty projection for join_set bits={:#x} (required={}, columns={})",
                    join_set.bits(),
                    required.len(),
                    column_map.len()
                );
                debug_assert!(
                    required.is_empty() || column_map.is_empty(),
                    "non-empty required columns should not produce empty projection indices"
                );
            }
            return None;
        }

        (keep.len() < column_map.len()).then_some(keep)
    }

    /// Validate the selected DP tree before rebuilding physical operators.
    ///
    /// The central correctness contract is that every original query-graph predicate edge is
    /// attached exactly once at the lowest join node whose two children together contain all
    /// referenced relations. This catches missed complex hyperedges and accidental duplicate
    /// predicate placement before a malformed physical plan is produced.
    pub fn validate_reconstruction_plan(&self, dp_plan: &DPPlan) -> Result<()> {
        let expected_root = JoinSet::from_iter(0..self.query_graph.relation_count())?;
        if dp_plan.join_set != expected_root {
            return Err(DataFusionError::Internal(format!(
                "JoinReorder: reconstruction root {:?} does not cover all relations {:?}",
                dp_plan.join_set, expected_root
            )));
        }

        let mut edge_use_counts = vec![0usize; self.query_graph.edges.len()];
        let mut visited_join_sets = HashSet::new();
        self.validate_reconstruction_subplan(
            dp_plan,
            &mut edge_use_counts,
            &mut visited_join_sets,
        )?;

        for (edge_index, count) in edge_use_counts.into_iter().enumerate() {
            if count != 1 {
                return Err(DataFusionError::Internal(format!(
                    "JoinReorder: query graph edge {} was used {} times during reconstruction; expected exactly once",
                    edge_index, count
                )));
            }
        }

        Ok(())
    }

    fn validate_reconstruction_subplan(
        &self,
        dp_plan: &DPPlan,
        edge_use_counts: &mut [usize],
        visited_join_sets: &mut HashSet<JoinSet>,
    ) -> Result<()> {
        if !visited_join_sets.insert(dp_plan.join_set) {
            return Err(DataFusionError::Internal(format!(
                "JoinReorder: DP tree contains duplicate join set {:?}",
                dp_plan.join_set
            )));
        }

        match &dp_plan.plan_type {
            PlanType::Leaf { relation_id } => {
                let expected = JoinSet::new_singleton(*relation_id)?;
                if dp_plan.join_set != expected {
                    return Err(DataFusionError::Internal(format!(
                        "JoinReorder: leaf relation {} has inconsistent join set {:?}",
                        relation_id, dp_plan.join_set
                    )));
                }
                if self.query_graph.get_relation(*relation_id).is_none() {
                    return Err(DataFusionError::Internal(format!(
                        "JoinReorder: leaf relation {} not found in query graph",
                        relation_id
                    )));
                }
            }
            PlanType::Join {
                left_set,
                right_set,
                edge_indices,
            } => {
                if !left_set.is_disjoint(right_set) {
                    return Err(DataFusionError::Internal(format!(
                        "JoinReorder: join children overlap: left={:?}, right={:?}",
                        left_set, right_set
                    )));
                }
                if (*left_set | *right_set) != dp_plan.join_set {
                    return Err(DataFusionError::Internal(format!(
                        "JoinReorder: join children {:?} and {:?} do not form parent {:?}",
                        left_set, right_set, dp_plan.join_set
                    )));
                }
                if !self
                    .query_graph
                    .is_join_pair_legal(*left_set, *right_set, edge_indices)
                {
                    return Err(DataFusionError::Internal(format!(
                        "JoinReorder: illegal join pair in selected DP plan: left={:?}, right={:?}, edges={:?}",
                        left_set, right_set, edge_indices
                    )));
                }

                for &edge_index in edge_indices {
                    let edge = self.query_graph.edges.get(edge_index).ok_or_else(|| {
                        DataFusionError::Internal(format!(
                            "JoinReorder: selected DP plan references missing edge {}",
                            edge_index
                        ))
                    })?;
                    if !edge.join_set.is_subset(&dp_plan.join_set)
                        || edge.join_set.is_subset(left_set)
                        || edge.join_set.is_subset(right_set)
                    {
                        return Err(DataFusionError::Internal(format!(
                            "JoinReorder: edge {} with relations {:?} is not a valid connector for left={:?}, right={:?}",
                            edge_index, edge.join_set, left_set, right_set
                        )));
                    }
                    edge_use_counts[edge_index] += 1;
                }

                let left_dp_plan = self.dp_table.get(left_set).ok_or_else(|| {
                    DataFusionError::Internal(format!(
                        "JoinReorder: left subplan {:?} missing from DP table",
                        left_set
                    ))
                })?;
                let right_dp_plan = self.dp_table.get(right_set).ok_or_else(|| {
                    DataFusionError::Internal(format!(
                        "JoinReorder: right subplan {:?} missing from DP table",
                        right_set
                    ))
                })?;
                self.validate_reconstruction_subplan(
                    left_dp_plan,
                    edge_use_counts,
                    visited_join_sets,
                )?;
                self.validate_reconstruction_subplan(
                    right_dp_plan,
                    edge_use_counts,
                    visited_join_sets,
                )?;
            }
        }

        Ok(())
    }

    /// Main entry point: recursively reconstruct ExecutionPlan from DPPlan
    /// Returns tuple: (reconstructed plan, column mapping for that plan's output)
    pub fn reconstruct(&mut self, dp_plan: &DPPlan) -> Result<(Arc<dyn ExecutionPlan>, ColumnMap)> {
        // Check cache
        if let Some(cached) = self.plan_cache.get(&dp_plan.join_set) {
            return Ok(cached.clone());
        }

        let mut result = match &dp_plan.plan_type {
            PlanType::Leaf { relation_id } => {
                self.reconstruct_leaf(*relation_id, dp_plan.join_set)?
            }
            PlanType::Join {
                left_set,
                right_set,
                edge_indices,
            } => self.reconstruct_join(*left_set, *right_set, edge_indices)?,
        };

        // If we just reconstructed the root join set (entire reorderable region),
        // attach any remaining pending filters as a top-level FilterExec to ensure correctness.
        if dp_plan.join_set.cardinality() as usize == self.query_graph.relation_count() {
            if !self.pending_filters.is_empty() {
                let (plan, col_map) = &result;
                let new_plan = self.apply_remaining_pending_filters(plan.clone(), col_map)?;
                result = (new_plan, col_map.clone());
                self.pending_filters.clear();
            }

            // Final sanity check if there are still pending filters after reconstruction
            if !self.pending_filters.is_empty() && dp_plan.join_set.cardinality() > 1u32 {
                Err(DataFusionError::Internal(
                    "Some pending filters could not be applied after full reconstruction"
                        .to_string(),
                ))?;
            }
        }

        // Store in cache and return
        Self::validate_column_map_shape(result.0.as_ref(), &result.1)?;
        self.plan_cache.insert(dp_plan.join_set, result.clone());

        Ok(result)
    }

    fn validate_column_map_shape(plan: &dyn ExecutionPlan, column_map: &ColumnMap) -> Result<()> {
        let schema_len = plan.schema().fields().len();
        if schema_len != column_map.len() {
            return Err(DataFusionError::Internal(format!(
                "JoinReorder: reconstructed column map length {} does not match plan schema length {} for {}",
                column_map.len(),
                schema_len,
                plan.name()
            )));
        }
        Ok(())
    }

    /// Reconstruct leaf node (single relation).
    fn reconstruct_leaf(
        &self,
        relation_id: usize,
        join_set: JoinSet,
    ) -> Result<(Arc<dyn ExecutionPlan>, ColumnMap)> {
        let relation_node = self.query_graph.get_relation(relation_id).ok_or_else(|| {
            DataFusionError::Internal(format!("Relation {} not found in query graph", relation_id))
        })?;

        let mut plan = relation_node.plan.clone();

        // Create a fresh ColumnMap for this base relation
        let mut column_map: ColumnMap = (0..plan.schema().fields().len())
            .map(|i| ColumnMapEntry::Stable {
                relation_id,
                column_index: i,
            })
            .collect();

        // Apply leaf projection if required columns were precomputed.
        if let Some(keep) = self.compute_required_projection(join_set, &column_map) {
            let exprs: Vec<ProjectionExpr> = keep
                .iter()
                .map(|&i| ProjectionExpr {
                    expr: Arc::new(Column::new(plan.schema().field(i).name(), i)),
                    alias: plan.schema().field(i).name().to_string(),
                })
                .collect();
            let proj = ProjectionExec::try_new(exprs, plan)?;
            plan = Arc::new(proj);
            column_map = keep.into_iter().map(|i| column_map[i].clone()).collect();
        }

        Ok((plan, column_map))
    }

    /// Reconstruct Join node.
    fn reconstruct_join(
        &mut self,
        left_set: JoinSet,
        right_set: JoinSet,
        edge_indices: &[usize],
    ) -> Result<(Arc<dyn ExecutionPlan>, ColumnMap)> {
        let current_join_set = left_set | right_set;
        // Find left and right subplans from DP table
        let left_dp_plan = self.dp_table.get(&left_set).ok_or_else(|| {
            DataFusionError::Internal("Left subplan not found in DP table".to_string())
        })?;
        let right_dp_plan = self.dp_table.get(&right_set).ok_or_else(|| {
            DataFusionError::Internal("Right subplan not found in DP table".to_string())
        })?;

        // DPPlan stores the selected physical child order. For inner joins, PlanEnumerator may
        // choose either side as the left/build input based on asymmetric cost. Non-inner joins keep
        // their original semantic orientation via QueryGraph legality checks.
        let join_type = self.determine_join_type(edge_indices)?;
        let null_equality = self.determine_null_equality(edge_indices)?;

        // Recursively reconstruct left(build) and right(probe) subplans.
        let (left_plan, left_map) = self.reconstruct(left_dp_plan)?;
        let (right_plan, right_map) = self.reconstruct(right_dp_plan)?;

        // Build physical join conditions
        let on_conditions = self.build_join_conditions(
            edge_indices,
            &left_map,
            &right_map,
            &left_plan,
            &right_plan,
        )?;

        // Build join filter for non-equi conditions
        let join_filter = self.build_join_filter(
            edge_indices,
            &left_map,
            &right_map,
            &left_plan,
            &right_plan,
            left_set,
            right_set,
        )?;

        // Merge left and right ColumnMap to create output ColumnMap for new Join plan
        let mut join_output_map = Self::join_output_map_for_type(&left_map, &right_map, join_type)?;
        let projection = self.compute_required_projection(current_join_set, &join_output_map);

        // If there are no connecting edges, this is a cartesian product. HashJoinExec does not
        // support empty join keys; use CrossJoinExec instead to avoid optimizer-stage crashes.
        if on_conditions.is_empty() {
            if let Some(join_filter) = join_filter {
                // Theta join: no equi-join pairs were reconstructed, but we have a join predicate.
                // Use NestedLoopJoinExec which supports joins without equi-keys.
                let join_plan = Arc::new(NestedLoopJoinExec::try_new(
                    left_plan,
                    right_plan,
                    Some(join_filter),
                    &join_type,
                    projection.clone(), // projection
                )?);

                if let Some(projection) = projection {
                    join_output_map = projection
                        .into_iter()
                        .map(|i| join_output_map[i].clone())
                        .collect();
                }
                return Ok((join_plan, join_output_map));
            }
            let join_plan = Arc::new(CrossJoinExec::new(left_plan, right_plan));
            // CrossJoinExec does not support a built-in projection; wrap with ProjectionExec if needed.
            if let Some(keep) = projection.clone() {
                let exprs: Vec<ProjectionExpr> = keep
                    .iter()
                    .map(|&i| ProjectionExpr {
                        expr: Arc::new(Column::new(join_plan.schema().field(i).name(), i)),
                        alias: join_plan.schema().field(i).name().to_string(),
                    })
                    .collect();
                let proj = Arc::new(ProjectionExec::try_new(exprs, join_plan)?);
                join_output_map = keep
                    .into_iter()
                    .map(|i| join_output_map[i].clone())
                    .collect();
                return Ok((proj, join_output_map));
            }
            return Ok((join_plan, join_output_map));
        }

        // Otherwise, create the configured equi-join operator.
        let join_plan: Arc<dyn ExecutionPlan> = match self.join_kind {
            EquiJoinKind::SortMerge => {
                let sort_options = vec![SortOptions::default(); on_conditions.len()];
                let mut smj = SortMergeJoinExec::try_new(
                    left_plan,
                    right_plan,
                    on_conditions,
                    join_filter,
                    join_type,
                    sort_options,
                    null_equality,
                )?;
                if let Some(proj) = projection.clone() {
                    smj = smj.with_projection(Some(proj))?;
                }
                Arc::new(smj)
            }
            EquiJoinKind::Hash => Arc::new(HashJoinExec::try_new(
                left_plan,
                right_plan,
                on_conditions,
                join_filter,         // Use JoinEdge.filter for non-equi conditions
                &join_type,          // Use determined join type
                projection.clone(),  // projection
                PartitionMode::Auto, // partition_mode
                null_equality,
                false, // null_aware
            )?),
        };

        if let Some(projection) = projection {
            join_output_map = projection
                .into_iter()
                .map(|i| join_output_map[i].clone())
                .collect();
        }

        Ok((join_plan, join_output_map))
    }

    /// Builds physical join conditions (`on` clause) from specific edge indices.
    fn build_join_conditions(
        &self,
        edge_indices: &[usize],
        left_map: &ColumnMap,
        right_map: &ColumnMap,
        left_plan: &Arc<dyn ExecutionPlan>,
        right_plan: &Arc<dyn ExecutionPlan>,
    ) -> Result<JoinConditionPairs> {
        let mut on_conditions = vec![];

        let mut has_any_equi_pair = false;

        // Directly iterate over the edges that the DP solver told us connect these subplans
        for &edge_index in edge_indices {
            let edge = self.query_graph.edges.get(edge_index).ok_or_else(|| {
                DataFusionError::Internal(format!("Edge with index {} not found", edge_index))
            })?;

            // Process each equi-join pair in this edge
            for (col1_stable, col2_stable) in &edge.equi_pairs {
                has_any_equi_pair = true;
                // Try to locate these two columns in the left and right maps
                let col1_left_idx = find_physical_index(col1_stable, left_map);
                let col1_right_idx = find_physical_index(col1_stable, right_map);
                let col2_left_idx = find_physical_index(col2_stable, left_map);
                let col2_right_idx = find_physical_index(col2_stable, right_map);

                // Determine which column is on which side and create the join condition
                let (left_col_expr, right_col_expr) = if let (Some(left_idx), Some(right_idx)) =
                    (col1_left_idx, col2_right_idx)
                {
                    // col1 is on the left, col2 is on the right
                    let left_name = left_plan.schema().field(left_idx).name().to_string();
                    let right_name = right_plan.schema().field(right_idx).name().to_string();
                    (
                        Arc::new(Column::new(&left_name, left_idx)) as Arc<dyn PhysicalExpr>,
                        Arc::new(Column::new(&right_name, right_idx)) as Arc<dyn PhysicalExpr>,
                    )
                } else if let (Some(left_idx), Some(right_idx)) = (col2_left_idx, col1_right_idx) {
                    // col2 is on the left, col1 is on the right
                    let left_name = left_plan.schema().field(left_idx).name().to_string();
                    let right_name = right_plan.schema().field(right_idx).name().to_string();
                    (
                        Arc::new(Column::new(&left_name, left_idx)) as Arc<dyn PhysicalExpr>,
                        Arc::new(Column::new(&right_name, right_idx)) as Arc<dyn PhysicalExpr>,
                    )
                } else {
                    // Skip equi-pairs that don't span across left/right plans
                    continue;
                };

                on_conditions.push((left_col_expr, right_col_expr));
            }
        }

        // If the solver says these subsets are connected by edges that contain equi-join pairs,
        // we must be able to reconstruct at least one equi join condition. Otherwise, it's a bug.
        //
        // If there are no equi-join pairs at all (e.g. complex join keys or pure theta join),
        // it's expected that `on_conditions` is empty.
        if on_conditions.is_empty() && has_any_equi_pair {
            return Err(DataFusionError::Internal(
                "Failed to reconstruct any 'on' conditions for a join that should have them"
                    .to_string(),
            ));
        }
        Ok(on_conditions)
    }

    /// Determines join type from edge information.
    fn determine_join_type(&self, edge_indices: &[usize]) -> Result<JoinType> {
        self.query_graph.join_type_for_edges(edge_indices)
    }

    /// Determines null-equality semantics from edge information.
    ///
    /// If multiple edges participate in one reconstructed join, they must agree on
    /// null-equality behavior. Mixed semantics are rejected because a single
    /// HashJoinExec has one null-equality mode.
    fn determine_null_equality(&self, edge_indices: &[usize]) -> Result<NullEquality> {
        let mut selected: Option<NullEquality> = None;

        for &edge_index in edge_indices {
            let edge = self.query_graph.edges.get(edge_index).ok_or_else(|| {
                DataFusionError::Internal(format!("Edge with index {} not found", edge_index))
            })?;

            if let Some(existing) = selected {
                if existing != edge.null_equality {
                    return Err(DataFusionError::Internal(format!(
                        "Inconsistent null_equality across join edges: {:?} vs {:?}",
                        existing, edge.null_equality
                    )));
                }
            } else {
                selected = Some(edge.null_equality);
            }
        }

        Ok(selected.unwrap_or(NullEquality::NullEqualsNothing))
    }

    /// Builds join filter for non-equi conditions from edge information.
    fn build_join_filter(
        &mut self,
        edge_indices: &[usize],
        left_map: &ColumnMap,
        right_map: &ColumnMap,
        left_plan: &Arc<dyn ExecutionPlan>,
        right_plan: &Arc<dyn ExecutionPlan>,
        left_set: JoinSet,
        right_set: JoinSet,
    ) -> Result<Option<JoinFilter>> {
        if edge_indices.is_empty() {
            return Ok(None);
        }

        let mut non_equi_filters: Vec<Arc<dyn PhysicalExpr>> = Vec::new();
        let current_join_set = left_set | right_set;

        // First, process filters from current edges
        for &edge_index in edge_indices {
            let edge = self.query_graph.edges.get(edge_index).ok_or_else(|| {
                DataFusionError::Internal(format!("Edge with index {} not found", edge_index))
            })?;

            if let Some(non_equi_expr) =
                self.remove_equi_conditions_from_filter(&edge.filter, &edge.equi_pairs)?
            {
                let sub_preds = Self::decompose_conjuncts(&non_equi_expr);
                for pred in sub_preds {
                    let required = self.analyze_predicate_dependencies(
                        &pred, left_map, right_map, left_plan, right_plan,
                    )?;
                    // Check if all required relations are available in current join set
                    if required.is_subset(&current_join_set) {
                        non_equi_filters.push(pred);
                    } else {
                        // Store filters that can't be applied yet
                        log::trace!(
                            "JoinReorder: Deferring filter application - required relations: {:?}, current join set: {:?}",
                            required.iter().collect::<Vec<_>>(),
                            current_join_set.iter().collect::<Vec<_>>()
                        );
                        self.pending_filters.push(PendingFilter {
                            expr: pred,
                            required_relations: required,
                        });
                    }
                }
            }
        }

        // Second, check if any pending filters can now be applied
        let mut applicable_pending = Vec::new();
        let mut remaining_pending = Vec::new();

        for pending in std::mem::take(&mut self.pending_filters) {
            if pending.required_relations.is_subset(&current_join_set) {
                // This pending filter can now be applied
                log::trace!(
                    "JoinReorder: Applying previously deferred filter - required relations: {:?}",
                    pending.required_relations.iter().collect::<Vec<_>>()
                );
                let rewritten_pred = self
                    .rewrite_pending_filter_for_current_join(
                        &pending.expr,
                        left_map,
                        right_map,
                        left_plan,
                        right_plan,
                    )
                    .map_err(|e| {
                        DataFusionError::Internal(format!(
                            "JoinReorder: failed to rewrite pending filter for required relations {:?}: {e}",
                            pending.required_relations.iter().collect::<Vec<_>>()
                        ))
                    })?;
                applicable_pending.push(rewritten_pred);
            } else {
                // Keep in pending list
                remaining_pending.push(pending);
            }
        }

        // Restore the remaining pending filters
        self.pending_filters = remaining_pending;

        // Add applicable pending filters
        non_equi_filters.extend(applicable_pending);

        if non_equi_filters.is_empty() {
            return Ok(None);
        }

        // Combine multiple filters with AND logic
        let combined_filter = if non_equi_filters.len() == 1 {
            non_equi_filters.into_iter().next().ok_or_else(|| {
                DataFusionError::Internal(
                    "non_equi_filters should have exactly one element".to_string(),
                )
            })?
        } else {
            self.combine_filters_with_and(non_equi_filters)?
        };

        use datafusion::common::tree_node::{Transformed, TreeNode};
        use datafusion::physical_expr::expressions::Column;

        // Find side and base index for a column, supporting stable names and schema field names.
        //
        // This is a hard contract: by the time we reach `build_join_filter`, every column the
        // predicate references must resolve to either the left or right side of this join. The
        // earlier `analyze_predicate_dependencies` + `required.is_subset(current_join_set)` check
        // already guarantees this; returning a silent `None` here would let a malformed
        // `JoinFilter` referencing a non-existent column slip into the physical plan, so we fail
        // fast with an internal error instead.
        let find_side_and_index = |col: &Column| -> Result<(JoinSide, usize)> {
            if let Some((rel, cidx)) = StableColumn::parse_stable_name(col.name()) {
                if let Some(pos) = left_map.iter().position(|e| matches!(e, ColumnMapEntry::Stable{ relation_id, column_index } if *relation_id==rel && *column_index==cidx)) {
                    return Ok((JoinSide::Left, pos));
                }
                if let Some(pos) = right_map.iter().position(|e| matches!(e, ColumnMapEntry::Stable{ relation_id, column_index } if *relation_id==rel && *column_index==cidx)) {
                    return Ok((JoinSide::Right, pos));
                }
            }
            // Fallback by matching current plan schema names.
            // If there are duplicate matches on one side or matches on both sides,
            // fallback-by-name is unsafe and we fail fast.
            let left_matches: Vec<usize> = left_plan
                .schema()
                .fields()
                .iter()
                .enumerate()
                .filter_map(|(idx, field)| (field.name() == col.name()).then_some(idx))
                .collect();
            let right_matches: Vec<usize> = right_plan
                .schema()
                .fields()
                .iter()
                .enumerate()
                .filter_map(|(idx, field)| (field.name() == col.name()).then_some(idx))
                .collect();

            if left_matches.len() > 1 {
                return Err(DataFusionError::Internal(format!(
                    "Ambiguous column reference '{}' found {} times in left join input during reconstruction",
                    col.name(),
                    left_matches.len()
                )));
            }
            if right_matches.len() > 1 {
                return Err(DataFusionError::Internal(format!(
                    "Ambiguous column reference '{}' found {} times in right join input during reconstruction",
                    col.name(),
                    right_matches.len()
                )));
            }

            match (
                left_matches.first().copied(),
                right_matches.first().copied(),
            ) {
                (Some(_), Some(_)) => Err(DataFusionError::Internal(format!(
                    "Ambiguous column reference '{}' found in both left and right join inputs during reconstruction",
                    col.name()
                ))),
                (Some(idx), None) => Ok((JoinSide::Left, idx)),
                (None, Some(idx)) => Ok((JoinSide::Right, idx)),
                (None, None) => Err(DataFusionError::Internal(format!(
                    "JoinReorder: column '{}' referenced by join filter does not resolve to either left or right join input during reconstruction",
                    col.name()
                ))),
            }
        };

        // Assign compact column indices in the order columns appear in the filter.
        let mut compact_indices: Vec<ColumnIndex> = Vec::new();
        let retargeted = combined_filter.transform_down(|expr| {
            if let Some(col) = expr.downcast_ref::<Column>() {
                let (side, index) = find_side_and_index(col)?;
                let position = compact_indices
                    .iter()
                    .position(|column| column.side == side && column.index == index)
                    .unwrap_or_else(|| {
                        let position = compact_indices.len();
                        compact_indices.push(ColumnIndex { side, index });
                        position
                    });
                let new_col = Column::new(col.name(), position);
                return Ok(Transformed::yes(Arc::new(new_col)));
            }
            Ok(Transformed::no(expr))
        })?;
        let rewritten_expr = retargeted.data;

        use datafusion::arrow::datatypes::Schema;
        let mut fields = Vec::with_capacity(compact_indices.len());
        for ci in &compact_indices {
            match ci.side {
                JoinSide::Left => fields.push(left_plan.schema().field(ci.index).clone()),
                JoinSide::Right => fields.push(right_plan.schema().field(ci.index).clone()),
                JoinSide::None => unreachable!(),
            }
        }
        let intermediate_schema = Arc::new(Schema::new(fields));

        Ok(Some(JoinFilter::new(
            rewritten_expr,
            compact_indices,
            intermediate_schema,
        )))
    }

    /// Apply all remaining pending filters as a top-level FilterExec on the provided plan.
    fn apply_remaining_pending_filters(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        output_map: &ColumnMap,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if self.pending_filters.is_empty() {
            return Ok(plan);
        }

        // Rewrite each pending filter to reference the final plan's schema.
        let mut rewritten: Vec<Arc<dyn PhysicalExpr>> = Vec::new();
        for pending in &self.pending_filters {
            let expr = self
                .rewrite_expr_to_output_schema(&pending.expr, &plan, output_map)
                .map_err(|e| {
                    DataFusionError::Internal(format!(
                        "JoinReorder: failed to apply pending filter for required relations {:?}: {e}",
                        pending.required_relations.iter().collect::<Vec<_>>()
                    ))
                })?;
            rewritten.push(expr);
        }

        if rewritten.is_empty() {
            return Err(DataFusionError::Internal(
                "JoinReorder: no pending filters were rewritten".to_string(),
            ));
        }

        // Combine with AND and attach FilterExec
        let combined = if rewritten.len() == 1 {
            rewritten[0].clone()
        } else {
            self.combine_filters_with_and(rewritten)?
        };

        let new_plan = Arc::new(FilterExec::try_new(combined, plan)?);
        Ok(new_plan)
    }

    /// Rewrite an expression that uses stable column names (e.g. "R{rel}.C{col}")
    /// to use actual output column indices and names of the final plan schema.
    fn rewrite_expr_to_output_schema(
        &self,
        expr: &Arc<dyn PhysicalExpr>,
        plan: &Arc<dyn ExecutionPlan>,
        output_map: &ColumnMap,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        use datafusion::common::tree_node::{Transformed, TreeNode};
        use datafusion::physical_expr::expressions::Column;

        let expr_arc = Arc::clone(expr);
        let transformed = expr_arc.transform(|node| {
            if let Some(col) = node.downcast_ref::<Column>() {
                // Prefer stable name mapping first
                if let Some((rel, cidx)) = StableColumn::parse_stable_name(col.name())
                    && let Some(pos) = output_map.iter().position(|e| {
                        matches!(
                            e,
                            ColumnMapEntry::Stable {
                                relation_id,
                                column_index
                            } if *relation_id == rel && *column_index == cidx
                        )
                    })
                {
                    // Use the final plan's schema field name and index
                    let field_name = plan.schema().field(pos).name().to_string();
                    let new_col = Column::new(&field_name, pos);
                    return Ok(Transformed::yes(Arc::new(new_col)));
                }

                // Fallback: try to match by current schema field name.
                // A non-unique match is unsafe to rewrite.
                let matches: Vec<usize> = plan
                    .schema()
                    .fields()
                    .iter()
                    .enumerate()
                    .filter_map(|(idx, field)| (field.name() == col.name()).then_some(idx))
                    .collect();
                if matches.len() > 1 {
                    return Err(DataFusionError::Internal(format!(
                        "Ambiguous output column '{}' found {} times while rewriting expression",
                        col.name(),
                        matches.len()
                    )));
                }
                if let Some(pos) = matches.first().copied() {
                    let new_col = Column::new(col.name(), pos);
                    return Ok(Transformed::yes(Arc::new(new_col)));
                }
            }
            Ok(Transformed::no(node))
        })?;

        Ok(transformed.data)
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

    fn add_relation_bits_from_expr(
        expr: &Arc<dyn PhysicalExpr>,
        input_map: &ColumnMap,
        bits: &mut u64,
    ) -> Result<()> {
        let cols = collect_columns(expr);
        for c in &cols {
            // If the expression already uses stable names, prefer that.
            if let Some((rel, _)) = StableColumn::parse_stable_name(c.name()) {
                *bits |= Self::relation_bit(rel);
                continue;
            }

            let entry = input_map.get(c.index()).ok_or_else(|| {
                DataFusionError::Internal(format!(
                    "Expression column index {} out of bounds (len {}) while analyzing predicate dependencies",
                    c.index(),
                    input_map.len()
                ))
            })?;

            match entry {
                ColumnMapEntry::Stable { relation_id, .. } => {
                    *bits |= Self::relation_bit(*relation_id);
                }
                ColumnMapEntry::Expression { expr, input_map } => {
                    Self::add_relation_bits_from_expr(expr, input_map, bits)?;
                }
            }
        }
        Ok(())
    }

    fn analyze_predicate_dependencies(
        &self,
        predicate: &Arc<dyn PhysicalExpr>,
        left_map: &ColumnMap,
        right_map: &ColumnMap,
        left_plan: &Arc<dyn ExecutionPlan>,
        right_plan: &Arc<dyn ExecutionPlan>,
    ) -> Result<JoinSet> {
        let unique_field_index = |plan: &Arc<dyn ExecutionPlan>, name: &str, side_name: &str| {
            let matches: Vec<usize> = plan
                .schema()
                .fields()
                .iter()
                .enumerate()
                .filter_map(|(idx, field)| (field.name() == name).then_some(idx))
                .collect();

            match matches.as_slice() {
                [] => Ok(None),
                [idx] => Ok(Some(*idx)),
                _ => Err(DataFusionError::Internal(format!(
                    "Ambiguous column '{}' matched {} fields on {} side while analyzing predicate dependencies",
                    name,
                    matches.len(),
                    side_name
                ))),
            }
        };

        let mut bits: u64 = 0;
        let cols = collect_columns(predicate);
        for c in &cols {
            if let Some((rel, _)) = StableColumn::parse_stable_name(c.name()) {
                bits |= Self::relation_bit(rel);
                continue;
            }
            let left_match = unique_field_index(left_plan, c.name(), "left")?;
            let right_match = unique_field_index(right_plan, c.name(), "right")?;

            match (left_match, right_match) {
                (Some(_), Some(_)) => {
                    return Err(DataFusionError::Internal(format!(
                        "Ambiguous column '{}' found in both left and right join inputs while analyzing predicate dependencies",
                        c.name()
                    )));
                }
                (Some(i), None) => match left_map.get(i) {
                    Some(ColumnMapEntry::Stable { relation_id, .. }) => {
                        bits |= Self::relation_bit(*relation_id);
                    }
                    Some(ColumnMapEntry::Expression { expr, input_map }) => {
                        Self::add_relation_bits_from_expr(expr, input_map, &mut bits)?;
                    }
                    None => {}
                },
                (None, Some(i)) => match right_map.get(i) {
                    Some(ColumnMapEntry::Stable { relation_id, .. }) => {
                        bits |= Self::relation_bit(*relation_id);
                    }
                    Some(ColumnMapEntry::Expression { expr, input_map }) => {
                        Self::add_relation_bits_from_expr(expr, input_map, &mut bits)?;
                    }
                    None => {}
                },
                (None, None) => {}
            }
        }

        Ok(JoinSet::from_bits(bits))
    }

    /// Remove equi-join conditions from the filter expression, returning only non-equi parts.
    fn remove_equi_conditions_from_filter(
        &self,
        filter: &Arc<dyn PhysicalExpr>,
        equi_pairs: &[(StableColumn, StableColumn)],
    ) -> Result<Option<Arc<dyn PhysicalExpr>>> {
        // Separate equi and non-equi conditions
        let non_equi_expr = self.extract_non_equi_from_expression(filter, equi_pairs)?;
        Ok(non_equi_expr)
    }

    /// Extract non-equi conditions from a complex expression by removing equi-join conditions.
    fn extract_non_equi_from_expression(
        &self,
        expr: &Arc<dyn PhysicalExpr>,
        equi_pairs: &[(StableColumn, StableColumn)],
    ) -> Result<Option<Arc<dyn PhysicalExpr>>> {
        use datafusion::physical_expr::expressions::BinaryExpr;

        if let Some(binary_expr) = expr.downcast_ref::<BinaryExpr>() {
            match binary_expr.op() {
                Operator::And => {
                    // For AND expressions, recursively process left and right sides
                    let left_non_equi =
                        self.extract_non_equi_from_expression(binary_expr.left(), equi_pairs)?;
                    let right_non_equi =
                        self.extract_non_equi_from_expression(binary_expr.right(), equi_pairs)?;

                    match (left_non_equi, right_non_equi) {
                        (Some(left), Some(right)) => {
                            // Both sides have non-equi conditions, combine them with AND
                            Ok(Some(Arc::new(BinaryExpr::new(left, Operator::And, right))))
                        }
                        (Some(expr), None) | (None, Some(expr)) => {
                            // Only one side has non-equi conditions
                            Ok(Some(expr))
                        }
                        (None, None) => {
                            // No non-equi conditions found
                            Ok(None)
                        }
                    }
                }
                Operator::Eq => {
                    // Check if this equality is part of the equi-join conditions
                    if self.is_equi_join_condition(binary_expr, equi_pairs) {
                        Ok(None) // This is an equi-join condition, exclude it
                    } else {
                        Ok(Some(expr.clone())) // This is a non-equi condition
                    }
                }
                _ => {
                    // All other operators (>, <, >=, <=, !=, etc.) are non-equi conditions
                    Ok(Some(expr.clone()))
                }
            }
        } else {
            // Non-binary expressions are considered non-equi conditions
            Ok(Some(expr.clone()))
        }
    }

    /// Check if a binary equality expression matches any of the equi-join pairs.
    fn is_equi_join_condition(
        &self,
        binary_expr: &BinaryExpr,
        equi_pairs: &[(StableColumn, StableColumn)],
    ) -> bool {
        use datafusion::physical_expr::expressions::Column;

        // Extract column references from both sides of the equality
        let left_col = binary_expr.left().downcast_ref::<Column>();
        let right_col = binary_expr.right().downcast_ref::<Column>();

        if let (Some(left), Some(right)) = (left_col, right_col) {
            // Check if this column pair matches any equi-join pair
            for (col1, col2) in equi_pairs {
                if (left.name() == col1.name && right.name() == col2.name)
                    || (left.name() == col2.name && right.name() == col1.name)
                {
                    return true;
                }
            }
        }
        false
    }

    /// Rewrite a pending filter expression to work with the current join's column mapping
    fn rewrite_pending_filter_for_current_join(
        &self,
        pending_expr: &Arc<dyn PhysicalExpr>,
        left_map: &ColumnMap,
        right_map: &ColumnMap,
        left_plan: &Arc<dyn ExecutionPlan>,
        right_plan: &Arc<dyn ExecutionPlan>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        // Verify that all columns in the pending expression can be resolved
        // in the current join context before applying the filter
        let cols_in_expr = collect_columns(pending_expr);
        for col in &cols_in_expr {
            let found_in_left = self.find_column_in_plan_schema(col, left_plan, left_map);
            let found_in_right = self.find_column_in_plan_schema(col, right_plan, right_map);

            if !found_in_left && !found_in_right {
                return Err(DataFusionError::Internal(format!(
                    "Column '{}' in pending filter cannot be resolved in current join context",
                    col.name()
                )));
            }
        }

        // Return the expression as-is since the column mapping logic
        // in build_join_filter already handles the rewriting correctly
        Ok(pending_expr.clone())
    }

    /// Helper to check if a column can be found in a plan's schema or column map
    fn find_column_in_plan_schema(
        &self,
        col: &Column,
        plan: &Arc<dyn ExecutionPlan>,
        column_map: &ColumnMap,
    ) -> bool {
        // Check by stable column name format (R{rel}.C{col})
        if let Some((rel, cidx)) = StableColumn::parse_stable_name(col.name()) {
            return column_map.iter().any(|entry| {
                matches!(entry, ColumnMapEntry::Stable { relation_id, column_index }
                    if *relation_id == rel && *column_index == cidx)
            });
        }

        // Check by schema field name
        plan.schema()
            .fields()
            .iter()
            .any(|f| f.name() == col.name())
    }

    /// Combine multiple filter expressions with AND logic.
    fn combine_filters_with_and(
        &self,
        filters: Vec<Arc<dyn PhysicalExpr>>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        use datafusion::logical_expr::Operator;
        use datafusion::physical_expr::expressions::BinaryExpr;

        let mut result = filters[0].clone();
        for filter in filters.into_iter().skip(1) {
            result = Arc::new(BinaryExpr::new(result, Operator::And, filter));
        }
        Ok(result)
    }

    /// Clear plan cache.
    #[cfg(test)]
    pub fn clear_cache(&mut self) {
        self.plan_cache.clear();
        self.pending_filters.clear();
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::common::{NullEquality, Statistics};
    use datafusion::logical_expr::{JoinType, Operator};
    use datafusion::physical_expr::expressions::{BinaryExpr, Column};
    use datafusion::physical_plan::empty::EmptyExec;

    use super::*;
    use crate::join_reorder::graph::{JoinEdge, QueryGraph, RelationNode};
    use crate::join_reorder::join_set::JoinSet;

    fn create_test_graph() -> QueryGraph {
        let mut graph = QueryGraph::new();
        let schema = Arc::new(Schema::new(vec![Field::new(
            "col1",
            DataType::Int32,
            false,
        )]));

        let plan = Arc::new(EmptyExec::new(schema.clone()));
        let relation = RelationNode::new(plan, 0, 1000.0, 1000.0, Statistics::new_unknown(&schema));
        graph.add_relation(relation);

        graph
    }

    fn create_test_graph_with_relations(count: usize) -> QueryGraph {
        let mut graph = QueryGraph::new();
        let schema = Arc::new(Schema::new(vec![Field::new(
            "col1",
            DataType::Int32,
            false,
        )]));

        for relation_id in 0..count {
            let plan = Arc::new(EmptyExec::new(schema.clone()));
            let relation = RelationNode::new(
                plan,
                relation_id,
                1000.0,
                1000.0,
                Statistics::new_unknown(&schema),
            );
            graph.add_relation(relation);
        }

        graph
    }

    fn add_test_edge(graph: &mut QueryGraph, left: usize, right: usize) -> Result<usize> {
        let left_name = StableColumn::format_stable_name(left, 0);
        let right_name = StableColumn::format_stable_name(right, 0);
        let filter = Arc::new(BinaryExpr::new(
            Arc::new(Column::new(&left_name, 0)) as Arc<dyn PhysicalExpr>,
            Operator::Eq,
            Arc::new(Column::new(&right_name, 0)) as Arc<dyn PhysicalExpr>,
        )) as Arc<dyn PhysicalExpr>;
        let edge_index = graph.edges.len();
        graph.add_edge(JoinEdge::new(
            JoinSet::new_singleton(left)?,
            JoinSet::new_singleton(right)?,
            filter,
            JoinType::Inner,
            vec![],
        ))?;
        Ok(edge_index)
    }

    #[test]
    fn test_reconstructor_creation() {
        let dp_table = HashMap::new();
        let graph = QueryGraph::new();
        let reconstructor = PlanReconstructor::new(&dp_table, &graph);
        assert!(reconstructor.plan_cache.is_empty());
    }

    #[test]
    fn test_reconstruct_leaf() -> Result<()> {
        let mut dp_table = HashMap::new();
        let graph = create_test_graph();
        let leaf_plan = Arc::new(DPPlan::new_leaf(0, 1000.0)?);
        dp_table.insert(leaf_plan.join_set, leaf_plan.clone());

        let mut reconstructor = PlanReconstructor::new(&dp_table, &graph);
        let result = reconstructor.reconstruct(&leaf_plan);

        assert!(result.is_ok());
        Ok(())
    }

    #[test]
    fn test_validate_reconstruction_plan_rejects_missing_edge() -> Result<()> {
        let mut graph = create_test_graph_with_relations(3);
        let edge_01 = add_test_edge(&mut graph, 0, 1)?;
        let _edge_12 = add_test_edge(&mut graph, 1, 2)?;

        let leaf0 = Arc::new(DPPlan::new_leaf(0, 1000.0)?);
        let leaf1 = Arc::new(DPPlan::new_leaf(1, 1000.0)?);
        let leaf2 = Arc::new(DPPlan::new_leaf(2, 1000.0)?);
        let set0 = JoinSet::new_singleton(0)?;
        let set1 = JoinSet::new_singleton(1)?;
        let set2 = JoinSet::new_singleton(2)?;
        let join01 = Arc::new(DPPlan::new_join(set0, set1, vec![edge_01], 100.0, 1000.0));
        let root = Arc::new(DPPlan::new_join(set0 | set1, set2, vec![], 200.0, 1000.0));

        let mut dp_table = HashMap::new();
        dp_table.insert(set0, leaf0);
        dp_table.insert(set1, leaf1);
        dp_table.insert(set2, leaf2);
        dp_table.insert(set0 | set1, join01);
        dp_table.insert(root.join_set, root.clone());

        let reconstructor = PlanReconstructor::new(&dp_table, &graph);
        let err = match reconstructor.validate_reconstruction_plan(&root) {
            Ok(()) => {
                return Err(DataFusionError::Internal(
                    "missing edge should be rejected".to_string(),
                ));
            }
            Err(err) => err,
        };
        assert!(
            err.to_string().contains("expected exactly once"),
            "unexpected error: {err}"
        );
        Ok(())
    }

    #[test]
    fn test_hash_join_respects_dp_physical_order() -> Result<()> {
        // DP, not reconstruction, is responsible for choosing the HashJoinExec left/build side.

        let schema_a = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        let schema_b = Arc::new(Schema::new(vec![Field::new("b", DataType::Int32, false)]));

        let plan_a: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(schema_a.clone()));
        let plan_b: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(schema_b.clone()));

        let mut graph = QueryGraph::new();
        graph.add_relation(RelationNode::new(
            plan_a,
            0,
            1_000_000.0,
            1_000_000.0,
            Statistics::new_unknown(&schema_a),
        ));
        graph.add_relation(RelationNode::new(
            plan_b,
            1,
            10.0,
            10.0,
            Statistics::new_unknown(&schema_b),
        ));

        let filter: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("R0.C0", 0)),
            Operator::Eq,
            Arc::new(Column::new("R1.C0", 0)),
        ));
        graph.add_edge(JoinEdge::new(
            JoinSet::new_singleton(0)?,
            JoinSet::new_singleton(1)?,
            filter,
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

        // Build a DP table where the solver chose left={0}, right={1}.
        // Reconstructor must respect that physical order.
        let mut dp_table: HashMap<JoinSet, Arc<DPPlan>> = HashMap::new();
        let leaf0 = Arc::new(DPPlan::new_leaf(0, 1_000_000.0)?);
        let leaf1 = Arc::new(DPPlan::new_leaf(1, 10.0)?);
        dp_table.insert(leaf0.join_set, leaf0);
        dp_table.insert(leaf1.join_set, leaf1);

        let root = Arc::new(DPPlan::new_join(
            JoinSet::new_singleton(0)?,
            JoinSet::new_singleton(1)?,
            vec![0],
            0.0,
            10.0,
        ));
        dp_table.insert(root.join_set, root.clone());

        let mut reconstructor = PlanReconstructor::new(&dp_table, &graph);
        let (plan, _map) = reconstructor.reconstruct(&root)?;
        #[expect(clippy::expect_used)]
        let hj = plan
            .downcast_ref::<HashJoinExec>()
            .expect("expected HashJoinExec");

        assert_eq!(hj.left.schema().fields()[0].name(), "a");
        assert_eq!(hj.right.schema().fields()[0].name(), "b");

        Ok(())
    }

    #[test]
    fn test_hash_join_build_side_keeps_order_when_cardinality_equal() -> Result<()> {
        // When cardinalities are equal, keep the DP plan's original left/right assignment.
        let schema_a = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        let schema_b = Arc::new(Schema::new(vec![Field::new("b", DataType::Int32, false)]));

        let plan_a: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(schema_a.clone()));
        let plan_b: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(schema_b.clone()));

        let mut graph = QueryGraph::new();
        graph.add_relation(RelationNode::new(
            plan_a,
            0,
            100.0,
            100.0,
            Statistics::new_unknown(&schema_a),
        ));
        graph.add_relation(RelationNode::new(
            plan_b,
            1,
            100.0,
            100.0,
            Statistics::new_unknown(&schema_b),
        ));

        let filter: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("R0.C0", 0)),
            Operator::Eq,
            Arc::new(Column::new("R1.C0", 0)),
        ));
        graph.add_edge(JoinEdge::new(
            JoinSet::new_singleton(0)?,
            JoinSet::new_singleton(1)?,
            filter,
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

        let mut dp_table: HashMap<JoinSet, Arc<DPPlan>> = HashMap::new();
        let leaf0 = Arc::new(DPPlan::new_leaf(0, 100.0)?);
        let leaf1 = Arc::new(DPPlan::new_leaf(1, 100.0)?);
        dp_table.insert(leaf0.join_set, leaf0);
        dp_table.insert(leaf1.join_set, leaf1);

        let root = Arc::new(DPPlan::new_join(
            JoinSet::new_singleton(0)?,
            JoinSet::new_singleton(1)?,
            vec![0],
            0.0,
            100.0,
        ));
        dp_table.insert(root.join_set, root.clone());

        let mut reconstructor = PlanReconstructor::new(&dp_table, &graph);
        let (plan, _map) = reconstructor.reconstruct(&root)?;
        #[expect(clippy::expect_used)]
        let hj = plan
            .downcast_ref::<HashJoinExec>()
            .expect("expected HashJoinExec");

        assert_eq!(hj.left.schema().fields()[0].name(), "a");
        assert_eq!(hj.right.schema().fields()[0].name(), "b");

        Ok(())
    }

    #[test]
    fn test_hash_join_preserves_null_equality() -> Result<()> {
        let schema_a = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, true)]));
        let schema_b = Arc::new(Schema::new(vec![Field::new("b", DataType::Int32, true)]));

        let plan_a: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(schema_a.clone()));
        let plan_b: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(schema_b.clone()));

        let mut graph = QueryGraph::new();
        graph.add_relation(RelationNode::new(
            plan_a,
            0,
            100.0,
            100.0,
            Statistics::new_unknown(&schema_a),
        ));
        graph.add_relation(RelationNode::new(
            plan_b,
            1,
            100.0,
            100.0,
            Statistics::new_unknown(&schema_b),
        ));

        let filter: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("R0.C0", 0)),
            Operator::Eq,
            Arc::new(Column::new("R1.C0", 0)),
        ));
        let mut edge = JoinEdge::new(
            JoinSet::new_singleton(0)?,
            JoinSet::new_singleton(1)?,
            filter,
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
        );
        edge.null_equality = NullEquality::NullEqualsNull;
        graph.add_edge(edge)?;

        let mut dp_table: HashMap<JoinSet, Arc<DPPlan>> = HashMap::new();
        let leaf0 = Arc::new(DPPlan::new_leaf(0, 100.0)?);
        let leaf1 = Arc::new(DPPlan::new_leaf(1, 100.0)?);
        dp_table.insert(leaf0.join_set, leaf0);
        dp_table.insert(leaf1.join_set, leaf1);

        let root = Arc::new(DPPlan::new_join(
            JoinSet::new_singleton(0)?,
            JoinSet::new_singleton(1)?,
            vec![0],
            0.0,
            100.0,
        ));
        dp_table.insert(root.join_set, root.clone());

        let mut reconstructor = PlanReconstructor::new(&dp_table, &graph);
        let (plan, _) = reconstructor.reconstruct(&root)?;
        #[expect(clippy::expect_used)]
        let hj = plan
            .downcast_ref::<HashJoinExec>()
            .expect("expected HashJoinExec");

        assert_eq!(hj.null_equality(), NullEquality::NullEqualsNull);
        Ok(())
    }

    #[test]
    fn test_reconstruct_join_missing_subplans() {
        let dp_table = HashMap::new(); // Empty table
        let graph = create_test_graph();

        let left_set = JoinSet::new_singleton(0).unwrap();
        let right_set = JoinSet::new_singleton(1).unwrap();
        let join_plan = Arc::new(DPPlan::new_join(
            left_set,
            right_set,
            vec![0],
            2000.0,
            500.0,
        ));

        let mut reconstructor = PlanReconstructor::new(&dp_table, &graph);
        let result = reconstructor.reconstruct(&join_plan);
        assert!(result.is_err());

        // Should return Internal error about missing subplan
        if let Err(DataFusionError::Internal(_)) = result {
            // Expected error type
        } else {
            unreachable!("Expected Internal error about missing subplan");
        }
    }

    #[test]
    fn test_clear_cache() {
        let dp_table = HashMap::new();
        let graph = QueryGraph::new();
        let mut reconstructor = PlanReconstructor::new(&dp_table, &graph);

        // Add some cache items (simulated)
        let schema = Arc::new(Schema::new(vec![Field::new(
            "col1",
            DataType::Int32,
            false,
        )]));
        let plan = Arc::new(EmptyExec::new(schema));
        let column_map = vec![];
        let join_set = JoinSet::new_singleton(0).unwrap();
        reconstructor
            .plan_cache
            .insert(join_set, (plan, column_map));

        assert!(!reconstructor.plan_cache.is_empty());

        reconstructor.clear_cache();
        assert!(reconstructor.plan_cache.is_empty());
    }

    #[test]
    fn test_analyze_predicate_dependencies_handles_expression_column() -> Result<()> {
        // Regression test: if a join filter references a derived/projection column
        // (ColumnMapEntry::Expression), dependency analysis must still include the base relations
        // the expression ultimately depends on. Otherwise filters may be applied too early.

        use datafusion::logical_expr::Operator;
        use datafusion::physical_expr::expressions::{BinaryExpr, Column};

        // Left plan has a derived column in its output schema
        let left_schema = Arc::new(Schema::new(vec![Field::new(
            "derived_col",
            DataType::Int32,
            false,
        )]));
        let left_plan: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(left_schema.clone()));

        // Right plan is some other relation with at least one output column
        let right_schema = Arc::new(Schema::new(vec![Field::new("c", DataType::Int32, false)]));
        let right_plan: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(right_schema.clone()));

        // The derived column is defined as an expression over a base column from relation 0.
        // The `input_map` represents the schema context for that expression.
        let input_map: ColumnMap = vec![ColumnMapEntry::Stable {
            relation_id: 0,
            column_index: 0,
        }];
        let derived_expr: Arc<dyn PhysicalExpr> = Arc::new(Column::new("base_a", 0));
        let left_map: ColumnMap = vec![ColumnMapEntry::Expression {
            expr: derived_expr,
            input_map,
        }];

        // Right side column map: a stable column from relation 1
        let right_map: ColumnMap = vec![ColumnMapEntry::Stable {
            relation_id: 1,
            column_index: 0,
        }];

        // Predicate: derived_col > R1.C0
        // The stable reference ensures we also pick up relation 1 as a dependency.
        let pred: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("derived_col", 0)),
            Operator::Gt,
            Arc::new(Column::new("R1.C0", 0)),
        ));

        let dp_table = HashMap::new();
        let graph = QueryGraph::new();
        let reconstructor = PlanReconstructor::new(&dp_table, &graph);
        let deps = reconstructor.analyze_predicate_dependencies(
            &pred,
            &left_map,
            &right_map,
            &left_plan,
            &right_plan,
        )?;

        // Must include both relation 0 (from Expression input_map) and relation 1 (stable name).
        assert!(deps.iter().any(|r| r == 0));
        assert!(deps.iter().any(|r| r == 1));
        Ok(())
    }

    #[test]
    fn test_analyze_predicate_dependencies_ambiguous_left_name_fails() -> Result<()> {
        let left_schema = Arc::new(Schema::new(vec![
            Field::new("dup", DataType::Int32, false),
            Field::new("dup", DataType::Int32, false),
        ]));
        let right_schema = Arc::new(Schema::new(vec![Field::new("r", DataType::Int32, false)]));
        let left_plan: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(left_schema.clone()));
        let right_plan: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(right_schema.clone()));

        let left_map: ColumnMap = vec![
            ColumnMapEntry::Stable {
                relation_id: 0,
                column_index: 0,
            },
            ColumnMapEntry::Stable {
                relation_id: 0,
                column_index: 1,
            },
        ];
        let right_map: ColumnMap = vec![ColumnMapEntry::Stable {
            relation_id: 1,
            column_index: 0,
        }];

        let pred: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("dup", 0)),
            Operator::Gt,
            Arc::new(Column::new("R1.C0", 0)),
        ));

        let dp_table = HashMap::new();
        let graph = QueryGraph::new();
        let reconstructor = PlanReconstructor::new(&dp_table, &graph);
        let res = reconstructor.analyze_predicate_dependencies(
            &pred,
            &left_map,
            &right_map,
            &left_plan,
            &right_plan,
        );
        assert!(
            res.is_err(),
            "expected duplicate left-name dependency to error"
        );
        Ok(())
    }

    #[test]
    fn test_build_join_filter_ambiguous_name_fails() -> Result<()> {
        // Regression test: name-based fallback in join filter reconstruction must not silently
        // bind to the wrong side when a column name exists in both left and right inputs.

        use datafusion::logical_expr::{JoinType, Operator};
        use datafusion::physical_expr::expressions::{BinaryExpr, Column};

        use crate::join_reorder::graph::{JoinEdge, StableColumn};

        // Both sides have a field named "id"
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let left_plan: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(schema.clone()));
        let right_plan: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(schema.clone()));

        // Maps are stable so stable-name resolution would work, but we intentionally
        // construct a non-stable filter column name "id" to trigger fallback-by-name.
        let left_map: ColumnMap = vec![ColumnMapEntry::Stable {
            relation_id: 0,
            column_index: 0,
        }];
        let right_map: ColumnMap = vec![ColumnMapEntry::Stable {
            relation_id: 1,
            column_index: 0,
        }];

        // Edge: equi pair R0.C0 = R1.C0 plus a non-equi filter (id > id) with non-stable names.
        let mut graph = QueryGraph::new();
        let dummy_schema = Arc::new(Schema::new(vec![Field::new("col", DataType::Int32, false)]));
        let dummy_plan: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(dummy_schema.clone()));
        graph.add_relation(RelationNode::new(
            dummy_plan.clone(),
            0,
            1000.0,
            1000.0,
            Statistics::new_unknown(&dummy_schema),
        ));
        graph.add_relation(RelationNode::new(
            dummy_plan,
            1,
            1000.0,
            1000.0,
            Statistics::new_unknown(&dummy_schema),
        ));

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
        let non_equi: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("id", 0)),
            Operator::Gt,
            Arc::new(Column::new("id", 0)),
        ));
        // Make filter include an equi condition too (so build_join_filter will strip it),
        // but keep the non-equi part ambiguous.
        let filter: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("R0.C0", 0)),
                Operator::Eq,
                Arc::new(Column::new("R1.C0", 0)),
            )),
            Operator::And,
            non_equi,
        ));
        graph.add_edge(JoinEdge::new(
            JoinSet::new_singleton(0)?,
            JoinSet::new_singleton(1)?,
            filter,
            JoinType::Inner,
            equi_pairs,
        ))?;

        let dp_table = HashMap::new();
        let mut reconstructor = PlanReconstructor::new(&dp_table, &graph);
        let res = reconstructor.build_join_filter(
            &[0],
            &left_map,
            &right_map,
            &left_plan,
            &right_plan,
            JoinSet::new_singleton(0)?,
            JoinSet::new_singleton(1)?,
        );

        assert!(res.is_err(), "expected ambiguous-name join filter to error");
        Ok(())
    }

    #[test]
    fn test_rewrite_expr_to_output_schema_ambiguous_output_name_fails() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("dup", DataType::Int32, false),
            Field::new("dup", DataType::Int32, false),
        ]));
        let plan: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(schema.clone()));
        let output_map: ColumnMap = vec![
            ColumnMapEntry::Stable {
                relation_id: 0,
                column_index: 0,
            },
            ColumnMapEntry::Stable {
                relation_id: 1,
                column_index: 0,
            },
        ];

        let expr: Arc<dyn PhysicalExpr> = Arc::new(Column::new("dup", 0));
        let dp_table = HashMap::new();
        let graph = QueryGraph::new();
        let reconstructor = PlanReconstructor::new(&dp_table, &graph);
        let res = reconstructor.rewrite_expr_to_output_schema(&expr, &plan, &output_map);
        assert!(
            res.is_err(),
            "expected ambiguous output-name rewrite to error"
        );
        Ok(())
    }

    #[test]
    fn test_reconstruct_cartesian_product_uses_cross_join_exec() -> Result<()> {
        // Build a graph with 3 relations, but only one join edge between (0,1).
        // Greedy solver will introduce a cartesian join to connect relation 2.

        use datafusion::logical_expr::JoinType;
        use datafusion::physical_expr::expressions::Column;

        use crate::join_reorder::dp_plan::PlanType;
        use crate::join_reorder::graph::{JoinEdge, StableColumn};

        let schema = Arc::new(Schema::new(vec![Field::new(
            "col1",
            DataType::Int32,
            false,
        )]));

        let mut graph = QueryGraph::new();
        for i in 0..3 {
            let plan = Arc::new(EmptyExec::new(schema.clone()));
            let relation =
                RelationNode::new(plan, i, 1000.0, 1000.0, Statistics::new_unknown(&schema));
            graph.add_relation(relation);
        }

        // One edge connecting relations 0 and 1.
        let filter = Arc::new(Column::new("R0.C0", 0)) as Arc<dyn PhysicalExpr>;
        graph.add_edge(JoinEdge::new(
            JoinSet::new_singleton(0)?,
            JoinSet::new_singleton(1)?,
            filter,
            JoinType::Inner,
            vec![(
                StableColumn {
                    relation_id: 0,
                    column_index: 0,
                    name: "col1".to_string(),
                },
                StableColumn {
                    relation_id: 1,
                    column_index: 0,
                    name: "col1".to_string(),
                },
            )],
        ))?;

        // DP table with leaves and a cartesian join.
        let mut dp_table: HashMap<JoinSet, Arc<DPPlan>> = HashMap::new();
        let leaf0 = Arc::new(DPPlan::new_leaf(0, 1000.0)?);
        let leaf1 = Arc::new(DPPlan::new_leaf(1, 1000.0)?);
        let leaf2 = Arc::new(DPPlan::new_leaf(2, 1000.0)?);
        dp_table.insert(leaf0.join_set, Arc::clone(&leaf0));
        dp_table.insert(leaf1.join_set, Arc::clone(&leaf1));
        dp_table.insert(leaf2.join_set, Arc::clone(&leaf2));

        // First join (0,1) with the single edge at index 0.
        let join01 = Arc::new(DPPlan {
            join_set: JoinSet::from_iter([0usize, 1usize])?,
            plan_type: PlanType::Join {
                left_set: leaf0.join_set,
                right_set: leaf1.join_set,
                edge_indices: vec![0],
            },
            cost: 0.0,
            cardinality: 1000.0,
        });
        dp_table.insert(join01.join_set, Arc::clone(&join01));

        // Then cartesian join between (0,1) and 2 (no connecting edges).
        let join012 = Arc::new(DPPlan {
            join_set: JoinSet::from_iter([0usize, 1usize, 2usize])?,
            plan_type: PlanType::Join {
                left_set: join01.join_set,
                right_set: leaf2.join_set,
                edge_indices: vec![],
            },
            cost: 0.0,
            cardinality: 1_000_000.0,
        });
        dp_table.insert(join012.join_set, Arc::clone(&join012));

        let mut reconstructor = PlanReconstructor::new(&dp_table, &graph);
        let (plan, _map) = reconstructor.reconstruct(&join012)?;
        assert_eq!(plan.name(), "CrossJoinExec");
        Ok(())
    }

    #[test]
    fn test_reconstruct_theta_join_uses_nested_loop_join_exec() -> Result<()> {
        // Build a graph with 2 relations and a join edge that has *no equi_pairs* but does have
        // a join predicate (theta join). Reconstructor should materialize NestedLoopJoinExec.

        use datafusion::logical_expr::{JoinType, Operator};
        use datafusion::physical_expr::expressions::{BinaryExpr, Column};

        use crate::join_reorder::dp_plan::PlanType;
        use crate::join_reorder::graph::JoinEdge;

        let schema = Arc::new(Schema::new(vec![Field::new(
            "col1",
            DataType::Int32,
            false,
        )]));

        let mut graph = QueryGraph::new();
        for i in 0..2 {
            let plan = Arc::new(EmptyExec::new(schema.clone()));
            let relation =
                RelationNode::new(plan, i, 1000.0, 1000.0, Statistics::new_unknown(&schema));
            graph.add_relation(relation);
        }

        // Join predicate: R0.C0 < R1.C0 (no equi_pairs recorded).
        let filter = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("R0.C0", 0)),
            Operator::Lt,
            Arc::new(Column::new("R1.C0", 0)),
        )) as Arc<dyn PhysicalExpr>;
        // Use a non-inner join type to ensure we support theta join beyond inner joins.
        graph.add_edge(JoinEdge::new(
            JoinSet::new_singleton(0)?,
            JoinSet::new_singleton(1)?,
            filter,
            JoinType::Left,
            vec![],
        ))?;

        // DP table with leaves and the join using the single edge at index 0.
        let mut dp_table: HashMap<JoinSet, Arc<DPPlan>> = HashMap::new();
        let leaf0 = Arc::new(DPPlan::new_leaf(0, 1000.0)?);
        let leaf1 = Arc::new(DPPlan::new_leaf(1, 1000.0)?);
        dp_table.insert(leaf0.join_set, Arc::clone(&leaf0));
        dp_table.insert(leaf1.join_set, Arc::clone(&leaf1));

        let join01 = Arc::new(DPPlan {
            join_set: JoinSet::from_iter([0usize, 1usize])?,
            plan_type: PlanType::Join {
                left_set: leaf0.join_set,
                right_set: leaf1.join_set,
                edge_indices: vec![0],
            },
            cost: 0.0,
            cardinality: 1000.0,
        });
        dp_table.insert(join01.join_set, Arc::clone(&join01));

        let mut reconstructor = PlanReconstructor::new(&dp_table, &graph);
        let (plan, _map) = reconstructor.reconstruct(&join01)?;
        assert_eq!(plan.name(), "NestedLoopJoinExec");
        Ok(())
    }
}
