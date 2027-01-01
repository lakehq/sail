// SPDX-License-Identifier: Apache-2.0
// SPDX-FileNotice: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements. See the NOTICE file distributed with this work for additional information regarding copyright ownership.
// SPDX-FileComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/physical-optimizer/src/join_selection.rs
// SPDX-FileAttributionText: Notice: https://github.com/apache/datafusion/blob/56.0.0/NOTICE.txt

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::constraint::PhysicalStrategiesSelected;
use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    Deferred, Join, JoinKeyPair, JoinKind, JoinPartitionMode, JoinStrategy, Origin, PlanGraph,
    Relation, RelationId, RelationKind,
};
use sail_plan_core::properties::{Ordering, provided_properties};
use sail_plan_core::rewrite::{RelationRewriter, require_mapped_relation, rewrite_relations};
use sail_plan_core::rule::Constraint;
use sail_plan_macro::rule;

use crate::logical::helpers::remap_relation_children;
use crate::physical::helpers::{EstimatedStats, estimate_relation_stats};

/// Selects and validates locally legal physical operator strategies, and applies statistics-based
/// join mode selection (`CollectLeft` vs `Partitioned`) and build-side input swapping.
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
        PhysicalStrategiesSelected,
    ),
    preserves(),
)]
pub struct SelectPhysicalStrategies;

impl SelectPhysicalStrategies {
    fn run(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        let below_partition_sensitive = collect_below_partition_sensitive(&graph);
        let mut rewriter = SelectStrategiesRelationRewriter {
            below_partition_sensitive,
        };
        let graph = rewrite_relations(graph, &mut rewriter)?;
        if !PhysicalStrategiesSelected::holds(&graph) {
            return Err(PlanError::ConstraintViolation {
                origin: Origin::none(),
            });
        }
        Ok(graph)
    }
}

fn partition_sensitive_input(kind: &RelationKind) -> Option<RelationId> {
    match kind {
        RelationKind::SeededRandom(sr) => Some(sr.input),
        RelationKind::MonotonicId(m) => Some(m.input),
        RelationKind::SparkPartitionId(s) => Some(s.input),
        _ => None,
    }
}

fn partition_sensitive_input_of(graph: &PlanGraph, id: RelationId) -> Option<RelationId> {
    let rel = graph.relation(id)?;
    partition_sensitive_input(&rel.kind)
}

#[expect(clippy::single_match)]
fn seed_partition_sensitive_inputs(graph: &PlanGraph) -> Vec<RelationId> {
    let count = graph.relations().len();
    let mut stack = Vec::new();
    let mut i = 0usize;
    while i < count {
        match partition_sensitive_input_of(graph, RelationId(i as u32)) {
            Some(input) => stack.push(input),
            None => {}
        }
        i += 1;
    }
    stack
}

fn collect_below_partition_sensitive(graph: &PlanGraph) -> Vec<bool> {
    let mut marked = vec![false; graph.relations().len()];
    let mut stack = seed_partition_sensitive_inputs(graph);
    while let Some(rel_id) = stack.pop() {
        let idx = rel_id.0 as usize;
        if idx >= marked.len() || marked[idx] {
            continue;
        }
        marked[idx] = true;
        let Some(rel) = graph.relation(rel_id) else {
            continue;
        };
        match &rel.kind {
            RelationKind::Join(j) => {
                stack.push(j.left);
            }
            _ => {
                if let Some(input) = rel.kind.single_input() {
                    stack.push(input);
                }
            }
        }
    }
    marked
}

struct SelectStrategiesRelationRewriter {
    below_partition_sensitive: Vec<bool>,
}

impl RelationRewriter for SelectStrategiesRelationRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation: Relation,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let origin = relation.origin;
        match relation.kind.into_join() {
            Ok(join) => {
                let left = require_mapped_relation(mapped, join.left, origin)?;
                let right = require_mapped_relation(mapped, join.right, origin)?;
                let Deferred::Ready(cond) = join.condition else {
                    return Err(PlanError::ConstraintViolation { origin });
                };

                let prefer_hash = graph.context().planning.prefer_hash_join;
                let enable_swap = graph.context().planning.enable_join_swap;
                let byte_threshold = graph
                    .context()
                    .planning
                    .hash_join_single_partition_threshold;
                let row_threshold = graph
                    .context()
                    .planning
                    .hash_join_single_partition_threshold_rows;

                let base_strategy = match join.strategy {
                    Deferred::Ready(s) => s,
                    Deferred::Pending(_) => {
                        if cond.equi_keys.is_empty()
                            && cond.filter.is_none()
                            && join.kind == JoinKind::Cross
                        {
                            JoinStrategy::Cross
                        } else if prefer_hash && !cond.equi_keys.is_empty() && !cond.null_aware {
                            JoinStrategy::Hash {
                                mode: JoinPartitionMode::Auto,
                                projection: None,
                            }
                        } else if prefer_hash
                            && cond.equi_keys.len() == 1
                            && !cond.equi_keys[0].null_safe
                            && cond.filter.is_none()
                            && cond.null_aware
                            && matches!(
                                join.kind,
                                JoinKind::LeftAnti
                                    | JoinKind::RightAnti
                                    | JoinKind::LeftMark
                                    | JoinKind::RightMark
                            )
                        {
                            JoinStrategy::Hash {
                                mode: JoinPartitionMode::CollectLeft,
                                projection: None,
                            }
                        } else if !prefer_hash
                            && !cond.equi_keys.is_empty()
                            && !cond.null_aware
                            && matches!(
                                join.kind,
                                JoinKind::Inner
                                    | JoinKind::LeftOuter
                                    | JoinKind::RightOuter
                                    | JoinKind::FullOuter
                                    | JoinKind::LeftSemi
                                    | JoinKind::RightSemi
                                    | JoinKind::LeftAnti
                                    | JoinKind::RightAnti
                                    | JoinKind::LeftMark
                            )
                        {
                            JoinStrategy::SortMerge
                        } else {
                            JoinStrategy::NestedLoop { projection: None }
                        }
                    }
                };

                let force_collect_left = !graph.context().planning.enable_repartition_joins
                    || graph.context().planning.target_partitions <= 1;
                if let JoinStrategy::Hash {
                    mode: JoinPartitionMode::Auto,
                    projection,
                } = base_strategy
                {
                    let left_stats = estimate_relation_stats(graph, left);
                    let right_stats = estimate_relation_stats(graph, right);
                    let left_fits = force_collect_left
                        || fits_collect_left(left_stats, byte_threshold, row_threshold);
                    let right_fits = force_collect_left
                        || fits_collect_left(right_stats, byte_threshold, row_threshold);

                    let left_has_ordering = match provided_properties(graph, left) {
                        Some(props) => !matches!(props.ordering, Ordering::Unspecified),
                        None => false,
                    };
                    let preserve_left_mark_order =
                        join.kind == JoinKind::LeftMark && right_fits && left_has_ordering;
                    let preserve_partition_sensitive_left = (id.0 as usize)
                        < self.below_partition_sensitive.len()
                        && self.below_partition_sensitive[id.0 as usize]
                        && right_fits
                        && matches!(
                            join.kind,
                            JoinKind::LeftOuter
                                | JoinKind::LeftSemi
                                | JoinKind::LeftAnti
                                | JoinKind::LeftMark
                        );
                    let should_swap = can_swap_join_kind(join.kind)
                        && projection.is_none()
                        && (preserve_left_mark_order
                            || preserve_partition_sensitive_left
                            || (enable_swap
                                && should_swap_inputs(
                                    join.kind,
                                    left_stats,
                                    right_stats,
                                    left_fits,
                                    right_fits,
                                )));

                    if should_swap {
                        let swapped_kind = swap_join_kind(join.kind);
                        let swapped_mode = if right_fits {
                            JoinPartitionMode::CollectLeft
                        } else {
                            JoinPartitionMode::Partitioned
                        };
                        let swapped_keys = swap_equi_keys(cond.equi_keys.as_slice());
                        let swapped_proj =
                            build_swapped_join_projection(graph, join.kind, left, right, origin)?;
                        let mut new_cond = cond;
                        new_cond.equi_keys = swapped_keys;
                        return graph.add_relation_detached(Relation {
                            kind: RelationKind::Join(Join {
                                left: right,
                                right: left,
                                kind: swapped_kind,
                                condition: Deferred::Ready(new_cond),
                                join_data_type: join.join_data_type,
                                strategy: Deferred::Ready(JoinStrategy::Hash {
                                    mode: swapped_mode,
                                    projection: swapped_proj,
                                }),
                            }),
                            schema: relation.schema,
                            origin,
                        });
                    }

                    let resolved_mode = if left_fits {
                        JoinPartitionMode::CollectLeft
                    } else {
                        JoinPartitionMode::Partitioned
                    };
                    return graph.add_relation_detached(Relation {
                        kind: RelationKind::Join(Join {
                            left,
                            right,
                            kind: join.kind,
                            condition: Deferred::Ready(cond),
                            join_data_type: join.join_data_type,
                            strategy: Deferred::Ready(JoinStrategy::Hash {
                                mode: resolved_mode,
                                projection,
                            }),
                        }),
                        schema: relation.schema,
                        origin,
                    });
                }

                if enable_swap
                    && !cond.null_aware
                    && matches!(
                        base_strategy,
                        JoinStrategy::Cross | JoinStrategy::NestedLoop { projection: None }
                    )
                    && can_swap_nested_loop_kind(join.kind)
                {
                    let left_stats = estimate_relation_stats(graph, left);
                    let right_stats = estimate_relation_stats(graph, right);
                    if should_swap_nested_loop_inputs(join.kind, left_stats, right_stats) {
                        let swapped_kind = swap_join_kind(join.kind);
                        let swapped_keys = swap_equi_keys(cond.equi_keys.as_slice());
                        let swapped_proj =
                            build_swapped_join_projection(graph, join.kind, left, right, origin)?;
                        let mut new_cond = cond;
                        new_cond.equi_keys = swapped_keys;
                        return graph.add_relation_detached(Relation {
                            kind: RelationKind::Join(Join {
                                left: right,
                                right: left,
                                kind: swapped_kind,
                                condition: Deferred::Ready(new_cond),
                                join_data_type: join.join_data_type,
                                strategy: Deferred::Ready(JoinStrategy::NestedLoop {
                                    projection: swapped_proj,
                                }),
                            }),
                            schema: relation.schema,
                            origin,
                        });
                    }
                }

                graph.add_relation_detached(Relation {
                    kind: RelationKind::Join(Join {
                        left,
                        right,
                        kind: join.kind,
                        condition: Deferred::Ready(cond),
                        join_data_type: join.join_data_type,
                        strategy: Deferred::Ready(base_strategy),
                    }),
                    schema: relation.schema,
                    origin,
                })
            }
            Err(kind) => remap_relation_children(
                graph,
                id,
                Relation {
                    kind,
                    schema: relation.schema,
                    origin,
                },
                mapped,
            ),
        }
    }
}

fn fits_collect_left(stats: EstimatedStats, byte_threshold: u64, row_threshold: u64) -> bool {
    if byte_threshold == 0 {
        return false;
    }
    if let Some(bytes) = stats.total_byte_size {
        return bytes <= byte_threshold;
    }
    if let Some(rows) = stats.num_rows {
        return rows < row_threshold;
    }
    false
}

fn can_swap_join_kind(kind: JoinKind) -> bool {
    matches!(
        kind,
        JoinKind::Inner
            | JoinKind::LeftOuter
            | JoinKind::RightOuter
            | JoinKind::FullOuter
            | JoinKind::LeftSemi
            | JoinKind::RightSemi
            | JoinKind::LeftAnti
            | JoinKind::RightAnti
            | JoinKind::LeftMark
            | JoinKind::RightMark
    )
}

fn swap_join_kind(kind: JoinKind) -> JoinKind {
    match kind {
        JoinKind::Inner => JoinKind::Inner,
        JoinKind::LeftOuter => JoinKind::RightOuter,
        JoinKind::RightOuter => JoinKind::LeftOuter,
        JoinKind::FullOuter => JoinKind::FullOuter,
        JoinKind::LeftSemi => JoinKind::RightSemi,
        JoinKind::RightSemi => JoinKind::LeftSemi,
        JoinKind::LeftAnti => JoinKind::RightAnti,
        JoinKind::RightAnti => JoinKind::LeftAnti,
        JoinKind::LeftMark => JoinKind::RightMark,
        JoinKind::RightMark => JoinKind::LeftMark,
        other => other,
    }
}

fn should_swap_inputs(
    _kind: JoinKind,
    left: EstimatedStats,
    right: EstimatedStats,
    left_fits: bool,
    right_fits: bool,
) -> bool {
    if right_fits && !left_fits {
        return true;
    }
    if left_fits && !right_fits {
        return false;
    }
    // Compare byte size first, then row count.
    match (left.total_byte_size, right.total_byte_size) {
        (Some(l), Some(r)) if l != r => return r < l,
        _ => {}
    }
    match (left.num_rows, right.num_rows) {
        (Some(l), Some(r)) if l != r => return r < l,
        (Some(_), Some(_)) if left.total_byte_size.is_none() && right.total_byte_size.is_some() => {
            return true;
        }
        _ => {}
    }
    false
}

fn swap_equi_keys(keys: &[JoinKeyPair]) -> Vec<JoinKeyPair> {
    let mut swapped = Vec::with_capacity(keys.len());
    let mut i = 0usize;
    while i < keys.len() {
        swapped.push(JoinKeyPair {
            left: keys[i].right,
            right: keys[i].left,
            null_safe: keys[i].null_safe,
        });
        i += 1;
    }
    swapped
}

fn make_swapped_projection_indices(left_len: usize, right_len: usize) -> Vec<u32> {
    let mut proj = Vec::with_capacity(left_len + right_len);
    let mut i = 0usize;
    while i < left_len {
        proj.push((right_len + i) as u32);
        i += 1;
    }
    let mut j = 0usize;
    while j < right_len {
        proj.push(j as u32);
        j += 1;
    }
    proj
}

fn can_swap_nested_loop_kind(kind: JoinKind) -> bool {
    matches!(
        kind,
        JoinKind::Inner
            | JoinKind::Cross
            | JoinKind::LeftOuter
            | JoinKind::RightOuter
            | JoinKind::FullOuter
            | JoinKind::LeftSemi
            | JoinKind::RightSemi
            | JoinKind::LeftAnti
            | JoinKind::RightAnti
            | JoinKind::LeftMark
            | JoinKind::RightMark
    )
}

fn should_swap_nested_loop_inputs(
    kind: JoinKind,
    left: EstimatedStats,
    right: EstimatedStats,
) -> bool {
    if matches!(right.num_rows, Some(r) if r <= 1) && !matches!(left.num_rows, Some(l) if l <= 1) {
        return true;
    }
    if matches!(left.num_rows, Some(l) if l <= 1) && !matches!(right.num_rows, Some(r) if r <= 1) {
        return false;
    }
    match (left.total_byte_size, right.total_byte_size) {
        (Some(l), Some(r)) if l != r => return r < l,
        _ => {}
    }
    match (left.num_rows, right.num_rows) {
        (Some(l), Some(r)) if l != r => return r < l,
        (Some(_), Some(_)) if left.total_byte_size.is_none() && right.total_byte_size.is_some() => {
            return true;
        }
        _ => {}
    }
    matches!(
        kind,
        JoinKind::RightSemi | JoinKind::RightAnti | JoinKind::RightMark
    )
}

fn build_swapped_join_projection(
    graph: &PlanGraph,
    original_kind: JoinKind,
    original_left: RelationId,
    original_right: RelationId,
    origin: Origin,
) -> PlanResult<Option<Vec<u32>>> {
    match original_kind {
        JoinKind::LeftSemi
        | JoinKind::LeftAnti
        | JoinKind::RightSemi
        | JoinKind::RightAnti
        | JoinKind::LeftMark
        | JoinKind::RightMark => {
            // Semi/Anti/Mark joins output only the surviving side columns (plus mark) in the same
            // order after swap.
            Ok(None)
        }
        JoinKind::Inner
        | JoinKind::Cross
        | JoinKind::LeftOuter
        | JoinKind::RightOuter
        | JoinKind::FullOuter => {
            let left_len = graph
                .require_relation_schema(original_left, origin)?
                .attributes
                .len();
            let right_len = graph
                .require_relation_schema(original_right, origin)?
                .attributes
                .len();
            // After swapping (new_left = old_right, new_right = old_left), the unprojected
            // output is [old_right (0..right_len), old_left (right_len..right_len+left_len)].
            // Reorder back to [old_left, old_right].
            Ok(Some(make_swapped_projection_indices(left_len, right_len)))
        }
    }
}
