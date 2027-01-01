// SPDX-License-Identifier: Apache-2.0
// SPDX-FileNotice: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements. See the NOTICE file distributed with this work for additional information regarding copyright ownership.
// SPDX-FileAttributionText: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/physical-optimizer/src/ensure_requirements/mod.rs
// SPDX-FileAttributionText: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/physical-optimizer/src/ensure_requirements/enforce_distribution.rs
// SPDX-FileAttributionText: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/physical-optimizer/src/ensure_requirements/enforce_sorting/mod.rs
// SPDX-FileAttributionText: Notice: https://github.com/apache/datafusion/blob/56.0.0/NOTICE.txt

use alloc::vec::Vec;

use sail_plan_core::constraint::PhysicalRequirementsMet;
use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    Aggregate, AggregateMode, Attribute, Deferred, ExpressionId, ExpressionKind, Join, JoinKind,
    JoinPartitionMode, JoinStrategy, Limit, Origin, OutputRequirement,
    OutputRequirementDistribution, PartitionedTopK, PlanGraph, Relation, RelationId, RelationKind,
    RelationSchema, RepartitionKind, Sort, SortOrderExpression, Tail, WindowRelation, WindowSpec,
};
use sail_plan_core::properties::{
    Distribution, Ordering, expr_lists_match, ordering_satisfies, provided_properties,
};
use sail_plan_core::rewrite::{RelationRewriter, require_mapped_relation, rewrite_relations};
use sail_plan_core::rule::Constraint;
use sail_plan_macro::rule;

use crate::logical::helpers::{make_resolved_column, remap_relation_children};
use crate::physical::helpers::{
    aggregate_has_grouping_sets, is_single_partition, known_partition_count, make_local_sort,
    make_repartition, max_u32, provided_ordering,
};

/// Enforces ordering, distribution, and two-stage aggregation requirements across all physical
/// operators in a single bottom-up pass (DataFusion `EnsureRequirements` + Sail
/// `OffsetSafeRequirements`).
///
/// Crucially, `Limit` with `offset > 0` is treated as an ordering boundary so sorts are never
/// pushed beneath an offset.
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
        PhysicalStrategiesSelected,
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
        PhysicalRequirementsMet,
    ),
    preserves(),
)]
pub struct EnforcePhysicalRequirements;

impl EnforcePhysicalRequirements {
    fn run(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        let mut rewriter = EnsureRequirementsRewriter;
        let graph = rewrite_relations(graph, &mut rewriter)?;
        if !PhysicalRequirementsMet::holds(&graph) {
            return Err(PlanError::ConstraintViolation {
                origin: Origin::none(),
            });
        }
        Ok(graph)
    }
}

struct EnsureRequirementsRewriter;

impl RelationRewriter for EnsureRequirementsRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation: Relation,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let origin = relation.origin;
        let target_partitions = max_u32(graph.context().planning.target_partitions, 1);

        match relation.kind {
            RelationKind::Join(join) => {
                let mut left = require_mapped_relation(mapped, join.left, origin)?;
                let mut right = require_mapped_relation(mapped, join.right, origin)?;
                let strategy = join.strategy.clone();
                let condition = join.condition.clone();

                match (&strategy, &condition) {
                    (
                        Deferred::Ready(JoinStrategy::Hash {
                            mode: JoinPartitionMode::CollectLeft,
                            ..
                        }),
                        _,
                    )
                    | (Deferred::Ready(JoinStrategy::Cross), _) => {
                        left = ensure_single_partition(graph, left, origin)?;
                    }
                    (Deferred::Ready(JoinStrategy::NestedLoop { .. }), Deferred::Ready(cond))
                        if cond.null_aware && join.kind == JoinKind::LeftOuter =>
                    {
                        right = ensure_single_partition(graph, right, origin)?;
                    }
                    (Deferred::Ready(JoinStrategy::NestedLoop { .. }), _) => {
                        left = ensure_single_partition(graph, left, origin)?;
                    }
                    (
                        Deferred::Ready(JoinStrategy::Hash {
                            mode: JoinPartitionMode::Partitioned,
                            ..
                        }),
                        Deferred::Ready(cond),
                    ) => {
                        let mut left_keys = Vec::with_capacity(cond.equi_keys.len());
                        let mut right_keys = Vec::with_capacity(cond.equi_keys.len());
                        let mut k = 0usize;
                        while k < cond.equi_keys.len() {
                            left_keys.push(cond.equi_keys[k].left);
                            right_keys.push(cond.equi_keys[k].right);
                            k += 1;
                        }
                        if target_partitions > 1 && !left_keys.is_empty() {
                            left = ensure_hash_partitioned(
                                graph,
                                left,
                                left_keys,
                                target_partitions,
                                origin,
                            )?;
                            right = ensure_hash_partitioned(
                                graph,
                                right,
                                right_keys,
                                target_partitions,
                                origin,
                            )?;
                        } else {
                            left = ensure_single_partition(graph, left, origin)?;
                            right = ensure_single_partition(graph, right, origin)?;
                        }
                    }
                    (Deferred::Ready(JoinStrategy::SortMerge), Deferred::Ready(cond)) => {
                        let mut left_keys = Vec::with_capacity(cond.equi_keys.len());
                        let mut right_keys = Vec::with_capacity(cond.equi_keys.len());
                        let mut left_order = Vec::with_capacity(cond.equi_keys.len());
                        let mut right_order = Vec::with_capacity(cond.equi_keys.len());
                        let mut k = 0usize;
                        while k < cond.equi_keys.len() {
                            let lk = cond.equi_keys[k].left;
                            let rk = cond.equi_keys[k].right;
                            left_keys.push(lk);
                            right_keys.push(rk);
                            left_order.push(SortOrderExpression {
                                expression: lk,
                                ascending: true,
                                nulls_first: false,
                                explicit_direction: true,
                                explicit_nulls: true,
                            });
                            right_order.push(SortOrderExpression {
                                expression: rk,
                                ascending: true,
                                nulls_first: false,
                                explicit_direction: true,
                                explicit_nulls: true,
                            });
                            k += 1;
                        }
                        if target_partitions > 1 && !left_keys.is_empty() {
                            left = ensure_hash_partitioned(
                                graph,
                                left,
                                left_keys,
                                target_partitions,
                                origin,
                            )?;
                            right = ensure_hash_partitioned(
                                graph,
                                right,
                                right_keys,
                                target_partitions,
                                origin,
                            )?;
                        } else {
                            left = ensure_single_partition(graph, left, origin)?;
                            right = ensure_single_partition(graph, right, origin)?;
                        }
                        let is_global = target_partitions <= 1;
                        if !left_order.is_empty() {
                            let left_schema = graph.relation_schema(left).cloned();
                            left = graph.add_relation_detached(Relation {
                                kind: RelationKind::Sort(Sort {
                                    input: left,
                                    order: left_order,
                                    is_global,
                                    fetch: None,
                                }),
                                schema: match left_schema {
                                    Some(s) => Deferred::Ready(s),
                                    None => Deferred::pending(),
                                },
                                origin,
                            })?;
                            let right_schema = graph.relation_schema(right).cloned();
                            right = graph.add_relation_detached(Relation {
                                kind: RelationKind::Sort(Sort {
                                    input: right,
                                    order: right_order,
                                    is_global,
                                    fetch: None,
                                }),
                                schema: match right_schema {
                                    Some(s) => Deferred::Ready(s),
                                    None => Deferred::pending(),
                                },
                                origin,
                            })?;
                        }
                    }
                    _ => {}
                }

                graph.add_relation_detached(Relation {
                    kind: RelationKind::Join(Join {
                        left,
                        right,
                        kind: join.kind,
                        condition,
                        join_data_type: join.join_data_type,
                        strategy,
                    }),
                    schema: relation.schema,
                    origin,
                })
            }

            RelationKind::Aggregate(agg) => {
                let mut input = require_mapped_relation(mapped, agg.input, origin)?;
                let has_grouping_sets = aggregate_has_grouping_sets(graph, &agg);

                // If the aggregate is already split or single-partitioned, just ensure its
                // distribution requirement.
                if agg.mode != AggregateMode::Single {
                    if matches!(agg.mode, AggregateMode::Final) && agg.grouping.is_empty() {
                        input = ensure_single_partition(graph, input, origin)?;
                    } else if matches!(
                        agg.mode,
                        AggregateMode::FinalPartitioned | AggregateMode::SinglePartitioned
                    ) && !agg.grouping.is_empty()
                    {
                        input = ensure_hash_partitioned(
                            graph,
                            input,
                            agg.grouping.clone(),
                            target_partitions,
                            origin,
                        )?;
                    }
                    return graph.add_relation_detached(Relation {
                        kind: RelationKind::Aggregate(Aggregate { input, ..agg }),
                        schema: relation.schema,
                        origin,
                    });
                }

                // Complex grouping sets (GROUPING SETS / CUBE / ROLLUP) or single-partition input:
                // execute as Single on a single partition (or SinglePartitioned if already hash-
                // partitioned on the exact grouping keys).
                let single_part = is_single_partition(graph, input);
                if has_grouping_sets {
                    input = ensure_single_partition(graph, input, origin)?;
                    return graph.add_relation_detached(Relation {
                        kind: RelationKind::Aggregate(Aggregate {
                            input,
                            mode: AggregateMode::Single,
                            ..agg
                        }),
                        schema: relation.schema,
                        origin,
                    });
                }

                // If input is already single-partition and we don't need to repartition, stay Single.
                if single_part {
                    return graph.add_relation_detached(Relation {
                        kind: RelationKind::Aggregate(Aggregate {
                            input,
                            mode: AggregateMode::Single,
                            ..agg
                        }),
                        schema: relation.schema,
                        origin,
                    });
                }

                // Multi-partition input without grouping sets:
                // Check if input is already hash-partitioned on the exact grouping keys.
                if !agg.grouping.is_empty()
                    && let Some(props) = provided_properties(graph, input)
                    && let Distribution::Hash(existing_keys) = props.distribution
                    && expr_lists_match(graph, existing_keys.as_slice(), agg.grouping.as_slice())
                {
                    return graph.add_relation_detached(Relation {
                        kind: RelationKind::Aggregate(Aggregate {
                            input,
                            mode: AggregateMode::SinglePartitioned,
                            ..agg
                        }),
                        schema: relation.schema,
                        origin,
                    });
                }

                // Multi-partition input with simple grouping or global aggregate:
                // If aggregate has DISTINCT, ORDER BY, or grouping functions, coalesce/hash first
                // and run Single/SinglePartitioned so semantics remain 100% exact.
                let can_two_stage = !agg_has_distinct_or_order_by(graph, &agg);
                if !can_two_stage {
                    if agg.grouping.is_empty() {
                        input = ensure_single_partition(graph, input, origin)?;
                        return graph.add_relation_detached(Relation {
                            kind: RelationKind::Aggregate(Aggregate {
                                input,
                                mode: AggregateMode::Single,
                                ..agg
                            }),
                            schema: relation.schema,
                            origin,
                        });
                    } else {
                        input = ensure_hash_partitioned(
                            graph,
                            input,
                            agg.grouping.clone(),
                            target_partitions,
                            origin,
                        )?;
                        return graph.add_relation_detached(Relation {
                            kind: RelationKind::Aggregate(Aggregate {
                                input,
                                mode: AggregateMode::SinglePartitioned,
                                ..agg
                            }),
                            schema: relation.schema,
                            origin,
                        });
                    }
                }

                // Two-stage Partial -> Repartition/Single -> Final/FinalPartitioned!
                build_two_stage_aggregate(
                    graph,
                    input,
                    agg,
                    relation.schema,
                    target_partitions,
                    origin,
                )
            }

            RelationKind::Window(window) => {
                let mut input = require_mapped_relation(mapped, window.input, origin)?;
                if let Some((part_by, order_by)) = extract_window_spec(graph, &window) {
                    if part_by.is_empty() {
                        input = ensure_single_partition(graph, input, origin)?;
                    } else if target_partitions > 1 && !is_single_partition(graph, input) {
                        input = ensure_hash_partitioned(
                            graph,
                            input,
                            part_by.clone(),
                            target_partitions,
                            origin,
                        )?;
                    }
                    let required_order = build_window_required_ordering(&part_by, &order_by);
                    if !required_order.is_empty() {
                        let prov = provided_ordering(graph, input);
                        if !ordering_satisfies(graph, &prov, &Ordering::Lex(required_order.clone()))
                        {
                            input = make_local_sort(graph, input, required_order, None, origin)?;
                        }
                    }
                }
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Window(WindowRelation {
                        input,
                        items: window.items,
                    }),
                    schema: relation.schema,
                    origin,
                })
            }

            RelationKind::PartitionedTopK(topk) => {
                let mut input = require_mapped_relation(mapped, topk.input, origin)?;
                if topk.partition_by.is_empty() {
                    input = ensure_single_partition(graph, input, origin)?;
                } else if target_partitions > 1 && !is_single_partition(graph, input) {
                    input = ensure_hash_partitioned(
                        graph,
                        input,
                        topk.partition_by.clone(),
                        target_partitions,
                        origin,
                    )?;
                }
                graph.add_relation_detached(Relation {
                    kind: RelationKind::PartitionedTopK(PartitionedTopK { input, ..topk }),
                    schema: relation.schema,
                    origin,
                })
            }

            RelationKind::Sort(sort) => {
                let input = require_mapped_relation(mapped, sort.input, origin)?;
                let prov_order = provided_ordering(graph, input);
                let single_part = is_single_partition(graph, input);

                // Eliminate redundant Sort if ordering is already satisfied and no fetch/global
                // merge is needed.
                if sort.fetch.is_none()
                    && ordering_satisfies(graph, &prov_order, &Ordering::Lex(sort.order.clone()))
                {
                    if !sort.is_global || single_part {
                        return Ok(input);
                    }
                    // Multi-partition sorted input needing global sort -> SortPreservingMerge!
                    return make_repartition(
                        graph,
                        input,
                        RepartitionKind::SortPreservingMerge {
                            order: sort.order,
                            fetch: None,
                        },
                        Some(1),
                        origin,
                    );
                }

                if sort.is_global && !single_part {
                    // Multi-partition global sort: local Sort (with fetch if TopK) +
                    // SortPreservingMerge.
                    let local_sorted =
                        make_local_sort(graph, input, sort.order.clone(), sort.fetch, origin)?;
                    return make_repartition(
                        graph,
                        local_sorted,
                        RepartitionKind::SortPreservingMerge {
                            order: sort.order,
                            fetch: sort.fetch,
                        },
                        Some(1),
                        origin,
                    );
                }

                graph.add_relation_detached(Relation {
                    kind: RelationKind::Sort(Sort {
                        input,
                        order: sort.order,
                        is_global: sort.is_global,
                        fetch: sort.fetch,
                    }),
                    schema: relation.schema,
                    origin,
                })
            }

            RelationKind::Limit(limit) => {
                let mut input = require_mapped_relation(mapped, limit.input, origin)?;
                // OffsetSafeRequirements: never push sorts beneath a Limit. Only ensure single
                // partition (preserving existing sort order via SortPreservingMerge if sorted).
                input = ensure_single_partition_preserving_order(graph, input, origin)?;
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Limit(Limit {
                        input,
                        skip: limit.skip,
                        fetch: limit.fetch,
                        resolved_skip: limit.resolved_skip,
                        resolved_fetch: limit.resolved_fetch,
                    }),
                    schema: relation.schema,
                    origin,
                })
            }

            RelationKind::Tail(tail) => {
                let mut input = require_mapped_relation(mapped, tail.input, origin)?;
                input = ensure_single_partition_preserving_order(graph, input, origin)?;
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Tail(Tail {
                        input,
                        limit: tail.limit,
                        resolved_limit: tail.resolved_limit,
                    }),
                    schema: relation.schema,
                    origin,
                })
            }

            RelationKind::OutputRequirement(req) => {
                let mut input = require_mapped_relation(mapped, req.input, origin)?;
                if !req.ordering.is_empty() {
                    let prov = provided_ordering(graph, input);
                    if !ordering_satisfies(graph, &prov, &Ordering::Lex(req.ordering.clone())) {
                        input = make_local_sort(graph, input, req.ordering.clone(), None, origin)?;
                    }
                }
                if req.distribution == OutputRequirementDistribution::Single {
                    input = ensure_single_partition_preserving_order(graph, input, origin)?;
                }
                graph.add_relation_detached(Relation {
                    kind: RelationKind::OutputRequirement(OutputRequirement {
                        input,
                        ordering: req.ordering,
                        distribution: req.distribution,
                        fetch: req.fetch,
                    }),
                    schema: relation.schema,
                    origin,
                })
            }

            _ => remap_relation_children(graph, id, relation, mapped),
        }
    }
}

fn ensure_single_partition(
    graph: &mut PlanGraph,
    input: RelationId,
    origin: Origin,
) -> PlanResult<RelationId> {
    if is_single_partition(graph, input) {
        return Ok(input);
    }
    make_repartition(
        graph,
        input,
        RepartitionKind::Single { fetch: None },
        Some(1),
        origin,
    )
}

fn ensure_single_partition_preserving_order(
    graph: &mut PlanGraph,
    input: RelationId,
    origin: Origin,
) -> PlanResult<RelationId> {
    if is_single_partition(graph, input) {
        return Ok(input);
    }
    if let Ordering::Lex(order) = provided_ordering(graph, input)
        && !order.is_empty()
    {
        return make_repartition(
            graph,
            input,
            RepartitionKind::SortPreservingMerge { order, fetch: None },
            Some(1),
            origin,
        );
    }
    make_repartition(
        graph,
        input,
        RepartitionKind::Single { fetch: None },
        Some(1),
        origin,
    )
}

fn ensure_hash_partitioned(
    graph: &mut PlanGraph,
    input: RelationId,
    keys: Vec<ExpressionId>,
    target_partitions: u32,
    origin: Origin,
) -> PlanResult<RelationId> {
    if let Some(props) = provided_properties(graph, input)
        && let Distribution::Hash(existing) = props.distribution
        && expr_lists_match(graph, existing.as_slice(), keys.as_slice())
        && known_partition_count(graph, input) == Some(target_partitions)
    {
        return Ok(input);
    }
    make_repartition(
        graph,
        input,
        RepartitionKind::OptimizerHash {
            keys,
            preserve_order: false,
        },
        Some(target_partitions),
        origin,
    )
}

fn agg_has_distinct_or_order_by(graph: &PlanGraph, agg: &Aggregate) -> bool {
    let mut i = 0usize;
    while i < agg.aggregates.len() {
        if let Some(expr) = graph.expression(agg.aggregates[i])
            && let ExpressionKind::FunctionCall(call) = &expr.kind
            && (call.is_distinct || !call.order_by.is_empty())
        {
            return true;
        }
        i += 1;
    }
    false
}

fn allocate_expr_attributes(
    graph: &mut PlanGraph,
    exprs: &[ExpressionId],
    target: &mut Vec<Attribute>,
    origin: Origin,
) -> PlanResult<()> {
    let mut i = 0usize;
    while i < exprs.len() {
        let Some(expr) = graph.expression(exprs[i]) else {
            return Err(PlanError::ConstraintViolation { origin });
        };
        let Deferred::Ready(field) = expr.field.clone() else {
            return Err(PlanError::ConstraintViolation { origin });
        };
        let attr_id = graph.allocate_attribute_id()?;
        target.push(Attribute { id: attr_id, field });
        i += 1;
    }
    Ok(())
}

fn build_resolved_attr_cols(
    graph: &mut PlanGraph,
    attrs: &[Attribute],
    origin: Origin,
) -> PlanResult<Vec<ExpressionId>> {
    let mut cols = Vec::with_capacity(attrs.len());
    let mut i = 0usize;
    while i < attrs.len() {
        cols.push(make_resolved_column(graph, &attrs[i], origin)?);
        i += 1;
    }
    Ok(cols)
}

fn build_two_stage_aggregate(
    graph: &mut PlanGraph,
    input: RelationId,
    agg: Aggregate,
    final_schema: Deferred<RelationSchema>,
    target_partitions: u32,
    origin: Origin,
) -> PlanResult<RelationId> {
    let Deferred::Ready(out_schema) = final_schema else {
        return Err(PlanError::ConstraintViolation { origin });
    };

    // Build Partial schema: [partial_group_0..G, partial_agg_0..A].
    let mut partial_attrs: Vec<Attribute> =
        Vec::with_capacity(agg.grouping.len() + agg.aggregates.len());
    allocate_expr_attributes(graph, agg.grouping.as_slice(), &mut partial_attrs, origin)?;
    allocate_expr_attributes(graph, agg.aggregates.as_slice(), &mut partial_attrs, origin)?;

    let partial_schema = RelationSchema::new(partial_attrs.clone());
    let partial_rel = graph.add_relation_detached(Relation {
        kind: RelationKind::Aggregate(Aggregate {
            input,
            grouping: agg.grouping.clone(),
            aggregates: agg.aggregates.clone(),
            aggregate_aliases: agg.aggregate_aliases.clone(),
            having: None,
            with_grouping_expressions: true,
            mode: AggregateMode::Partial,
            limit: agg.limit,
            slot_mapping: None,
        }),
        schema: Deferred::Ready(partial_schema),
        origin,
    })?;

    // Build Final grouping & aggregate reference expressions pointing to Partial outputs.
    let group_len = agg.grouping.len();
    let final_grouping = build_resolved_attr_cols(graph, &partial_attrs[..group_len], origin)?;
    let final_aggregates = build_resolved_attr_cols(graph, &partial_attrs[group_len..], origin)?;

    // Insert exchange between Partial and Final / FinalPartitioned.
    let (exchange_rel, final_mode) = if final_grouping.is_empty() {
        let single = make_repartition(
            graph,
            partial_rel,
            RepartitionKind::Single { fetch: None },
            Some(1),
            origin,
        )?;
        (single, AggregateMode::Final)
    } else if target_partitions > 1 {
        let hashed = make_repartition(
            graph,
            partial_rel,
            RepartitionKind::OptimizerHash {
                keys: final_grouping.clone(),
                preserve_order: false,
            },
            Some(target_partitions),
            origin,
        )?;
        (hashed, AggregateMode::FinalPartitioned)
    } else {
        let single = make_repartition(
            graph,
            partial_rel,
            RepartitionKind::Single { fetch: None },
            Some(1),
            origin,
        )?;
        (single, AggregateMode::Final)
    };

    graph.add_relation_detached(Relation {
        kind: RelationKind::Aggregate(Aggregate {
            input: exchange_rel,
            grouping: final_grouping,
            aggregates: final_aggregates,
            aggregate_aliases: agg.aggregate_aliases,
            having: None,
            with_grouping_expressions: agg.with_grouping_expressions,
            mode: final_mode,
            limit: agg.limit,
            slot_mapping: None,
        }),
        schema: Deferred::Ready(out_schema),
        origin,
    })
}

fn extract_window_spec(
    graph: &PlanGraph,
    window: &WindowRelation,
) -> Option<(Vec<ExpressionId>, Vec<SortOrderExpression>)> {
    let first = window.items.first()?;
    let expr = graph.expression(first.expression)?;
    let ExpressionKind::Window(w) = &expr.kind else {
        return None;
    };
    let WindowSpec::Inline {
        partition_by,
        order_by,
        ..
    } = &w.spec
    else {
        return None;
    };
    Some((partition_by.clone(), order_by.clone()))
}

fn build_window_required_ordering(
    part_by: &[ExpressionId],
    order_by: &[SortOrderExpression],
) -> Vec<SortOrderExpression> {
    let mut required = Vec::with_capacity(part_by.len() + order_by.len());
    let mut p = 0usize;
    while p < part_by.len() {
        required.push(SortOrderExpression {
            expression: part_by[p],
            ascending: true,
            nulls_first: true,
            explicit_direction: false,
            explicit_nulls: false,
        });
        p += 1;
    }
    let mut o = 0usize;
    while o < order_by.len() {
        required.push(order_by[o]);
        o += 1;
    }
    required
}
