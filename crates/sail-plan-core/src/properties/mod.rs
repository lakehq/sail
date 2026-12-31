// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::graph::{
    AggregateMode, Deferred, ExchangeDistribution, ExchangeInputMode, ExpressionId, JoinKind,
    JoinPartitionMode, JoinStrategy, PlanGraph, RelationId, RelationKind, RepartitionKind,
    SortOrderExpression, expressions_equal_bound,
};

/// Execution domain distinguishing batch plans from streaming flows.
#[derive(Clone, Copy, PartialEq)]
#[cfg_attr(not(lean), derive(Debug, Eq))]
pub enum Domain {
    Batch,
    Flow,
}

/// Physical partitioning distribution property.
#[derive(Clone, PartialEq)]
#[cfg_attr(not(lean), derive(Debug, Eq))]
pub enum Distribution {
    Unspecified,
    Single,
    Unknown,
    Hash(Vec<ExpressionId>),
    RoundRobin,
}

/// Physical ordering requirement or guarantee.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum Ordering {
    Unspecified,
    Lex(Vec<SortOrderExpression>),
}

/// Provided physical properties of a relation operator.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct PhysicalProperties {
    pub domain: Domain,
    pub distribution: Distribution,
    pub partition_count: Option<u32>,
    pub ordering: Ordering,
}

/// Required physical properties for a child input of an operator.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct PhysicalRequirement {
    pub domain: Option<Domain>,
    pub distribution: Distribution,
    pub ordering: Ordering,
}

impl PhysicalRequirement {
    pub const fn any_batch() -> Self {
        Self {
            domain: Some(Domain::Batch),
            distribution: Distribution::Unspecified,
            ordering: Ordering::Unspecified,
        }
    }

    pub const fn any() -> Self {
        Self {
            domain: None,
            distribution: Distribution::Unspecified,
            ordering: Ordering::Unspecified,
        }
    }
}

/// Checks whether two expression lists are structurally equivalent in `graph`.
pub fn expr_lists_match(graph: &PlanGraph, left: &[ExpressionId], right: &[ExpressionId]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut ok = true;
    let mut i = 0usize;
    while ok && i < left.len() {
        if !expressions_equal_bound(graph, left[i], right[i]) {
            ok = false;
        }
        i += 1;
    }
    ok
}

/// Checks whether `provided` ordering satisfies `required` ordering (prefix match).
pub fn ordering_satisfies(graph: &PlanGraph, provided: &Ordering, required: &Ordering) -> bool {
    match (provided, required) {
        (_, Ordering::Unspecified) => true,
        (Ordering::Unspecified, Ordering::Lex(req_orders)) => req_orders.is_empty(),
        (Ordering::Lex(prov_orders), Ordering::Lex(req_orders)) => {
            if prov_orders.len() < req_orders.len() {
                false
            } else {
                let mut ok = true;
                let mut i = 0usize;
                while ok && i < req_orders.len() {
                    let p = &prov_orders[i];
                    let r = &req_orders[i];
                    if p.ascending != r.ascending
                        || p.nulls_first != r.nulls_first
                        || !expressions_equal_bound(graph, p.expression, r.expression)
                    {
                        ok = false;
                    }
                    i += 1;
                }
                ok
            }
        }
    }
}

fn max_u32(a: u32, b: u32) -> u32 {
    if a > b { a } else { b }
}

/// Computes the physical properties provided by `id` bottom up.
pub fn provided_properties(graph: &PlanGraph, id: RelationId) -> Option<PhysicalProperties> {
    let max_depth = graph.relations().len();
    provided_properties_rec(graph, id, max_depth)
}

fn provided_properties_rec(
    graph: &PlanGraph,
    id: RelationId,
    fuel: usize,
) -> Option<PhysicalProperties> {
    if fuel == 0 {
        return None;
    }
    let next_fuel = fuel - 1;
    let relation = graph.relation(id)?;
    match &relation.kind {
        RelationKind::Scan(scan) => {
            let domain = match scan.source {
                Deferred::Ready(source_id) => match graph.resources().source(source_id) {
                    Some(source) => {
                        if source.capabilities.is_streaming {
                            Some(Domain::Flow)
                        } else {
                            Some(Domain::Batch)
                        }
                    }
                    None => None,
                },
                Deferred::Pending(_) => Some(Domain::Batch),
            };
            match domain {
                None => None,
                Some(domain) => {
                    let (partition_count, ordering) = match &scan.read {
                        Deferred::Ready(read) => (
                            Some(read.partition_count),
                            ordering_from_slice(read.output_ordering.as_slice()),
                        ),
                        Deferred::Pending(_) => (None, Ordering::Unspecified),
                    };
                    let distribution = match partition_count {
                        Some(1) => Distribution::Single,
                        _ => Distribution::Unknown,
                    };
                    Some(PhysicalProperties {
                        domain,
                        distribution,
                        partition_count,
                        ordering,
                    })
                }
            }
        }
        RelationKind::Empty(_) | RelationKind::Values(_) | RelationKind::LocalRelation(_) => {
            Some(PhysicalProperties {
                domain: Domain::Batch,
                distribution: Distribution::Single,
                partition_count: Some(1),
                ordering: Ordering::Unspecified,
            })
        }
        RelationKind::Range(range) => Some(PhysicalProperties {
            domain: Domain::Batch,
            distribution: match range.num_partitions {
                Some(1) | None => Distribution::Single,
                _ => Distribution::Unknown,
            },
            partition_count: Some(range.num_partitions.unwrap_or(1)),
            ordering: Ordering::Unspecified,
        }),
        RelationKind::Repartition(rep) => {
            let default_partitions = max_u32(graph.context().planning.target_partitions, 1);
            let (distribution, partition_count, ordering) = match &rep.kind {
                RepartitionKind::Single { .. } => {
                    (Distribution::Single, Some(1), Ordering::Unspecified)
                }
                RepartitionKind::SortPreservingMerge { order, .. } => (
                    Distribution::Single,
                    Some(1),
                    ordering_from_slice(order.as_slice()),
                ),
                RepartitionKind::RoundRobin | RepartitionKind::OptimizerRoundRobin => {
                    let n = max_u32(rep.num_partitions.unwrap_or(default_partitions), 1);
                    let dist = if n == 1 {
                        Distribution::Single
                    } else {
                        Distribution::RoundRobin
                    };
                    (dist, Some(n), Ordering::Unspecified)
                }
                RepartitionKind::Hash(keys) => {
                    let shuffle_partitions = max_u32(
                        graph.context().planning.shuffle_partitions,
                        default_partitions,
                    );
                    let n = max_u32(rep.num_partitions.unwrap_or(shuffle_partitions), 1);
                    let dist = if n == 1 {
                        Distribution::Single
                    } else {
                        Distribution::Hash(keys.clone())
                    };
                    (dist, Some(n), Ordering::Unspecified)
                }
                RepartitionKind::Range { .. } => {
                    let shuffle_partitions = max_u32(
                        graph.context().planning.shuffle_partitions,
                        default_partitions,
                    );
                    let n = max_u32(rep.num_partitions.unwrap_or(shuffle_partitions), 1);
                    let dist = if n == 1 {
                        Distribution::Single
                    } else {
                        Distribution::Unknown
                    };
                    (dist, Some(n), Ordering::Unspecified)
                }
                RepartitionKind::OptimizerHash { keys, .. } => {
                    let n = max_u32(rep.num_partitions.unwrap_or(default_partitions), 1);
                    let dist = if n == 1 {
                        Distribution::Single
                    } else {
                        Distribution::Hash(keys.clone())
                    };
                    (dist, Some(n), Ordering::Unspecified)
                }
                RepartitionKind::KeyDistribution(keys) => {
                    let n = max_u32(rep.num_partitions.unwrap_or(default_partitions), 1);
                    (
                        Distribution::Hash(keys.clone()),
                        Some(n),
                        Ordering::Unspecified,
                    )
                }
                RepartitionKind::Coalesce | RepartitionKind::LoweredCoalesce => {
                    let n = max_u32(rep.num_partitions.unwrap_or(1), 1);
                    let dist = if n == 1 {
                        Distribution::Single
                    } else {
                        Distribution::Unknown
                    };
                    (dist, Some(n), Ordering::Unspecified)
                }
            };
            Some(PhysicalProperties {
                domain: Domain::Batch,
                distribution,
                partition_count,
                ordering,
            })
        }
        RelationKind::Sort(sort) => {
            let child_props = provided_properties_rec(graph, sort.input, next_fuel);
            let (distribution, partition_count) = if sort.is_global {
                (Distribution::Single, Some(1))
            } else {
                match child_props {
                    Some(p) => (p.distribution, p.partition_count),
                    None => (Distribution::Unknown, None),
                }
            };
            let ordering = ordering_from_slice(sort.order.as_slice());
            Some(PhysicalProperties {
                domain: Domain::Batch,
                distribution,
                partition_count,
                ordering,
            })
        }
        RelationKind::Limit(_) | RelationKind::Tail(_) => Some(PhysicalProperties {
            domain: Domain::Batch,
            distribution: Distribution::Single,
            partition_count: Some(1),
            ordering: Ordering::Unspecified,
        }),
        RelationKind::Join(join) => {
            let right_props = provided_properties_rec(graph, join.right, next_fuel);
            let left_props = provided_properties_rec(graph, join.left, next_fuel);
            let is_null_aware_left_outer = is_null_aware_left_outer_join(join);
            let (distribution, partition_count) = match &join.strategy {
                Deferred::Ready(JoinStrategy::NestedLoop { .. }) if is_null_aware_left_outer => {
                    match left_props {
                        Some(p) => (p.distribution, p.partition_count),
                        None => (Distribution::Unknown, None),
                    }
                }
                Deferred::Ready(JoinStrategy::Hash {
                    mode: JoinPartitionMode::CollectLeft,
                    ..
                })
                | Deferred::Ready(JoinStrategy::Cross | JoinStrategy::NestedLoop { .. }) => {
                    match right_props {
                        Some(p) => (p.distribution, p.partition_count),
                        None => (Distribution::Unknown, None),
                    }
                }
                Deferred::Ready(
                    JoinStrategy::Hash {
                        mode: JoinPartitionMode::Partitioned,
                        ..
                    }
                    | JoinStrategy::SortMerge,
                ) => {
                    let count = match (&left_props, &right_props) {
                        (Some(l), Some(r)) => l.partition_count.or(r.partition_count),
                        (Some(l), None) => l.partition_count,
                        (None, Some(r)) => r.partition_count,
                        (None, None) => None,
                    };
                    let dist = if count == Some(1) {
                        Distribution::Single
                    } else if matches!(join.kind, JoinKind::RightOuter | JoinKind::FullOuter) {
                        Distribution::Unknown
                    } else {
                        match left_props {
                            Some(p) => p.distribution,
                            None => Distribution::Unknown,
                        }
                    };
                    (dist, count)
                }
                _ => (Distribution::Unknown, None),
            };
            Some(PhysicalProperties {
                domain: Domain::Batch,
                distribution,
                partition_count,
                ordering: Ordering::Unspecified,
            })
        }
        RelationKind::Aggregate(agg) => {
            let child_props = provided_properties_rec(graph, agg.input, next_fuel);
            let (distribution, partition_count) = match agg.mode {
                AggregateMode::Final | AggregateMode::Single => {
                    if agg.grouping.is_empty() {
                        (Distribution::Single, Some(1))
                    } else {
                        match child_props {
                            Some(p) => (p.distribution, p.partition_count),
                            None => (Distribution::Single, Some(1)),
                        }
                    }
                }
                AggregateMode::Partial
                | AggregateMode::SinglePartitioned
                | AggregateMode::FinalPartitioned => match child_props {
                    Some(p) => (p.distribution, p.partition_count),
                    None => (Distribution::Unknown, None),
                },
            };
            Some(PhysicalProperties {
                domain: Domain::Batch,
                distribution,
                partition_count,
                ordering: Ordering::Unspecified,
            })
        }
        RelationKind::SetOperation(op) => {
            let left_count = match provided_properties_rec(graph, op.left, next_fuel) {
                Some(p) => p.partition_count,
                None => None,
            };
            let right_count = match provided_properties_rec(graph, op.right, next_fuel) {
                Some(p) => p.partition_count,
                None => None,
            };
            let partition_count = match (left_count, right_count) {
                (Some(l), Some(r)) => Some(l.saturating_add(r)),
                _ => None,
            };
            let distribution = match partition_count {
                Some(1) => Distribution::Single,
                _ => Distribution::Unknown,
            };
            Some(PhysicalProperties {
                domain: Domain::Batch,
                distribution,
                partition_count,
                ordering: Ordering::Unspecified,
            })
        }
        RelationKind::FragmentInput(_)
        | RelationKind::LateralJoin(_)
        | RelationKind::Window(_)
        | RelationKind::PartitionedTopK(_)
        | RelationKind::Distinct(_)
        | RelationKind::SchemaPivot(_)
        | RelationKind::Extension(_)
        | RelationKind::SharedCteRef(_) => Some(PhysicalProperties {
            domain: Domain::Batch,
            distribution: Distribution::Unknown,
            partition_count: None,
            ordering: Ordering::Unspecified,
        }),
        RelationKind::ExchangeWrite(write) => {
            let (distribution, partition_count) = match &write.distribution {
                ExchangeDistribution::Single => (Distribution::Single, Some(1)),
                ExchangeDistribution::RoundRobin { partitions } => {
                    (Distribution::RoundRobin, Some(*partitions))
                }
                ExchangeDistribution::Hash { keys, partitions } => {
                    (Distribution::Hash(keys.clone()), Some(*partitions))
                }
            };
            Some(PhysicalProperties {
                domain: Domain::Batch,
                distribution,
                partition_count,
                ordering: Ordering::Unspecified,
            })
        }
        RelationKind::ExchangeRead(read) => {
            let partition_count = match read.mode {
                ExchangeInputMode::Rescale { partitions } => Some(partitions),
                _ => None,
            };
            Some(PhysicalProperties {
                domain: Domain::Batch,
                distribution: Distribution::Unknown,
                partition_count,
                ordering: Ordering::Unspecified,
            })
        }
        _ => match relation.kind.single_input() {
            Some(input) => provided_properties_rec(graph, input, next_fuel),
            None => Some(PhysicalProperties {
                domain: Domain::Batch,
                distribution: Distribution::Unknown,
                partition_count: None,
                ordering: Ordering::Unspecified,
            }),
        },
    }
}

fn is_null_aware_left_outer_join(join: &crate::graph::Join) -> bool {
    let null_aware = match &join.condition {
        Deferred::Ready(cond) => cond.null_aware,
        Deferred::Pending(_) => false,
    };
    if null_aware {
        matches!(join.kind, JoinKind::LeftOuter)
    } else {
        false
    }
}

/// Computes the physical properties required for input `input_index` of `id`.
pub fn required_properties(
    graph: &PlanGraph,
    id: RelationId,
    input_index: u32,
) -> PhysicalRequirement {
    let Some(relation) = graph.relation(id) else {
        return PhysicalRequirement::any();
    };
    match &relation.kind {
        RelationKind::Scan(_)
        | RelationKind::Empty(_)
        | RelationKind::Values(_)
        | RelationKind::Range(_)
        | RelationKind::LocalRelation(_)
        | RelationKind::FragmentInput(_) => PhysicalRequirement::any(),
        RelationKind::Join(join) => match &join.strategy {
            Deferred::Ready(JoinStrategy::Hash {
                mode: JoinPartitionMode::CollectLeft,
                ..
            }) => {
                if input_index == 0 {
                    PhysicalRequirement {
                        domain: Some(Domain::Batch),
                        distribution: Distribution::Single,
                        ordering: Ordering::Unspecified,
                    }
                } else {
                    PhysicalRequirement::any_batch()
                }
            }
            Deferred::Ready(JoinStrategy::NestedLoop { .. }) => {
                let is_null_aware_left_outer = is_null_aware_left_outer_join(join);
                let single_side = if is_null_aware_left_outer { 1 } else { 0 };
                if input_index == single_side {
                    PhysicalRequirement {
                        domain: Some(Domain::Batch),
                        distribution: Distribution::Single,
                        ordering: Ordering::Unspecified,
                    }
                } else {
                    PhysicalRequirement::any_batch()
                }
            }
            Deferred::Ready(JoinStrategy::Cross) => {
                if input_index == 0 {
                    PhysicalRequirement {
                        domain: Some(Domain::Batch),
                        distribution: Distribution::Single,
                        ordering: Ordering::Unspecified,
                    }
                } else {
                    PhysicalRequirement::any_batch()
                }
            }
            _ => PhysicalRequirement::any_batch(),
        },
        RelationKind::Aggregate(agg) => match agg.mode {
            AggregateMode::Final | AggregateMode::Single => PhysicalRequirement {
                domain: Some(Domain::Batch),
                distribution: Distribution::Single,
                ordering: Ordering::Unspecified,
            },
            AggregateMode::Partial
            | AggregateMode::SinglePartitioned
            | AggregateMode::FinalPartitioned => PhysicalRequirement::any_batch(),
        },
        RelationKind::Limit(_) | RelationKind::Tail(_) => PhysicalRequirement {
            domain: Some(Domain::Batch),
            distribution: Distribution::Single,
            ordering: Ordering::Unspecified,
        },
        _ => PhysicalRequirement::any_batch(),
    }
}

/// Checks whether `provided` satisfies `required`.
pub fn is_requirement_satisfied(
    provided: &PhysicalProperties,
    required: &PhysicalRequirement,
) -> bool {
    if let Some(required_domain) = required.domain
        && provided.domain != required_domain
    {
        return false;
    }
    match &required.distribution {
        Distribution::Unspecified => true,
        Distribution::Single => {
            provided.distribution == Distribution::Single || provided.partition_count == Some(1)
        }
        Distribution::Unknown => true,
        Distribution::Hash(_) => {
            matches!(provided.distribution, Distribution::Hash(_))
                || provided.distribution == Distribution::Single
                || provided.partition_count == Some(1)
        }
        Distribution::RoundRobin => provided.distribution == Distribution::RoundRobin,
    }
}

fn ordering_from_slice(order: &[SortOrderExpression]) -> Ordering {
    if order.is_empty() {
        Ordering::Unspecified
    } else {
        Ordering::Lex(order.to_vec())
    }
}
