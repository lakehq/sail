// SPDX-License-Identifier: Apache-2.0

use alloc::vec;

use crate::graph::{
    Deferred, ExchangeDistribution, ExchangeInputMode, PlanGraph, RelationId, RelationKind,
};

/// Execution domain distinguishing batch plans from streaming flows.
#[derive(Clone, Copy, PartialEq)]
#[cfg_attr(not(lean), derive(Debug, Eq))]
pub enum Domain {
    Batch,
    Flow,
}

/// Physical partitioning distribution property.
#[derive(Clone, Copy, PartialEq)]
#[cfg_attr(not(lean), derive(Debug, Eq))]
pub enum Distribution {
    Unspecified,
    Single,
    Unknown,
    Hash,
    RoundRobin,
}

/// Physical ordering requirement or guarantee.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum Ordering {
    Unspecified,
}

/// Provided physical properties of a relation operator.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct PhysicalProperties {
    pub domain: Domain,
    pub distribution: Distribution,
    pub partition_count: Option<u32>,
    pub ordering: Ordering,
}

/// Required physical properties for a child input of an operator.
#[derive(Clone, Copy)]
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

/// Computes the physical properties provided by `id` bottom up.
pub fn provided_properties(graph: &PlanGraph, id: RelationId) -> Option<PhysicalProperties> {
    let mut current = id;
    let mut visited = vec![false; graph.relations().len()];
    loop {
        let idx = current.0 as usize;
        if idx >= visited.len() || visited[idx] {
            return None;
        }
        visited[idx] = true;
        match step_provided_properties(graph, current) {
            StepProperties::Done(properties) => return Some(properties),
            StepProperties::Follow(next) => {
                current = next;
            }
            StepProperties::Invalid => return None,
        }
    }
}

/// Computes the physical properties required for input `input_index` of `id`.
pub fn required_properties(
    graph: &PlanGraph,
    id: RelationId,
    _input_index: u32,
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
    match required.distribution {
        Distribution::Unspecified => true,
        Distribution::Single => provided.distribution == Distribution::Single,
        Distribution::Unknown => true,
        Distribution::Hash => provided.distribution == Distribution::Hash,
        Distribution::RoundRobin => provided.distribution == Distribution::RoundRobin,
    }
}

enum StepProperties {
    Done(PhysicalProperties),
    Follow(RelationId),
    Invalid,
}

fn step_provided_properties(graph: &PlanGraph, id: RelationId) -> StepProperties {
    let Some(relation) = graph.relation(id) else {
        return StepProperties::Invalid;
    };
    match &relation.kind {
        RelationKind::Scan(scan) => {
            let domain = match scan.source {
                Deferred::Ready(source_id) => match graph.resources().source(source_id) {
                    Some(source) => {
                        if source.capabilities.is_streaming {
                            Domain::Flow
                        } else {
                            Domain::Batch
                        }
                    }
                    None => return StepProperties::Invalid,
                },
                Deferred::Pending(_) => Domain::Batch,
            };
            let partition_count = match &scan.read {
                Deferred::Ready(read) => Some(read.partition_count),
                Deferred::Pending(_) => None,
            };
            let distribution = match partition_count {
                Some(1) => Distribution::Single,
                _ => Distribution::Unknown,
            };
            StepProperties::Done(PhysicalProperties {
                domain,
                distribution,
                partition_count,
                ordering: Ordering::Unspecified,
            })
        }
        RelationKind::Empty(_) | RelationKind::Values(_) | RelationKind::LocalRelation(_) => {
            StepProperties::Done(PhysicalProperties {
                domain: Domain::Batch,
                distribution: Distribution::Single,
                partition_count: Some(1),
                ordering: Ordering::Unspecified,
            })
        }
        RelationKind::Range(range) => StepProperties::Done(PhysicalProperties {
            domain: Domain::Batch,
            distribution: match range.num_partitions {
                Some(1) => Distribution::Single,
                _ => Distribution::Unknown,
            },
            partition_count: range.num_partitions,
            ordering: Ordering::Unspecified,
        }),
        RelationKind::FragmentInput(_)
        | RelationKind::Join(_)
        | RelationKind::LateralJoin(_)
        | RelationKind::SetOperation(_)
        | RelationKind::Aggregate(_)
        | RelationKind::Window(_)
        | RelationKind::Sort(_)
        | RelationKind::Limit(_)
        | RelationKind::Distinct(_)
        | RelationKind::Repartition(_)
        | RelationKind::Tail(_)
        | RelationKind::SchemaPivot(_)
        | RelationKind::Extension(_) => StepProperties::Done(PhysicalProperties {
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
                ExchangeDistribution::Hash { partitions, .. } => {
                    (Distribution::Hash, Some(*partitions))
                }
            };
            StepProperties::Done(PhysicalProperties {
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
            StepProperties::Done(PhysicalProperties {
                domain: Domain::Batch,
                distribution: Distribution::Unknown,
                partition_count,
                ordering: Ordering::Unspecified,
            })
        }
        _ => match relation.kind.single_input() {
            Some(input) => StepProperties::Follow(input),
            None => StepProperties::Done(PhysicalProperties {
                domain: Domain::Batch,
                distribution: Distribution::Unknown,
                partition_count: None,
                ordering: Ordering::Unspecified,
            }),
        },
    }
}
