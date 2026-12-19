// SPDX-License-Identifier: Apache-2.0

use crate::graph::PlanGraph;
use crate::graph::deferred::Deferred;
use crate::graph::id::RelationId;
use crate::graph::relation::{ExchangeDistribution, ExchangeInputMode, RelationKind};

/// Execution domain distinguishing batch plans from streaming flows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Domain {
    Batch,
    Flow,
}

/// Physical partitioning distribution property.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Distribution {
    Unspecified,
    Single,
    Unknown,
    Hash,
    RoundRobin,
}

/// Physical ordering requirement or guarantee.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ordering {
    Unspecified,
}

/// Provided physical properties of a relation operator.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PhysicalProperties {
    pub domain: Domain,
    pub distribution: Distribution,
    pub partition_count: Option<u32>,
    pub ordering: Ordering,
}

/// Required physical properties for a child input of an operator.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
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

enum StepProperties {
    Done(PhysicalProperties),
    Follow(RelationId),
    Invalid,
}

fn step_provided_properties(graph: &PlanGraph, current: RelationId) -> StepProperties {
    let Some(rel) = graph.relation(current) else {
        return StepProperties::Invalid;
    };
    match &rel.kind {
        RelationKind::Scan(scan) => {
            let domain = match scan.source {
                Deferred::Ready(sid) => match graph.resources().source(sid) {
                    Some(src) => {
                        if src.capabilities.is_streaming {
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
        RelationKind::Empty(_) => StepProperties::Done(PhysicalProperties {
            domain: Domain::Batch,
            distribution: Distribution::Single,
            partition_count: Some(1),
            ordering: Ordering::Unspecified,
        }),
        RelationKind::FragmentInput(_) => StepProperties::Done(PhysicalProperties {
            domain: Domain::Batch,
            distribution: Distribution::Unknown,
            partition_count: None,
            ordering: Ordering::Unspecified,
        }),
        RelationKind::Project(p) => StepProperties::Follow(p.input),
        RelationKind::Filter(f) => StepProperties::Follow(f.input),
        RelationKind::SubqueryAlias(a) => StepProperties::Follow(a.input),
        RelationKind::ExchangeWrite(w) => {
            let (dist, parts) = match &w.distribution {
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
                distribution: dist,
                partition_count: parts,
                ordering: Ordering::Unspecified,
            })
        }
        RelationKind::ExchangeRead(r) => {
            let parts = match r.mode {
                ExchangeInputMode::Rescale { partitions } => Some(partitions),
                _ => None,
            };
            StepProperties::Done(PhysicalProperties {
                domain: Domain::Batch,
                distribution: Distribution::Unknown,
                partition_count: parts,
                ordering: Ordering::Unspecified,
            })
        }
    }
}

/// Computes the physical properties provided by `relation_id` bottom up.
pub fn provided_properties(
    graph: &PlanGraph,
    relation_id: RelationId,
) -> Option<PhysicalProperties> {
    let mut current = relation_id;
    let mut steps: usize = 0;
    let max_steps = graph.relations().len() + 1;
    let mut result: Option<PhysicalProperties> = None;
    let mut active = true;
    while steps < max_steps && active {
        match step_provided_properties(graph, current) {
            StepProperties::Done(props) => {
                result = Some(props);
                active = false;
            }
            StepProperties::Follow(next) => {
                current = next;
            }
            StepProperties::Invalid => {
                active = false;
            }
        }
        steps += 1;
    }
    result
}

/// Computes the physical properties required for input `input_index` of `relation_id`.
pub fn required_properties(
    graph: &PlanGraph,
    relation_id: RelationId,
    _input_index: u32,
) -> PhysicalRequirement {
    let Some(rel) = graph.relation(relation_id) else {
        return PhysicalRequirement::any();
    };
    match &rel.kind {
        RelationKind::Project(_)
        | RelationKind::Filter(_)
        | RelationKind::SubqueryAlias(_)
        | RelationKind::ExchangeWrite(_)
        | RelationKind::ExchangeRead(_) => PhysicalRequirement::any_batch(),
        RelationKind::Scan(_) | RelationKind::Empty(_) | RelationKind::FragmentInput(_) => {
            PhysicalRequirement::any()
        }
    }
}

/// Checks whether `provided` satisfies `required`.
pub fn satisfies(provided: &PhysicalProperties, required: &PhysicalRequirement) -> bool {
    if let Some(req_domain) = required.domain
        && provided.domain != req_domain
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
