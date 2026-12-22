// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::error::{PlanError, PlanResult};
use crate::graph::data_type::RelationSchema;
use crate::graph::deferred::Deferred;
use crate::graph::id::{FragmentInputId, RelationId};
use crate::graph::origin::Origin;
use crate::graph::relation::{
    ExchangeDistribution, ExchangeInputMode, ExchangeOutputMode, Relation, RelationKind,
    TaskPlacement,
};
use crate::graph::{PlanGraph, PlanRoot};

/// Root selection for `PlanGraph::extract_fragment`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FragmentRoot {
    Result,
    Producer(RelationId),
}

/// Dependency linking one fragment input leaf to an upstream exchange producer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExchangeDependency {
    pub producer: RelationId,
    pub mode: ExchangeInputMode,
}

/// Typed input leaf contract for a `PlanFragment`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FragmentInput {
    pub id: FragmentInputId,
    pub schema: RelationSchema,
    pub dependency: Option<ExchangeDependency>,
}

/// Output contract for a `PlanFragment`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FragmentOutputContract {
    Result,
    Exchange {
        distribution: ExchangeDistribution,
        mode: ExchangeOutputMode,
        placement: TaskPlacement,
    },
    Inline,
}

/// Self-contained execution or format fragment extracted from a `PlanGraph`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlanFragment {
    pub inputs: Vec<FragmentInput>,
    pub output: FragmentOutputContract,
    pub graph: PlanGraph,
}

fn replace_exchange_read_at(
    working: &mut PlanGraph,
    relation_id: RelationId,
    inputs: &mut Vec<FragmentInput>,
) -> PlanResult<()> {
    let replacement = match working.relation(relation_id) {
        Some(relation) => match &relation.kind {
            RelationKind::ExchangeRead(read) => match &relation.schema {
                Deferred::Ready(schema) => {
                    let input_id = FragmentInputId(inputs.len() as u32);
                    inputs.push(FragmentInput {
                        id: input_id,
                        schema: schema.clone(),
                        dependency: Some(ExchangeDependency {
                            producer: read.producer,
                            mode: read.mode,
                        }),
                    });
                    Some(Relation {
                        kind: RelationKind::FragmentInput(input_id),
                        schema: relation.schema.clone(),
                        origin: relation.origin,
                    })
                }
                Deferred::Pending(_) => {
                    return Err(PlanError::InvalidFragment {
                        origin: relation.origin,
                    });
                }
            },
            _ => None,
        },
        None => None,
    };
    if let Some(replacement) = replacement
        && let Some(slot) = working.relation_mut(relation_id)
    {
        *slot = replacement;
    }
    Ok(())
}

fn replace_exchange_reads(
    working: &mut PlanGraph,
    inputs: &mut Vec<FragmentInput>,
) -> PlanResult<()> {
    let count = working.relations().len();
    for i in 0..count {
        replace_exchange_read_at(working, RelationId(i as u32), inputs)?;
    }
    Ok(())
}

impl PlanGraph {
    /// Extracts an execution fragment rooted at either the final plan result or an `ExchangeWrite`.
    pub fn extract_fragment(&self, root: FragmentRoot) -> PlanResult<PlanFragment> {
        if !self.validate_storage() {
            return Err(PlanError::InvalidStorage {
                origin: Origin::none(),
            });
        }
        let (start_relation, output) = match root {
            FragmentRoot::Result => match self.root() {
                PlanRoot::Relation(relation_id) => (relation_id, FragmentOutputContract::Result),
                PlanRoot::Command(_) => {
                    return Err(PlanError::InvalidFragment {
                        origin: Origin::none(),
                    });
                }
            },
            FragmentRoot::Producer(producer_id) => {
                let Some(relation) = self.relation(producer_id) else {
                    return Err(PlanError::InvalidIndex {
                        origin: Origin::none(),
                    });
                };
                match &relation.kind {
                    RelationKind::ExchangeWrite(write) => (
                        write.input,
                        FragmentOutputContract::Exchange {
                            distribution: write.distribution.clone(),
                            mode: write.mode,
                            placement: write.placement,
                        },
                    ),
                    _ => {
                        return Err(PlanError::InvalidFragment {
                            origin: relation.origin,
                        });
                    }
                }
            }
        };

        let mut working = self.clone();
        working.select_relation_root(start_relation)?;

        let mut inputs: Vec<FragmentInput> = Vec::new();
        replace_exchange_reads(&mut working, &mut inputs)?;

        let graph = working.compact()?;
        Ok(PlanFragment {
            graph,
            inputs,
            output,
        })
    }
}
