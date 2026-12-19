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
    rid: RelationId,
    inputs: &mut Vec<FragmentInput>,
) -> PlanResult<()> {
    let replacement = match working.relation(rid) {
        Some(rel) => match &rel.kind {
            RelationKind::ExchangeRead(read) => match &rel.schema {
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
                        schema: rel.schema.clone(),
                        origin: rel.origin,
                    })
                }
                Deferred::Pending(_) => {
                    return Err(PlanError::InvalidFragment { origin: rel.origin });
                }
            },
            _ => None,
        },
        None => None,
    };
    if let Some(new_rel) = replacement
        && let Some(slot) = working.relation_mut(rid)
    {
        *slot = new_rel;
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
        let (start_rel, output) = match root {
            FragmentRoot::Result => match self.root() {
                PlanRoot::Relation(rid) => (rid, FragmentOutputContract::Result),
                PlanRoot::Command(_) => {
                    return Err(PlanError::InvalidFragment {
                        origin: Origin::none(),
                    });
                }
            },
            FragmentRoot::Producer(producer_id) => {
                let Some(rel) = self.relation(producer_id) else {
                    return Err(PlanError::InvalidIndex {
                        origin: Origin::none(),
                    });
                };
                match &rel.kind {
                    RelationKind::ExchangeWrite(write) => (
                        write.input,
                        FragmentOutputContract::Exchange {
                            distribution: write.distribution.clone(),
                            mode: write.mode,
                            placement: write.placement,
                        },
                    ),
                    _ => {
                        return Err(PlanError::InvalidFragment { origin: rel.origin });
                    }
                }
            }
        };

        let mut working = self.clone();
        working.select_relation_root(start_rel)?;

        let mut inputs: Vec<FragmentInput> = Vec::new();
        let count = working.relations().len();
        let mut idx: usize = 0;
        let mut err: Option<PlanError> = None;
        while idx < count && err.is_none() {
            if let Err(e) =
                replace_exchange_read_at(&mut working, RelationId(idx as u32), &mut inputs)
            {
                err = Some(e);
            }
            idx += 1;
        }
        if let Some(e) = err {
            return Err(e);
        }

        let compacted = working.compact()?;
        Ok(PlanFragment {
            graph: compacted,
            inputs,
            output,
        })
    }
}
