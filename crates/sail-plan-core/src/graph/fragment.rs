// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

#[cfg(not(lean))]
use crate::error::{PlanError, PlanResult};
use crate::graph::PlanGraph;
#[cfg(not(lean))]
use crate::graph::PlanRoot;
use crate::graph::data_type::RelationSchema;
#[cfg(not(lean))]
use crate::graph::deferred::Deferred;
use crate::graph::id::{FragmentInputId, RelationId};
#[cfg(not(lean))]
use crate::graph::origin::Origin;
use crate::graph::relation::{
    ExchangeDistribution, ExchangeInputMode, ExchangeOutputMode, TaskPlacement,
};
#[cfg(not(lean))]
use crate::graph::relation::{Relation, RelationKind};

/// Root selection for `PlanGraph::extract_fragment`.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum FragmentRoot {
    Result,
    Producer(RelationId),
}

/// Dependency linking one fragment input leaf to an upstream exchange producer.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct ExchangeDependency {
    pub producer: RelationId,
    pub mode: ExchangeInputMode,
}

/// Typed input leaf contract for a `PlanFragment`.
#[cfg_attr(not(lean), derive(Debug, Clone, PartialEq, Eq))]
pub struct FragmentInput {
    pub id: FragmentInputId,
    pub schema: RelationSchema,
    pub dependency: Option<ExchangeDependency>,
}

/// Output contract for a `PlanFragment`.
#[cfg_attr(not(lean), derive(Debug, Clone, PartialEq, Eq))]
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
#[cfg_attr(not(lean), derive(Debug, Clone, PartialEq, Eq))]
pub struct PlanFragment {
    pub inputs: Vec<FragmentInput>,
    pub output: FragmentOutputContract,
    pub graph: PlanGraph,
}

#[cfg(not(lean))]
impl PlanGraph {
    /// Extracts an execution fragment rooted at either the final plan result or an `ExchangeWrite`.
    pub fn extract_fragment(&self, root: FragmentRoot) -> PlanResult<PlanFragment> {
        if !self.is_valid_storage() {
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
                let RelationKind::ExchangeWrite(write) = &relation.kind else {
                    return Err(PlanError::InvalidFragment {
                        origin: relation.origin,
                    });
                };
                (
                    write.input,
                    FragmentOutputContract::Exchange {
                        distribution: write.distribution.clone(),
                        mode: write.mode,
                        placement: write.placement,
                    },
                )
            }
        };

        let mut working = self.clone();
        working.set_relation_root(start_relation)?;

        let mut inputs = Vec::new();
        replace_exchange_reads(&mut working, &mut inputs)?;

        let graph = working.compact()?;
        Ok(PlanFragment {
            graph,
            inputs,
            output,
        })
    }
}

#[cfg(not(lean))]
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

#[cfg(not(lean))]
fn replace_exchange_read_at(
    working: &mut PlanGraph,
    id: RelationId,
    inputs: &mut Vec<FragmentInput>,
) -> PlanResult<()> {
    let Some(relation) = working.relation(id) else {
        return Ok(());
    };
    let RelationKind::ExchangeRead(read) = &relation.kind else {
        return Ok(());
    };
    let Deferred::Ready(schema) = &relation.schema else {
        return Err(PlanError::InvalidFragment {
            origin: relation.origin,
        });
    };
    let input_id = FragmentInputId(inputs.len() as u32);
    inputs.push(FragmentInput {
        id: input_id,
        schema: schema.clone(),
        dependency: Some(ExchangeDependency {
            producer: read.producer,
            mode: read.mode,
        }),
    });
    let replacement = Relation {
        kind: RelationKind::FragmentInput(input_id),
        schema: relation.schema.clone(),
        origin: relation.origin,
    };
    if let Some(slot) = working.relation_mut(id) {
        *slot = replacement;
    }
    Ok(())
}
