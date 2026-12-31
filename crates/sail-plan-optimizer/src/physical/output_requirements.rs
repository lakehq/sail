// SPDX-License-Identifier: Apache-2.0
// SPDX-FileNotice: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements. See the NOTICE file distributed with this work for additional information regarding copyright ownership.
// SPDX-FileComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/physical-optimizer/src/output_requirements.rs
// SPDX-FileAttributionText: Notice: https://github.com/apache/datafusion/blob/56.0.0/NOTICE.txt

use alloc::vec::Vec;

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::{
    Deferred, JoinKind, Origin, OutputRequirement, OutputRequirementDistribution, PlanGraph,
    PlanRoot, Relation, RelationId, RelationKind, SortOrderExpression,
};
use sail_plan_core::properties::{Distribution, Ordering, provided_properties};
use sail_plan_core::rewrite::{RelationRewriter, require_mapped_relation, rewrite_relations};
use sail_plan_macro::rule;

use crate::logical::helpers::remap_relation_children;
use crate::physical::helpers::is_order_sensitive_aggregate;

/// Records top-level output ordering and distribution requirements, and pins order-sensitive
/// subtrees so subsequent physical optimizations preserve required row ordering.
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
    ),
    preserves(),
)]
pub struct AddOutputRequirements;

impl AddOutputRequirements {
    fn run(&self, mut graph: PlanGraph) -> PlanResult<PlanGraph> {
        let mut pinner = PinOrderSensitiveRewriter;
        graph = rewrite_relations(graph, &mut pinner)?;

        if let PlanRoot::Relation(root) = graph.root()
            && let Some(root_rel) = graph.relation(root)
            && !matches!(root_rel.kind, RelationKind::OutputRequirement(_))
        {
            let origin = root_rel.origin;
            let schema = root_rel.schema.clone();
            let props = provided_properties(&graph, root);
            let (ordering, distribution) = match props {
                Some(p) => {
                    let ord = match p.ordering {
                        Ordering::Lex(o) => o,
                        Ordering::Unspecified => Vec::new(),
                    };
                    let dist = match p.distribution {
                        Distribution::Single => OutputRequirementDistribution::Single,
                        _ => OutputRequirementDistribution::Unspecified,
                    };
                    (ord, dist)
                }
                None => (Vec::new(), OutputRequirementDistribution::Unspecified),
            };
            if !ordering.is_empty() || distribution == OutputRequirementDistribution::Single {
                let req_id = graph.add_relation_detached(Relation {
                    kind: RelationKind::OutputRequirement(OutputRequirement {
                        input: root,
                        ordering,
                        distribution,
                        fetch: None,
                    }),
                    schema,
                    origin,
                })?;
                graph.set_relation_root(req_id)?;
            }
        }
        Ok(graph)
    }
}

struct PinOrderSensitiveRewriter;

impl RelationRewriter for PinOrderSensitiveRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation: Relation,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let origin = relation.origin;
        match relation.kind {
            RelationKind::Aggregate(mut agg) => {
                let mapped_input = require_mapped_relation(mapped, agg.input, origin)?;
                if is_order_sensitive_aggregate(graph, &agg) {
                    agg.input = pin_input_ordering_if_sorted(graph, mapped_input, origin)?;
                } else {
                    agg.input = mapped_input;
                }
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Aggregate(agg),
                    schema: relation.schema,
                    origin,
                })
            }
            RelationKind::Tail(mut tail) => {
                let mapped_input = require_mapped_relation(mapped, tail.input, origin)?;
                tail.input = pin_input_ordering_if_sorted(graph, mapped_input, origin)?;
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Tail(tail),
                    schema: relation.schema,
                    origin,
                })
            }
            RelationKind::Join(mut join) => {
                let left = require_mapped_relation(mapped, join.left, origin)?;
                let right = require_mapped_relation(mapped, join.right, origin)?;
                if matches!(join.kind, JoinKind::LeftSemi | JoinKind::LeftAnti) {
                    join.left = pin_input_ordering_if_sorted(graph, left, origin)?;
                    join.right = right;
                } else {
                    join.left = left;
                    join.right = right;
                }
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Join(join),
                    schema: relation.schema,
                    origin,
                })
            }
            _ => remap_relation_children(graph, id, relation, mapped),
        }
    }
}

fn pin_input_ordering_if_sorted(
    graph: &mut PlanGraph,
    input: RelationId,
    origin: Origin,
) -> PlanResult<RelationId> {
    if let Some(rel) = graph.relation(input)
        && matches!(rel.kind, RelationKind::OutputRequirement(_))
    {
        return Ok(input);
    }
    let ordering: Vec<SortOrderExpression> = match provided_properties(graph, input) {
        Some(p) => match p.ordering {
            Ordering::Lex(o) => o,
            Ordering::Unspecified => Vec::new(),
        },
        None => Vec::new(),
    };
    if ordering.is_empty() {
        return Ok(input);
    }
    let schema = graph.require_relation_schema(input, origin)?.clone();
    graph.add_relation_detached(Relation {
        kind: RelationKind::OutputRequirement(OutputRequirement {
            input,
            ordering,
            distribution: OutputRequirementDistribution::Unspecified,
            fetch: None,
        }),
        schema: Deferred::Ready(schema),
        origin,
    })
}

/// Removes all temporary `OutputRequirement` wrapper nodes before late physical passes and
/// backend lowering.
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
        PhysicalRequirementsMet,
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
pub struct RemoveOutputRequirements;

impl RemoveOutputRequirements {
    fn run(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        let mut rewriter = RemoveOutputRequirementsRewriter;
        rewrite_relations(graph, &mut rewriter)
    }
}

struct RemoveOutputRequirementsRewriter;

impl RelationRewriter for RemoveOutputRequirementsRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation: Relation,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let origin = relation.origin;
        match relation.kind {
            RelationKind::OutputRequirement(req) => {
                require_mapped_relation(mapped, req.input, origin)
            }
            _ => remap_relation_children(graph, id, relation, mapped),
        }
    }
}
