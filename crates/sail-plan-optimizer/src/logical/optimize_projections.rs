// SPDX-License-Identifier: Apache-2.0

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::PlanGraph;
use sail_plan_core::graph::data_type::{Attribute, RelationSchema};
use sail_plan_core::graph::deferred::Deferred;
use sail_plan_core::graph::expression::{ColumnReference, ExpressionKind, SelectItem};
use sail_plan_core::graph::id::RelationId;
use sail_plan_core::graph::origin::Origin;
use sail_plan_core::graph::relation::{Filter, Project, Relation, RelationKind};
use sail_plan_core::rewrite::{
    RelationRewriter, lookup_mapped_relation, rewrite_reachable_relations,
};
use sail_plan_macros::rule;

/// Eliminates redundant identity projections while preserving output names, bindings, and metadata.
#[rule(
    method = optimize,
    requires(Desugared, ColumnsResolved, FunctionsResolved, WellTyped, Decorrelated),
    ensures(Desugared, ColumnsResolved, FunctionsResolved, WellTyped, Decorrelated),
    preserves(EffectsPlanned, DomainsConsistent),
)]
pub struct OptimizeProjections;

struct OptimizeProjectionsRewriter;

impl RelationRewriter for OptimizeProjectionsRewriter {
    fn rewrite_relation(
        &mut self,
        graph: &mut PlanGraph,
        relation_id: RelationId,
        relation_map: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let relation = graph.require_relation(relation_id, Origin::none())?.clone();
        match relation.kind {
            RelationKind::Project(project) => {
                let mapped_input =
                    lookup_mapped_relation(relation_map, project.input, relation.origin)?;
                let child_schema = graph.relation_schema(mapped_input).cloned();
                let is_identity =
                    check_identity(graph, &project, &relation.schema, child_schema.as_ref());
                if is_identity {
                    Ok(mapped_input)
                } else {
                    graph.append_relation_detached(Relation {
                        kind: RelationKind::Project(Project {
                            input: mapped_input,
                            items: project.items,
                        }),
                        schema: relation.schema,
                        origin: relation.origin,
                    })
                }
            }
            RelationKind::Filter(filter) => {
                let mapped_input =
                    lookup_mapped_relation(relation_map, filter.input, relation.origin)?;
                graph.append_relation_detached(Relation {
                    kind: RelationKind::Filter(Filter {
                        input: mapped_input,
                        predicate: filter.predicate,
                    }),
                    schema: relation.schema,
                    origin: relation.origin,
                })
            }
            _ => Ok(relation_id),
        }
    }
}

impl OptimizeProjections {
    fn optimize(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        let mut rewriter = OptimizeProjectionsRewriter;
        rewrite_reachable_relations(graph, &mut rewriter)
    }
}

fn check_identity(
    graph: &PlanGraph,
    project: &Project,
    output_schema: &Deferred<RelationSchema>,
    input_schema: Option<&RelationSchema>,
) -> bool {
    let Some(output_schema) = output_schema.as_ready() else {
        return false;
    };
    let Some(input_schema) = input_schema else {
        return false;
    };
    is_identity_projection(graph, project, output_schema, input_schema)
}

fn is_identity_item(graph: &PlanGraph, item: &SelectItem, input_attribute: &Attribute) -> bool {
    match item {
        SelectItem::Expression {
            expr,
            alias,
            metadata,
        } => {
            if alias.is_some() || metadata.is_some() {
                return false;
            }
            match graph.expression(*expr) {
                Some(expression) => match expression.kind {
                    ExpressionKind::Column(ColumnReference::Resolved(attribute_id)) => {
                        attribute_id == input_attribute.id
                    }
                    _ => false,
                },
                None => false,
            }
        }
        SelectItem::Wildcard { .. } => false,
    }
}

fn is_identity_projection(
    graph: &PlanGraph,
    project: &Project,
    output_schema: &RelationSchema,
    input_schema: &RelationSchema,
) -> bool {
    if output_schema != input_schema || project.items.len() != input_schema.attributes.len() {
        return false;
    }
    for (i, item) in project.items.iter().enumerate() {
        if !is_identity_item(graph, item, &input_schema.attributes[i]) {
            return false;
        }
    }
    true
}
