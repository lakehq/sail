// SPDX-License-Identifier: Apache-2.0

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::{
    Attribute, ColumnReference, Deferred, ExpressionKind, Filter, PlanGraph, Project, Relation,
    RelationId, RelationKind, RelationSchema, SelectItem,
};
use sail_plan_core::rewrite::{RelationRewriter, require_mapped_relation, rewrite_relations};
use sail_plan_core::rule::TrackedRule;
use sail_plan_macro::rule;

use crate::logical::helpers::remap_relation_children;

/// Eliminates redundant identity projections while preserving output names, bindings, and metadata.
#[rule(
    method = run,
    requires(Desugared, ColumnsResolved, FunctionsResolved, WellTyped, Decorrelated),
    ensures(Desugared, ColumnsResolved, FunctionsResolved, WellTyped, Decorrelated),
    preserves(EffectsPlanned, DomainsConsistent),
)]
pub struct OptimizeProjections;

impl OptimizeProjections {
    fn run(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        let (graph, _) = self.run_tracked(graph)?;
        Ok(graph)
    }

    fn run_tracked(&self, graph: PlanGraph) -> PlanResult<(PlanGraph, bool)> {
        let mut rewriter = OptimizeProjectionsRelationRewriter { changed: false };
        let graph = rewrite_relations(graph, &mut rewriter)?;
        Ok((graph, rewriter.changed))
    }
}

impl TrackedRule for OptimizeProjections {
    fn apply_tracked(&self, graph: PlanGraph) -> PlanResult<(PlanGraph, bool)> {
        self.run_tracked(graph)
    }
}

struct OptimizeProjectionsRelationRewriter {
    changed: bool,
}

impl RelationRewriter for OptimizeProjectionsRelationRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation: Relation,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        match relation.kind {
            RelationKind::Project(project) => {
                let mapped_input = require_mapped_relation(mapped, project.input, relation.origin)?;
                let child_schema = graph.relation_schema(mapped_input).cloned();
                if is_identity_project_relation(
                    graph,
                    &project,
                    &relation.schema,
                    child_schema.as_ref(),
                ) {
                    self.changed = true;
                    Ok(mapped_input)
                } else {
                    graph.add_relation_detached(Relation {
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
                let mapped_input = require_mapped_relation(mapped, filter.input, relation.origin)?;
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Filter(Filter {
                        input: mapped_input,
                        predicate: filter.predicate,
                    }),
                    schema: relation.schema,
                    origin: relation.origin,
                })
            }
            _ => remap_relation_children(graph, id, relation, mapped),
        }
    }
}

fn is_identity_project_relation(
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

fn is_identity_item(graph: &PlanGraph, item: &SelectItem, input_attribute: &Attribute) -> bool {
    let SelectItem::Expression {
        expression,
        alias,
        metadata,
    } = item
    else {
        return false;
    };
    if alias.is_some() || metadata.is_some() {
        return false;
    }
    let Some(expression) = graph.expression(*expression) else {
        return false;
    };
    match expression.kind {
        ExpressionKind::Column(ColumnReference::Resolved(attribute_id)) => {
            attribute_id == input_attribute.id
        }
        _ => false,
    }
}
