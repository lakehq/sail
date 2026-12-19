// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::data_type::RelationSchema;
use sail_plan_core::graph::expression::{ColumnReference, ExpressionKind, SelectItem};
use sail_plan_core::graph::id::RelationId;
use sail_plan_core::graph::origin::Origin;
use sail_plan_core::graph::relation::{Filter, Project, Relation, RelationKind};
use sail_plan_core::graph::{PlanGraph, PlanRoot};
use sail_plan_macros::rule;

/// Eliminates redundant identity projections while preserving output names, bindings, and metadata.
#[rule(
    method = optimize,
    requires(Desugared, ColumnsResolved, FunctionsResolved, WellTyped, Decorrelated),
    ensures(Desugared, ColumnsResolved, FunctionsResolved, WellTyped, Decorrelated),
    preserves(EffectsPlanned, DomainsConsistent),
)]
pub struct OptimizeProjections;

impl OptimizeProjections {
    fn optimize(&self, mut graph: PlanGraph) -> PlanResult<PlanGraph> {
        let orig_rel_count = graph.relations().len();
        let rel_reach = graph.reachable_relations();
        let mut rel_map: Vec<Option<RelationId>> = vec![None; orig_rel_count];

        let mut ridx: usize = 0;
        let mut err: Option<PlanError> = None;
        while ridx < orig_rel_count && err.is_none() {
            if ridx < rel_reach.len() && rel_reach[ridx] {
                match rewrite_relation(&mut graph, ridx, rel_map.as_slice()) {
                    Ok(new_id) => {
                        rel_map[ridx] = Some(new_id);
                    }
                    Err(e) => {
                        err = Some(e);
                    }
                }
            }
            ridx += 1;
        }
        if let Some(e) = err {
            return Err(e);
        }

        if let PlanRoot::Relation(root_rid) = graph.root() {
            let root_idx = root_rid.0 as usize;
            if root_idx < rel_map.len() {
                let mapped_opt = rel_map[root_idx];
                if let Some(mapped) = mapped_opt {
                    graph.select_relation_root(mapped)?;
                }
            }
        }

        graph.compact()
    }
}

fn lookup_rel(
    rel_map: &[Option<RelationId>],
    rid: RelationId,
    origin: Origin,
) -> PlanResult<RelationId> {
    let idx = rid.0 as usize;
    if idx < rel_map.len() {
        let entry = rel_map[idx];
        match entry {
            Some(mapped) => Ok(mapped),
            None => Err(PlanError::InvalidIndex { origin }),
        }
    } else {
        Err(PlanError::InvalidIndex { origin })
    }
}

fn clone_ready_schema_opt(graph: &PlanGraph, rid: RelationId) -> Option<RelationSchema> {
    let r = graph.relation(rid)?;
    let s = r.schema.as_ready()?;
    Some(s.clone())
}

fn check_identity(
    graph: &PlanGraph,
    project: &Project,
    out_schema: &sail_plan_core::graph::deferred::Deferred<RelationSchema>,
    in_schema: Option<&RelationSchema>,
) -> bool {
    let Some(out_s) = out_schema.as_ready() else {
        return false;
    };
    let Some(in_s) = in_schema else {
        return false;
    };
    is_identity_projection(graph, project, out_s, in_s)
}

fn rewrite_relation(
    graph: &mut PlanGraph,
    ridx: usize,
    rel_map: &[Option<RelationId>],
) -> PlanResult<RelationId> {
    let rid = RelationId(ridx as u32);
    let Some(rel_ref) = graph.relation(rid) else {
        return Err(PlanError::InvalidStorage {
            origin: Origin::none(),
        });
    };
    let rel = rel_ref.clone();
    match rel.kind {
        RelationKind::Project(project) => {
            let mapped_input = lookup_rel(rel_map, project.input, rel.origin)?;
            let child_schema = clone_ready_schema_opt(graph, mapped_input);
            let is_identity = check_identity(graph, &project, &rel.schema, child_schema.as_ref());
            if is_identity {
                Ok(mapped_input)
            } else {
                graph.append_relation_detached(Relation {
                    kind: RelationKind::Project(Project {
                        input: mapped_input,
                        items: project.items,
                    }),
                    schema: rel.schema,
                    origin: rel.origin,
                })
            }
        }
        RelationKind::Filter(filter) => {
            let mapped_input = lookup_rel(rel_map, filter.input, rel.origin)?;
            graph.append_relation_detached(Relation {
                kind: RelationKind::Filter(Filter {
                    input: mapped_input,
                    predicate: filter.predicate,
                }),
                schema: rel.schema,
                origin: rel.origin,
            })
        }
        _ => Ok(rid),
    }
}

fn is_identity_item(
    graph: &PlanGraph,
    item: &SelectItem,
    in_attr: &sail_plan_core::graph::data_type::Attribute,
) -> bool {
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
                Some(expr_node) => match expr_node.kind {
                    ExpressionKind::Column(ColumnReference::Resolved(attr_id)) => {
                        attr_id == in_attr.id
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
    out_schema: &RelationSchema,
    in_schema: &RelationSchema,
) -> bool {
    if out_schema != in_schema || project.items.len() != in_schema.attributes.len() {
        return false;
    }
    let mut i: usize = 0;
    let mut ok = true;
    while i < project.items.len() && ok {
        if !is_identity_item(graph, &project.items[i], &in_schema.attributes[i]) {
            ok = false;
        }
        i += 1;
    }
    ok
}
