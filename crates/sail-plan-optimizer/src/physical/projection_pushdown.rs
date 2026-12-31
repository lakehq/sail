// SPDX-License-Identifier: Apache-2.0
// SPDX-FileNotice: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements. See the NOTICE file distributed with this work for additional information regarding copyright ownership.
// SPDX-FileComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/physical-optimizer/src/projection_pushdown.rs
// SPDX-FileAttributionText: Notice: https://github.com/apache/datafusion/blob/56.0.0/NOTICE.txt

use alloc::vec::Vec;

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::{
    ColumnReference, Deferred, ExpressionId, ExpressionKind, Join, JoinKind, JoinStrategy, Limit,
    LocalLimit, Origin, PlanGraph, Project, Relation, RelationId, RelationKind, RelationSchema,
    RepartitionKind, SelectItem,
};
use sail_plan_core::rewrite::{RelationRewriter, require_mapped_relation, rewrite_relations};
use sail_plan_macro::rule;

use crate::logical::helpers::{
    expr_contains_input_file_metadata, expr_contains_lambda, expr_is_volatile,
    remap_relation_children, substitute_attribute_expressions,
};
use crate::physical::helpers::{extract_column_subset_indices, project_has_boundary_expression};

/// Physical projection pushdown that respects lambda variable boundaries, sort/file-metadata
/// boundaries, and embeds column-subset projections into `HashJoin` and `NestedLoopJoin`.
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
pub struct ContextSafeProjectionPushdown;

impl ContextSafeProjectionPushdown {
    fn run(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        if !graph.context().planning.enable_projection_pruning {
            return Ok(graph);
        }
        let mut rewriter = ContextSafeProjectionPushdownRewriter;
        rewrite_relations(graph, &mut rewriter)
    }
}

struct ContextSafeProjectionPushdownRewriter;

impl RelationRewriter for ContextSafeProjectionPushdownRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation: Relation,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let origin = relation.origin;
        if let RelationKind::Project(project) = &relation.kind {
            let mapped_input = require_mapped_relation(mapped, project.input, origin)?;

            // 1. Eliminate identity projections.
            if let Deferred::Ready(out_schema) = &relation.schema
                && let Some(input_schema) = graph.relation_schema(mapped_input)
                && is_identity_projection(graph, project, out_schema, input_schema)
            {
                return Ok(mapped_input);
            }

            // Do not push across lambda or input_file_metadata boundaries.
            if !project_has_boundary_expression(graph, project)
                && let Some(rewritten) = try_push_or_embed_projection(
                    graph,
                    mapped_input,
                    project,
                    &relation.schema,
                    origin,
                )?
            {
                return Ok(rewritten);
            }

            return graph.add_relation_detached(Relation {
                kind: RelationKind::Project(Project {
                    input: mapped_input,
                    items: project.items.clone(),
                }),
                schema: relation.schema,
                origin,
            });
        }
        remap_relation_children(graph, id, relation, mapped)
    }
}

fn is_identity_projection(
    graph: &PlanGraph,
    project: &Project,
    out_schema: &RelationSchema,
    input_schema: &RelationSchema,
) -> bool {
    if project.items.len() != input_schema.attributes.len()
        || out_schema.attributes.len() != input_schema.attributes.len()
    {
        return false;
    }
    let mut i = 0usize;
    while i < project.items.len() {
        let SelectItem::Expression { expression, .. } = &project.items[i] else {
            return false;
        };
        let Some(expr) = graph.expression(*expression) else {
            return false;
        };
        let ExpressionKind::Column(ColumnReference::Resolved(attr_id)) = expr.kind else {
            return false;
        };
        if attr_id != input_schema.attributes[i].id
            || out_schema.attributes[i].id != input_schema.attributes[i].id
            || out_schema.attributes[i].field.name != input_schema.attributes[i].field.name
        {
            return false;
        }
        i += 1;
    }
    true
}

fn select_item_expr(item: &SelectItem) -> Option<ExpressionId> {
    match item {
        SelectItem::Expression { expression, .. } => Some(*expression),
        _ => None,
    }
}

fn is_resolved_col_expr(graph: &PlanGraph, expr_id: ExpressionId) -> bool {
    let Some(expr) = graph.expression(expr_id) else {
        return false;
    };
    matches!(
        expr.kind,
        ExpressionKind::Column(ColumnReference::Resolved(_))
    )
}

fn collect_non_volatile_inner_bindings(
    graph: &PlanGraph,
    inner: &Project,
    child_schema: &RelationSchema,
) -> Option<Vec<(sail_plan_core::graph::AttributeId, ExpressionId)>> {
    let mut bindings = Vec::with_capacity(inner.items.len());
    let mut ok = true;
    let mut i = 0usize;
    while ok && i < inner.items.len() && i < child_schema.attributes.len() {
        match select_item_expr(&inner.items[i]) {
            Some(expr_id) => {
                if expr_is_volatile(graph, expr_id) {
                    ok = false;
                } else {
                    bindings.push((child_schema.attributes[i].id, expr_id));
                }
            }
            None => ok = false,
        }
        i += 1;
    }
    if ok { Some(bindings) } else { None }
}

fn all_outer_items_are_resolved_columns(graph: &PlanGraph, project: &Project) -> bool {
    let mut ok = true;
    let mut k = 0usize;
    while ok && k < project.items.len() {
        match select_item_expr(&project.items[k]) {
            Some(expr_id) => {
                ok = is_resolved_col_expr(graph, expr_id);
            }
            None => ok = false,
        }
        k += 1;
    }
    ok
}

fn build_merged_physical_project_items(
    graph: &mut PlanGraph,
    project: &Project,
    bindings: &[(sail_plan_core::graph::AttributeId, ExpressionId)],
) -> PlanResult<Vec<SelectItem>> {
    let mut merged_items = Vec::with_capacity(project.items.len());
    let mut k = 0usize;
    while k < project.items.len() {
        if let SelectItem::Expression {
            expression,
            alias,
            metadata,
        } = &project.items[k]
        {
            let rewritten = substitute_attribute_expressions(graph, *expression, bindings)?;
            merged_items.push(SelectItem::Expression {
                expression: rewritten,
                alias: *alias,
                metadata: metadata.clone(),
            });
        }
        k += 1;
    }
    Ok(merged_items)
}

fn try_merge_physical_projects(
    graph: &mut PlanGraph,
    inner: Project,
    child_schema: &RelationSchema,
    project: &Project,
    out_schema: &RelationSchema,
    origin: Origin,
) -> PlanResult<Option<RelationId>> {
    if project_has_boundary_expression(graph, &inner)
        || !all_outer_items_are_resolved_columns(graph, project)
    {
        return Ok(None);
    }
    let Some(bindings) = collect_non_volatile_inner_bindings(graph, &inner, child_schema) else {
        return Ok(None);
    };
    let merged_items = build_merged_physical_project_items(graph, project, bindings.as_slice())?;
    let merged = graph.add_relation_detached(Relation {
        kind: RelationKind::Project(Project {
            input: inner.input,
            items: merged_items,
        }),
        schema: Deferred::Ready(out_schema.clone()),
        origin,
    })?;
    Ok(Some(merged))
}

fn projection_indices_match_out_schema(
    child_schema: &RelationSchema,
    out_schema: &RelationSchema,
    indices: &[usize],
) -> bool {
    let mut ok = true;
    let mut i = 0usize;
    while ok && i < indices.len() && i < out_schema.attributes.len() {
        let src = &child_schema.attributes[indices[i]];
        let dst = &out_schema.attributes[i];
        let same_name = src.field.name == dst.field.name;
        let same_ty = src.field.data_type == dst.field.data_type;
        ok = same_name & same_ty;
        i += 1;
    }
    ok
}

fn try_embed_join_projection(
    graph: &mut PlanGraph,
    join: Join,
    child_schema: &RelationSchema,
    child_origin: Origin,
    project: &Project,
    out_schema: &RelationSchema,
) -> PlanResult<Option<RelationId>> {
    if let Deferred::Ready(cond) = &join.condition
        && let Some(f) = cond.filter
        && (expr_contains_lambda(graph, f) || expr_contains_input_file_metadata(graph, f))
    {
        return Ok(None);
    }
    if !matches!(
        join.kind,
        JoinKind::Inner | JoinKind::LeftOuter | JoinKind::RightOuter | JoinKind::FullOuter
    ) {
        return Ok(None);
    }
    let Some(indices) = extract_column_subset_indices(graph, project, child_schema) else {
        return Ok(None);
    };
    if !projection_indices_match_out_schema(child_schema, out_schema, indices.as_slice()) {
        return Ok(None);
    }

    let new_strategy = match join.strategy {
        Deferred::Ready(JoinStrategy::Hash { mode, projection }) => {
            let composed = compose_projection(projection.as_deref(), indices.as_slice());
            Deferred::Ready(JoinStrategy::Hash {
                mode,
                projection: Some(composed),
            })
        }
        Deferred::Ready(JoinStrategy::NestedLoop { projection }) => {
            let composed = compose_projection(projection.as_deref(), indices.as_slice());
            Deferred::Ready(JoinStrategy::NestedLoop {
                projection: Some(composed),
            })
        }
        _ => return Ok(None),
    };
    let embedded = graph.add_relation_detached(Relation {
        kind: RelationKind::Join(Join {
            left: join.left,
            right: join.right,
            kind: join.kind,
            condition: join.condition,
            join_data_type: join.join_data_type,
            strategy: new_strategy,
        }),
        schema: Deferred::Ready(out_schema.clone()),
        origin: child_origin,
    })?;
    Ok(Some(embedded))
}

fn try_push_or_embed_projection(
    graph: &mut PlanGraph,
    child: RelationId,
    project: &Project,
    out_schema_def: &Deferred<RelationSchema>,
    origin: Origin,
) -> PlanResult<Option<RelationId>> {
    let Deferred::Ready(out_schema) = out_schema_def else {
        return Ok(None);
    };
    let Some(child_rel) = graph.relation(child).cloned() else {
        return Ok(None);
    };
    let Deferred::Ready(child_schema) = child_rel.schema.clone() else {
        return Ok(None);
    };

    match child_rel.kind {
        // Merge consecutive Projections if inner has no volatile/lambda/metadata expressions.
        RelationKind::Project(inner) => {
            try_merge_physical_projects(graph, inner, &child_schema, project, out_schema, origin)
        }

        // Embed column-subset projection directly into HashJoinExec / NestedLoopJoinExec!
        RelationKind::Join(join) => try_embed_join_projection(
            graph,
            join,
            &child_schema,
            child_rel.origin,
            project,
            out_schema,
        ),

        // Push narrowing column-subset projection below Limit / LocalLimit / Single Repartition.
        RelationKind::Limit(limit) => {
            if extract_column_subset_indices(graph, project, &child_schema).is_none()
                || out_schema.attributes.len() >= child_schema.attributes.len()
            {
                return Ok(None);
            }
            let pushed_proj = graph.add_relation_detached(Relation {
                kind: RelationKind::Project(Project {
                    input: limit.input,
                    items: project.items.clone(),
                }),
                schema: Deferred::Ready(out_schema.clone()),
                origin,
            })?;
            let new_limit = graph.add_relation_detached(Relation {
                kind: RelationKind::Limit(Limit {
                    input: pushed_proj,
                    skip: limit.skip,
                    fetch: limit.fetch,
                    resolved_skip: limit.resolved_skip,
                    resolved_fetch: limit.resolved_fetch,
                }),
                schema: Deferred::Ready(out_schema.clone()),
                origin: child_rel.origin,
            })?;
            Ok(Some(new_limit))
        }
        RelationKind::LocalLimit(limit) => {
            if extract_column_subset_indices(graph, project, &child_schema).is_none()
                || out_schema.attributes.len() >= child_schema.attributes.len()
            {
                return Ok(None);
            }
            let pushed_proj = graph.add_relation_detached(Relation {
                kind: RelationKind::Project(Project {
                    input: limit.input,
                    items: project.items.clone(),
                }),
                schema: Deferred::Ready(out_schema.clone()),
                origin,
            })?;
            let new_limit = graph.add_relation_detached(Relation {
                kind: RelationKind::LocalLimit(LocalLimit {
                    input: pushed_proj,
                    fetch: limit.fetch,
                }),
                schema: Deferred::Ready(out_schema.clone()),
                origin: child_rel.origin,
            })?;
            Ok(Some(new_limit))
        }
        RelationKind::Repartition(rep)
            if matches!(
                rep.kind,
                RepartitionKind::Single { .. } | RepartitionKind::OptimizerRoundRobin
            ) =>
        {
            if extract_column_subset_indices(graph, project, &child_schema).is_none()
                || out_schema.attributes.len() >= child_schema.attributes.len()
            {
                return Ok(None);
            }
            let pushed_proj = graph.add_relation_detached(Relation {
                kind: RelationKind::Project(Project {
                    input: rep.input,
                    items: project.items.clone(),
                }),
                schema: Deferred::Ready(out_schema.clone()),
                origin,
            })?;
            let new_rep = graph.add_relation_detached(Relation {
                kind: RelationKind::Repartition(sail_plan_core::graph::Repartition {
                    input: pushed_proj,
                    kind: rep.kind,
                    num_partitions: rep.num_partitions,
                }),
                schema: Deferred::Ready(out_schema.clone()),
                origin: child_rel.origin,
            })?;
            Ok(Some(new_rep))
        }
        _ => Ok(None),
    }
}

fn compose_projection(existing: Option<&[u32]>, outer: &[usize]) -> Vec<u32> {
    let mut composed = Vec::with_capacity(outer.len());
    let mut i = 0usize;
    while i < outer.len() {
        let idx = outer[i];
        let mapped = match existing {
            Some(prev) => {
                if idx < prev.len() {
                    prev[idx]
                } else {
                    idx as u32
                }
            }
            None => idx as u32,
        };
        composed.push(mapped);
        i += 1;
    }
    composed
}
