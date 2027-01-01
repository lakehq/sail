// SPDX-License-Identifier: Apache-2.0
// SPDX-FileNotice: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements. See the NOTICE file distributed with this work for additional information regarding copyright ownership.
// SPDX-FileComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/optimizer/src/optimize_projections/mod.rs
// SPDX-FileAttributionText: Notice: https://github.com/apache/datafusion/blob/56.0.0/NOTICE.txt

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::{
    Attribute, AttributeId, ColumnReference, CommandKind, Deferred, Expression, ExpressionId,
    ExpressionKind, ExpressionProperties, Field, JoinKind, Origin, PlanGraph, PlanRoot, Project,
    Relation, RelationId, RelationKind, RelationSchema, SelectItem, SetOpKind, SetOperation,
    SymbolId, WindowRelation,
};
use sail_plan_core::rewrite::{
    RelationRewriter, collect_referenced_attributes, is_pure_total_expression,
    push_unique_attributes, require_mapped_relation, rewrite_relations,
};
use sail_plan_core::rule::TrackedRule;
use sail_plan_macro::rule;

use crate::logical::helpers::{
    attr_set_covers_unique_key, expr_contains_input_file_metadata, expr_contains_lambda,
    expr_is_volatile, project_contains_input_file_metadata, project_has_volatile_expression,
    relation_unique_key_sets, remap_relation_children, substitute_attribute_expressions,
    subtree_has_side_effects,
};

/// Eliminates redundant identity projections, merges consecutive projections, prunes unreferenced
/// projection and window columns, and prunes unused `SeededRandom` columns
/// (`PruneSeededRandomColumns`).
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
        let demanded = compute_demanded_attributes(&graph)?;
        let mut rewriter = OptimizeProjectionsRelationRewriter {
            demanded,
            changed: false,
        };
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
    demanded: Vec<Vec<AttributeId>>,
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
        let origin = relation.origin;
        let rel_idx = id.0 as usize;
        let required = if rel_idx < self.demanded.len() {
            self.demanded[rel_idx].as_slice()
        } else {
            &[]
        };

        match relation.kind {
            RelationKind::Project(mut project) => {
                let mut mapped_input = require_mapped_relation(mapped, project.input, origin)?;

                // 1. Prune unused columns from Project when parent only demands a subset
                //    (keeping at least one column if input has columns and required is empty).
                let mut out_schema = relation.schema;
                if let Deferred::Ready(ref schema) = out_schema
                    && !required.is_empty()
                    && required.len() < schema.attributes.len()
                    && let Some((new_items, new_attrs)) = prune_project_items_by_required(
                        graph,
                        schema,
                        project.items.as_slice(),
                        required,
                    )
                {
                    project.items = new_items;
                    out_schema = Deferred::Ready(RelationSchema {
                        attributes: new_attrs,
                        metadata: schema.metadata.clone(),
                    });
                    self.changed = true;
                }

                // 2. Merge consecutive Projects when safe (non-volatile, no metadata/lambda,
                //    and no computed inner expression is duplicated).
                if let Some((merged_input, merged_items)) =
                    try_merge_consecutive_projects(graph, mapped_input, &project)?
                {
                    mapped_input = merged_input;
                    project.items = merged_items;
                    self.changed = true;
                }

                // 3. Eliminate identity projection.
                let child_schema = graph.relation_schema(mapped_input).cloned();
                if is_identity_project_relation(graph, &project, &out_schema, child_schema.as_ref())
                {
                    self.changed = true;
                    Ok(mapped_input)
                } else {
                    graph.add_relation_detached(Relation {
                        kind: RelationKind::Project(Project {
                            input: mapped_input,
                            items: project.items,
                        }),
                        schema: out_schema,
                        origin,
                    })
                }
            }
            RelationKind::Window(window) => {
                let mapped_input = require_mapped_relation(mapped, window.input, origin)?;
                if let Deferred::Ready(ref schema) = relation.schema
                    && let Some(child_schema) = graph.relation_schema(mapped_input).cloned()
                    && schema.attributes.len() >= window.items.len()
                {
                    let old_base = schema.attributes.len() - window.items.len();
                    let prune_items = !required.is_empty();
                    let mut kept_items = Vec::new();
                    let mut new_attrs = child_schema.attributes.clone();
                    let mut i = 0usize;
                    while i < window.items.len() {
                        let attr = &schema.attributes[old_base + i];
                        let item = &window.items[i];
                        if !prune_items || attr_list_contains(required, attr.id) {
                            kept_items.push(item.clone());
                            new_attrs.push(attr.clone());
                        }
                        i += 1;
                    }
                    if kept_items.is_empty() {
                        self.changed = true;
                        return Ok(mapped_input);
                    }
                    let schema_changed =
                        kept_items.len() < window.items.len() || new_attrs != schema.attributes;
                    if schema_changed {
                        self.changed = true;
                        return graph.add_relation_detached(Relation {
                            kind: RelationKind::Window(WindowRelation {
                                input: mapped_input,
                                items: kept_items,
                            }),
                            schema: Deferred::Ready(RelationSchema {
                                attributes: new_attrs,
                                metadata: schema.metadata.clone(),
                            }),
                            origin,
                        });
                    }
                }
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Window(WindowRelation {
                        input: mapped_input,
                        items: window.items,
                    }),
                    schema: relation.schema,
                    origin,
                })
            }
            RelationKind::SeededRandom(node) => {
                let mapped_input = require_mapped_relation(mapped, node.input, origin)?;
                // Sail `PruneSeededRandomColumns`: drop unused seeded random columns, and drop
                // the SeededRandom node entirely if no appended column is referenced.
                if let Deferred::Ready(ref schema) = relation.schema {
                    let appended_count = node.columns.len();
                    let (kept_columns, kept_attrs) =
                        prune_seeded_random_columns(schema, node.columns.as_slice(), required);
                    if kept_columns.is_empty() && !required.is_empty() {
                        self.changed = true;
                        return Ok(mapped_input);
                    }
                    if let Some(child_schema) = graph.relation_schema(mapped_input).cloned() {
                        let mut new_attrs = child_schema.attributes;
                        let mut k = 0usize;
                        while k < kept_attrs.len() {
                            new_attrs.push(kept_attrs[k].clone());
                            k += 1;
                        }
                        if kept_columns.len() != appended_count || new_attrs != schema.attributes {
                            self.changed = true;
                            return graph.add_relation_detached(Relation {
                                kind: RelationKind::SeededRandom(
                                    sail_plan_core::graph::SeededRandom {
                                        input: mapped_input,
                                        columns: kept_columns,
                                    },
                                ),
                                schema: Deferred::Ready(RelationSchema {
                                    attributes: new_attrs,
                                    metadata: schema.metadata.clone(),
                                }),
                                origin,
                            });
                        }
                    }
                }
                graph.add_relation_detached(Relation {
                    kind: RelationKind::SeededRandom(sail_plan_core::graph::SeededRandom {
                        input: mapped_input,
                        columns: node.columns,
                    }),
                    schema: relation.schema,
                    origin,
                })
            }
            RelationKind::SetOperation(op)
                if matches!(op.kind, SetOpKind::Union) && op.is_all && !op.by_name =>
            {
                if let Some(pruned) =
                    try_prune_union_all(graph, &op, &relation.schema, mapped, required, origin)?
                {
                    self.changed = true;
                    return Ok(pruned);
                }
                let updated_relation = sync_passthrough_schema(
                    graph,
                    Relation {
                        kind: RelationKind::SetOperation(op),
                        schema: relation.schema,
                        origin,
                    },
                    mapped,
                    origin,
                )?;
                remap_relation_children(graph, id, updated_relation, mapped)
            }
            RelationKind::Join(join) if join.join_data_type.is_none() => {
                if !required.is_empty()
                    && let Some(simplified) =
                        try_eliminate_unique_side_join(graph, &join, mapped, required, origin)?
                {
                    self.changed = true;
                    return Ok(simplified);
                }
                let updated_relation = sync_passthrough_schema(
                    graph,
                    Relation {
                        kind: RelationKind::Join(join),
                        schema: relation.schema,
                        origin,
                    },
                    mapped,
                    origin,
                )?;
                remap_relation_children(graph, id, updated_relation, mapped)
            }
            _ => {
                let updated_relation = sync_passthrough_schema(graph, relation, mapped, origin)?;
                remap_relation_children(graph, id, updated_relation, mapped)
            }
        }
    }
}

fn try_prune_union_all_branch(
    graph: &mut PlanGraph,
    orig_branch: RelationId,
    mapped_branch: RelationId,
    kept_positions: &[usize],
    origin: Origin,
) -> PlanResult<Option<RelationId>> {
    let orig_schema = match graph.relation_schema(orig_branch).cloned() {
        Some(s) => s,
        None => return Ok(None),
    };
    let mapped_schema = match graph.relation_schema(mapped_branch).cloned() {
        Some(s) => s,
        None => return Ok(None),
    };
    let mut expected_ids = Vec::with_capacity(kept_positions.len());
    let mut valid_positions = true;
    let mut i = 0usize;
    while valid_positions && i < kept_positions.len() {
        let pos = kept_positions[i];
        if pos >= orig_schema.attributes.len() {
            valid_positions = false;
        } else {
            expected_ids.push(orig_schema.attributes[pos].id);
        }
        i += 1;
    }
    if !valid_positions {
        return Ok(None);
    }
    if mapped_schema.attributes.len() == expected_ids.len() {
        let mut all_match = true;
        let mut k = 0usize;
        while all_match && k < expected_ids.len() {
            if mapped_schema.attributes[k].id != expected_ids[k] {
                all_match = false;
            }
            k += 1;
        }
        if all_match {
            return Ok(Some(mapped_branch));
        }
    }
    let mut found_attrs = Vec::with_capacity(expected_ids.len());
    let mut all_found = true;
    let mut j = 0usize;
    while all_found && j < expected_ids.len() {
        match mapped_schema.find_attribute(expected_ids[j]).cloned() {
            Some(attr) => found_attrs.push(attr),
            None => all_found = false,
        }
        j += 1;
    }
    if !all_found {
        return Ok(None);
    }
    let projected = build_union_all_branch_project(graph, mapped_branch, found_attrs, origin)?;
    Ok(Some(projected))
}

fn build_union_all_branch_project(
    graph: &mut PlanGraph,
    mapped_branch: RelationId,
    attrs: Vec<Attribute>,
    origin: Origin,
) -> PlanResult<RelationId> {
    let mut items = Vec::with_capacity(attrs.len());
    let mut j = 0usize;
    while j < attrs.len() {
        let col = graph.add_expression(Expression {
            kind: ExpressionKind::Column(ColumnReference::Resolved(attrs[j].id)),
            field: Deferred::Ready(attrs[j].field.clone()),
            properties: Deferred::Ready(ExpressionProperties::pure_total()),
            origin,
        })?;
        items.push(SelectItem::Expression {
            expression: col,
            alias: Some(attrs[j].field.name),
            metadata: None,
        });
        j += 1;
    }
    graph.add_relation_detached(Relation {
        kind: RelationKind::Project(Project {
            input: mapped_branch,
            items,
        }),
        schema: Deferred::Ready(RelationSchema::new(attrs)),
        origin,
    })
}

fn try_prune_union_all(
    graph: &mut PlanGraph,
    op: &SetOperation,
    schema: &Deferred<RelationSchema>,
    mapped: &[Option<RelationId>],
    required: &[AttributeId],
    origin: Origin,
) -> PlanResult<Option<RelationId>> {
    if required.is_empty() {
        return Ok(None);
    }
    let Some(orig_schema) = schema.as_ready() else {
        return Ok(None);
    };
    let mut kept_positions = Vec::new();
    let mut kept_attrs = Vec::new();
    let mut i = 0usize;
    while i < orig_schema.attributes.len() {
        if attr_list_contains(required, orig_schema.attributes[i].id) {
            kept_positions.push(i);
            kept_attrs.push(orig_schema.attributes[i].clone());
        }
        i += 1;
    }
    if kept_positions.is_empty() || kept_positions.len() >= orig_schema.attributes.len() {
        return Ok(None);
    }
    let mapped_left = require_mapped_relation(mapped, op.left, origin)?;
    let mapped_right = require_mapped_relation(mapped, op.right, origin)?;
    let Some(new_left) = try_prune_union_all_branch(
        graph,
        op.left,
        mapped_left,
        kept_positions.as_slice(),
        origin,
    )?
    else {
        return Ok(None);
    };
    let Some(new_right) = try_prune_union_all_branch(
        graph,
        op.right,
        mapped_right,
        kept_positions.as_slice(),
        origin,
    )?
    else {
        return Ok(None);
    };
    let rebuilt = graph.add_relation_detached(Relation {
        kind: RelationKind::SetOperation(SetOperation {
            left: new_left,
            right: new_right,
            kind: op.kind,
            is_all: op.is_all,
            by_name: op.by_name,
            allow_missing_columns: op.allow_missing_columns,
        }),
        schema: Deferred::Ready(RelationSchema::new(kept_attrs)),
        origin,
    })?;
    Ok(Some(rebuilt))
}

fn schema_has_any_demanded_attr(schema: &RelationSchema, required: &[AttributeId]) -> bool {
    let mut i = 0usize;
    while i < schema.attributes.len() {
        if attr_list_contains(required, schema.attributes[i].id) {
            return true;
        }
        i += 1;
    }
    false
}

fn collect_bare_equi_key_attrs(
    graph: &PlanGraph,
    equi_keys: &[sail_plan_core::graph::JoinKeyPair],
    take_right: bool,
) -> Option<Vec<AttributeId>> {
    let mut attrs = Vec::with_capacity(equi_keys.len());
    let mut i = 0usize;
    while i < equi_keys.len() {
        let expr_id = if take_right {
            equi_keys[i].right
        } else {
            equi_keys[i].left
        };
        let expr = graph.expression(expr_id)?;
        let ExpressionKind::Column(ColumnReference::Resolved(attr_id)) = expr.kind else {
            return None;
        };
        attrs.push(attr_id);
        i += 1;
    }
    Some(attrs)
}

fn try_eliminate_unique_side_join(
    graph: &mut PlanGraph,
    join: &sail_plan_core::graph::Join,
    mapped: &[Option<RelationId>],
    required: &[AttributeId],
    origin: Origin,
) -> PlanResult<Option<RelationId>> {
    let Deferred::Ready(ref cond) = join.condition else {
        return Ok(None);
    };
    if cond.filter.is_some() || cond.equi_keys.is_empty() || cond.null_aware {
        return Ok(None);
    }
    let left = require_mapped_relation(mapped, join.left, origin)?;
    let right = require_mapped_relation(mapped, join.right, origin)?;
    let Some(left_schema) = graph.relation_schema(left).cloned() else {
        return Ok(None);
    };
    let Some(right_schema) = graph.relation_schema(right).cloned() else {
        return Ok(None);
    };
    let left_used = schema_has_any_demanded_attr(&left_schema, required);
    let right_used = schema_has_any_demanded_attr(&right_schema, required);

    if left_used && !right_used {
        let right_unique_sets = relation_unique_key_sets(graph, right);
        if !right_unique_sets.is_empty()
            && let Some(right_key_attrs) =
                collect_bare_equi_key_attrs(graph, cond.equi_keys.as_slice(), true)
            && attr_set_covers_unique_key(right_key_attrs.as_slice(), right_unique_sets.as_slice())
        {
            match join.kind {
                JoinKind::LeftOuter => {
                    if !subtree_has_side_effects(graph, right) {
                        return Ok(Some(left));
                    }
                }
                JoinKind::Inner => {
                    let semi = graph.add_relation_detached(Relation {
                        kind: RelationKind::Join(sail_plan_core::graph::Join {
                            left,
                            right,
                            kind: JoinKind::LeftSemi,
                            condition: join.condition.clone(),
                            join_data_type: None,
                            strategy: join.strategy.clone(),
                        }),
                        schema: Deferred::Ready(left_schema),
                        origin,
                    })?;
                    return Ok(Some(semi));
                }
                _ => {}
            }
        }
    } else if right_used && !left_used {
        let left_unique_sets = relation_unique_key_sets(graph, left);
        if !left_unique_sets.is_empty()
            && let Some(left_key_attrs) =
                collect_bare_equi_key_attrs(graph, cond.equi_keys.as_slice(), false)
            && attr_set_covers_unique_key(left_key_attrs.as_slice(), left_unique_sets.as_slice())
        {
            match join.kind {
                JoinKind::RightOuter => {
                    if !subtree_has_side_effects(graph, left) {
                        return Ok(Some(right));
                    }
                }
                JoinKind::Inner => {
                    let semi = graph.add_relation_detached(Relation {
                        kind: RelationKind::Join(sail_plan_core::graph::Join {
                            left,
                            right,
                            kind: JoinKind::RightSemi,
                            condition: join.condition.clone(),
                            join_data_type: None,
                            strategy: join.strategy.clone(),
                        }),
                        schema: Deferred::Ready(right_schema),
                        origin,
                    })?;
                    return Ok(Some(semi));
                }
                _ => {}
            }
        }
    }
    Ok(None)
}

fn sync_passthrough_schema(
    graph: &PlanGraph,
    mut relation: Relation,
    mapped: &[Option<RelationId>],
    origin: Origin,
) -> PlanResult<Relation> {
    let maybe_input = match &relation.kind {
        RelationKind::Filter(f) => Some(f.input),
        RelationKind::Sort(s) => Some(s.input),
        RelationKind::Limit(l) => Some(l.input),
        RelationKind::Sample(s) => Some(s.input),
        RelationKind::Repartition(r) => Some(r.input),
        RelationKind::Distinct(d) => Some(d.input),
        RelationKind::SubqueryAlias(a) => Some(a.input),
        RelationKind::Cooperative(c) => Some(c.input),
        _ => None,
    };
    if let Some(old_input) = maybe_input {
        let mapped_input = require_mapped_relation(mapped, old_input, origin)?;
        if let Deferred::Ready(ref schema) = relation.schema
            && let Some(child_schema) = graph.relation_schema(mapped_input)
            && child_schema.attributes != schema.attributes
        {
            relation.schema = Deferred::Ready(RelationSchema {
                attributes: child_schema.attributes.clone(),
                metadata: schema.metadata.clone(),
            });
        }
        return Ok(relation);
    }
    if let RelationKind::Join(ref join) = relation.kind
        && join.join_data_type.is_none()
        && let Deferred::Ready(ref old_schema) = relation.schema
    {
        let ml = require_mapped_relation(mapped, join.left, origin)?;
        let mr = require_mapped_relation(mapped, join.right, origin)?;
        if let (Some(ls), Some(rs)) = (graph.relation_schema(ml), graph.relation_schema(mr)) {
            let rebuilt = rebuild_join_schema_after_prune(join.kind, ls, rs, old_schema);
            if rebuilt.attributes != old_schema.attributes {
                relation.schema = Deferred::Ready(rebuilt);
            }
        }
    }
    Ok(relation)
}

fn attr_id_in_slice(slice: &[AttributeId], target: AttributeId) -> bool {
    let mut i = 0usize;
    while i < slice.len() {
        if slice[i].0 == target.0 {
            return true;
        }
        i += 1;
    }
    false
}

fn prune_seeded_random_columns(
    schema: &RelationSchema,
    columns: &[sail_plan_core::graph::SeededRandomColumn],
    required: &[AttributeId],
) -> (
    Vec<sail_plan_core::graph::SeededRandomColumn>,
    Vec<Attribute>,
) {
    let appended_count = columns.len();
    let orig_prefix_len = schema.attributes.len().saturating_sub(appended_count);
    let mut kept_columns = Vec::with_capacity(appended_count);
    let mut kept_attrs = Vec::with_capacity(appended_count);
    let mut i = 0usize;
    while i < appended_count {
        let attr_id = schema.attributes[orig_prefix_len + i].id;
        let keep = if required.is_empty() {
            true
        } else {
            attr_id_in_slice(required, attr_id)
        };
        if keep {
            kept_columns.push(columns[i].clone());
            kept_attrs.push(schema.attributes[orig_prefix_len + i].clone());
        }
        i += 1;
    }
    (kept_columns, kept_attrs)
}

fn should_keep_unrequired_project_item(graph: &PlanGraph, item: &SelectItem) -> Option<bool> {
    match item {
        SelectItem::Expression { expression, .. } => {
            if expr_is_volatile(graph, *expression) {
                Some(true)
            } else {
                Some(expr_contains_input_file_metadata(graph, *expression))
            }
        }
        _ => None,
    }
}

fn prune_project_items_by_required(
    graph: &PlanGraph,
    schema: &RelationSchema,
    items: &[SelectItem],
    required: &[AttributeId],
) -> Option<(Vec<SelectItem>, Vec<Attribute>)> {
    let mut new_items = Vec::new();
    let mut new_attrs = Vec::new();
    let mut can_prune = true;
    let mut i = 0usize;
    while can_prune && i < schema.attributes.len() && i < items.len() {
        let attr_id = schema.attributes[i].id;
        let keep = if attr_id_in_slice(required, attr_id) {
            true
        } else {
            match should_keep_unrequired_project_item(graph, &items[i]) {
                Some(k) => k,
                None => {
                    can_prune = false;
                    false
                }
            }
        };
        if keep {
            new_items.push(items[i].clone());
            new_attrs.push(schema.attributes[i].clone());
        }
        i += 1;
    }
    if can_prune && !new_items.is_empty() && new_items.len() < items.len() {
        Some((new_items, new_attrs))
    } else {
        None
    }
}

fn find_old_attr_nullable(old_schema: &RelationSchema, id: AttributeId) -> bool {
    let mut i = 0usize;
    while i < old_schema.attributes.len() {
        if old_schema.attributes[i].id == id {
            return old_schema.attributes[i].field.nullable;
        }
        i += 1;
    }
    false
}

fn append_join_attrs(
    out: &mut Vec<Attribute>,
    attrs: &[Attribute],
    force_nullable: bool,
    old_schema: &RelationSchema,
) {
    let mut i = 0usize;
    while i < attrs.len() {
        let a = &attrs[i];
        let old_nullable = find_old_attr_nullable(old_schema, a.id);
        out.push(Attribute {
            id: a.id,
            field: Field {
                name: a.field.name,
                data_type: a.field.data_type,
                nullable: a.field.nullable || force_nullable || old_nullable,
                metadata: a.field.metadata.clone(),
            },
        });
        i += 1;
    }
}

fn rebuild_join_schema_after_prune(
    kind: JoinKind,
    left_schema: &RelationSchema,
    right_schema: &RelationSchema,
    old_schema: &RelationSchema,
) -> RelationSchema {
    let mut attrs = Vec::new();
    match kind {
        JoinKind::LeftSemi | JoinKind::LeftAnti => {
            append_join_attrs(
                &mut attrs,
                left_schema.attributes.as_slice(),
                false,
                old_schema,
            );
        }
        JoinKind::RightSemi | JoinKind::RightAnti => {
            append_join_attrs(
                &mut attrs,
                right_schema.attributes.as_slice(),
                false,
                old_schema,
            );
        }
        JoinKind::LeftMark => {
            append_join_attrs(
                &mut attrs,
                left_schema.attributes.as_slice(),
                false,
                old_schema,
            );
            if let Some(mark) = old_schema.attributes.last() {
                attrs.push(mark.clone());
            }
        }
        JoinKind::RightMark => {
            append_join_attrs(
                &mut attrs,
                right_schema.attributes.as_slice(),
                false,
                old_schema,
            );
            if let Some(mark) = old_schema.attributes.last() {
                attrs.push(mark.clone());
            }
        }
        _ => {
            let left_null = matches!(kind, JoinKind::RightOuter | JoinKind::FullOuter);
            let right_null = matches!(kind, JoinKind::LeftOuter | JoinKind::FullOuter);
            append_join_attrs(
                &mut attrs,
                left_schema.attributes.as_slice(),
                left_null,
                old_schema,
            );
            append_join_attrs(
                &mut attrs,
                right_schema.attributes.as_slice(),
                right_null,
                old_schema,
            );
        }
    }
    RelationSchema {
        attributes: attrs,
        metadata: old_schema.metadata.clone(),
    }
}

fn count_attribute_occurrences_in_expr(
    graph: &PlanGraph,
    root: ExpressionId,
    inner_schema: &RelationSchema,
    ref_counts: &mut [u32],
) -> PlanResult<bool> {
    let mut stack = vec![root];
    let mut steps = 0usize;
    let limit = graph
        .expressions()
        .len()
        .saturating_mul(4)
        .saturating_add(64);
    while let Some(id) = stack.pop() {
        steps += 1;
        if steps > limit {
            return Ok(false);
        }
        let Some(expr) = graph.expression(id) else {
            return Ok(false);
        };
        match &expr.kind {
            ExpressionKind::Column(ColumnReference::Resolved(attr_id)) => {
                if let Some(pos) = inner_schema.find_position(*attr_id) {
                    let p = pos as usize;
                    if p < ref_counts.len() {
                        ref_counts[p] = ref_counts[p].saturating_add(1);
                    }
                } else {
                    return Ok(false);
                }
            }
            ExpressionKind::ScalarSubquery { .. }
            | ExpressionKind::Exists { .. }
            | ExpressionKind::InSubquery { .. } => {
                return Ok(false);
            }
            _ => {
                expr.push_children(&mut stack);
            }
        }
    }
    Ok(true)
}

fn count_outer_project_refs(
    graph: &PlanGraph,
    outer: &Project,
    inner_schema: &RelationSchema,
) -> PlanResult<Option<Vec<u32>>> {
    let mut ref_counts = vec![0u32; inner_schema.attributes.len()];
    let mut ok = true;
    let mut i = 0usize;
    while ok && i < outer.items.len() {
        if let SelectItem::Expression { expression, .. } = outer.items[i] {
            if expr_contains_lambda(graph, expression)
                || !count_attribute_occurrences_in_expr(
                    graph,
                    expression,
                    inner_schema,
                    ref_counts.as_mut_slice(),
                )?
            {
                ok = false;
            }
        } else {
            ok = false;
        }
        i += 1;
    }
    if ok { Ok(Some(ref_counts)) } else { Ok(None) }
}

fn is_trivial_column_or_literal(graph: &PlanGraph, id: ExpressionId) -> bool {
    let Some(e) = graph.expression(id) else {
        return false;
    };
    matches!(
        e.kind,
        ExpressionKind::Column(_) | ExpressionKind::Literal(_)
    )
}

fn clone_expr_with_field_name(
    graph: &mut PlanGraph,
    expr_id: ExpressionId,
    target_name: SymbolId,
) -> PlanResult<ExpressionId> {
    let Some(expr) = graph.expression(expr_id).cloned() else {
        return Ok(expr_id);
    };
    let Deferred::Ready(field) = expr.field else {
        return Ok(expr_id);
    };
    if field.name == target_name {
        return Ok(expr_id);
    }
    graph.add_expression(Expression {
        kind: expr.kind,
        field: Deferred::Ready(Field {
            name: target_name,
            data_type: field.data_type,
            nullable: field.nullable,
            metadata: field.metadata,
        }),
        properties: expr.properties,
        origin: expr.origin,
    })
}

fn build_merge_subst(
    graph: &mut PlanGraph,
    inner: &Project,
    inner_schema: &RelationSchema,
    ref_counts: &[u32],
) -> PlanResult<Option<Vec<(AttributeId, ExpressionId)>>> {
    let mut subst: Vec<(AttributeId, ExpressionId)> =
        Vec::with_capacity(inner_schema.attributes.len());
    let mut ok = true;
    let mut k = 0usize;
    while ok && k < inner_schema.attributes.len() && k < inner.items.len() {
        if let SelectItem::Expression { expression, .. } = inner.items[k] {
            if expr_contains_lambda(graph, expression) {
                ok = false;
            } else {
                let is_trivial = is_trivial_column_or_literal(graph, expression);
                if !is_trivial {
                    let count = ref_counts[k];
                    if count > 1 || (count == 0 && expr_is_volatile(graph, expression)) {
                        ok = false;
                    }
                }
                if ok {
                    let named_expr = clone_expr_with_field_name(
                        graph,
                        expression,
                        inner_schema.attributes[k].field.name,
                    )?;
                    subst.push((inner_schema.attributes[k].id, named_expr));
                }
            }
        } else {
            ok = false;
        }
        k += 1;
    }
    if ok { Ok(Some(subst)) } else { Ok(None) }
}

fn apply_merge_subst(
    graph: &mut PlanGraph,
    outer: &Project,
    subst: &[(AttributeId, ExpressionId)],
) -> PlanResult<Option<Vec<SelectItem>>> {
    let mut merged = Vec::with_capacity(outer.items.len());
    let mut ok = true;
    let mut i = 0usize;
    while ok && i < outer.items.len() {
        match &outer.items[i] {
            SelectItem::Expression {
                expression,
                alias,
                metadata,
            } => {
                let rewritten = substitute_attribute_expressions(graph, *expression, subst)?;
                merged.push(SelectItem::Expression {
                    expression: rewritten,
                    alias: *alias,
                    metadata: metadata.clone(),
                });
            }
            _ => {
                ok = false;
            }
        }
        i += 1;
    }
    if ok { Ok(Some(merged)) } else { Ok(None) }
}

fn all_u32_zero(counts: &[u32]) -> bool {
    let mut k = 0usize;
    while k < counts.len() {
        if counts[k] != 0 {
            return false;
        }
        k += 1;
    }
    true
}

fn select_item_expression_id(item: &SelectItem) -> Option<ExpressionId> {
    match item {
        SelectItem::Expression { expression, .. } => Some(*expression),
        _ => None,
    }
}

fn count_outer_project_inner_refs(
    graph: &PlanGraph,
    items: &[SelectItem],
    inner_schema: &RelationSchema,
    ref_counts: &mut [u32],
) -> PlanResult<bool> {
    let mut ok = true;
    let mut i = 0usize;
    while ok && i < items.len() {
        let expr_opt = select_item_expression_id(&items[i]);
        match expr_opt {
            Some(expression) => {
                let counted = count_attribute_occurrences_in_expr(
                    graph,
                    expression,
                    inner_schema,
                    ref_counts,
                )?;
                if !counted {
                    ok = false;
                }
            }
            None => {
                ok = false;
            }
        }
        i += 1;
    }
    Ok(ok)
}

fn outer_project_has_no_inner_refs(
    graph: &PlanGraph,
    outer: &Project,
    inner_schema: &RelationSchema,
) -> PlanResult<bool> {
    let mut ref_counts = vec![0u32; inner_schema.attributes.len()];
    if !count_outer_project_inner_refs(
        graph,
        outer.items.as_slice(),
        inner_schema,
        ref_counts.as_mut_slice(),
    )? {
        return Ok(false);
    }
    Ok(all_u32_zero(ref_counts.as_slice()))
}

fn try_merge_consecutive_projects(
    graph: &mut PlanGraph,
    child_id: RelationId,
    outer: &Project,
) -> PlanResult<Option<(RelationId, Vec<SelectItem>)>> {
    let Some(child_rel) = graph.relation(child_id).cloned() else {
        return Ok(None);
    };
    let RelationKind::Project(inner) = child_rel.kind else {
        return Ok(None);
    };
    let Deferred::Ready(inner_schema) = child_rel.schema else {
        return Ok(None);
    };
    if project_has_volatile_expression(graph, &inner)
        || project_contains_input_file_metadata(graph, &inner)
        || project_contains_input_file_metadata(graph, outer)
    {
        return Ok(None);
    }
    if outer_project_has_no_inner_refs(graph, outer, &inner_schema)? {
        return Ok(Some((inner.input, outer.items.clone())));
    }
    let Some(ref_counts) = count_outer_project_refs(graph, outer, &inner_schema)? else {
        return Ok(None);
    };
    let Some(subst) = build_merge_subst(graph, &inner, &inner_schema, ref_counts.as_slice())?
    else {
        return Ok(None);
    };
    let Some(merged) = apply_merge_subst(graph, outer, subst.as_slice())? else {
        return Ok(None);
    };
    Ok(Some((inner.input, merged)))
}

fn compute_demanded_attributes(graph: &PlanGraph) -> PlanResult<Vec<Vec<AttributeId>>> {
    let relation_count = graph.relations().len();
    let reachable = graph.reachable_relations();
    let mut demanded: Vec<Vec<AttributeId>> = vec![Vec::new(); relation_count];

    seed_root_demand(graph, graph.root(), demanded.as_mut_slice());

    let mut i = 0usize;
    while i < relation_count {
        let idx = relation_count - 1 - i;
        if idx < reachable.len() && reachable[idx] {
            propagate_one_relation_demand(graph, idx, demanded.as_mut_slice())?;
        }
        i += 1;
    }
    Ok(demanded)
}

fn seed_relation_all_attrs(graph: &PlanGraph, id: RelationId, demanded: &mut [Vec<AttributeId>]) {
    let idx = id.0 as usize;
    if idx < demanded.len()
        && let Some(schema) = graph.relation_schema(id)
    {
        let mut all = Vec::with_capacity(schema.attributes.len());
        for attr in &schema.attributes {
            all.push(attr.id);
        }
        push_unique_attributes(&mut demanded[idx], all.as_slice());
    }
}

fn seed_root_demand(graph: &PlanGraph, root: PlanRoot, demanded: &mut [Vec<AttributeId>]) {
    let mut current = root;
    let mut visited_commands = vec![false; graph.commands().len()];
    loop {
        match current {
            PlanRoot::Relation(root_id) => {
                seed_relation_all_attrs(graph, root_id, demanded);
                break;
            }
            PlanRoot::Command(command_id) => {
                let cmd_idx = command_id.0 as usize;
                if cmd_idx >= visited_commands.len() || visited_commands[cmd_idx] {
                    break;
                }
                visited_commands[cmd_idx] = true;
                let Some(command) = graph.command(command_id) else {
                    break;
                };
                if let CommandKind::Explain(explain) = &command.kind {
                    current = explain.target;
                } else {
                    let mut inputs = Vec::new();
                    command.push_input_relations(&mut inputs);
                    for input in inputs {
                        seed_relation_all_attrs(graph, input, demanded);
                    }
                    break;
                }
            }
        }
    }
}

fn collect_exprs_demand(
    graph: &PlanGraph,
    exprs: &[ExpressionId],
    target: &mut Vec<AttributeId>,
) -> PlanResult<()> {
    let mut i = 0usize;
    while i < exprs.len() {
        let refs = collect_referenced_attributes(graph, exprs[i])?;
        push_unique_attributes(target, refs.as_slice());
        i += 1;
    }
    Ok(())
}

fn collect_join_equi_keys_demand(
    graph: &PlanGraph,
    keys: &[sail_plan_core::graph::JoinKeyPair],
    target: &mut Vec<AttributeId>,
) -> PlanResult<()> {
    let mut i = 0usize;
    while i < keys.len() {
        let l_refs = collect_referenced_attributes(graph, keys[i].left)?;
        push_unique_attributes(target, l_refs.as_slice());
        let r_refs = collect_referenced_attributes(graph, keys[i].right)?;
        push_unique_attributes(target, r_refs.as_slice());
        i += 1;
    }
    Ok(())
}

fn collect_sort_orders_demand(
    graph: &PlanGraph,
    orders: &[sail_plan_core::graph::SortOrderExpression],
    target: &mut Vec<AttributeId>,
) -> PlanResult<()> {
    let mut i = 0usize;
    while i < orders.len() {
        let refs = collect_referenced_attributes(graph, orders[i].expression)?;
        push_unique_attributes(target, refs.as_slice());
        i += 1;
    }
    Ok(())
}

fn attr_list_contains(list: &[AttributeId], needle: AttributeId) -> bool {
    let mut found = false;
    let mut i = 0usize;
    while !found && i < list.len() {
        if list[i] == needle {
            found = true;
        }
        i += 1;
    }
    found
}

fn is_attr_demanded(
    schema: Option<&RelationSchema>,
    index: usize,
    current: &[AttributeId],
) -> bool {
    if current.is_empty() {
        return true;
    }
    match schema {
        Some(s) if index < s.attributes.len() => {
            let attr_id = s.attributes[index].id;
            attr_list_contains(current, attr_id)
        }
        _ => true,
    }
}

fn collect_project_demand(
    graph: &PlanGraph,
    project: &Project,
    schema: Option<&RelationSchema>,
    current: &[AttributeId],
) -> PlanResult<Vec<AttributeId>> {
    let mut needed = Vec::new();
    let mut i = 0usize;
    while i < project.items.len() {
        let item_demanded = is_attr_demanded(schema, i, current);
        if let SelectItem::Expression { expression, .. } = project.items[i]
            && (item_demanded
                || !is_pure_total_expression(graph, expression)
                || expr_contains_input_file_metadata(graph, expression))
        {
            let refs = collect_referenced_attributes(graph, expression)?;
            push_unique_attributes(&mut needed, refs.as_slice());
        }
        i += 1;
    }
    Ok(needed)
}

fn is_demanded_id(current: &[AttributeId], attr_id: AttributeId) -> bool {
    if current.is_empty() {
        return true;
    }
    attr_list_contains(current, attr_id)
}

fn collect_demanded_schema_attrs(
    schema: &RelationSchema,
    current: &[AttributeId],
    target: &mut Vec<AttributeId>,
) {
    let mut c = 0usize;
    while c < schema.attributes.len() {
        let attr_id = schema.attributes[c].id;
        let demanded = is_demanded_id(current, attr_id);
        let already = attr_list_contains(target.as_slice(), attr_id);
        if demanded & !already {
            target.push(attr_id);
        }
        c += 1;
    }
}

fn collect_window_demand(
    graph: &PlanGraph,
    window: &WindowRelation,
    schema: Option<&RelationSchema>,
    current: &[AttributeId],
) -> PlanResult<Vec<AttributeId>> {
    let mut child_len = 0usize;
    let mut needed = Vec::new();
    if let Some(child_schema) = graph.relation_schema(window.input) {
        child_len = child_schema.attributes.len();
        collect_demanded_schema_attrs(child_schema, current, &mut needed);
    }
    let mut i = 0usize;
    while i < window.items.len() {
        let item_demanded = is_attr_demanded(schema, child_len + i, current);
        let expr = window.items[i].expression;
        if item_demanded {
            let refs = collect_referenced_attributes(graph, expr)?;
            push_unique_attributes(&mut needed, refs.as_slice());
        }
        i += 1;
    }
    Ok(needed)
}

fn propagate_one_relation_demand(
    graph: &PlanGraph,
    rel_idx: usize,
    demanded: &mut [Vec<AttributeId>],
) -> PlanResult<()> {
    let rel_id = RelationId(rel_idx as u32);
    let Some(relation) = graph.relation(rel_id) else {
        return Ok(());
    };
    let current = demanded[rel_idx].clone();
    match &relation.kind {
        RelationKind::Project(project) => {
            let input_idx = project.input.0 as usize;
            let needed = collect_project_demand(
                graph,
                project,
                relation.schema.as_ready(),
                current.as_slice(),
            )?;
            if input_idx < demanded.len() {
                push_unique_attributes(&mut demanded[input_idx], needed.as_slice());
            }
        }
        RelationKind::Filter(filter) => {
            let input_idx = filter.input.0 as usize;
            let refs = collect_referenced_attributes(graph, filter.predicate)?;
            if input_idx < demanded.len() {
                push_unique_attributes(&mut demanded[input_idx], current.as_slice());
                push_unique_attributes(&mut demanded[input_idx], refs.as_slice());
            }
        }
        RelationKind::Window(window) => {
            let input_idx = window.input.0 as usize;
            let needed = collect_window_demand(
                graph,
                window,
                relation.schema.as_ready(),
                current.as_slice(),
            )?;
            if input_idx < demanded.len() {
                push_unique_attributes(&mut demanded[input_idx], needed.as_slice());
            }
        }
        RelationKind::Sort(sort) => {
            let input_idx = sort.input.0 as usize;
            if input_idx < demanded.len() {
                push_unique_attributes(&mut demanded[input_idx], current.as_slice());
                collect_sort_orders_demand(graph, sort.order.as_slice(), &mut demanded[input_idx])?;
            }
        }
        RelationKind::Limit(limit) => {
            let input_idx = limit.input.0 as usize;
            if input_idx < demanded.len() {
                push_unique_attributes(&mut demanded[input_idx], current.as_slice());
            }
        }
        RelationKind::Sample(sample) => {
            let input_idx = sample.input.0 as usize;
            if input_idx < demanded.len() {
                push_unique_attributes(&mut demanded[input_idx], current.as_slice());
            }
        }
        RelationKind::Repartition(rep) => {
            let input_idx = rep.input.0 as usize;
            if input_idx < demanded.len() {
                push_unique_attributes(&mut demanded[input_idx], current.as_slice());
                match &rep.kind {
                    sail_plan_core::graph::RepartitionKind::Hash(exprs) => {
                        collect_exprs_demand(graph, exprs.as_slice(), &mut demanded[input_idx])?;
                    }
                    sail_plan_core::graph::RepartitionKind::Range { order } => {
                        collect_sort_orders_demand(
                            graph,
                            order.as_slice(),
                            &mut demanded[input_idx],
                        )?;
                    }
                    _ => {}
                }
            }
        }
        RelationKind::Aggregate(agg) => {
            let input_idx = agg.input.0 as usize;
            if input_idx < demanded.len() {
                collect_exprs_demand(graph, agg.grouping.as_slice(), &mut demanded[input_idx])?;
                collect_exprs_demand(graph, agg.aggregates.as_slice(), &mut demanded[input_idx])?;
            }
        }
        RelationKind::SeededRandom(node) => {
            let input_idx = node.input.0 as usize;
            if input_idx < demanded.len()
                && let Some(child_schema) = graph.relation_schema(node.input)
            {
                collect_demanded_schema_attrs(
                    child_schema,
                    current.as_slice(),
                    &mut demanded[input_idx],
                );
                if let Some(rel_schema) = graph.relation_schema(rel_id) {
                    let appended = node.columns.len();
                    let prefix_len = rel_schema.attributes.len().saturating_sub(appended);
                    let mut i = 0usize;
                    while i < appended {
                        let attr_id = rel_schema.attributes[prefix_len + i].id;
                        if current.is_empty() || current.contains(&attr_id) {
                            let refs =
                                collect_referenced_attributes(graph, node.columns[i].expression)?;
                            push_unique_attributes(&mut demanded[input_idx], refs.as_slice());
                        }
                        i += 1;
                    }
                }
            }
        }
        RelationKind::SetOperation(op)
            if matches!(op.kind, SetOpKind::Union) && op.is_all && !op.by_name =>
        {
            if let Some(rel_schema) = relation.schema.as_ready()
                && !current.is_empty()
                && let Some(left_schema) = graph.relation_schema(op.left)
                && let Some(right_schema) = graph.relation_schema(op.right)
                && left_schema.attributes.len() == rel_schema.attributes.len()
                && right_schema.attributes.len() == rel_schema.attributes.len()
            {
                let mut left_needed = Vec::new();
                let mut right_needed = Vec::new();
                let mut p = 0usize;
                while p < rel_schema.attributes.len() {
                    if attr_list_contains(current.as_slice(), rel_schema.attributes[p].id) {
                        left_needed.push(left_schema.attributes[p].id);
                        right_needed.push(right_schema.attributes[p].id);
                    }
                    p += 1;
                }
                if !left_needed.is_empty() {
                    let left_idx = op.left.0 as usize;
                    if left_idx < demanded.len() {
                        push_unique_attributes(&mut demanded[left_idx], left_needed.as_slice());
                    }
                    let right_idx = op.right.0 as usize;
                    if right_idx < demanded.len() {
                        push_unique_attributes(&mut demanded[right_idx], right_needed.as_slice());
                    }
                } else {
                    seed_relation_all_attrs(graph, op.left, demanded);
                    seed_relation_all_attrs(graph, op.right, demanded);
                }
            } else {
                seed_relation_all_attrs(graph, op.left, demanded);
                seed_relation_all_attrs(graph, op.right, demanded);
            }
        }
        RelationKind::Join(join) if join.join_data_type.is_none() => {
            let mut join_needed = current;
            if let Deferred::Ready(ref cond) = join.condition {
                collect_join_equi_keys_demand(graph, cond.equi_keys.as_slice(), &mut join_needed)?;
                if let Some(f) = cond.filter {
                    let f_refs = collect_referenced_attributes(graph, f)?;
                    push_unique_attributes(&mut join_needed, f_refs.as_slice());
                }
            }
            let left_idx = join.left.0 as usize;
            if left_idx < demanded.len()
                && let Some(left_schema) = graph.relation_schema(join.left)
            {
                collect_demanded_schema_attrs(
                    left_schema,
                    join_needed.as_slice(),
                    &mut demanded[left_idx],
                );
            }
            let right_idx = join.right.0 as usize;
            if right_idx < demanded.len()
                && let Some(right_schema) = graph.relation_schema(join.right)
            {
                collect_demanded_schema_attrs(
                    right_schema,
                    join_needed.as_slice(),
                    &mut demanded[right_idx],
                );
            }
        }
        _ => {
            let mut inputs = Vec::new();
            relation.kind.push_inputs(&mut inputs);
            let mut k = 0usize;
            while k < inputs.len() {
                seed_relation_all_attrs(graph, inputs[k], demanded);
                k += 1;
            }
        }
    }
    Ok(())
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
