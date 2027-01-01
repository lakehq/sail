// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::{
    Aggregate, Attribute, AttributeId, ColumnReference, CteId, Deferred, Distinct, Expression,
    ExpressionId, ExpressionKind, ExpressionProperties, Filter, Generate, Join, JoinCondition,
    JoinKeyPair, JoinKind, LateralJoin, Limit, LocalLimit, MonotonicId, Origin, PlanGraph,
    PlanRoot, Project, Relation, RelationId, RelationKind, RelationSchema, Repartition,
    RepartitionKind, Sample, SchemaPivot, SeededRandom, SeededRandomColumn, SelectItem,
    SetOperation, SharedCteRef, Sort, SortOrderExpression, SparkPartitionId, SubqueryAlias, Tail,
    Values, WindowItem, WindowRelation, expressions_equal_bound,
};
use sail_plan_core::rewrite::{
    RelationRewriter, collect_referenced_attributes, push_unique_attributes,
    require_mapped_relation, rewrite_relations,
};
use sail_plan_core::rule::TrackedRule;
use sail_plan_macro::rule;

use crate::logical::helpers::{
    expr_contains_input_file_metadata, expr_is_volatile, is_aggregate_order_irrelevant,
    remap_relation_children, substitute_attributes,
};

/// Moves pure deterministic computed expressions out of a `SharedCteRef` body top `Project` into
/// a wrapper `Project` at every reference site (faithful port of Sail `project_in_references`).
///
/// This allows `OptimizeProjections` to drop unread (and potentially fallible) columns per
/// reference and allows `PushDownFilter` / `PushDownLimit` to filter rows before evaluating
/// fallible expressions in each reference.
#[rule(
    method = run,
    requires(Desugared, ColumnsResolved, FunctionsResolved, WellTyped),
    ensures(Desugared, ColumnsResolved, FunctionsResolved, WellTyped),
    preserves(Decorrelated, EffectsPlanned, DomainsConsistent),
)]
pub struct SplitSharedCteProjections;

impl SplitSharedCteProjections {
    fn run(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        let (graph, _) = self.run_tracked(graph)?;
        Ok(graph)
    }

    fn run_tracked(&self, graph: PlanGraph) -> PlanResult<(PlanGraph, bool)> {
        let plans = analyze_splittable_ctes(&graph)?;
        if plans.is_empty() {
            return Ok((graph, false));
        }
        let mut rewriter = SplitSharedCteRewriter {
            plans,
            changed: false,
        };
        let graph = rewrite_relations(graph, &mut rewriter)?;
        Ok((graph, rewriter.changed))
    }
}

impl TrackedRule for SplitSharedCteProjections {
    fn apply_tracked(&self, graph: PlanGraph) -> PlanResult<(PlanGraph, bool)> {
        self.run_tracked(graph)
    }
}

#[derive(Clone)]
struct SplitCtePlan {
    cte_id: CteId,
    trimmed_items: Vec<SelectItem>,
    trimmed_attrs: Vec<Attribute>,
    orig_items: Vec<(SelectItem, bool)>,
    kept_slot_for_orig: Vec<Option<usize>>,
    trimmed_passthrough_attr: Vec<Option<AttributeId>>,
    body_input: RelationId,
    body_origin: Origin,
    built_trimmed_body: Option<RelationId>,
}

fn analyze_splittable_ctes(graph: &PlanGraph) -> PlanResult<Vec<SplitCtePlan>> {
    let mut seen_ids: Vec<CteId> = Vec::new();
    let mut plans: Vec<SplitCtePlan> = Vec::new();
    let count = graph.relations().len();
    let mut idx = 0usize;
    while idx < count {
        let rel_id = RelationId(idx as u32);
        if let Some(rel) = graph.relation(rel_id)
            && let RelationKind::SharedCteRef(cte) = &rel.kind
            && !seen_ids.contains(&cte.id)
        {
            seen_ids.push(cte.id);
            if let Some(plan) = try_plan_cte_split(graph, cte.id, cte.body)? {
                plans.push(plan);
            }
        }
        idx += 1;
    }
    Ok(plans)
}

fn is_movable_select_item(graph: &PlanGraph, item: &SelectItem) -> bool {
    let SelectItem::Expression {
        expression,
        metadata,
        ..
    } = item
    else {
        return false;
    };
    if metadata.is_some() {
        return false;
    }
    is_movable_cte_projection_expr(graph, *expression)
}

fn compute_movable_flags(graph: &PlanGraph, items: &[SelectItem]) -> (Vec<bool>, bool) {
    let mut moved_flags = Vec::with_capacity(items.len());
    let mut any_moved = false;
    let mut i = 0usize;
    while i < items.len() {
        let movable = is_movable_select_item(graph, &items[i]);
        any_moved |= movable;
        moved_flags.push(movable);
        i += 1;
    }
    (moved_flags, any_moved)
}

type PartitionedCteItems = (
    Vec<SelectItem>,
    Vec<Attribute>,
    Vec<Option<AttributeId>>,
    Vec<Option<usize>>,
    Vec<AttributeId>,
);

fn partition_cte_project_items(
    graph: &PlanGraph,
    items: &[SelectItem],
    body_schema: &RelationSchema,
    moved_flags: &[bool],
) -> PlanResult<PartitionedCteItems> {
    let mut trimmed_items: Vec<SelectItem> = Vec::new();
    let mut trimmed_attrs: Vec<Attribute> = Vec::new();
    let mut trimmed_passthrough_attr: Vec<Option<AttributeId>> = Vec::new();
    let mut kept_slot_for_orig: Vec<Option<usize>> = vec![None; items.len()];
    let mut extra_input_attrs: Vec<AttributeId> = Vec::new();
    let mut j = 0usize;
    while j < items.len() {
        if moved_flags[j] {
            if let SelectItem::Expression { expression, .. } = &items[j] {
                let refs = collect_referenced_attributes(graph, *expression)?;
                push_unique_attributes(&mut extra_input_attrs, refs.as_slice());
            }
        } else {
            let slot = trimmed_items.len();
            kept_slot_for_orig[j] = Some(slot);
            let passthrough = match &items[j] {
                SelectItem::Expression { expression, .. } => direct_column_attr(graph, *expression),
                _ => None,
            };
            trimmed_items.push(items[j].clone());
            trimmed_attrs.push(body_schema.attributes[j].clone());
            trimmed_passthrough_attr.push(passthrough);
        }
        j += 1;
    }
    Ok((
        trimmed_items,
        trimmed_attrs,
        trimmed_passthrough_attr,
        kept_slot_for_orig,
        extra_input_attrs,
    ))
}

fn append_extra_cte_input_attrs(
    input_schema: &RelationSchema,
    extra_input_attrs: &[AttributeId],
    trimmed_items: &mut Vec<SelectItem>,
    trimmed_attrs: &mut Vec<Attribute>,
    trimmed_passthrough_attr: &mut Vec<Option<AttributeId>>,
) -> bool {
    let mut k = 0usize;
    while k < extra_input_attrs.len() {
        let attr_id = extra_input_attrs[k];
        if !trimmed_passthrough_attr.contains(&Some(attr_id)) {
            let Some(src_attr) = input_schema.find_attribute(attr_id).cloned() else {
                return false;
            };
            trimmed_attrs.push(src_attr.clone());
            trimmed_passthrough_attr.push(Some(attr_id));
            trimmed_items.push(SelectItem::Expression {
                expression: ExpressionId(0),
                alias: Some(src_attr.field.name),
                metadata: None,
            });
        }
        k += 1;
    }
    true
}

fn build_orig_items_with_flags(
    items: &[SelectItem],
    moved_flags: &[bool],
) -> Vec<(SelectItem, bool)> {
    let mut orig_items = Vec::with_capacity(items.len());
    let mut m = 0usize;
    while m < items.len() {
        orig_items.push((items[m].clone(), moved_flags[m]));
        m += 1;
    }
    orig_items
}

fn try_plan_cte_split(
    graph: &PlanGraph,
    cte_id: CteId,
    body_id: RelationId,
) -> PlanResult<Option<SplitCtePlan>> {
    let mut cur_id = body_id;
    let mut steps = 0usize;
    while steps < 16 {
        steps += 1;
        let Some(rel) = graph.relation(cur_id) else {
            return Ok(None);
        };
        if let RelationKind::SubqueryAlias(alias) = &rel.kind {
            cur_id = alias.input;
        } else {
            break;
        }
    }
    let Some(body_rel) = graph.relation(cur_id) else {
        return Ok(None);
    };
    let RelationKind::Project(proj) = &body_rel.kind else {
        return Ok(None);
    };
    let Deferred::Ready(ref body_schema) = body_rel.schema else {
        return Ok(None);
    };
    let Some(input_schema) = graph.relation_schema(proj.input) else {
        return Ok(None);
    };
    if proj.items.len() != body_schema.attributes.len() {
        return Ok(None);
    }

    let (moved_flags, any_moved) = compute_movable_flags(graph, proj.items.as_slice());
    if !any_moved {
        return Ok(None);
    }

    let (
        mut trimmed_items,
        mut trimmed_attrs,
        mut trimmed_passthrough_attr,
        kept_slot_for_orig,
        extra_input_attrs,
    ) = partition_cte_project_items(
        graph,
        proj.items.as_slice(),
        body_schema,
        moved_flags.as_slice(),
    )?;

    if !append_extra_cte_input_attrs(
        input_schema,
        extra_input_attrs.as_slice(),
        &mut trimmed_items,
        &mut trimmed_attrs,
        &mut trimmed_passthrough_attr,
    ) {
        return Ok(None);
    }

    let orig_items = build_orig_items_with_flags(proj.items.as_slice(), moved_flags.as_slice());

    Ok(Some(SplitCtePlan {
        cte_id,
        trimmed_items,
        trimmed_attrs,
        orig_items,
        kept_slot_for_orig,
        trimmed_passthrough_attr,
        body_input: proj.input,
        body_origin: body_rel.origin,
        built_trimmed_body: None,
    }))
}

fn direct_column_attr(graph: &PlanGraph, expr_id: ExpressionId) -> Option<AttributeId> {
    let expr = graph.expression(expr_id)?;
    match &expr.kind {
        ExpressionKind::Column(ColumnReference::Resolved(attr_id)) => Some(*attr_id),
        _ => None,
    }
}

fn is_disallowed_cte_call(graph: &PlanGraph, call: &sail_plan_core::graph::FunctionCall) -> bool {
    let Deferred::Ready(fn_id) = call.function else {
        return false;
    };
    let Some(def) = graph.resources().function(fn_id) else {
        return false;
    };
    let prim_sym = def.primitive.name;
    let Some(prim) = graph.symbols().get(prim_sym) else {
        return false;
    };
    matches!(
        prim,
        "spark.scalar.input_file_name"
            | "spark.scalar.input_file_block_start"
            | "spark.scalar.input_file_block_length"
            | "spark.scalar.monotonically_increasing_id"
            | "spark.scalar.spark_partition_id"
    )
}

fn is_movable_cte_projection_expr(graph: &PlanGraph, root: ExpressionId) -> bool {
    let Some(root_expr) = graph.expression(root) else {
        return false;
    };
    if matches!(root_expr.kind, ExpressionKind::Column(_)) {
        return false;
    }
    let mut stack = vec![root];
    let mut ok = true;
    while ok && !stack.is_empty() {
        let Some(id) = stack.pop() else {
            break;
        };
        let Some(expr) = graph.expression(id) else {
            ok = false;
            continue;
        };
        if let Deferred::Ready(props) = expr.properties
            && props.volatile
        {
            ok = false;
            continue;
        }
        match &expr.kind {
            ExpressionKind::ScalarSubquery { .. }
            | ExpressionKind::Exists { .. }
            | ExpressionKind::InSubquery { .. }
            | ExpressionKind::Window(_)
            | ExpressionKind::GroupingSet(_)
            | ExpressionKind::Column(ColumnReference::Unresolved(_)) => {
                ok = false;
            }
            ExpressionKind::FunctionCall(call) => {
                if is_disallowed_cte_call(graph, call) {
                    ok = false;
                } else {
                    expr.push_children(&mut stack);
                }
            }
            _ => expr.push_children(&mut stack),
        }
    }
    ok
}

struct SplitSharedCteRewriter {
    plans: Vec<SplitCtePlan>,
    changed: bool,
}

impl SplitSharedCteRewriter {
    fn find_plan_index(&self, cte_id: CteId) -> Option<usize> {
        let mut i = 0usize;
        while i < self.plans.len() {
            if self.plans[i].cte_id == cte_id {
                return Some(i);
            }
            i += 1;
        }
        None
    }
}

fn build_trimmed_cte_body_items(
    graph: &mut PlanGraph,
    plan: &SplitCtePlan,
) -> PlanResult<(Vec<SelectItem>, Vec<Attribute>)> {
    let body_origin = plan.body_origin;
    let mut items = Vec::with_capacity(plan.trimmed_items.len());
    let mut attrs = Vec::with_capacity(plan.trimmed_attrs.len());
    let mut i = 0usize;
    while i < plan.trimmed_items.len() {
        let attr = plan.trimmed_attrs[i].clone();
        let item = match plan.trimmed_passthrough_attr[i] {
            Some(src_attr_id) => {
                let col_expr = graph.add_expression(Expression {
                    kind: ExpressionKind::Column(ColumnReference::Resolved(src_attr_id)),
                    field: Deferred::Ready(attr.field.clone()),
                    properties: Deferred::Ready(ExpressionProperties::pure_total()),
                    origin: body_origin,
                })?;
                SelectItem::Expression {
                    expression: col_expr,
                    alias: Some(attr.field.name),
                    metadata: None,
                }
            }
            None => plan.trimmed_items[i].clone(),
        };
        items.push(item);
        attrs.push(attr);
        i += 1;
    }
    Ok((items, attrs))
}

fn allocate_cte_ref_attrs(
    graph: &mut PlanGraph,
    trimmed_attrs: &[Attribute],
) -> PlanResult<Vec<Attribute>> {
    let mut ref_attrs = Vec::with_capacity(trimmed_attrs.len());
    let mut i = 0usize;
    while i < trimmed_attrs.len() {
        let fresh_id = graph.allocate_attribute_id()?;
        ref_attrs.push(Attribute {
            id: fresh_id,
            field: trimmed_attrs[i].field.clone(),
        });
        i += 1;
    }
    Ok(ref_attrs)
}

fn build_cte_attr_remap(
    trimmed_passthrough_attr: &[Option<AttributeId>],
    ref_attrs: &[Attribute],
) -> Vec<(AttributeId, AttributeId)> {
    let mut attr_remap = Vec::new();
    let mut s = 0usize;
    while s < trimmed_passthrough_attr.len() && s < ref_attrs.len() {
        if let Some(src_attr) = &trimmed_passthrough_attr[s] {
            attr_remap.push((*src_attr, ref_attrs[s].id));
        }
        s += 1;
    }
    attr_remap
}

fn build_cte_wrapper_items(
    graph: &mut PlanGraph,
    plan: &SplitCtePlan,
    ref_attrs: &[Attribute],
    attr_remap: &[(AttributeId, AttributeId)],
    orig_ref_schema: &RelationSchema,
    origin: Origin,
) -> PlanResult<Vec<SelectItem>> {
    let orig_len = plan.orig_items.len();
    let mut wrapper_items = Vec::with_capacity(orig_len);
    let mut k = 0usize;
    while k < orig_len {
        let (orig_item, moved) = plan.orig_items[k].clone();
        if moved {
            match orig_item {
                SelectItem::Expression {
                    expression,
                    alias,
                    metadata,
                } => {
                    let remapped_expr = substitute_attributes(graph, expression, attr_remap)?;
                    wrapper_items.push(SelectItem::Expression {
                        expression: remapped_expr,
                        alias,
                        metadata,
                    });
                }
                other => {
                    wrapper_items.push(other);
                }
            }
        } else if let Some(slot) = plan.kept_slot_for_orig[k] {
            let ref_attr = &ref_attrs[slot];
            let col_expr = graph.add_expression(Expression {
                kind: ExpressionKind::Column(ColumnReference::Resolved(ref_attr.id)),
                field: Deferred::Ready(ref_attr.field.clone()),
                properties: Deferred::Ready(ExpressionProperties::pure_total()),
                origin,
            })?;
            wrapper_items.push(SelectItem::Expression {
                expression: col_expr,
                alias: Some(orig_ref_schema.attributes[k].field.name),
                metadata: None,
            });
        }
        k += 1;
    }
    Ok(wrapper_items)
}

impl RelationRewriter for SplitSharedCteRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation: Relation,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let origin = relation.origin;
        if let RelationKind::SharedCteRef(cte) = &relation.kind
            && let Some(plan_idx) = self.find_plan_index(cte.id)
        {
            let cte_id = cte.id;
            let cte_name = cte.name;
            let Deferred::Ready(orig_ref_schema) = relation.schema.clone() else {
                return remap_relation_children(graph, id, relation, mapped);
            };
            let trimmed_body = match self.plans[plan_idx].built_trimmed_body {
                Some(b) => b,
                None => {
                    let mapped_body_input =
                        require_mapped_relation(mapped, self.plans[plan_idx].body_input, origin)?;
                    let body_origin = self.plans[plan_idx].body_origin;
                    let (items, attrs) =
                        build_trimmed_cte_body_items(graph, &self.plans[plan_idx])?;
                    let built = graph.add_relation_detached(Relation {
                        kind: RelationKind::Project(Project {
                            input: mapped_body_input,
                            items,
                        }),
                        schema: Deferred::Ready(RelationSchema::new(attrs)),
                        origin: body_origin,
                    })?;
                    self.plans[plan_idx].built_trimmed_body = Some(built);
                    built
                }
            };

            let ref_attrs =
                allocate_cte_ref_attrs(graph, self.plans[plan_idx].trimmed_attrs.as_slice())?;
            let new_ref = graph.add_relation_detached(Relation {
                kind: RelationKind::SharedCteRef(SharedCteRef {
                    id: cte_id,
                    name: cte_name,
                    body: trimmed_body,
                    renewed: false,
                    nested: cte.nested,
                    from_view: cte.from_view,
                }),
                schema: Deferred::Ready(RelationSchema::new(ref_attrs.clone())),
                origin,
            })?;

            let attr_remap = build_cte_attr_remap(
                self.plans[plan_idx].trimmed_passthrough_attr.as_slice(),
                ref_attrs.as_slice(),
            );
            let wrapper_items = build_cte_wrapper_items(
                graph,
                &self.plans[plan_idx],
                ref_attrs.as_slice(),
                attr_remap.as_slice(),
                &orig_ref_schema,
                origin,
            )?;
            self.changed = true;
            return graph.add_relation_detached(Relation {
                kind: RelationKind::Project(Project {
                    input: new_ref,
                    items: wrapper_items,
                }),
                schema: Deferred::Ready(orig_ref_schema),
                origin,
            });
        }

        remap_relation_children(graph, id, relation, mapped)
    }
}

/// Decides which `SharedCteRef` sites should remain shared and which should be inlined (for
/// example single-use, trivial/non-blocking, view-scoped, limited, differently filtered,
/// sorted-without-limit, ordered-consumer, distinct-over-join, empty, or memory-constrained
/// deterministic CTEs), and pushes identical reference filters into shared CTE bodies.
#[rule(
    method = run,
    requires(Desugared, ColumnsResolved, FunctionsResolved, WellTyped, Decorrelated),
    ensures(Desugared, ColumnsResolved, FunctionsResolved, WellTyped, Decorrelated),
    preserves(EffectsPlanned, DomainsConsistent),
)]
pub struct OptimizeSharedCtes;

impl OptimizeSharedCtes {
    fn run(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        let (graph, _) = self.run_tracked(graph)?;
        Ok(graph)
    }

    fn run_tracked(&self, mut graph: PlanGraph) -> PlanResult<(PlanGraph, bool)> {
        let sites = collect_shared_cte_sites(&graph);
        if sites.is_empty() {
            return Ok((graph, false));
        }
        let decisions = compute_cte_site_decisions(&mut graph, sites.as_slice())?;
        if decisions.inline_refs.is_empty() && decisions.pushed_body_filters.is_empty() {
            return Ok((graph, false));
        }
        let mut rewriter = OptimizeSharedCtesRewriter {
            inline_refs: decisions.inline_refs,
            pushed_body_filters: decisions.pushed_body_filters,
            bypass_filters: decisions.bypass_filters,
            built_filtered_bodies: Vec::new(),
            changed: false,
        };
        let graph = rewrite_relations(graph, &mut rewriter)?;
        Ok((graph, rewriter.changed))
    }
}

impl TrackedRule for OptimizeSharedCtes {
    fn apply_tracked(&self, graph: PlanGraph) -> PlanResult<(PlanGraph, bool)> {
        self.run_tracked(graph)
    }
}

#[derive(Clone, Copy)]
struct CteConsumerContext {
    partial: bool,
    distinct: bool,
    ordered: bool,
    streamed: bool,
    direct_filter: Option<(RelationId, ExpressionId)>,
}

impl CteConsumerContext {
    fn default_ctx() -> Self {
        Self {
            partial: false,
            distinct: false,
            ordered: false,
            streamed: true,
            direct_filter: None,
        }
    }
}

#[derive(Clone, Copy)]
struct SharedCteSite {
    ref_rel_id: RelationId,
    cte_id: CteId,
    body: RelationId,
    nested: bool,
    from_view: bool,
    ctx: CteConsumerContext,
}

fn find_direct_cte_ref_below_filter(graph: &PlanGraph, start: RelationId) -> Option<RelationId> {
    let mut cur = start;
    let mut steps = 0usize;
    while steps < 16 {
        steps += 1;
        let rel = graph.relation(cur)?;
        match &rel.kind {
            RelationKind::SharedCteRef(_) => return Some(cur),
            RelationKind::SubqueryAlias(a) => cur = a.input,
            RelationKind::Project(p) if project_is_column_passthrough(graph, p) => cur = p.input,
            _ => return None,
        }
    }
    None
}

fn project_is_column_passthrough(graph: &PlanGraph, project: &Project) -> bool {
    let mut i = 0usize;
    while i < project.items.len() {
        let SelectItem::Expression { expression, .. } = &project.items[i] else {
            return false;
        };
        if direct_column_attr(graph, *expression).is_none() {
            return false;
        }
        i += 1;
    }
    true
}

fn push_root_relations_for_cte_scan(
    graph: &PlanGraph,
    stack: &mut Vec<(RelationId, CteConsumerContext)>,
) {
    let root_ctx = CteConsumerContext {
        partial: false,
        distinct: false,
        ordered: true,
        streamed: true,
        direct_filter: None,
    };
    match graph.root() {
        PlanRoot::Relation(rel_id) => stack.push((rel_id, root_ctx)),
        PlanRoot::Command(cmd_id) => {
            if let Some(cmd) = graph.command(cmd_id) {
                let mut rels = Vec::new();
                cmd.push_input_relations(&mut rels);
                let mut i = 0usize;
                while i < rels.len() {
                    stack.push((rels[i], root_ctx));
                    i += 1;
                }
            }
        }
    }
}

fn cte_id_slice_contains(ids: &[CteId], target: CteId) -> bool {
    let mut i = 0usize;
    while i < ids.len() {
        if ids[i].0 == target.0 {
            return true;
        }
        i += 1;
    }
    false
}

fn rel_id_slice_contains(ids: &[RelationId], target: RelationId) -> bool {
    let mut i = 0usize;
    while i < ids.len() {
        if ids[i].0 == target.0 {
            return true;
        }
        i += 1;
    }
    false
}

fn agg_consumer_ctx(
    graph: &PlanGraph,
    agg: &sail_plan_core::graph::Aggregate,
) -> CteConsumerContext {
    let is_distinct_only = !agg.grouping.is_empty() && agg.aggregates.is_empty();
    let is_order_sensitive = !is_aggregate_order_irrelevant(graph, agg);
    CteConsumerContext {
        partial: false,
        distinct: is_distinct_only,
        ordered: is_order_sensitive,
        streamed: true,
        direct_filter: None,
    }
}

fn step_collect_shared_cte_site(
    graph: &PlanGraph,
    rel_id: RelationId,
    ctx: CteConsumerContext,
    stack: &mut Vec<(RelationId, CteConsumerContext)>,
    sites: &mut Vec<SharedCteSite>,
    visited_bodies: &mut Vec<CteId>,
) {
    let Some(rel) = graph.relation(rel_id) else {
        return;
    };
    match &rel.kind {
        RelationKind::SharedCteRef(cte) => {
            sites.push(SharedCteSite {
                ref_rel_id: rel_id,
                cte_id: cte.id,
                body: cte.body,
                nested: cte.nested,
                from_view: cte.from_view,
                ctx,
            });
            if !cte_id_slice_contains(visited_bodies.as_slice(), cte.id) {
                visited_bodies.push(cte.id);
                stack.push((cte.body, CteConsumerContext::default_ctx()));
            }
        }
        RelationKind::Filter(filter) => {
            let direct_filter = if ctx.direct_filter.is_none()
                && find_direct_cte_ref_below_filter(graph, filter.input).is_some()
            {
                Some((rel_id, filter.predicate))
            } else {
                ctx.direct_filter
            };
            stack.push((
                filter.input,
                CteConsumerContext {
                    partial: ctx.partial,
                    distinct: ctx.distinct,
                    ordered: ctx.ordered,
                    streamed: ctx.streamed,
                    direct_filter,
                },
            ));
        }
        RelationKind::Project(project) => {
            let keep_filter = project_is_column_passthrough(graph, project);
            stack.push((
                project.input,
                CteConsumerContext {
                    partial: ctx.partial,
                    distinct: ctx.distinct,
                    ordered: ctx.ordered,
                    streamed: ctx.streamed,
                    direct_filter: if keep_filter { ctx.direct_filter } else { None },
                },
            ));
        }
        RelationKind::SubqueryAlias(alias) => {
            stack.push((alias.input, ctx));
        }
        RelationKind::Limit(limit_node) => {
            stack.push((
                limit_node.input,
                CteConsumerContext {
                    partial: true,
                    distinct: false,
                    ordered: ctx.ordered,
                    streamed: true,
                    direct_filter: None,
                },
            ));
        }
        RelationKind::LocalLimit(limit_node) => {
            stack.push((
                limit_node.input,
                CteConsumerContext {
                    partial: true,
                    distinct: false,
                    ordered: ctx.ordered,
                    streamed: true,
                    direct_filter: None,
                },
            ));
        }
        RelationKind::Sort(sort) => {
            let has_fetch = sort.fetch.is_some();
            stack.push((
                sort.input,
                CteConsumerContext {
                    partial: if has_fetch { true } else { ctx.partial },
                    distinct: if has_fetch { false } else { ctx.distinct },
                    ordered: false,
                    streamed: true,
                    direct_filter: None,
                },
            ));
        }
        RelationKind::Aggregate(agg) => {
            stack.push((agg.input, agg_consumer_ctx(graph, agg)));
        }
        RelationKind::Distinct(distinct) => {
            stack.push((
                distinct.input,
                CteConsumerContext {
                    partial: false,
                    distinct: true,
                    ordered: false,
                    streamed: true,
                    direct_filter: None,
                },
            ));
        }
        RelationKind::Join(join) => {
            let (left_distinct, right_distinct) = match join.kind {
                JoinKind::Inner => (ctx.distinct, ctx.distinct),
                JoinKind::LeftSemi | JoinKind::LeftAnti | JoinKind::LeftMark => {
                    (ctx.distinct, true)
                }
                JoinKind::RightSemi | JoinKind::RightAnti | JoinKind::RightMark => {
                    (true, ctx.distinct)
                }
                JoinKind::LeftOuter
                | JoinKind::RightOuter
                | JoinKind::FullOuter
                | JoinKind::Cross => (false, false),
            };
            let left_ordered = ctx.ordered
                && matches!(
                    join.kind,
                    JoinKind::LeftOuter
                        | JoinKind::LeftSemi
                        | JoinKind::LeftAnti
                        | JoinKind::LeftMark
                );
            let right_ordered = ctx.ordered
                && matches!(
                    join.kind,
                    JoinKind::RightOuter
                        | JoinKind::RightSemi
                        | JoinKind::RightAnti
                        | JoinKind::RightMark
                );
            stack.push((
                join.right,
                CteConsumerContext {
                    partial: ctx.partial,
                    distinct: right_distinct,
                    ordered: right_ordered,
                    streamed: true,
                    direct_filter: None,
                },
            ));
            stack.push((
                join.left,
                CteConsumerContext {
                    partial: ctx.partial,
                    distinct: left_distinct,
                    ordered: left_ordered,
                    streamed: false,
                    direct_filter: None,
                },
            ));
        }
        RelationKind::SetOperation(op) => {
            let child_ctx = CteConsumerContext {
                partial: ctx.partial,
                distinct: !op.is_all,
                ordered: false,
                streamed: true,
                direct_filter: None,
            };
            stack.push((op.right, child_ctx));
            stack.push((op.left, child_ctx));
        }
        RelationKind::Repartition(rep) => {
            stack.push((
                rep.input,
                CteConsumerContext {
                    partial: ctx.partial,
                    distinct: ctx.distinct,
                    ordered: false,
                    streamed: ctx.streamed,
                    direct_filter: None,
                },
            ));
        }
        _ => {
            let mut children = Vec::new();
            rel.kind.push_inputs(&mut children);
            let mut c = 0usize;
            while c < children.len() {
                stack.push((children[c], CteConsumerContext::default_ctx()));
                c += 1;
            }
        }
    }
}

fn collect_shared_cte_sites(graph: &PlanGraph) -> Vec<SharedCteSite> {
    let mut stack: Vec<(RelationId, CteConsumerContext)> = Vec::new();
    push_root_relations_for_cte_scan(graph, &mut stack);
    let mut sites: Vec<SharedCteSite> = Vec::new();
    let mut visited_bodies: Vec<CteId> = Vec::new();
    let mut steps = 0usize;
    let limit = graph
        .relations()
        .len()
        .saturating_mul(8)
        .saturating_add(128);

    while steps < limit && !stack.is_empty() {
        steps += 1;
        if let Some((rel_id, ctx)) = stack.pop() {
            step_collect_shared_cte_site(
                graph,
                rel_id,
                ctx,
                &mut stack,
                &mut sites,
                &mut visited_bodies,
            );
        }
    }
    sites
}

fn expr_slice_contains_volatile(graph: &PlanGraph, exprs: &[ExpressionId]) -> bool {
    let mut found = false;
    let mut e = 0usize;
    while !found && e < exprs.len() {
        if expr_is_volatile(graph, exprs[e]) {
            found = true;
        }
        e += 1;
    }
    found
}

fn relation_kind_is_volatile(kind: &RelationKind) -> bool {
    match kind {
        RelationKind::SeededRandom(_)
        | RelationKind::MonotonicId(_)
        | RelationKind::SparkPartitionId(_)
        | RelationKind::Sample(_) => true,
        RelationKind::Extension(ext) => ext.volatile,
        _ => false,
    }
}

fn cte_body_contains_volatile(graph: &PlanGraph, body: RelationId) -> bool {
    let mut stack = vec![body];
    let mut visited = vec![false; graph.relations().len()];
    let mut steps = 0usize;
    let limit = graph.relations().len().saturating_mul(2).saturating_add(64);
    let mut found = false;
    while !found && !stack.is_empty() {
        steps += 1;
        if steps > limit {
            found = true;
        } else if let Some(rel_id) = stack.pop() {
            let idx = rel_id.0 as usize;
            if idx < visited.len()
                && !visited[idx]
                && let Some(rel) = graph.relation(rel_id)
            {
                visited[idx] = true;
                if relation_kind_is_volatile(&rel.kind) {
                    found = true;
                } else {
                    let mut exprs = Vec::new();
                    rel.kind.push_root_expressions(&mut exprs);
                    if expr_slice_contains_volatile(graph, exprs.as_slice()) {
                        found = true;
                    } else if !matches!(rel.kind, RelationKind::SharedCteRef(_)) {
                        rel.kind.push_inputs(&mut stack);
                    }
                }
            }
        }
    }
    found
}

fn cte_body_contains_shared_cte_ref(graph: &PlanGraph, body: RelationId) -> bool {
    let mut stack = vec![body];
    let mut visited = vec![false; graph.relations().len()];
    let mut steps = 0usize;
    let limit = graph.relations().len().saturating_mul(2).saturating_add(64);
    while let Some(rel_id) = stack.pop() {
        steps += 1;
        if steps > limit {
            break;
        }
        let idx = rel_id.0 as usize;
        if idx >= visited.len() || visited[idx] {
            continue;
        }
        visited[idx] = true;
        let Some(rel) = graph.relation(rel_id) else {
            continue;
        };
        if matches!(rel.kind, RelationKind::SharedCteRef(_)) {
            return true;
        }
        rel.kind.push_inputs(&mut stack);
    }
    false
}

fn unwrap_passthrough_body(graph: &PlanGraph, start: RelationId) -> Option<RelationId> {
    let mut cur = start;
    let mut steps = 0usize;
    while steps < 32 {
        steps += 1;
        let rel = graph.relation(cur)?;
        match &rel.kind {
            RelationKind::Project(p) => cur = p.input,
            RelationKind::Filter(f) => cur = f.input,
            RelationKind::SubqueryAlias(a) => cur = a.input,
            RelationKind::Repartition(r) => cur = r.input,
            RelationKind::Cooperative(c) => cur = c.input,
            _ => return Some(cur),
        }
    }
    Some(cur)
}

fn cte_body_is_empty(graph: &PlanGraph, body: RelationId) -> bool {
    let Some(core) = unwrap_passthrough_body(graph, body) else {
        return false;
    };
    match graph.relation(core) {
        Some(r) => matches!(r.kind, RelationKind::Empty(_)),
        None => false,
    }
}

fn cte_body_is_join(graph: &PlanGraph, body: RelationId) -> bool {
    let Some(core) = unwrap_passthrough_body(graph, body) else {
        return false;
    };
    match graph.relation(core) {
        Some(r) => matches!(r.kind, RelationKind::Join(_)),
        None => false,
    }
}

fn cte_body_sort_kind(graph: &PlanGraph, body: RelationId) -> (bool, bool) {
    let mut cur = body;
    let mut steps = 0usize;
    let mut saw_limit = false;
    while steps < 32 {
        steps += 1;
        let Some(rel) = graph.relation(cur) else {
            return (false, false);
        };
        match &rel.kind {
            RelationKind::Project(p) => cur = p.input,
            RelationKind::SubqueryAlias(a) => cur = a.input,
            RelationKind::Limit(l) => {
                if l.resolved_fetch.is_some() || l.fetch.is_some() {
                    saw_limit = true;
                }
                cur = l.input;
            }
            RelationKind::Sort(s) => {
                let has_fetch = saw_limit || s.fetch.is_some();
                return (!has_fetch, has_fetch);
            }
            _ => return (false, false),
        }
    }
    (false, false)
}

struct CteSiteDecisions {
    inline_refs: Vec<RelationId>,
    pushed_body_filters: Vec<(CteId, ExpressionId)>,
    bypass_filters: Vec<RelationId>,
}

fn all_attrs_in_schema(schema: &RelationSchema, attrs: &[AttributeId]) -> bool {
    let mut ok = true;
    let mut r = 0usize;
    while ok && r < attrs.len() {
        if schema.find_attribute(attrs[r]).is_none() {
            ok = false;
        }
        r += 1;
    }
    ok
}

fn remap_site_filter_to_body(
    graph: &mut PlanGraph,
    ref_rel_id: RelationId,
    body_id: RelationId,
    pred: ExpressionId,
) -> PlanResult<Option<ExpressionId>> {
    let Some(ref_schema) = graph.relation_schema(ref_rel_id).cloned() else {
        return Ok(None);
    };
    let Some(body_schema) = graph.relation_schema(body_id).cloned() else {
        return Ok(None);
    };
    if ref_schema.attributes.len() != body_schema.attributes.len() {
        return Ok(None);
    }
    let refs = collect_referenced_attributes(graph, pred)?;
    if !all_attrs_in_schema(&ref_schema, refs.as_slice()) {
        return Ok(None);
    }
    let mut remap = Vec::with_capacity(ref_schema.attributes.len());
    let mut i = 0usize;
    while i < ref_schema.attributes.len() {
        remap.push((ref_schema.attributes[i].id, body_schema.attributes[i].id));
        i += 1;
    }
    let remapped = substitute_attributes(graph, pred, remap.as_slice())?;
    Ok(Some(remapped))
}

fn filter_rel_has_direct_input(
    graph: &PlanGraph,
    filter_rel_id: RelationId,
    expected_input: RelationId,
) -> bool {
    match graph.relation(filter_rel_id) {
        Some(r) => match &r.kind {
            RelationKind::Filter(f) => f.input == expected_input,
            _ => false,
        },
        None => false,
    }
}

fn classify_remaining_cte_sites(
    graph: &mut PlanGraph,
    group: &[SharedCteSite],
    body: RelationId,
    sorted_with_fetch: bool,
    inline_refs: &mut Vec<RelationId>,
) -> PlanResult<Vec<(SharedCteSite, Option<ExpressionId>)>> {
    let mut remaining: Vec<(SharedCteSite, Option<ExpressionId>)> = Vec::new();
    let mut k = 0usize;
    while k < group.len() {
        let site = group[k];
        if site.ctx.partial || (sorted_with_fetch && site.ctx.ordered) {
            inline_refs.push(site.ref_rel_id);
        } else {
            match site.ctx.direct_filter {
                Some((_, pred)) => {
                    match remap_site_filter_to_body(graph, site.ref_rel_id, body, pred)? {
                        Some(remapped) => remaining.push((site, Some(remapped))),
                        None => inline_refs.push(site.ref_rel_id),
                    }
                }
                None => remaining.push((site, None)),
            }
        }
        k += 1;
    }
    Ok(remaining)
}

fn count_matching_filter_sites(
    graph: &PlanGraph,
    remaining: &[(SharedCteSite, Option<ExpressionId>)],
    target: Option<ExpressionId>,
) -> usize {
    let mut cnt = 0usize;
    let mut b = 0usize;
    while b < remaining.len() {
        let same = match (target, remaining[b].1) {
            (None, None) => true,
            (Some(ea), Some(eb)) => expressions_equal_bound(graph, ea, eb),
            _ => false,
        };
        if same {
            cnt += 1;
        }
        b += 1;
    }
    cnt
}

fn relation_exprs_contain_input_file_metadata(graph: &PlanGraph, rel: &Relation) -> bool {
    let mut exprs = Vec::new();
    rel.kind.push_root_expressions(&mut exprs);
    let mut found = false;
    let mut e = 0usize;
    while !found && e < exprs.len() {
        if expr_contains_input_file_metadata(graph, exprs[e]) {
            found = true;
        }
        e += 1;
    }
    found
}

fn plan_reads_input_layout(graph: &PlanGraph) -> bool {
    let mut found = false;
    let mut i = 0usize;
    while !found && i < graph.relations().len() {
        if let Some(rel) = graph.relation(RelationId(i as u32)) {
            let layout_rel = matches!(
                rel.kind,
                RelationKind::SeededRandom(_)
                    | RelationKind::MonotonicId(_)
                    | RelationKind::SparkPartitionId(_)
            );
            if layout_rel || relation_exprs_contain_input_file_metadata(graph, rel) {
                found = true;
            }
        }
        i += 1;
    }
    found
}

fn cte_body_is_trivial_single_scan(graph: &PlanGraph, body: RelationId) -> bool {
    let mut cur = body;
    let mut steps = 0usize;
    let mut result = false;
    let mut keep_going = true;
    while keep_going && steps < 32 {
        steps += 1;
        match graph.relation(cur) {
            None => keep_going = false,
            Some(rel) => match &rel.kind {
                RelationKind::Project(p) => cur = p.input,
                RelationKind::Filter(f) => cur = f.input,
                RelationKind::SubqueryAlias(a) => cur = a.input,
                RelationKind::Scan(_)
                | RelationKind::Range(_)
                | RelationKind::Values(_)
                | RelationKind::LocalRelation(_)
                | RelationKind::Empty(_) => {
                    result = true;
                    keep_going = false;
                }
                _ => keep_going = false,
            },
        }
    }
    result
}

fn cte_body_has_per_reference_ops(graph: &PlanGraph, body: RelationId) -> bool {
    let mut stack = vec![body];
    let mut visited = vec![false; graph.relations().len()];
    let mut steps = 0usize;
    let limit = graph.relations().len().saturating_mul(2).saturating_add(64);
    let mut found = false;
    while !found && steps < limit {
        let Some(rel_id) = stack.pop() else {
            break;
        };
        steps += 1;
        let idx = rel_id.0 as usize;
        if idx < visited.len() && !visited[idx] {
            visited[idx] = true;
            if let Some(rel) = graph.relation(rel_id) {
                let is_per_ref_repart = matches!(
                    &rel.kind,
                    RelationKind::Repartition(rep)
                        if matches!(
                            rep.kind,
                            sail_plan_core::graph::RepartitionKind::RoundRobin
                                | sail_plan_core::graph::RepartitionKind::Coalesce
                                | sail_plan_core::graph::RepartitionKind::Hash(_)
                                | sail_plan_core::graph::RepartitionKind::Range { .. }
                        )
                );
                if is_per_ref_repart || relation_exprs_contain_input_file_metadata(graph, rel) {
                    found = true;
                } else if !matches!(rel.kind, RelationKind::SharedCteRef(_)) {
                    rel.kind.push_inputs(&mut stack);
                }
            }
        }
    }
    found
}

fn disjunct_list_contains(
    graph: &PlanGraph,
    disjuncts: &[ExpressionId],
    candidate: ExpressionId,
) -> bool {
    let mut duplicate = false;
    let mut j = 0usize;
    while !duplicate && j < disjuncts.len() {
        if expressions_equal_bound(graph, disjuncts[j], candidate) {
            duplicate = true;
        }
        j += 1;
    }
    duplicate
}

fn combine_or_disjuncts(
    graph: &mut PlanGraph,
    disjuncts: &[ExpressionId],
) -> PlanResult<ExpressionId> {
    let mut combined = disjuncts[0];
    let mut k = 1usize;
    while k < disjuncts.len() {
        let origin = graph
            .expression(combined)
            .map_or(Origin::none(), |e| e.origin);
        let bool_type = graph.add_data_type(sail_plan_core::graph::DataType::Boolean)?;
        let field = sail_plan_core::graph::Field::new(graph.intern_symbol("or")?, bool_type, true);
        combined = graph.add_expression(Expression {
            kind: ExpressionKind::Binary {
                operator: sail_plan_core::graph::BinaryOperator::Or,
                left: combined,
                right: disjuncts[k],
            },
            field: Deferred::Ready(field),
            properties: Deferred::Ready(sail_plan_core::graph::ExpressionProperties::pure_total()),
            origin,
        })?;
        k += 1;
    }
    Ok(combined)
}

fn try_collect_site_disjunct(
    graph: &mut PlanGraph,
    site: SharedCteSite,
    body: RelationId,
    disjuncts: &mut Vec<ExpressionId>,
) -> PlanResult<bool> {
    let direct_filter = site.ctx.direct_filter;
    match direct_filter {
        Some((_, pred)) => match remap_site_filter_to_body(graph, site.ref_rel_id, body, pred)? {
            Some(remapped) => {
                if !disjunct_list_contains(graph, disjuncts.as_slice(), remapped) {
                    disjuncts.push(remapped);
                }
                Ok(true)
            }
            None => Ok(false),
        },
        None => Ok(false),
    }
}

fn build_disjunctive_volatile_filter(
    graph: &mut PlanGraph,
    group: &[SharedCteSite],
    body: RelationId,
) -> PlanResult<Option<ExpressionId>> {
    let mut disjuncts: Vec<ExpressionId> = Vec::with_capacity(group.len());
    let mut ok = true;
    let mut i = 0usize;
    while ok && i < group.len() {
        ok = try_collect_site_disjunct(graph, group[i], body, &mut disjuncts)?;
        i += 1;
    }
    if !ok || disjuncts.is_empty() {
        Ok(None)
    } else {
        let combined = combine_or_disjuncts(graph, disjuncts.as_slice())?;
        Ok(Some(combined))
    }
}

fn body_already_has_filter(graph: &PlanGraph, body: RelationId, predicate: ExpressionId) -> bool {
    match graph.relation(body) {
        Some(r) => match &r.kind {
            RelationKind::Filter(f) => expressions_equal_bound(graph, f.predicate, predicate),
            _ => false,
        },
        None => false,
    }
}

fn decide_one_cte(
    graph: &mut PlanGraph,
    cte_id: CteId,
    sites: &[SharedCteSite],
    share_det: bool,
    outer_reads_layout: bool,
    inline_refs: &mut Vec<RelationId>,
    pushed_body_filters: &mut Vec<(CteId, ExpressionId)>,
    bypass_filters: &mut Vec<RelationId>,
) -> PlanResult<()> {
    let mut group: Vec<SharedCteSite> = Vec::new();
    let mut s = 0usize;
    while s < sites.len() {
        if sites[s].cte_id.0 == cte_id.0 {
            group.push(sites[s]);
        }
        s += 1;
    }
    if group.is_empty() {
        return Ok(());
    }
    let body = group[0].body;
    let from_view = group[0].from_view;
    let mut any_nested = false;
    let mut any_distinct = false;
    let mut g = 0usize;
    while g < group.len() {
        any_nested |= group[g].nested;
        any_distinct |= group[g].ctx.distinct;
        g += 1;
    }
    if group.len() == 1 {
        inline_refs.push(group[0].ref_rel_id);
        return Ok(());
    }
    let is_volatile = cte_body_contains_volatile(graph, body);
    let has_nested = any_nested || cte_body_contains_shared_cte_ref(graph, body);
    if is_volatile || has_nested {
        if let Some(disj) = build_disjunctive_volatile_filter(graph, group.as_slice(), body)?
            && !body_already_has_filter(graph, body, disj)
        {
            pushed_body_filters.push((cte_id, disj));
        }
        return Ok(());
    }
    let (sorted_no_fetch, sorted_with_fetch) = cte_body_sort_kind(graph, body);
    let inline_all = !share_det
        || from_view
        || outer_reads_layout
        || cte_body_is_empty(graph, body)
        || cte_body_is_trivial_single_scan(graph, body)
        || cte_body_has_per_reference_ops(graph, body)
        || sorted_no_fetch
        || (cte_body_is_join(graph, body) && any_distinct);
    if inline_all {
        let mut k = 0usize;
        while k < group.len() {
            inline_refs.push(group[k].ref_rel_id);
            k += 1;
        }
        return Ok(());
    }

    let remaining = classify_remaining_cte_sites(
        graph,
        group.as_slice(),
        body,
        sorted_with_fetch,
        inline_refs,
    )?;
    let mut kept_sites: Vec<(SharedCteSite, Option<ExpressionId>)> = Vec::new();
    let mut r = 0usize;
    while r < remaining.len() {
        let cnt = count_matching_filter_sites(graph, remaining.as_slice(), remaining[r].1);
        if cnt < 2 {
            inline_refs.push(remaining[r].0.ref_rel_id);
        } else {
            kept_sites.push(remaining[r]);
        }
        r += 1;
    }

    if kept_sites.len() >= 2
        && let Some(first_pred) = kept_sites[0].1
    {
        let mut all_same_direct = true;
        let mut idx = 0usize;
        while idx < kept_sites.len() {
            let (site, norm_pred) = kept_sites[idx];
            let direct_child = match site.ctx.direct_filter {
                Some((f_rel, _)) => filter_rel_has_direct_input(graph, f_rel, site.ref_rel_id),
                None => false,
            };
            let pred_matches = match norm_pred {
                Some(p) => expressions_equal_bound(graph, first_pred, p),
                None => false,
            };
            if !direct_child || !pred_matches {
                all_same_direct = false;
            }
            idx += 1;
        }
        if all_same_direct {
            pushed_body_filters.push((cte_id, first_pred));
            let mut idx = 0usize;
            while idx < kept_sites.len() {
                if let Some((f_rel, _)) = kept_sites[idx].0.ctx.direct_filter {
                    bypass_filters.push(f_rel);
                }
                idx += 1;
            }
        }
    }
    Ok(())
}

fn compute_cte_site_decisions(
    graph: &mut PlanGraph,
    sites: &[SharedCteSite],
) -> PlanResult<CteSiteDecisions> {
    let mut cte_ids: Vec<CteId> = Vec::new();
    let mut i = 0usize;
    while i < sites.len() {
        if !cte_id_slice_contains(cte_ids.as_slice(), sites[i].cte_id) {
            cte_ids.push(sites[i].cte_id);
        }
        i += 1;
    }
    let share_det = graph.context().planning.share_deterministic_ctes;
    let outer_reads_layout = plan_reads_input_layout(graph);
    let mut inline_refs: Vec<RelationId> = Vec::new();
    let mut pushed_body_filters: Vec<(CteId, ExpressionId)> = Vec::new();
    let mut bypass_filters: Vec<RelationId> = Vec::new();

    let mut c = 0usize;
    while c < cte_ids.len() {
        decide_one_cte(
            graph,
            cte_ids[c],
            sites,
            share_det,
            outer_reads_layout,
            &mut inline_refs,
            &mut pushed_body_filters,
            &mut bypass_filters,
        )?;
        c += 1;
    }

    Ok(CteSiteDecisions {
        inline_refs,
        pushed_body_filters,
        bypass_filters,
    })
}

struct OptimizeSharedCtesRewriter {
    inline_refs: Vec<RelationId>,
    pushed_body_filters: Vec<(CteId, ExpressionId)>,
    bypass_filters: Vec<RelationId>,
    built_filtered_bodies: Vec<(CteId, RelationId)>,
    changed: bool,
}

impl OptimizeSharedCtesRewriter {
    fn find_pushed_filter(&self, cte_id: CteId) -> Option<ExpressionId> {
        let mut i = 0usize;
        while i < self.pushed_body_filters.len() {
            if self.pushed_body_filters[i].0.0 == cte_id.0 {
                return Some(self.pushed_body_filters[i].1);
            }
            i += 1;
        }
        None
    }

    fn find_built_filtered_body(&self, cte_id: CteId) -> Option<RelationId> {
        let mut i = 0usize;
        while i < self.built_filtered_bodies.len() {
            if self.built_filtered_bodies[i].0.0 == cte_id.0 {
                return Some(self.built_filtered_bodies[i].1);
            }
            i += 1;
        }
        None
    }
}

impl RelationRewriter for OptimizeSharedCtesRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation: Relation,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let origin = relation.origin;
        if let RelationKind::Filter(filter) = &relation.kind
            && rel_id_slice_contains(self.bypass_filters.as_slice(), id)
        {
            self.changed = true;
            return require_mapped_relation(mapped, filter.input, origin);
        }
        if let RelationKind::SharedCteRef(cte) = &relation.kind {
            if rel_id_slice_contains(self.inline_refs.as_slice(), id) {
                let mapped_body = require_mapped_relation(mapped, cte.body, origin)?;
                let Deferred::Ready(target_schema) = relation.schema else {
                    return remap_relation_children(graph, id, relation, mapped);
                };
                self.changed = true;
                return clone_cte_body_for_inline(graph, mapped_body, &target_schema, origin);
            }
            if let Some(pred) = self.find_pushed_filter(cte.id) {
                let mapped_body = require_mapped_relation(mapped, cte.body, origin)?;
                let filtered_body = match self.find_built_filtered_body(cte.id) {
                    Some(b) => b,
                    None => {
                        let body_schema =
                            graph.require_relation_schema(mapped_body, origin)?.clone();
                        let f_rel = graph.add_relation_detached(Relation {
                            kind: RelationKind::Filter(Filter {
                                input: mapped_body,
                                predicate: pred,
                            }),
                            schema: Deferred::Ready(body_schema),
                            origin,
                        })?;
                        self.built_filtered_bodies.push((cte.id, f_rel));
                        f_rel
                    }
                };
                self.changed = true;
                return graph.add_relation_detached(Relation {
                    kind: RelationKind::SharedCteRef(SharedCteRef {
                        id: cte.id,
                        name: cte.name,
                        body: filtered_body,
                        renewed: cte.renewed,
                        nested: cte.nested,
                        from_view: cte.from_view,
                    }),
                    schema: relation.schema,
                    origin,
                });
            }
        }
        remap_relation_children(graph, id, relation, mapped)
    }
}

fn collect_inline_postorder(graph: &PlanGraph, root: RelationId) -> Vec<RelationId> {
    let mut stack: Vec<(RelationId, bool)> = vec![(root, false)];
    let mut visited = vec![false; graph.relations().len()];
    let mut order: Vec<RelationId> = Vec::new();
    let mut steps = 0usize;
    let limit = graph.relations().len().saturating_mul(4).saturating_add(64);
    while let Some((rel_id, expanded)) = stack.pop() {
        steps += 1;
        if steps > limit {
            break;
        }
        if expanded {
            order.push(rel_id);
            continue;
        }
        let idx = rel_id.0 as usize;
        if idx >= visited.len() || visited[idx] {
            continue;
        }
        visited[idx] = true;
        stack.push((rel_id, true));
        if let Some(rel) = graph.relation(rel_id)
            && !matches!(rel.kind, RelationKind::SharedCteRef(_))
        {
            let mut children = Vec::new();
            rel.kind.push_inputs(&mut children);
            let mut c = children.len();
            while c > 0 {
                c -= 1;
                stack.push((children[c], false));
            }
        }
    }
    order
}

fn lookup_cloned_rel(rel_remap: &[(RelationId, RelationId)], old: RelationId) -> RelationId {
    let mut i = 0usize;
    while i < rel_remap.len() {
        if rel_remap[i].0 == old {
            return rel_remap[i].1;
        }
        i += 1;
    }
    old
}

fn remap_expr_slice(
    graph: &mut PlanGraph,
    exprs: &[ExpressionId],
    attr_remap: &[(AttributeId, AttributeId)],
) -> PlanResult<Vec<ExpressionId>> {
    let mut out = Vec::with_capacity(exprs.len());
    let mut i = 0usize;
    while i < exprs.len() {
        out.push(substitute_attributes(graph, exprs[i], attr_remap)?);
        i += 1;
    }
    Ok(out)
}

fn remap_sort_orders(
    graph: &mut PlanGraph,
    orders: &[SortOrderExpression],
    attr_remap: &[(AttributeId, AttributeId)],
) -> PlanResult<Vec<SortOrderExpression>> {
    let mut out = Vec::with_capacity(orders.len());
    let mut i = 0usize;
    while i < orders.len() {
        out.push(SortOrderExpression {
            expression: substitute_attributes(graph, orders[i].expression, attr_remap)?,
            ascending: orders[i].ascending,
            nulls_first: orders[i].nulls_first,
            explicit_direction: orders[i].explicit_direction,
            explicit_nulls: orders[i].explicit_nulls,
        });
        i += 1;
    }
    Ok(out)
}

fn remap_select_items(
    graph: &mut PlanGraph,
    items: &[SelectItem],
    attr_remap: &[(AttributeId, AttributeId)],
) -> PlanResult<Vec<SelectItem>> {
    let mut out = Vec::with_capacity(items.len());
    let mut i = 0usize;
    while i < items.len() {
        match &items[i] {
            SelectItem::Expression {
                expression,
                alias,
                metadata,
            } => {
                out.push(SelectItem::Expression {
                    expression: substitute_attributes(graph, *expression, attr_remap)?,
                    alias: *alias,
                    metadata: metadata.clone(),
                });
            }
            other => out.push(other.clone()),
        }
        i += 1;
    }
    Ok(out)
}

fn remap_repartition_kind(
    graph: &mut PlanGraph,
    kind: RepartitionKind,
    attr_remap: &[(AttributeId, AttributeId)],
) -> PlanResult<RepartitionKind> {
    match kind {
        RepartitionKind::Hash(exprs) => Ok(RepartitionKind::Hash(remap_expr_slice(
            graph,
            exprs.as_slice(),
            attr_remap,
        )?)),
        RepartitionKind::Range { order } => Ok(RepartitionKind::Range {
            order: remap_sort_orders(graph, order.as_slice(), attr_remap)?,
        }),
        RepartitionKind::OptimizerHash {
            keys,
            preserve_order,
        } => Ok(RepartitionKind::OptimizerHash {
            keys: remap_expr_slice(graph, keys.as_slice(), attr_remap)?,
            preserve_order,
        }),
        RepartitionKind::SortPreservingMerge { order, fetch } => {
            Ok(RepartitionKind::SortPreservingMerge {
                order: remap_sort_orders(graph, order.as_slice(), attr_remap)?,
                fetch,
            })
        }
        RepartitionKind::KeyDistribution(exprs) => Ok(RepartitionKind::KeyDistribution(
            remap_expr_slice(graph, exprs.as_slice(), attr_remap)?,
        )),
        other => Ok(other),
    }
}

fn remap_values_rows(
    graph: &mut PlanGraph,
    rows: &[Vec<ExpressionId>],
    attr_remap: &[(AttributeId, AttributeId)],
) -> PlanResult<Vec<Vec<ExpressionId>>> {
    let mut out = Vec::with_capacity(rows.len());
    let mut r = 0usize;
    while r < rows.len() {
        out.push(remap_expr_slice(graph, rows[r].as_slice(), attr_remap)?);
        r += 1;
    }
    Ok(out)
}

fn remap_seeded_random_cols(
    graph: &mut PlanGraph,
    cols: &[SeededRandomColumn],
    attr_remap: &[(AttributeId, AttributeId)],
) -> PlanResult<Vec<SeededRandomColumn>> {
    let mut out = Vec::with_capacity(cols.len());
    let mut i = 0usize;
    while i < cols.len() {
        out.push(SeededRandomColumn {
            name: cols[i].name,
            expression: substitute_attributes(graph, cols[i].expression, attr_remap)?,
        });
        i += 1;
    }
    Ok(out)
}

fn remap_window_items(
    graph: &mut PlanGraph,
    items: &[WindowItem],
    attr_remap: &[(AttributeId, AttributeId)],
) -> PlanResult<Vec<WindowItem>> {
    let mut out = Vec::with_capacity(items.len());
    let mut i = 0usize;
    while i < items.len() {
        out.push(WindowItem {
            expression: substitute_attributes(graph, items[i].expression, attr_remap)?,
            alias: items[i].alias,
        });
        i += 1;
    }
    Ok(out)
}

fn remap_join_key_pairs(
    graph: &mut PlanGraph,
    equi_keys: &[JoinKeyPair],
    attr_remap: &[(AttributeId, AttributeId)],
) -> PlanResult<Vec<JoinKeyPair>> {
    let mut keys = Vec::with_capacity(equi_keys.len());
    let mut k = 0usize;
    while k < equi_keys.len() {
        keys.push(JoinKeyPair {
            left: substitute_attributes(graph, equi_keys[k].left, attr_remap)?,
            right: substitute_attributes(graph, equi_keys[k].right, attr_remap)?,
            null_safe: equi_keys[k].null_safe,
        });
        k += 1;
    }
    Ok(keys)
}

fn remap_cloned_schema(
    graph: &mut PlanGraph,
    old_schema: RelationSchema,
    attr_remap: &mut Vec<(AttributeId, AttributeId)>,
) -> PlanResult<RelationSchema> {
    let mut new_attrs = Vec::with_capacity(old_schema.attributes.len());
    let mut i = 0usize;
    while i < old_schema.attributes.len() {
        let old_a = &old_schema.attributes[i];
        let mapped_id = match lookup_attr_remap(attr_remap.as_slice(), old_a.id) {
            Some(existing) => existing,
            None => {
                let fresh = graph.allocate_attribute_id()?;
                attr_remap.push((old_a.id, fresh));
                fresh
            }
        };
        new_attrs.push(Attribute {
            id: mapped_id,
            field: old_a.field.clone(),
        });
        i += 1;
    }
    Ok(RelationSchema {
        attributes: new_attrs,
        metadata: old_schema.metadata,
    })
}

fn clone_single_relation_node(
    graph: &mut PlanGraph,
    rel: Relation,
    rel_remap: &[(RelationId, RelationId)],
    attr_remap: &mut Vec<(AttributeId, AttributeId)>,
) -> PlanResult<RelationId> {
    let origin = rel.origin;
    let new_kind = match rel.kind {
        RelationKind::Scan(scan) => RelationKind::Scan(scan),
        RelationKind::Range(r) => RelationKind::Range(r),
        RelationKind::LocalRelation(l) => RelationKind::LocalRelation(l),
        RelationKind::Empty(e) => RelationKind::Empty(e),
        RelationKind::Values(v) => RelationKind::Values(Values {
            rows: remap_values_rows(graph, v.rows.as_slice(), attr_remap.as_slice())?,
        }),
        RelationKind::SharedCteRef(cte) => RelationKind::SharedCteRef(cte),
        RelationKind::Project(p) => RelationKind::Project(Project {
            input: lookup_cloned_rel(rel_remap, p.input),
            items: remap_select_items(graph, p.items.as_slice(), attr_remap.as_slice())?,
        }),
        RelationKind::Filter(f) => RelationKind::Filter(Filter {
            input: lookup_cloned_rel(rel_remap, f.input),
            predicate: substitute_attributes(graph, f.predicate, attr_remap.as_slice())?,
        }),
        RelationKind::Sort(s) => RelationKind::Sort(Sort {
            input: lookup_cloned_rel(rel_remap, s.input),
            order: remap_sort_orders(graph, s.order.as_slice(), attr_remap.as_slice())?,
            is_global: s.is_global,
            fetch: s.fetch,
        }),
        RelationKind::Limit(l) => RelationKind::Limit(Limit {
            input: lookup_cloned_rel(rel_remap, l.input),
            skip: match l.skip {
                Some(e) => Some(substitute_attributes(graph, e, attr_remap.as_slice())?),
                None => None,
            },
            fetch: match l.fetch {
                Some(e) => Some(substitute_attributes(graph, e, attr_remap.as_slice())?),
                None => None,
            },
            resolved_skip: l.resolved_skip,
            resolved_fetch: l.resolved_fetch,
        }),
        RelationKind::LocalLimit(l) => RelationKind::LocalLimit(LocalLimit {
            input: lookup_cloned_rel(rel_remap, l.input),
            fetch: l.fetch,
        }),
        RelationKind::Tail(t) => RelationKind::Tail(Tail {
            input: lookup_cloned_rel(rel_remap, t.input),
            limit: substitute_attributes(graph, t.limit, attr_remap.as_slice())?,
            resolved_limit: t.resolved_limit,
        }),
        RelationKind::Distinct(d) => RelationKind::Distinct(Distinct {
            input: lookup_cloned_rel(rel_remap, d.input),
            on_expressions: match d.on_expressions {
                Some(exprs) => Some(remap_expr_slice(
                    graph,
                    exprs.as_slice(),
                    attr_remap.as_slice(),
                )?),
                None => None,
            },
        }),
        RelationKind::SubqueryAlias(a) => RelationKind::SubqueryAlias(SubqueryAlias {
            input: lookup_cloned_rel(rel_remap, a.input),
            alias: a.alias,
            qualifier: a.qualifier,
            columns: a.columns,
        }),
        RelationKind::Repartition(r) => RelationKind::Repartition(Repartition {
            input: lookup_cloned_rel(rel_remap, r.input),
            kind: remap_repartition_kind(graph, r.kind, attr_remap.as_slice())?,
            num_partitions: r.num_partitions,
        }),
        RelationKind::Sample(s) => RelationKind::Sample(Sample {
            input: lookup_cloned_rel(rel_remap, s.input),
            lower_bound_bits: s.lower_bound_bits,
            upper_bound_bits: s.upper_bound_bits,
            with_replacement: s.with_replacement,
            seed: s.seed,
            deterministic_order: s.deterministic_order,
        }),
        RelationKind::MonotonicId(m) => RelationKind::MonotonicId(MonotonicId {
            input: lookup_cloned_rel(rel_remap, m.input),
            column_name: m.column_name,
        }),
        RelationKind::SparkPartitionId(p) => RelationKind::SparkPartitionId(SparkPartitionId {
            input: lookup_cloned_rel(rel_remap, p.input),
            column_name: p.column_name,
        }),
        RelationKind::SeededRandom(sr) => RelationKind::SeededRandom(SeededRandom {
            input: lookup_cloned_rel(rel_remap, sr.input),
            columns: remap_seeded_random_cols(graph, sr.columns.as_slice(), attr_remap.as_slice())?,
        }),
        RelationKind::Generate(g) => RelationKind::Generate(Generate {
            input: lookup_cloned_rel(rel_remap, g.input),
            generator: substitute_attributes(graph, g.generator, attr_remap.as_slice())?,
            outer: g.outer,
            qualifier: g.qualifier,
            column_names: g.column_names,
        }),
        RelationKind::SchemaPivot(sp) => RelationKind::SchemaPivot(SchemaPivot {
            input: lookup_cloned_rel(rel_remap, sp.input),
            names: sp.names,
            values: sp.values,
        }),
        RelationKind::Aggregate(agg) => RelationKind::Aggregate(Aggregate {
            input: lookup_cloned_rel(rel_remap, agg.input),
            grouping: remap_expr_slice(graph, agg.grouping.as_slice(), attr_remap.as_slice())?,
            aggregates: remap_expr_slice(graph, agg.aggregates.as_slice(), attr_remap.as_slice())?,
            aggregate_aliases: agg.aggregate_aliases,
            having: match agg.having {
                Some(h) => Some(substitute_attributes(graph, h, attr_remap.as_slice())?),
                None => None,
            },
            with_grouping_expressions: agg.with_grouping_expressions,
            mode: agg.mode,
            limit: agg.limit,
            slot_mapping: None,
        }),
        RelationKind::Window(win) => RelationKind::Window(WindowRelation {
            input: lookup_cloned_rel(rel_remap, win.input),
            items: remap_window_items(graph, win.items.as_slice(), attr_remap.as_slice())?,
        }),
        RelationKind::SetOperation(op) => RelationKind::SetOperation(SetOperation {
            left: lookup_cloned_rel(rel_remap, op.left),
            right: lookup_cloned_rel(rel_remap, op.right),
            kind: op.kind,
            is_all: op.is_all,
            by_name: op.by_name,
            allow_missing_columns: op.allow_missing_columns,
        }),
        RelationKind::Join(join) => {
            let new_cond = match join.condition {
                Deferred::Ready(cond) => {
                    let keys = remap_join_key_pairs(
                        graph,
                        cond.equi_keys.as_slice(),
                        attr_remap.as_slice(),
                    )?;
                    let new_filter = match cond.filter {
                        Some(f) => Some(substitute_attributes(graph, f, attr_remap.as_slice())?),
                        None => None,
                    };
                    Deferred::Ready(JoinCondition {
                        equi_keys: keys,
                        filter: new_filter,
                        null_aware: cond.null_aware,
                    })
                }
                Deferred::Pending(p) => Deferred::Pending(p),
            };
            RelationKind::Join(Join {
                left: lookup_cloned_rel(rel_remap, join.left),
                right: lookup_cloned_rel(rel_remap, join.right),
                kind: join.kind,
                condition: new_cond,
                join_data_type: join.join_data_type,
                strategy: join.strategy,
            })
        }
        RelationKind::LateralJoin(lj) => RelationKind::LateralJoin(LateralJoin {
            left: lookup_cloned_rel(rel_remap, lj.left),
            right: lookup_cloned_rel(rel_remap, lj.right),
            kind: lj.kind,
            condition: match lj.condition {
                Some(c) => Some(substitute_attributes(graph, c, attr_remap.as_slice())?),
                None => None,
            },
        }),
        other => other,
    };

    let new_schema = match rel.schema {
        Deferred::Ready(old_schema) => {
            Deferred::Ready(remap_cloned_schema(graph, old_schema, attr_remap)?)
        }
        Deferred::Pending(p) => Deferred::Pending(p),
    };

    graph.add_relation_detached(Relation {
        kind: new_kind,
        schema: new_schema,
        origin,
    })
}

fn lookup_attr_remap(
    attr_remap: &[(AttributeId, AttributeId)],
    old: AttributeId,
) -> Option<AttributeId> {
    let mut i = 0usize;
    while i < attr_remap.len() {
        if attr_remap[i].0 == old {
            return Some(attr_remap[i].1);
        }
        i += 1;
    }
    None
}

fn clone_cte_body_for_inline(
    graph: &mut PlanGraph,
    body: RelationId,
    target_schema: &RelationSchema,
    origin: Origin,
) -> PlanResult<RelationId> {
    let postorder = collect_inline_postorder(graph, body);
    let mut rel_remap: Vec<(RelationId, RelationId)> = Vec::with_capacity(postorder.len());
    let mut attr_remap: Vec<(AttributeId, AttributeId)> = Vec::new();
    let mut i = 0usize;
    while i < postorder.len() {
        let old_id = postorder[i];
        let Some(rel) = graph.relation(old_id).cloned() else {
            i += 1;
            continue;
        };
        let cloned_id =
            clone_single_relation_node(graph, rel, rel_remap.as_slice(), &mut attr_remap)?;
        rel_remap.push((old_id, cloned_id));
        i += 1;
    }
    let root_cloned = lookup_cloned_rel(rel_remap.as_slice(), body);
    // Ensure output schema matches `target_schema` exactly (if a passthrough node reused
    // child attributes that didn't match `target_schema.attributes`, wrap in a thin Project).
    if let Some(cloned_schema) = graph.relation_schema(root_cloned).cloned()
        && cloned_schema.attributes != target_schema.attributes
        && cloned_schema.attributes.len() == target_schema.attributes.len()
    {
        let mut items = Vec::with_capacity(target_schema.attributes.len());
        let mut k = 0usize;
        while k < target_schema.attributes.len() {
            let src = &cloned_schema.attributes[k];
            let dst = &target_schema.attributes[k];
            let col = graph.add_expression(Expression {
                kind: ExpressionKind::Column(ColumnReference::Resolved(src.id)),
                field: Deferred::Ready(src.field.clone()),
                properties: Deferred::Ready(ExpressionProperties::pure_total()),
                origin,
            })?;
            items.push(SelectItem::Expression {
                expression: col,
                alias: Some(dst.field.name),
                metadata: Some(dst.field.metadata.clone()),
            });
            k += 1;
        }
        return graph.add_relation_detached(Relation {
            kind: RelationKind::Project(Project {
                input: root_cloned,
                items,
            }),
            schema: Deferred::Ready(target_schema.clone()),
            origin,
        });
    }
    Ok(root_cloned)
}
