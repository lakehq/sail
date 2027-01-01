// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::{
    Attribute, AttributeId, ColumnReference, Deferred, ExpressionId, ExpressionKind, Filter,
    Origin, PlanGraph, Project, Relation, RelationId, RelationKind, RelationSchema,
    RepartitionKind, SelectItem,
};
use sail_plan_core::rewrite::{
    RelationRewriter, collect_referenced_attributes, push_unique_attributes,
    require_mapped_relation, rewrite_relations,
};
use sail_plan_macro::rule;

use crate::logical::helpers::{
    expr_contains_input_file_metadata, expr_contains_lambda, find_function_primitive_name,
    make_resolved_column, remap_relation_children,
};

/// Moves struct field extractions (`GetStructField` / `get_field` over a bare column) below
/// `Filter` and `OptimizerRoundRobin` nodes so scans and projections closer to the leaf can prune
/// unused struct fields.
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
pub struct PushDownStructFieldAccess;

impl PushDownStructFieldAccess {
    fn run(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        let mut rewriter = PushDownStructFieldAccessRewriter;
        rewrite_relations(graph, &mut rewriter)
    }
}

struct PushDownStructFieldAccessRewriter;

impl RelationRewriter for PushDownStructFieldAccessRewriter {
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
            if !project_has_disqualifying_expr(graph, project)
                && let Some(rewritten) = try_push_struct_field_access(
                    graph,
                    mapped_input,
                    project,
                    &relation.schema,
                    origin,
                )?
            {
                return Ok(rewritten);
            }
        }
        remap_relation_children(graph, id, relation, mapped)
    }
}

fn project_has_disqualifying_expr(graph: &PlanGraph, project: &Project) -> bool {
    let mut i = 0usize;
    while i < project.items.len() {
        if let SelectItem::Expression { expression, .. } = &project.items[i]
            && (expr_contains_lambda(graph, *expression)
                || expr_contains_input_file_metadata(graph, *expression))
        {
            return true;
        }
        i += 1;
    }
    false
}

fn is_resolved_col_expr(graph: &PlanGraph, expr_id: ExpressionId) -> bool {
    let Some(e) = graph.expression(expr_id) else {
        return false;
    };
    matches!(e.kind, ExpressionKind::Column(ColumnReference::Resolved(_)))
}

fn is_struct_field_extract(graph: &PlanGraph, expr_id: ExpressionId) -> bool {
    let Some(expr) = graph.expression(expr_id) else {
        return false;
    };
    match &expr.kind {
        ExpressionKind::GetStructField(gsf) => {
            let base = gsf.expression;
            is_resolved_col_expr(graph, base) || is_struct_field_extract(graph, base)
        }
        ExpressionKind::FunctionCall(call) => {
            if let Some(prim) = find_function_primitive_name(graph, expr_id)
                && (prim == "spark.fn.get_field"
                    || prim == "spark.scalar.get_field"
                    || prim == "spark.fn.struct_extract")
                && call.arguments.len() == 2
            {
                let base = call.arguments[0].expression;
                return is_resolved_col_expr(graph, base) || is_struct_field_extract(graph, base);
            }
            false
        }
        _ => false,
    }
}

fn is_collection_or_struct_extract(graph: &PlanGraph, expr_id: ExpressionId) -> bool {
    if is_struct_field_extract(graph, expr_id) {
        return true;
    }
    let Some(expr) = graph.expression(expr_id) else {
        return false;
    };
    match &expr.kind {
        ExpressionKind::ExtractValue { child, .. } => {
            is_resolved_col_expr(graph, *child) || is_collection_or_struct_extract(graph, *child)
        }
        ExpressionKind::GetStructField(gsf) => {
            is_resolved_col_expr(graph, gsf.expression)
                || is_collection_or_struct_extract(graph, gsf.expression)
        }
        ExpressionKind::FunctionCall(call) => {
            if let Some(prim) = find_function_primitive_name(graph, expr_id)
                && (prim == "spark.fn.array_struct_field"
                    || prim == "spark.fn.reverse"
                    || prim == "spark.fn.spark_reverse"
                    || prim == "spark.fn.slice"
                    || prim == "spark.fn.array_slice"
                    || prim == "spark.fn.map_keys"
                    || prim == "spark.fn.map_values"
                    || prim == "spark.fn.map_extract"
                    || prim == "spark.fn.get"
                    || prim == "spark.fn.element_at"
                    || prim == "spark.fn.try_element_at")
                && !call.arguments.is_empty()
            {
                let base = call.arguments[0].expression;
                return is_resolved_col_expr(graph, base)
                    || is_collection_or_struct_extract(graph, base);
            }
            false
        }
        _ => false,
    }
}

fn is_index_in_slice(indices: &[usize], needle: usize) -> bool {
    let mut found = false;
    let mut i = 0usize;
    while !found && i < indices.len() {
        if indices[i] == needle {
            found = true;
        }
        i += 1;
    }
    found
}

fn collect_needed_passthrough_attrs(
    graph: &PlanGraph,
    filter_predicate: ExpressionId,
    project: &Project,
    extract_indices: &[usize],
) -> PlanResult<Vec<AttributeId>> {
    let mut needed = collect_referenced_attributes(graph, filter_predicate)?;
    let mut i = 0usize;
    while i < project.items.len() {
        if !is_index_in_slice(extract_indices, i)
            && let SelectItem::Expression { expression, .. } = &project.items[i]
        {
            let refs = collect_referenced_attributes(graph, *expression)?;
            push_unique_attributes(&mut needed, refs.as_slice());
        }
        i += 1;
    }
    Ok(needed)
}

fn build_passthrough_schema_items(
    graph: &mut PlanGraph,
    inner_schema: &RelationSchema,
    needed_attrs: &[AttributeId],
    extra_cap: usize,
    origin: Origin,
) -> PlanResult<(Vec<SelectItem>, Vec<Attribute>)> {
    let mut lower_items = Vec::with_capacity(needed_attrs.len() + extra_cap);
    let mut lower_attrs = Vec::with_capacity(needed_attrs.len() + extra_cap);
    let mut k = 0usize;
    while k < inner_schema.attributes.len() {
        let attr = &inner_schema.attributes[k];
        if needed_attrs.contains(&attr.id) {
            let col = make_resolved_column(graph, attr, origin)?;
            lower_items.push(SelectItem::Expression {
                expression: col,
                alias: Some(attr.field.name),
                metadata: None,
            });
            lower_attrs.push(attr.clone());
        }
        k += 1;
    }
    Ok((lower_items, lower_attrs))
}

fn append_extracted_struct_items(
    graph: &mut PlanGraph,
    project: &Project,
    out_schema: &RelationSchema,
    extract_indices: &[usize],
    lower_items: &mut Vec<SelectItem>,
    lower_attrs: &mut Vec<Attribute>,
) -> PlanResult<Vec<(usize, Attribute)>> {
    let mut extracted_attrs: Vec<(usize, Attribute)> = Vec::with_capacity(extract_indices.len());
    let mut e = 0usize;
    while e < extract_indices.len() {
        let item_idx = extract_indices[e];
        if let SelectItem::Expression {
            expression,
            alias,
            metadata,
        } = &project.items[item_idx]
        {
            let field = out_schema.attributes[item_idx].field.clone();
            let new_attr = Attribute {
                id: graph.allocate_attribute_id()?,
                field,
            };
            lower_items.push(SelectItem::Expression {
                expression: *expression,
                alias: *alias,
                metadata: metadata.clone(),
            });
            lower_attrs.push(new_attr.clone());
            extracted_attrs.push((item_idx, new_attr));
        }
        e += 1;
    }
    Ok(extracted_attrs)
}

fn lookup_extracted_attr(extracted_attrs: &[(usize, Attribute)], pos: usize) -> Option<Attribute> {
    let mut found: Option<Attribute> = None;
    let mut m = 0usize;
    while found.is_none() && m < extracted_attrs.len() {
        if extracted_attrs[m].0 == pos {
            found = Some(extracted_attrs[m].1.clone());
        }
        m += 1;
    }
    found
}

fn build_outer_struct_proj_items(
    graph: &mut PlanGraph,
    project: &Project,
    out_schema: &RelationSchema,
    extracted_attrs: &[(usize, Attribute)],
    origin: Origin,
) -> PlanResult<Vec<SelectItem>> {
    let mut outer_items = Vec::with_capacity(project.items.len());
    let mut p = 0usize;
    while p < project.items.len() {
        match lookup_extracted_attr(extracted_attrs, p) {
            Some(attr) => {
                let col = make_resolved_column(graph, &attr, origin)?;
                outer_items.push(SelectItem::Expression {
                    expression: col,
                    alias: Some(out_schema.attributes[p].field.name),
                    metadata: None,
                });
            }
            None => outer_items.push(project.items[p].clone()),
        }
        p += 1;
    }
    Ok(outer_items)
}

fn try_push_struct_extract_below_filter(
    graph: &mut PlanGraph,
    filter: Filter,
    filter_origin: Origin,
    project: &Project,
    out_schema: &RelationSchema,
    extract_indices: &[usize],
    origin: Origin,
) -> PlanResult<Option<RelationId>> {
    let inner = filter.input;
    let inner_schema = graph.require_relation_schema(inner, origin)?.clone();
    let needed_passthrough =
        collect_needed_passthrough_attrs(graph, filter.predicate, project, extract_indices)?;
    let (mut lower_items, mut lower_attrs) = build_passthrough_schema_items(
        graph,
        &inner_schema,
        needed_passthrough.as_slice(),
        extract_indices.len(),
        origin,
    )?;
    let extracted_attrs = append_extracted_struct_items(
        graph,
        project,
        out_schema,
        extract_indices,
        &mut lower_items,
        &mut lower_attrs,
    )?;
    let lower_schema = RelationSchema::new(lower_attrs);
    let lower_proj = graph.add_relation_detached(Relation {
        kind: RelationKind::Project(Project {
            input: inner,
            items: lower_items,
        }),
        schema: Deferred::Ready(lower_schema.clone()),
        origin,
    })?;
    let new_filter = graph.add_relation_detached(Relation {
        kind: RelationKind::Filter(Filter {
            input: lower_proj,
            predicate: filter.predicate,
        }),
        schema: Deferred::Ready(lower_schema),
        origin: filter_origin,
    })?;
    let outer_items = build_outer_struct_proj_items(
        graph,
        project,
        out_schema,
        extracted_attrs.as_slice(),
        origin,
    )?;
    let outer_proj = graph.add_relation_detached(Relation {
        kind: RelationKind::Project(Project {
            input: new_filter,
            items: outer_items,
        }),
        schema: Deferred::Ready(out_schema.clone()),
        origin,
    })?;
    Ok(Some(outer_proj))
}

fn try_push_struct_field_access(
    graph: &mut PlanGraph,
    child: RelationId,
    project: &Project,
    proj_schema: &Deferred<RelationSchema>,
    origin: Origin,
) -> PlanResult<Option<RelationId>> {
    let Deferred::Ready(out_schema) = proj_schema else {
        return Ok(None);
    };
    let Some(child_rel) = graph.relation(child).cloned() else {
        return Ok(None);
    };
    let mut extract_indices = Vec::new();
    let mut has_collection_extract = false;
    let mut i = 0usize;
    while i < project.items.len() {
        if let SelectItem::Expression { expression, .. } = &project.items[i] {
            if is_struct_field_extract(graph, *expression) {
                extract_indices.push(i);
            } else if is_collection_or_struct_extract(graph, *expression) {
                has_collection_extract = true;
            }
        }
        i += 1;
    }
    if extract_indices.is_empty() && !has_collection_extract {
        return Ok(None);
    }

    match child_rel.kind {
        RelationKind::Filter(filter) if !extract_indices.is_empty() => {
            try_push_struct_extract_below_filter(
                graph,
                filter,
                child_rel.origin,
                project,
                out_schema,
                extract_indices.as_slice(),
                origin,
            )
        }
        RelationKind::Repartition(rep)
            if matches!(rep.kind, RepartitionKind::OptimizerRoundRobin) =>
        {
            let mut has_volatile = false;
            let mut vi = 0usize;
            while !has_volatile && vi < project.items.len() {
                if let SelectItem::Expression { expression, .. } = project.items[vi]
                    && crate::logical::helpers::expr_is_volatile(graph, expression)
                {
                    has_volatile = true;
                }
                vi += 1;
            }
            if has_volatile {
                return Ok(None);
            }
            let pushed = graph.add_relation_detached(Relation {
                kind: RelationKind::Project(Project {
                    input: rep.input,
                    items: project.items.clone(),
                }),
                schema: Deferred::Ready(out_schema.clone()),
                origin,
            })?;
            let rep_above = graph.add_relation_detached(Relation {
                kind: RelationKind::Repartition(sail_plan_core::graph::Repartition {
                    input: pushed,
                    kind: rep.kind,
                    num_partitions: rep.num_partitions,
                }),
                schema: Deferred::Ready(out_schema.clone()),
                origin: child_rel.origin,
            })?;
            Ok(Some(rep_above))
        }
        _ => Ok(None),
    }
}
